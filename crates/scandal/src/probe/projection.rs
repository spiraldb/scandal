//! Projected selections in a single key or payload wave. Only staged inputs
//! need to retain a decoder between polls. Flat selections share scratch space.

mod deferred;

use std::mem;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use rustc_hash::FxHashSet;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::io::{IoRequest, IoScope, IoSession};
use crate::morsel::CanonicalSlots;
use crate::plan::{ColMask, FieldId, FieldMask, LeafNode, NodeTask, Plan, ReadBuffers, RowSet};
use crate::scan::compute::{PendingNestedNode, PlanPath, SelectionInputs, SelectionState};
use crate::sync::{WaitQueue, Waiter};

use self::deferred::Deferred;
use super::reads::{Cache, Reads};
use super::search::Search;

#[derive(Debug, Default)]
pub(super) struct ProbeWake(WaitQueue);

impl Wake for ProbeWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_all();
    }
}

impl ProbeWake {
    pub(super) fn poll<T: Send + 'static>(
        self: &Arc<Self>,
        task: &mut NodeTask<T>,
    ) -> (Poll<VortexResult<T>>, Waiter) {
        // Snapshot before polling so a synchronous wake cannot be lost.
        let waiter = self.0.waiter();
        let waker = Waker::from(Arc::clone(self));
        (task.poll(&mut Context::from_waker(&waker)), waiter)
    }
}

#[derive(Debug)]
struct Selection {
    plan: Arc<Plan>,
    rows: RowSet,
    masks: Vec<FieldMask>,
    stage: Option<Box<Stage>>,
}

#[derive(Debug, Default)]
struct Stage {
    state: SelectionState,
    lists: bool,
    pending_metadata: usize,
    active: FxHashSet<PlanPath>,
}

#[derive(Default)]
struct Dependencies {
    lists: bool,
    nested: Vec<PendingNestedNode>,
}

struct Inputs<F> {
    leaf: F,
    dependencies: Dependencies,
}

impl<F: FnMut(&dyn LeafNode, &RowSet, &PlanPath)> SelectionInputs for Inputs<F> {
    fn leaf(&mut self, leaf: &dyn LeafNode, rows: &RowSet, path: &PlanPath) {
        (self.leaf)(leaf, rows, path);
    }
    fn nested(&mut self, node: impl FnOnce() -> PendingNestedNode) {
        self.dependencies.nested.push(node());
    }
    fn unresolved_list(&mut self) {
        self.dependencies.lists = true;
    }
}

impl Selection {
    fn collect(
        &self,
        scratch: &SelectionState,
        leaf: impl FnMut(&dyn LeafNode, &RowSet, &PlanPath),
    ) -> VortexResult<Dependencies> {
        let mut inputs = Inputs {
            leaf,
            dependencies: Dependencies::default(),
        };
        let state = self.stage.as_ref().map_or(scratch, |s| &s.state);
        state.collect_inputs(
            None,
            &self.plan,
            &self.rows,
            &self.masks,
            &PlanPath::root(),
            None,
            &mut inputs,
        )?;
        Ok(inputs.dependencies)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Projection(usize);

#[derive(Debug, Default)]
pub(super) struct Projections {
    selections: Vec<Selection>,
    reads: Reads,
    scratch: SelectionState,
    staged: Option<Box<Deferred>>,
}

impl Projections {
    pub(super) fn reuse(&mut self, keys: ReadBuffers) {
        self.reads.reuse(&keys);
        if let Some(staged) = &mut self.staged {
            // Retain only known dependencies. A delayed list lookup must
            // not pin the complete key wave, including every miss.
            staged.reads.reuse(&keys);
        }
    }

    pub(super) fn bind(
        &mut self,
        plan: &Arc<Plan>,
        rows: &RowSet,
        cols: &ColMask,
        scope: &IoScope,
    ) -> VortexResult<Projection> {
        let mut selection = Selection {
            plan: Arc::clone(plan),
            rows: rows.clone(),
            masks: {
                let masks = cols.to_field_masks(plan.dtype());
                if masks.is_empty() && !plan.dtype().is_struct() {
                    vec![FieldMask::All]
                } else {
                    masks
                }
            },
            stage: None,
        };
        let index = self.selections.len();
        let deps = selection.collect(&self.scratch, |leaf, rows, path| {
            let reads = if path.in_list() {
                &mut self.staged.get_or_insert_with(Box::default).reads
            } else {
                &mut self.reads
            };
            reads.collect(leaf, rows, path.in_dictionary());
        })?;
        if deps.lists || !deps.nested.is_empty() {
            self.staged.get_or_insert_with(Box::default).schedule(
                index,
                &mut selection,
                deps,
                scope,
            );
        }
        self.selections.push(selection);
        Ok(Projection(index))
    }

    /// Resolve against the same masks used to collect reads. A primary
    /// column can still have its own leaf when other keys are packed.
    pub(super) fn search(&self, id: Projection, col: FieldId) -> VortexResult<Option<Search<'_>>> {
        let selection = &self.selections[id.0];
        let n = selection.plan.row_count();
        if selection.rows.len() != n || !selection.rows.covers_range(0..n) {
            return Ok(None);
        }
        let Some(plan) = SelectionState::direct_column(&selection.plan, &selection.masks, col)?
        else {
            return Ok(None);
        };
        if plan.row_domain().exact_count() != Some(n) {
            return Ok(None);
        }
        Ok(Some(Search {
            plan,
            buffers: &self.reads.buffers,
        }))
    }

    pub(super) fn into_buffers(self) -> ReadBuffers {
        self.reads.buffers
    }

    pub(super) fn decode(
        &mut self,
        id: Projection,
        slots: &CanonicalSlots,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let sel = &mut self.selections[id.0];
        // Each binding is consumed once. Unordered output may keep the
        // rest of the wave alive long after this batch has been released.
        debug_assert!(self.staged.is_none());
        let mut completed = sel.stage.take();
        let state = match &mut completed {
            Some(stage) => &mut stage.state,
            None => {
                self.scratch.col_cache.clear();
                &mut self.scratch
            }
        };
        let arr = state.decode(
            &sel.plan,
            &sel.rows,
            &sel.masks,
            &self.reads.buffers,
            slots,
            ctx,
        )?;
        if arr.len() as u64 != sel.rows.len() {
            vortex_bail!("projected row count changed during probe decode");
        }
        Ok(arr)
    }

    /// A whole-leaf binary search may narrow decode only when the new selection
    /// can use the same physical buffers. Point lookups can use a different index.
    pub(super) fn narrow(&mut self, id: Projection, rows: &RowSet) -> VortexResult<bool> {
        let sel = &mut self.selections[id.0];
        if sel.stage.is_some() {
            return Ok(false);
        }
        let mut requests = Vec::<IoRequest>::new();
        self.scratch.collect_inputs(
            None,
            &sel.plan,
            rows,
            &sel.masks,
            &PlanPath::root(),
            None,
            &mut requests,
        )?;
        if !requests
            .iter()
            .all(|r| !r.intent.delivers_completion() || self.reads.buffers.get_request(r).is_some())
        {
            return Ok(false);
        }
        sel.rows = rows.clone();
        Ok(true)
    }

    pub(super) fn poll(
        &mut self,
        mut cache: Cache<'_>,
        scope: &IoScope,
        session: &mut IoSession,
        submitted: &mut usize,
        slots: &CanonicalSlots,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Waiter>> {
        let ordinary = self.reads.poll(&mut cache, scope, session, submitted)?;
        let Some(mut staged) = self.staged.take() else {
            return Ok(ordinary);
        };
        loop {
            let epoch = staged.waiter();
            staged.poll_nested(&mut self.selections, submitted)?;
            if staged.reads.can_reuse() {
                staged.reads.reuse(&self.reads.buffers);
            }
            let list = staged.reads.poll(&mut cache, scope, session, submitted)?;
            if list.is_none() && !staged.dirty.is_empty() {
                for index in mem::take(&mut staged.dirty) {
                    let sel = &mut self.selections[index];
                    let stage = sel
                        .stage
                        .as_mut()
                        .ok_or_else(|| vortex_err!("list probe lost its selection state"))?;
                    debug_assert!(stage.lists);
                    debug_assert_eq!(stage.pending_metadata, 0);
                    if !stage.state.resolve_lists(
                        &sel.plan,
                        &sel.rows,
                        &sel.masks,
                        &staged.reads.buffers,
                        slots,
                        ctx,
                    )? {
                        vortex_bail!("probe list metadata unavailable after all inputs completed");
                    }
                    let deps = sel.collect(&self.scratch, |leaf, rows, path| {
                        if path.in_list() {
                            staged.reads.collect(leaf, rows, path.in_dictionary());
                        }
                    })?;
                    staged.schedule(index, sel, deps, scope);
                }
                continue;
            }
            if list.is_some() || ordinary.is_some() || !staged.is_idle() {
                staged.bridge(ordinary.as_ref(), list.as_ref());
                self.staged = Some(staged);
                return Ok(Some(epoch));
            }
            debug_assert!(
                self.selections
                    .iter()
                    .filter_map(|s| s.stage.as_ref())
                    .all(|s| !s.lists && s.active.is_empty())
            );
            self.reads.buffers = mem::take(&mut self.reads.buffers).merged(staged.reads.buffers);
            return Ok(None);
        }
    }
}

/// Search and ordering both compare logical keys, in schema order specified
/// by the caller. The projected array can omit preceding physical fields.
pub(super) fn logical_keys(
    batch: ArrayRef,
    plan: &Plan,
    fields: impl IntoIterator<Item = FieldId>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<ArrayRef>> {
    let Some(schema) = plan.dtype().as_struct_fields_opt() else {
        return Ok(vec![batch]);
    };
    let st = batch.execute::<StructArray>(ctx)?;
    let validity = st.struct_validity();
    let parent = (!validity.definitely_no_nulls()).then(|| validity.to_array(st.len()));
    fields
        .into_iter()
        .map(|field| {
            let name = schema
                .field_name(field.0)
                .ok_or_else(|| vortex_err!("missing key field {}", field.0))?;
            let col = st.unmasked_field_by_name(name)?.clone();
            match &parent {
                Some(valid) => col.mask(valid.clone()),
                None => Ok(col),
            }
        })
        .collect()
}
