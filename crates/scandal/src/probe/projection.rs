//! Projected selections in a single key or payload wave. Only staged inputs
//! need to retain a decoder between polls. Flat selections share scratch space.

use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::io::{IoRequest, IoScope, IoSession};
use crate::morsel::CanonicalSlots;
use crate::plan::{
    ColMask, FieldId, FieldMask, FieldMaskOps, LeafNode, NodeTask, Plan, ReadBuffers, RowSet,
};
use crate::scan::compute::{
    NestedCacheKey, PendingNestedNode, PlanPath, SelectionInputs, SelectionState,
};
use crate::sync::{WaitQueue, Waiter};

use super::reads::{Cache, Reads};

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
    ) -> (Poll<T>, Waiter) {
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
    nested: Vec<(NestedCacheKey, NodeTask<VortexResult<ArrayRef>>)>,
}

struct Inputs<'a> {
    reads: &'a mut Reads,
    lists: bool,
    nested: Vec<PendingNestedNode>,
}

impl SelectionInputs for Inputs<'_> {
    fn leaf(&mut self, leaf: &dyn LeafNode, rows: &RowSet, path: &PlanPath) {
        self.reads.collect(leaf, rows, path.in_dictionary());
    }
    fn nested(&mut self, node: impl FnOnce() -> PendingNestedNode) {
        self.nested.push(node());
    }
    fn unresolved_list(&mut self) {
        self.lists = true;
    }
}

impl Selection {
    fn collect(
        &mut self,
        scratch: &SelectionState,
        reads: &mut Reads,
        scope: &IoScope,
    ) -> VortexResult<bool> {
        let mut inputs = Inputs {
            reads,
            lists: false,
            nested: Vec::new(),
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
        if !inputs.lists && inputs.nested.is_empty() {
            return Ok(false);
        }
        let stage = self.stage.get_or_insert_with(Box::default);
        stage.lists = inputs.lists;
        for (path, rows, masks, node) in inputs.nested {
            let task = NodeTask::new_in_scope(
                Arc::clone(node.arc()),
                (rows.clone(), masks.clone()),
                Arc::new(scope.child()),
                |node, (rows, masks), io| node.execute(rows, masks, io),
            );
            stage.nested.push(((path, rows, masks), task));
        }
        Ok(true)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Projection(usize);

#[derive(Debug, Default)]
pub(super) struct Projections {
    selections: Vec<Selection>,
    pending: Vec<usize>,
    reads: Reads,
    scratch: SelectionState,
    wake: Option<Arc<ProbeWake>>,
}

impl Projections {
    pub(super) fn with_buffers(buffers: ReadBuffers) -> Self {
        let mut wave = Self::default();
        wave.reads.buffers = buffers;
        wave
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
            masks: cols.to_field_masks(plan.dtype()),
            stage: None,
        };
        let index = self.selections.len();
        if selection.collect(&self.scratch, &mut self.reads, scope)? {
            self.pending.push(index);
        }
        self.selections.push(selection);
        Ok(Projection(index))
    }

    pub(super) fn buffers(&self) -> &ReadBuffers {
        &self.reads.buffers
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
        let state = match &mut sel.stage {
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
            .all(|r| self.reads.buffers.get_request(r).is_some())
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
        loop {
            let mut blocked = self.reads.poll(&mut cache, scope, session, submitted)?;
            for &index in &self.pending {
                let Some(stage) = &mut self.selections[index].stage else {
                    continue;
                };
                let mut i = 0;
                while i < stage.nested.len() {
                    let wake = self.wake.get_or_insert_with(Default::default);
                    let (result, waiter) = wake.poll(&mut stage.nested[i].1);
                    match result {
                        Poll::Ready(result) => {
                            let (key, _) = stage.nested.swap_remove(i);
                            stage.state.nested_cache.push((key, result?));
                        }
                        Poll::Pending => {
                            blocked.get_or_insert(waiter);
                            i += 1;
                        }
                    }
                }
            }
            if blocked.is_some() || self.pending.is_empty() {
                return Ok(blocked);
            }
            let mut i = 0;
            while i < self.pending.len() {
                let sel = &mut self.selections[self.pending[i]];
                if let Some(stage) = &mut sel.stage
                    && stage.lists
                {
                    if !stage.state.resolve_lists(
                        &sel.plan,
                        &sel.rows,
                        &sel.masks,
                        &self.reads.buffers,
                        slots,
                        ctx,
                    )? {
                        vortex_bail!("probe list metadata unavailable after all inputs completed");
                    }
                    if sel.collect(&self.scratch, &mut self.reads, scope)? {
                        i += 1;
                        continue;
                    }
                }
                self.pending.swap_remove(i);
            }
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
    FieldMaskOps::check_names(plan.dtype())?;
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

/// A physical search must see exactly the same leaf as read planning.
/// Values under a null parent need not be ordered.
pub(super) fn find_col_leaf(plan: &Plan, col: FieldId) -> VortexResult<Option<Arc<dyn LeafNode>>> {
    match plan {
        Plan::Leaf(l) if !l.dtype().is_struct() => Ok(Some(Arc::clone(l))),
        Plan::Indexed { data, .. } => find_col_leaf(data, col),
        Plan::Struct { fields, .. } => {
            let masks = FieldMaskOps::from_field_indices(fields.dtype(), &[col.0]);
            if fields.validity()?.is_some() || !fields.field_groups(&masks)?.is_empty() {
                return Ok(None);
            }
            let mut v = fields.fields(&masks)?;
            let Some((idx, child)) = v.pop() else {
                return Ok(None);
            };
            if idx != col.0 || !v.is_empty() || child.dtype().is_struct() {
                return Ok(None);
            }
            find_col_leaf(&child, FieldId(0))
        }
        _ => Ok(None),
    }
}
