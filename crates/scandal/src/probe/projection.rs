//! Projected selections in a single key or payload wave. Only staged inputs
//! need to retain a decoder between polls. Flat selections share scratch space.

mod deferred;

use std::mem;
use std::sync::Arc;

use rustc_hash::FxHashSet;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::io::{IoRequest, IoScope, IoSession};
use crate::plan::{
    ColumnSelection, FieldMask, FieldMaskExt, FieldOrdinal, LeafNode, Plan, ReadBuffers, RowSet,
};
use crate::scan::compute::{DecodeCache, DecodeInputCollector, PendingAsyncLeaf, PlanPath};
use crate::sync::Waiter;

use self::deferred::{Deferred, Stage};
use super::ProbeCache;
use super::reads::Reads;
use super::search::Search;

/// All runs must produce the same named fields, in order, with identical
/// types. A run can differ in any field the caller did not request.
#[derive(Debug)]
pub(super) struct ProbeOutput {
    pub(super) dtype: DType,
    masks: Arc<[FieldMask]>,
}

impl ProbeOutput {
    pub(super) fn bind<'a>(
        selection: &ColumnSelection,
        mut roots: impl Iterator<Item = &'a DType>,
    ) -> VortexResult<Arc<Self>> {
        let Some(first) = roots.next() else {
            // No file supplies a schema. Preserve the empty-table miss shape.
            return Ok(Arc::new(Self {
                dtype: DType::Struct(
                    StructFields::new(FieldNames::default(), Vec::new()),
                    Nullability::NonNullable,
                ),
                masks: Arc::default(),
            }));
        };
        let bound = selection.bind(first)?;
        let dtype = bound.masks().project_dtype(first);
        for (index, root) in roots.enumerate() {
            let next = selection.bind(root)?;
            let actual = next.masks().project_dtype(root);
            if actual != dtype {
                vortex_bail!(
                    "incompatible probe output for run {}: expected {dtype}, got {actual}",
                    index + 1
                );
            }
        }
        Ok(Arc::new(Self {
            dtype,
            masks: Arc::from(bound.masks()),
        }))
    }

    /// Ordering may reuse a complete projected key, never a partial child.
    pub(super) fn covers_keys(&self, plan: &Plan, keys: &ColumnSelection) -> bool {
        matches!(self.masks.as_ref(), [FieldMask::All])
            || keys.to_field_masks(plan.dtype()).iter().all(|key| {
                self.masks.iter().any(|mask| match (mask, key) {
                    (FieldMask::Prefix(path), FieldMask::Exact(field)) => path == field,
                    _ => mask == key,
                })
            })
    }
}

#[derive(Debug)]
struct ProbeSelection {
    expected: DType,
    plan: Arc<Plan>,
    rows: RowSet,
    masks: Arc<[FieldMask]>,
    decode: Option<Box<ProjectionDecode>>,
}

#[derive(Debug, Default)]
struct ProjectionDecode {
    decode_cache: DecodeCache,
    lists: bool,
    revisit_paths: FxHashSet<PlanPath>,
    pending_metadata: usize,
    active: FxHashSet<PlanPath>,
}

#[derive(Default)]
struct Dependencies {
    lists: bool,
    revisit_paths: FxHashSet<PlanPath>,
    async_leaves: Vec<PendingAsyncLeaf>,
}

struct Inputs<F> {
    leaf: F,
    dependencies: Dependencies,
}

impl<F: FnMut(&dyn LeafNode, &RowSet, &PlanPath) -> VortexResult<crate::plan::ReadDiscovery>>
    DecodeInputCollector for Inputs<F>
{
    fn leaf(&mut self, leaf: &dyn LeafNode, rows: &RowSet, path: &PlanPath) -> VortexResult<()> {
        if (self.leaf)(leaf, rows, path)? == crate::plan::ReadDiscovery::Revisit {
            self.dependencies.revisit_paths.insert(path.clone());
        }
        Ok(())
    }
    fn async_leaf(&mut self, node: impl FnOnce() -> PendingAsyncLeaf) {
        self.dependencies.async_leaves.push(node());
    }
    fn unresolved_list(&mut self) {
        self.dependencies.lists = true;
    }
}

impl DecodeCache {
    fn probe_inputs(
        &self,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        leaf: impl FnMut(&dyn LeafNode, &RowSet, &PlanPath) -> VortexResult<crate::plan::ReadDiscovery>,
    ) -> VortexResult<Dependencies> {
        let mut inputs = Inputs {
            leaf,
            dependencies: Dependencies::default(),
        };
        self.collect_inputs(
            None,
            plan,
            rows,
            masks,
            &PlanPath::root(),
            None,
            &mut inputs,
        )?;
        Ok(inputs.dependencies)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ProjectionId(usize);

#[derive(Debug, Default)]
pub(super) struct ProjectionBatch {
    selections: Vec<ProbeSelection>,
    reads: Reads,
    scratch: DecodeCache,
    staged: Option<Box<Deferred>>,
}

impl ProjectionBatch {
    pub(super) fn reuse(&mut self, keys: ReadBuffers) {
        self.reads.reuse(&keys);
        if let Some(deferred) = &mut self.staged {
            // Retain only known dependencies. A delayed list lookup must
            // not pin the complete key wave, including every miss.
            deferred.stage.reads.reuse(&keys);
        }
    }

    pub(super) fn bind_keys(
        &mut self,
        plan: &Arc<Plan>,
        rows: RowSet,
        keys: &ColumnSelection,
    ) -> VortexResult<ProjectionId> {
        let masks = keys.to_field_masks(plan.dtype());
        let expected = masks.project_dtype(plan.dtype());
        self.bind(plan, rows, masks.into(), expected)
    }

    pub(super) fn bind_output(
        &mut self,
        plan: &Arc<Plan>,
        rows: RowSet,
        output: &ProbeOutput,
    ) -> VortexResult<ProjectionId> {
        self.bind(plan, rows, Arc::clone(&output.masks), output.dtype.clone())
    }

    fn bind(
        &mut self,
        plan: &Arc<Plan>,
        rows: RowSet,
        masks: Arc<[FieldMask]>,
        expected: DType,
    ) -> VortexResult<ProjectionId> {
        let mut selection = ProbeSelection {
            expected,
            plan: Arc::clone(plan),
            rows,
            masks,
            decode: None,
        };
        let index = self.selections.len();
        let deps = self.scratch.probe_inputs(
            plan,
            &selection.rows,
            &selection.masks,
            |leaf, rows, path| {
                if path.in_list() {
                    self.staged
                        .get_or_insert_with(Box::default)
                        .stage
                        .reads
                        .collect(leaf, rows, path.in_dictionary())
                } else {
                    let mut reqs = Vec::new();
                    let discovery =
                        leaf.collect_fetches_with_buffers(rows, &self.reads.buffers, &mut reqs)?;
                    if discovery == crate::plan::ReadDiscovery::Revisit {
                        self.staged
                            .get_or_insert_with(Box::default)
                            .stage
                            .reads
                            .push_requests(reqs, path.in_dictionary());
                    } else {
                        self.reads.push_requests(reqs, path.in_dictionary());
                    }
                    Ok(discovery)
                }
            },
        )?;
        if deps.lists || !deps.revisit_paths.is_empty() || !deps.async_leaves.is_empty() {
            self.staged
                .get_or_insert_with(Box::default)
                .stage
                .plan(index, &mut selection, deps);
        }
        self.selections.push(selection);
        Ok(ProjectionId(index))
    }

    pub(super) fn poll(
        &mut self,
        cache: &ProbeCache,
        scope: &IoScope,
        session: &mut IoSession,
        submitted: &mut usize,
    ) -> VortexResult<ProjectionPoll> {
        let ordinary = self.reads.poll(cache, scope, session, submitted)?;
        if let Some(deferred) = &mut self.staged {
            let epoch = deferred.waiter();
            deferred.poll_async_leaves(scope, &mut self.selections, submitted)?;
            if deferred.stage.reads.can_reuse() {
                deferred.stage.reads.reuse(&self.reads.buffers);
            }
            let list = deferred
                .stage
                .reads
                .poll(cache, scope, session, submitted)?;
            if let Some(job) = deferred.compute.take() {
                return Ok(ProjectionPoll::Format(job));
            }
            if list.is_none() && !deferred.stage.dirty.is_empty() {
                // An async leaf or a sibling with declared reads can still have outstanding I/O.
                // Leave the futures, registrations and pending reads here.
                return Ok(ProjectionPoll::Lists(Box::new(ListResolution {
                    selections: mem::take(&mut self.selections),
                    stage: mem::take(&mut deferred.stage),
                })));
            }
            if list.is_some() || ordinary.is_some() || !deferred.is_idle() {
                deferred.bridge(ordinary.as_ref(), list.as_ref());
                return Ok(ProjectionPoll::Blocked(epoch));
            }
            debug_assert!(
                self.selections
                    .iter()
                    .filter_map(|s| s.decode.as_ref())
                    .all(|s| !s.lists && s.revisit_paths.is_empty() && s.active.is_empty())
            );
            self.reads.buffers = mem::take(&mut self.reads.buffers)
                .merged(mem::take(&mut deferred.stage.reads.buffers));
            self.staged = None;
        } else if let Some(waiter) = ordinary {
            return Ok(ProjectionPoll::Blocked(waiter));
        }
        Ok(ProjectionPoll::Ready)
    }

    pub(super) fn resume_lists(&mut self, lists: ListResolution) -> VortexResult<()> {
        let deferred = self
            .staged
            .as_mut()
            .ok_or_else(|| vortex_err!("missing staged probe reads"))?;
        self.selections = lists.selections;
        deferred.stage = lists.stage;
        Ok(())
    }

    pub(super) fn into_ready(self) -> ReadyProjection {
        debug_assert!(self.staged.is_none());
        ReadyProjection {
            selections: self.selections,
            buffers: self.reads.buffers,
            scratch: self.scratch,
        }
    }
}

pub(super) enum ProjectionPoll {
    Format(crate::plan::FormatJob),
    Ready,
    Blocked(Waiter),
    Lists(Box<ListResolution>),
}

pub(super) struct ListResolution {
    selections: Vec<ProbeSelection>,
    stage: Stage,
}

impl ListResolution {
    pub(super) fn resolve(mut self, ctx: &mut ExecutionCtx) -> VortexResult<Self> {
        for index in mem::take(&mut self.stage.dirty) {
            let sel = &mut self.selections[index];
            let decode = sel
                .decode
                .as_mut()
                .ok_or_else(|| vortex_err!("list probe lost its decode cache"))?;
            debug_assert!(decode.lists || !decode.revisit_paths.is_empty());
            debug_assert_eq!(decode.pending_metadata, 0);
            let had_lists = decode.lists;
            let revisit_paths = mem::take(&mut decode.revisit_paths);
            let had_revisit = !revisit_paths.is_empty();
            if had_lists
                && !decode.decode_cache.resolve_lists(
                    &sel.plan,
                    &sel.rows,
                    &sel.masks,
                    &self.stage.reads.buffers,
                    ctx,
                )?
            {
                vortex_bail!("probe list metadata unavailable after all inputs completed");
            }
            let req_start = self.stage.reads.request_count();
            let deps = decode.decode_cache.probe_inputs(
                &sel.plan,
                &sel.rows,
                &sel.masks,
                |leaf, rows, path| {
                    if path.in_list() || revisit_paths.contains(path) {
                        self.stage.reads.collect(leaf, rows, path.in_dictionary())
                    } else {
                        Ok(crate::plan::ReadDiscovery::Complete)
                    }
                },
            )?;
            if had_revisit
                && !had_lists
                && !deps.revisit_paths.is_empty()
                && !self.stage.reads.has_unsatisfied_requests_since(req_start)
            {
                vortex_bail!("Probe leaf requested a revisit without missing inputs");
            }
            self.stage.plan(index, sel, deps);
        }
        Ok(self)
    }
}

/// Only completed, owned inputs cross the CPU boundary.
#[derive(Debug, Default)]
pub(super) struct ReadyProjection {
    selections: Vec<ProbeSelection>,
    scratch: DecodeCache,
    buffers: ReadBuffers,
}

impl ReadyProjection {
    pub(super) fn plan(&self, id: ProjectionId) -> &Arc<Plan> {
        &self.selections[id.0].plan
    }

    pub(super) fn rows(&self, id: ProjectionId) -> &RowSet {
        &self.selections[id.0].rows
    }

    /// Resolve against the same masks used to collect reads. A primary
    /// column can still have its own leaf when other keys are packed.
    pub(super) fn search(
        &self,
        id: ProjectionId,
        col: FieldOrdinal,
    ) -> VortexResult<Option<Search<'_>>> {
        let selection = &self.selections[id.0];
        let Some(n) = selection.plan.row_domain().exact_rows() else {
            return Ok(None);
        };
        if selection.rows.len() != n || !selection.rows.covers_range(0..n) {
            return Ok(None);
        }
        let Some(plan) = DecodeCache::direct_column(&selection.plan, &selection.masks, col)? else {
            return Ok(None);
        };
        if plan.row_domain().exact_rows() != Some(n) {
            return Ok(None);
        }
        if plan.dtype() != &col.dtype_in(selection.plan.dtype())? {
            vortex_bail!("direct probe key differs from its declared type");
        }
        Ok(Some(Search {
            plan,
            buffers: &self.buffers,
        }))
    }

    pub(super) fn into_buffers(self) -> ReadBuffers {
        self.buffers
    }

    pub(super) fn decode(
        &mut self,
        id: ProjectionId,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let sel = &mut self.selections[id.0];
        // Each binding is consumed once. Unordered output may keep the
        // rest of the wave alive long after this batch has been released.
        let mut completed = sel.decode.take();
        let decode_cache = match &mut completed {
            Some(decode) => &mut decode.decode_cache,
            None => {
                self.scratch.col_cache.clear();
                &mut self.scratch
            }
        };
        let arr = decode_cache.decode(&sel.plan, &sel.rows, &sel.masks, &self.buffers, ctx)?;
        if arr.len() as u64 != sel.rows.len() {
            vortex_bail!("projected row count changed during probe decode");
        }
        if arr.dtype() != &sel.expected {
            vortex_bail!(
                "decoded probe projection differs from its declared type: expected {}, got {}",
                sel.expected,
                arr.dtype()
            );
        }
        Ok(arr)
    }

    /// A whole-leaf binary search may narrow decode only when the new selection
    /// can use the same physical buffers. Point lookups can use a different index.
    pub(super) fn narrow(&mut self, id: ProjectionId, rows: &RowSet) -> VortexResult<()> {
        let sel = &mut self.selections[id.0];
        if sel.decode.is_some() {
            return Ok(());
        }
        let mut requests = Vec::<IoRequest>::new();
        let deps = self
            .scratch
            .probe_inputs(&sel.plan, rows, &sel.masks, |leaf, rows, _| {
                leaf.collect_fetches_with_buffers(rows, &self.buffers, &mut requests)
            })?;
        if deps.lists
            || !deps.revisit_paths.is_empty()
            || !deps.async_leaves.is_empty()
            || !requests
                .iter()
                .all(|r| self.buffers.get_request(r).is_some())
        {
            return Ok(());
        }
        sel.rows = rows.clone();
        Ok(())
    }
}

/// Search and ordering both compare logical keys, in schema order specified
/// by the caller. The projected array can omit preceding physical fields.
pub(super) fn logical_keys(
    batch: ArrayRef,
    plan: &Plan,
    fields: impl IntoIterator<Item = FieldOrdinal>,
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
