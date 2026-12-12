//! Decoupled sans-IO CPU work units (`Step`, `ComputeWork`, `ComputeResult`) and per-lease state.
//!
//! `Worker::poll()` runs only cheap metadata/planning work and I/O submission, returning
//! concrete, `Send`, zero-I/O [`ComputeWork`] units for the host to execute (typically inline right
//! after kicking `IoScheduler`, or offloaded to a compute/GPU pool) and feed back via
//! [`super::Worker::complete`].

mod decode;
mod execute;
mod fields;
mod filter;
mod lease_state;
mod lists;
mod partial;
mod preview;
mod project;
mod rows;
mod selection;
mod staging;
pub(crate) use selection::{SelectionInputs, SelectionState};
pub(in crate::scan) use staging::ReadGoal;
#[cfg(test)]
mod tests;

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::{DType, FieldPath};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::compile::Blueprint;
use crate::morsel::{CanonicalSlots, ConjunctEwmaTable};
use crate::plan::{
    ConjunctSatisfaction, FieldId, FieldMask, Plan, ReadBuffers, RowSet, RowSpan, ShareId,
};
use crate::scan::driver::DeliveryBatch;
use crate::sync::{SpanGuard, Waiter};

use super::frontier::Lease;
use super::planner::fold::AggregateInputs;
use super::unnest::{UnnestFinalPlan, UnnestListTarget, UnnestOffsetsPlan};

pub(crate) use self::decode::{
    decode_column_plan, decode_plan_at_plan_path, decode_plan_with_masks,
};
pub(crate) use self::filter::{
    apply_dict_codes_filter, apply_residual_filters_to_decoded, cache_remaining_filter_cols,
    compute_live_slots, eval_conjunct_mask, eval_dict_values_mask, should_use_full_span,
};
#[cfg(test)]
pub(crate) use self::lease_state::MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES;
pub(crate) use self::lease_state::{
    CachedDictFilter, DictValuesKey, LeaseState, NestedCacheKey, PendingNestedNode,
    PendingResultCacheMeta, PlanPath, PlanStep, ShardedDictFilterCache, SharedDictFilterCache,
};
pub(crate) use self::lists::{resolve_ready_lists, resolve_ready_lists_at_plan_path};
pub(crate) use self::project::{
    apply_bound_with_row_idx, eval_expr_with_dict_pushdown, execute_decode_lease,
    execute_projected_array, expr_contains_row_idx,
};
pub(crate) use self::rows::{
    col_mask_contains_path, dtype_contains_list, masks_for_plan, narrow_active_rows,
    peel_dict_plan, resolve_path_in_plan, resolve_path_in_struct_ref, step_list_element_masks,
    subset_positional_mask,
};

/// Result of one non-blocking planning step (`Worker::poll()`).
///
/// Keeps the host integration surface to 4 arms: `Worker::poll` loops internally over cheap
/// metadata transitions and submits I/O up to `SegmentBudget` headroom, returning as soon as
/// an output `Batch`, a ready pure-CPU `ComputeWork`, a `Blocked(Waiter)`, or `Done` is reached.
#[derive(Debug)]
pub enum Step {
    /// A ready output batch (e.g., drained from `OrderBuffer` or zero-CPU fast path).
    Batch(ArrayRef),
    /// A ready pure-CPU work unit (`Send`, zero I/O, zero blocking).
    ///
    /// The host kicks `IoScheduler` so newly planned reads are in flight, runs `work.execute()`
    /// (inline or on a compute/GPU pool), and passes the result to [`super::Worker::complete`].
    Compute(ComputeWork),
    /// All active pipelines are waiting on I/O, `SegmentBudget`, `OrderBuffer`, or `Frontier`.
    Blocked(Waiter),
    /// Scan is exhausted or cancelled.
    Done,
}

/// Outcome of one host turn in [`super::Worker::drive`].
///
/// Hides [`Step::Compute`] scheduling and `IoScheduler` overlap kicks inside `scandal` so
/// host engines only handle batches, cooperative yields, I/O waits, and completion.
#[derive(Debug)]
pub enum DriveStep {
    /// A ready output batch.
    Batch(ArrayRef),
    /// Service queued I/O and resume on another turn. No external wake is promised.
    Yield,
    /// All active pipelines are waiting on I/O, `SegmentBudget`, `OrderBuffer`, or `Frontier`.
    Blocked(Waiter),
    /// Scan is exhausted or cancelled.
    Done,
}

/// Minimal host execution hooks for [`super::Worker::drive`].
///
/// Hosts can bound a turn, submit I/O, or offload [`ComputeWork`] onto a custom CPU/GPU pool.
pub trait WorkerExecutor {
    /// Maximum compute units in one drive call. Dedicated threads can run until
    /// output or a dependency returns control. Cooperative hosts use a finite budget.
    fn compute_budget(&self) -> usize {
        usize::MAX
    }

    /// Non-blocking opportunity to submit newly queued reads from `IoScheduler` into the host
    /// I/O layer. Called automatically right before CPU decode/filter work and whenever a batch
    /// is emitted with formable lookahead reads staged.
    fn kick_io(&mut self) {}

    /// Runs a pure-CPU [`ComputeWork`] unit. Defaults to inline execution reusing `exec_ctx`.
    fn execute_compute(
        &mut self,
        work: ComputeWork,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ComputeResult> {
        work.execute_with(exec_ctx)
    }
}

/// Default [`WorkerExecutor`] that runs [`ComputeWork`] inline with a no-op `kick_io`.
#[derive(Copy, Clone, Debug, Default)]
pub struct InlineExecutor;

impl WorkerExecutor for InlineExecutor {}

pub(super) enum ComputeTask {
    Lease(Box<ComputeWorkInner>),
    Partial(Box<partial::PartialWork>),
}

pub(super) struct ComputeWorkInner {
    pub(super) runtime: LeaseRuntime,
    pub(super) state: LeaseState,
    pub(super) bufs: ReadBuffers,
    pub(super) kind: ComputeKind,
}

/// Concrete, `Send`, zero-I/O CPU work unit emitted by [`super::Worker::poll`].
///
/// Internal stages (filter evaluation, dict pushdown, dynamic filter, list offset compaction,
/// terminal projection/aggregate decode) stay private inside `scandal`.
pub struct ComputeWork {
    unlocks_io: bool,
    row_start: u64,
    pub(super) inner: ComputeTask,
}

impl fmt::Debug for ComputeWork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeWork")
            .field("unlocks_io", &self.unlocks_io)
            .field("row_start", &self.row_start)
            .finish_non_exhaustive()
    }
}

impl ComputeWork {
    #[inline]
    pub(crate) fn new(
        unlocks_io: bool,
        runtime: LeaseRuntime,
        state: LeaseState,
        bufs: ReadBuffers,
        kind: ComputeKind,
    ) -> Self {
        let row_start = state.lease.row_range.start;
        Self {
            unlocks_io,
            row_start,
            inner: ComputeTask::Lease(Box::new(ComputeWorkInner {
                runtime,
                state,
                bufs,
                kind,
            })),
        }
    }

    /// Returns `true` if completing this work unit can unlock downstream I/O (e.g. filter
    /// narrowing or list-offset compaction) rather than emitting a terminal batch.
    #[inline]
    #[must_use]
    pub const fn unlocks_io(&self) -> bool {
        self.unlocks_io
    }

    /// Logical starting row of the underlying lease (used for Pioneer / FIFO prioritization).
    #[inline]
    #[must_use]
    pub const fn row_start(&self) -> u64 {
        self.row_start
    }
}

/// Opaque result returned by [`ComputeWork::execute`] and consumed by [`super::Worker::complete`].
pub struct ComputeResult {
    pub(super) grant: Option<super::frontier::LazyScoutPermit>,
    pub(crate) outcome: Box<ComputeOutcome>,
}

impl fmt::Debug for ComputeResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeResult").finish_non_exhaustive()
    }
}

/// Per-dispatch snapshot. Dynamic generations must follow the work even when stolen.
#[derive(Clone)]
pub(crate) struct LeaseRuntime {
    pub(crate) bindings: Arc<LeaseBindings>,
    pub(crate) conjunct_dyn_gens: Option<Arc<[Option<u64>]>>,
}

/// Clone one handle per dispatch, keeping immutable bindings separate from live generations.
pub(crate) struct LeaseBindings {
    pub(crate) blueprint: Arc<Blueprint>,
    pub(crate) canonical_slots: Arc<CanonicalSlots>,
    pub(crate) ewma: Arc<ConjunctEwmaTable>,
    pub(crate) dict_filter_cache: SharedDictFilterCache,
    pub(crate) row_idx_offset: u64,
    pub(crate) reverse_row_count: Option<u64>,
    pub(crate) segment_ends: Option<Arc<[u64]>>,
    pub(crate) session: VortexSession,
}

impl LeaseBindings {
    /// Cached output and dense arrays no longer have physical positions.
    /// Retain the selection only for projections spanning a delivery boundary.
    pub(crate) fn crosses_segment(&self, range: &Range<u64>) -> bool {
        self.segment_ends.as_ref().is_some_and(|ends| {
            let next = ends.partition_point(|&end| end <= range.start);
            ends.get(next).is_some_and(|&end| end < range.end)
        })
    }
}

impl LeaseRuntime {
    /// Lease ranges follow delivery order, but live rows are always local
    /// physical ordinals. Reflect the span once before adding those ordinals.
    pub(crate) fn row_idx_base(&self, lease: &Lease) -> u64 {
        let span = RowSpan::new(lease.row_range.clone());
        let physical = self
            .bindings
            .reverse_row_count
            .map_or(span, |total| span.reversed(total));
        self.bindings
            .row_idx_offset
            .saturating_add(physical.rows().start)
    }

    #[inline]
    pub(crate) fn has_unsatisfied_conjuncts(&self, sat: &[ConjunctSatisfaction]) -> bool {
        self.bindings
            .blueprint
            .residuals(sat)
            .snapshot(self.conjunct_dyn_gens.as_deref().unwrap_or_default())
            .any_remaining()
    }

    #[inline]
    pub(crate) fn needs_residual_filter(&self, state: &LeaseState) -> bool {
        self.has_unsatisfied_conjuncts(&state.satisfaction)
    }

    #[inline]
    pub(crate) fn record_conjunct_ewma(&self, c_idx: usize, cost_ns: u64, sel_ppm: u64) {
        self.bindings.ewma.record(c_idx, 0, cost_ns, sel_ppm);
        if let Some(gens) = &self.conjunct_dyn_gens
            && let Some(Some(dyn_gen)) = gens.get(c_idx)
        {
            self.bindings
                .ewma
                .record_dynamic_selectivity(c_idx, *dyn_gen, sel_ppm);
        }
    }
}

pub(crate) enum ComputeKind {
    FilterStep {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        eval_rows: RowSet,
        is_partial: bool,
        is_struct_root: bool,
        root_validity_plan: Option<Arc<Plan>>,
        filter_fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)>,
        col_needs_full: Vec<bool>,
        use_full_span: bool,
        kv_store_meta: Option<PendingResultCacheMeta>,
    },
    DictValues {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        values_plan: Arc<Plan>,
        share_id: ShareId,
        gen_before: u64,
    },
    DictCodes {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        share_id: ShareId,
        cached: CachedDictFilter,
        kv_store_meta: Option<PendingResultCacheMeta>,
    },
    ResolveFilterLists {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        eval_rows: RowSet,
        is_partial: bool,
        root_validity_plan: Option<Arc<Plan>>,
        filter_fields: Vec<(FieldId, Arc<Plan>, Vec<FieldMask>)>,
        col_needs_full: Vec<bool>,
    },
    ResolveProjectLists {
        masks: Vec<FieldMask>,
    },
    DecodeDistinctDictValues {
        values_plan: Arc<Plan>,
        key_dtype: DType,
    },
    DecodeLease,
    UnnestResolveOffsets {
        target: UnnestListTarget,
    },
    ResolveUnnestElemFilterLists {
        target: UnnestListTarget,
        offsets_plan: UnnestOffsetsPlan,
        elem_rows: RowSet,
        rem_offsets: Option<Box<UnnestOffsetsPlan>>,
    },
    UnnestEvalElemFilter {
        target: UnnestListTarget,
        offsets_plan: UnnestOffsetsPlan,
        elem_rows: RowSet,
        rem_offsets: Option<Box<UnnestOffsetsPlan>>,
    },
    ResolveUnnestProjectLists {
        target: UnnestListTarget,
        final_plan: UnnestFinalPlan,
    },
    UnnestDecode {
        target: UnnestListTarget,
        final_plan: UnnestFinalPlan,
    },
}

pub(crate) enum DecodedOutput {
    Empty,
    Project(ArrayRef),
    AcrossSegments(ArrayRef, Box<RowSet>),
    AggregateRows(u64),
    AggregateBatch(super::agg::AggregateBatch, super::frontier::SourcePosition),
}

pub(crate) enum ComputeOutcome {
    Partial {
        batch: ArrayRef,
        next: Option<(ComputeWork, usize)>,
    },
    Pruned {
        row_range: Range<u64>,
        span_guard: Option<SpanGuard<DeliveryBatch>>,
        kv_empty_filter: Option<PendingResultCacheMeta>,
        result_cache: Option<PendingResultCacheMeta>,
    },
    FilterStep {
        state: LeaseState,
        order: Vec<usize>,
        next_step: usize,
        active_rows: RowSet,
        bufs: ReadBuffers,
        kv_filter_bitmap: Option<(PendingResultCacheMeta, RowSet)>,
    },
    DictValues {
        state: LeaseState,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        values_plan: Arc<Plan>,
        share_id: ShareId,
        gen_before: u64,
        cached: CachedDictFilter,
        bufs: ReadBuffers,
    },
    ProjectListsResolved {
        state: LeaseState,
        bufs: ReadBuffers,
    },
    UnnestOffsetsResolved {
        state: LeaseState,
        target: UnnestListTarget,
        offsets_plan: UnnestOffsetsPlan,
        bufs: ReadBuffers,
    },
    UnnestElemFilterListsResolved {
        state: LeaseState,
        target: UnnestListTarget,
        offsets_plan: UnnestOffsetsPlan,
        elem_rows: RowSet,
        rem_offsets: Option<Box<UnnestOffsetsPlan>>,
        bufs: ReadBuffers,
    },
    UnnestElemFiltered {
        state: LeaseState,
        target: UnnestListTarget,
        final_plan: UnnestFinalPlan,
        bufs: ReadBuffers,
    },
    UnnestPageContinue {
        state: LeaseState,
        target: UnnestListTarget,
        next_offsets: UnnestOffsetsPlan,
    },
    UnnestPageDecoded {
        state: LeaseState,
        target: UnnestListTarget,
        next_offsets: UnnestOffsetsPlan,
        next_uncompleted_parent: Option<u64>,
        output: DecodedOutput,
    },
    Decoded {
        row_range: Range<u64>,
        span_guard: Option<SpanGuard<DeliveryBatch>>,
        output: DecodedOutput,
        result_cache: Option<PendingResultCacheMeta>,
    },
}
