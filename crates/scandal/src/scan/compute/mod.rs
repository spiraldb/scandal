//! Decoupled sans-IO CPU work units (`WorkerStep`, `IssuedCompute`, `ComputeResult`) and per-morsel state.
//!
//! `ScanWorker::poll()` runs only cheap metadata/planning work and I/O submission, returning
//! concrete, `Send`, zero-I/O [`IssuedCompute`] units for the host to execute (typically inline right
//! after kicking `IoScheduler`, or offloaded to a compute/GPU pool) and feed back via
//! [`super::ScanWorker::complete`].

mod decode;
mod execute;
mod issued;
pub(super) use issued::ComputeIssuer;
pub use issued::{ComputeResult, IssuedCompute};
mod decode_cache;
mod decode_path;
mod dictionary_cache;
mod fields;
mod filter;
mod lists;
mod morsel_execution;
mod partial;
mod preview;
mod project;
mod rows;
mod staging;
pub(crate) use decode_cache::{DecodeCache, DecodeInputCollector};
pub(in crate::scan) use staging::ReadGoal;
#[cfg(test)]
mod tests;

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, FieldPath};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::compile::ScanProgram;
use crate::compile::program::ResidualConjuncts;
use crate::morsel::ConjunctEwmaTable;
use crate::plan::{ConjunctSatisfaction, FieldId, FieldMask, Plan, ReadBuffers, RowSet, ShareId};
use crate::sync::Waiter;

use super::frontier::Morsel;
use super::planner::Selection;
use super::planner::fields::ProjectInput;
use super::planner::metadata_aggregates::AggregateInputs;
use super::unnest::{UnnestFinalPlan, UnnestListTarget, UnnestOffsetsPlan};

pub(crate) use self::decode::{
    decode_column_plan, decode_plan_at_plan_path, decode_plan_with_masks,
};
pub(crate) use self::decode_path::{NestedCacheKey, PendingNestedNode, PlanPath, PlanStep};
#[cfg(test)]
pub(crate) use self::dictionary_cache::MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES;
pub(crate) use self::dictionary_cache::{CachedDictFilter, DictValuesKey, DictionaryCache};
pub(crate) use self::filter::{
    apply_dict_codes_filter, apply_residual_filters_to_decoded, cache_remaining_filter_cols,
    compute_live_slots, eval_conjunct_mask, eval_dict_values_mask, should_use_full_span,
};
pub(crate) use self::lists::{resolve_ready_lists, resolve_ready_lists_at_plan_path};
pub(crate) use self::morsel_execution::{MorselExecution, ResultCacheCandidate};
pub(crate) use self::project::{
    apply_bound_with_row_idx, decode_morsel, eval_expr_with_dict_pushdown, execute_projected_array,
    expr_contains_row_idx,
};
pub(crate) use self::rows::{
    col_mask_contains_path, dtype_contains_list, masks_for_plan, narrow_active_rows,
    peel_dict_plan, resolve_path_in_plan, resolve_path_in_struct_ref, step_list_element_masks,
    subset_positional_mask,
};

/// Result of one non-blocking planning step (`ScanWorker::poll()`).
///
/// Keeps the host integration surface to 4 arms: `ScanWorker::poll` loops internally over cheap
/// metadata transitions and submits I/O up to `SegmentBudget` headroom, returning as soon as
/// an output `Batch`, a ready pure-CPU `IssuedCompute`, a `Blocked(Waiter)`, or `Done` is reached.
#[derive(Debug)]
pub enum WorkerStep {
    /// A ready output batch (e.g., drained from `OrderBuffer` or zero-CPU fast path).
    Batch(ArrayRef),
    /// A ready pure-CPU work unit (`Send`, zero I/O, zero blocking).
    ///
    /// The host kicks `IoScheduler` so newly planned reads are in flight, runs `work.execute()`
    /// (inline or on a compute/GPU pool), and passes the result to [`super::ScanWorker::complete`].
    Compute(IssuedCompute),
    /// All active pipelines are waiting on I/O, `SegmentBudget`, `OrderBuffer`, or `Frontier`.
    Blocked(Waiter),
    /// This worker has finished. Other workers may still have output.
    Done,
}

/// Shared result of one inline step or a budgeted drive turn.
///
/// Hides [`WorkerStep::Compute`] scheduling and `IoScheduler` overlap kicks inside `scandal` so
/// host engines only handle batches, cooperative yields, I/O waits, and completion.
#[derive(Debug)]
pub enum ScanWorkerProgress {
    /// A ready output batch.
    Batch(ArrayRef),
    /// Service queued I/O and resume on another turn. No external wake is promised.
    Yield,
    /// All active pipelines are waiting on I/O, `SegmentBudget`, `OrderBuffer`, or `Frontier`.
    Blocked(Waiter),
    /// This worker has finished. Other workers may still have output.
    Done,
}

/// Minimal host execution hooks for [`super::ScanWorker::drive`].
///
/// Hosts can bound a turn or submit I/O. Use [`super::ScanWorker::poll`] and
/// [`super::ScanWorker::complete`] directly to offload work to a compute pool.
pub trait WorkerExecutor {
    /// The host can publish already committed rows if the next step
    /// would wait. Lookahead is still allowed, but a refusal to fund it
    /// cannot terminate this pull.
    fn has_buffered_output(&self) -> bool {
        false
    }

    /// Maximum compute units in one drive call. Dedicated threads can run until
    /// output or a dependency returns control. Cooperative hosts use a finite budget. A zero budget permits one task.
    fn compute_budget(&self) -> usize {
        usize::MAX
    }

    /// Non-blocking opportunity to submit newly queued reads from `IoScheduler` into the host
    /// I/O layer. Called automatically right before CPU decode/filter work and whenever a batch
    /// is emitted with formable lookahead reads staged.
    fn kick_io(&mut self) {}

    /// Charge the next inline computation against the host's turn budget.
    fn before_compute(&mut self) -> VortexResult<()> {
        Ok(())
    }
}

/// Default inline executor with a no-op `kick_io`.
#[derive(Copy, Clone, Debug, Default)]
pub struct InlineExecutor;

impl WorkerExecutor for InlineExecutor {}

pub(super) enum ComputeTask {
    Morsel(Box<MorselTask>),
    AggregatePartial(Box<partial::AggregatePartialTask>),
}

pub(super) struct MorselTask {
    pub(super) snapshot: ComputeSnapshot,
    pub(super) execution: MorselExecution,
    pub(super) buffers: ReadBuffers,
    pub(super) operation: MorselOperation,
}

/// Unissued work can be queued, revalidated, handed off or stolen.
pub(crate) struct ReadyCompute {
    unlocks_io: bool,
    delivery_row_start: u64,
    pub(super) task: ComputeTask,
}

impl fmt::Debug for ReadyCompute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadyCompute")
            .field("unlocks_io", &self.unlocks_io)
            .field("delivery_row_start", &self.delivery_row_start)
            .finish_non_exhaustive()
    }
}

impl ReadyCompute {
    #[inline]
    pub(crate) fn new(
        snapshot: ComputeSnapshot,
        execution: MorselExecution,
        buffers: ReadBuffers,
        operation: MorselOperation,
    ) -> Self {
        let delivery_row_start = execution.morsel.delivery_row_range().start;
        Self {
            unlocks_io: !matches!(
                operation,
                MorselOperation::Decode
                    | MorselOperation::DecodeDistinctDictValues { .. }
                    | MorselOperation::UnnestDecode { .. }
            ),
            delivery_row_start,
            task: ComputeTask::Morsel(Box::new(MorselTask {
                snapshot,
                execution,
                buffers,
                operation,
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

    /// Logical starting row of the underlying morsel (used for Pioneer / FIFO prioritization).
    #[inline]
    #[must_use]
    pub const fn delivery_row_start(&self) -> u64 {
        self.delivery_row_start
    }
}

pub(super) struct ComputeOutput {
    pub(super) expansion_permit: Option<Arc<super::frontier::ExpansionPermit>>,
    pub(crate) outcome: Box<ComputeOutcome>,
}

/// Per-dispatch snapshot. Dynamic generations must follow the work even when stolen.
#[derive(Clone)]
pub(crate) struct ComputeSnapshot {
    pub(crate) bindings: Arc<ComputeBindings>,
    pub(crate) conjunct_dyn_gens: Option<Arc<[Option<u64>]>>,
}

/// Clone one handle per dispatch, keeping immutable bindings separate from live generations.
pub(crate) struct ComputeBindings {
    pub(crate) program: Arc<ScanProgram>,
    pub(crate) ewma: Arc<ConjunctEwmaTable>,
    pub(crate) dictionaries: DictionaryCache,
    pub(crate) row_idx_offset: u64,
    pub(crate) delivery_row_ends: Option<Arc<[u64]>>,
    pub(crate) session: VortexSession,
}

impl ComputeBindings {
    /// Cached output and dense arrays no longer have physical positions.
    /// Retain the selection only for projections spanning a delivery boundary.
    pub(crate) fn crosses_segment(&self, range: &Range<u64>) -> bool {
        self.delivery_row_ends
            .as_ref()
            .is_some_and(|delivery_row_ends| {
                let next = delivery_row_ends.partition_point(|&end| end <= range.start);
                delivery_row_ends
                    .get(next)
                    .is_some_and(|&end| end < range.end)
            })
    }
}

impl ComputeSnapshot {
    fn resolve(&self, execution: &mut MorselExecution, idx: usize, live: &RowSet) {
        let generation = self
            .conjunct_dyn_gens
            .as_ref()
            .and_then(|g| g.get(idx).copied().flatten());
        Selection::new(live, &mut execution.satisfaction_by_slot).resolve(idx, generation);
    }

    pub(crate) fn row_idx_base(&self, morsel: &Morsel) -> u64 {
        self.bindings
            .row_idx_offset
            .saturating_add(morsel.physical_row_range().start)
    }

    fn residuals<'a>(&'a self, proofs: &'a [ConjunctSatisfaction]) -> ResidualConjuncts<'a> {
        self.bindings
            .program
            .residuals(proofs)
            .snapshot(self.conjunct_dyn_gens.as_deref().unwrap_or_default())
    }

    #[inline]
    pub(crate) fn has_unsatisfied_conjuncts(&self, sat: &[ConjunctSatisfaction]) -> bool {
        self.residuals(sat).any_remaining()
    }

    #[inline]
    pub(crate) fn needs_residual_filter(&self, execution: &MorselExecution) -> bool {
        self.has_unsatisfied_conjuncts(&execution.satisfaction_by_slot)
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

pub(crate) enum MorselOperation {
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
        kv_store_meta: Option<ResultCacheCandidate>,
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
        kv_store_meta: Option<ResultCacheCandidate>,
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
    FilterParents {
        columns: crate::plan::ColMask,
        target: Box<UnnestListTarget>,
    },
    ResolveProjectLists {
        input: ProjectInput,
        masks: Vec<FieldMask>,
    },
    DecodeDistinctDictValues {
        values_plan: Arc<Plan>,
        key_dtype: DType,
    },
    Decode,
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
    AggregatePartial {
        batch: ArrayRef,
        next: Option<(ReadyCompute, usize)>,
    },
    Pruned {
        delivery_row_range: Range<u64>,
        kv_empty_filter: Option<ResultCacheCandidate>,
        result_cache: Option<ResultCacheCandidate>,
    },
    FilterStep {
        execution: MorselExecution,
        order: Vec<usize>,
        next_step: usize,
        active_rows: RowSet,
        buffers: ReadBuffers,
        kv_filter_bitmap: Option<(ResultCacheCandidate, RowSet)>,
    },
    DictValues {
        execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_path: FieldPath,
        top_col: FieldId,
        ancestor_validities: Vec<Arc<Plan>>,
        codes_plan: Arc<Plan>,
        share_id: ShareId,
        cached: CachedDictFilter,
        buffers: ReadBuffers,
    },
    ParentsFiltered {
        execution: MorselExecution,
        target: Box<UnnestListTarget>,
        buffers: ReadBuffers,
    },
    ProjectListsResolved {
        execution: MorselExecution,
        input: ProjectInput,
        buffers: ReadBuffers,
    },
    UnnestOffsetsResolved {
        execution: MorselExecution,
        target: UnnestListTarget,
        offsets_plan: UnnestOffsetsPlan,
        buffers: ReadBuffers,
    },
    UnnestElemFilterListsResolved {
        execution: MorselExecution,
        target: UnnestListTarget,
        offsets_plan: UnnestOffsetsPlan,
        elem_rows: RowSet,
        rem_offsets: Option<Box<UnnestOffsetsPlan>>,
        buffers: ReadBuffers,
    },
    UnnestElemFiltered {
        execution: MorselExecution,
        target: UnnestListTarget,
        final_plan: UnnestFinalPlan,
        buffers: ReadBuffers,
    },
    UnnestPage {
        execution: MorselExecution,
        target: UnnestListTarget,
        next_offsets: UnnestOffsetsPlan,
        output: Option<ArrayRef>,
    },
    Decoded {
        delivery_row_range: Range<u64>,
        output: DecodedOutput,
        result_cache: Option<ResultCacheCandidate>,
    },
}
