//! Decoupled sans-IO CPU work units (`ScanWorkerProgress`, `ComputeWork`, `ComputeResult`) and per-morsel state.
//!
//! `ScanWorker::step()` runs only cheap metadata/planning work and I/O submission, returning
//! concrete, `Send`, zero-I/O [`ComputeWork`] units for the host to execute (typically inline right
//! after kicking `IoScheduler`, or offloaded to a compute/GPU pool) and feed back via
//! [`super::ScanWorker::complete`].

pub(super) mod cache;
mod decode;
mod execute;
mod issued;
pub use crate::operator::{ComputeResult, ComputeWork};
pub(super) use issued::ComputeIssuer;
pub(crate) use issued::{ScanResult, ScanWork};
mod decode_cache;
mod decode_path;
mod delivery;
pub(crate) use delivery::OutputBatch;
mod dictionary_cache;
mod fields;
mod filter;
#[cfg(test)]
pub(in crate::scan) use filter::RETAINED_DICT_EVALS;
mod live;
pub(in crate::scan) use live::LiveInputs;
mod lists;
pub(super) mod metadata;
mod morsel_execution;
mod partial;
mod preview;
mod project;
mod projection;
pub(super) use projection::{ProjectDependencies, ProjectResume};
mod reduction;
pub(super) use reduction::{AggregateResult, Contribution, Reduction};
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

use super::agg::AccumulatorSet;
use super::frontier::{DiscoveryGuard, Morsel, PendingSubtree};
use super::planner::Selection;
use super::planner::fields::ProjectInput;
use super::planner::metadata_aggregates::AggregateInputs;
use super::unnest::{UnnestFinalPlan, UnnestListTarget, UnnestOffsetsPlan};

pub(crate) use self::decode::{
    decode_column_plan, decode_plan_at_plan_path, decode_plan_with_masks,
};
pub(crate) use self::decode_path::{AsyncLeafCacheKey, PendingAsyncLeaf, PlanPath, PlanStep};
#[cfg(test)]
pub(crate) use self::dictionary_cache::MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES;
pub(crate) use self::dictionary_cache::{CachedDictFilter, DictValuesKey, DictionaryCache};
pub(crate) use self::filter::{
    apply_dict_codes_filter, apply_residual_filters_to_decoded, cache_remaining_filter_cols,
    eval_conjunct_mask, eval_dict_values_mask, should_use_full_span,
};
pub(crate) use self::lists::{resolve_ready_lists, resolve_ready_lists_at_plan_path};
pub(super) use self::morsel_execution::SpeculativeListCandidate;
pub(crate) use self::morsel_execution::{MorselExecution, ResultCacheCandidate};
pub(crate) use self::project::{
    apply_bound_with_row_idx, eval_expr_with_dict_pushdown, execute_projected_array,
    expr_contains_row_idx,
};
pub(crate) use self::rows::{
    col_mask_contains_path, dtype_contains_list, masks_for_plan, narrow_active_rows,
    peel_dict_plan, resolve_path_in_plan, resolve_path_in_struct_ref, step_list_element_masks,
    subset_positional_mask,
};

/// One turn of a scan worker. An inline [`super::ScanWorker::drive`]
/// executes compute work before returning to its caller.
#[derive(Debug)]
pub enum ScanWorkerProgress {
    /// Kick pending I/O and return the executed result to the issuer.
    Compute(ComputeWork),
    /// A ready output batch. UNNEST chunk boundaries and LIMIT may
    /// return lazy slice views over the encoded page.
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
/// Hosts can bound a turn or submit I/O. Use [`super::ScanWorker::step`] and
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
    Cache(Box<cache::CacheTask>),
    Metadata(Box<metadata::MetadataTask>),
    Summary(Box<reduction::SummaryTask>),
    Merge(Box<reduction::MergeTask>),
    Format(crate::plan::FormatJob, vortex_session::VortexSession),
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
    pub(super) fn format(
        job: crate::plan::FormatJob,
        session: vortex_session::VortexSession,
    ) -> Self {
        Self {
            unlocks_io: true,
            // Issued from the suspended node, never placed on the ordered deque.
            delivery_row_start: 0,
            task: ComputeTask::Format(job, session),
        }
    }

    #[inline]
    pub(super) fn new(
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
    pub(super) outcome: Box<ComputeOutcome>,
}

/// Per-dispatch snapshot. Dynamic generations must follow the work even when stolen.
#[derive(Clone)]
pub(crate) struct ComputeSnapshot {
    pub(crate) bindings: Arc<ComputeBindings>,
    pub(crate) conjunct_dyn_gens: Option<Arc<[Option<u64>]>>,
}

/// Clone one handle per dispatch, keeping immutable bindings separate from live generations.
pub(crate) struct ComputeBindings {
    pub(crate) evidence_observer: Option<Arc<super::scheduling::observe::EvidenceObserver>>,
    pub(crate) program: Arc<ScanProgram>,
    pub(crate) ewma: Arc<ConjunctEwmaTable>,
    pub(crate) sample: Option<crate::host::HostSampler>,
    pub(crate) dictionaries: DictionaryCache,
    pub(crate) row_idx_offset: u64,
    pub(crate) reverse_rows: bool,
    pub(crate) unnest_max_rows: Option<usize>,
    pub(crate) delivery_row_ends: Option<Arc<[u64]>>,
    pub(crate) session: VortexSession,
}

impl ComputeBindings {
    fn measure<T>(
        &self,
        idx: usize,
        incoming: bool,
        run: impl FnOnce() -> VortexResult<T>,
    ) -> VortexResult<(T, Option<u64>)> {
        if let Some(sampler) = self.sample
            && incoming
            && self.ewma.wants_sample(idx)
        {
            let (result, elapsed) = sampler.measure(run);
            Ok((result?, Some(elapsed)))
        } else {
            Ok((run()?, None))
        }
    }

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
    pub(in crate::scan) fn generation(&self, idx: usize) -> Option<u64> {
        self.conjunct_dyn_gens
            .as_deref()
            .and_then(|gens| gens.get(idx).copied().flatten())
    }

    fn resolve(&self, execution: &mut MorselExecution, idx: usize, live: &RowSet) {
        let generation = self.generation(idx);
        Selection::new(live, &mut execution.satisfaction_by_slot).resolve(idx, generation);
    }

    pub(crate) fn row_idx_base(&self, morsel: &Morsel) -> u64 {
        self.bindings
            .row_idx_offset
            .saturating_add(morsel.physical_row_range().start)
    }

    pub(in crate::scan) fn residuals<'a>(
        &'a self,
        proofs: &'a [ConjunctSatisfaction],
    ) -> ResidualConjuncts<'a> {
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

    fn record_filter(&self, idx: usize, elapsed: Option<u64>, input: u64, passed: u64) {
        self.bindings.ewma.finish(
            idx,
            self.generation(idx).unwrap_or(0),
            elapsed,
            input,
            passed,
        );
    }

    // Physical telemetry may include inactive rows in a full-span evaluation.
    // Only changes to the live selection count toward the return on that work.
    fn run_filter(
        &self,
        idx: usize,
        active: &mut RowSet,
        input: u64,
        incoming: bool,
        run: impl FnOnce(&mut RowSet) -> VortexResult<bool>,
    ) -> VortexResult<bool> {
        let before = active.len();
        let (survived, elapsed) = self.bindings.measure(idx, incoming, || run(active))?;
        let passed = if survived {
            input - (before - active.len())
        } else {
            0
        };
        self.record_filter(idx, elapsed, input, passed);
        Ok(survived)
    }

    #[inline]
    pub(super) fn observe_exact(
        &self,
        execution: &MorselExecution,
        conjunct: usize,
        rows: u64,
        matches: u64,
    ) {
        if let Some(observer) = &self.bindings.evidence_observer {
            observer.emit(super::EvidenceEvent::ExactEvaluated {
                conjunct,
                physical_start: execution.morsel.physical_row_range().start,
                rows,
                matches,
            });
        }
    }
}

pub(super) enum MorselOperation {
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
    Project {
        input: ProjectInput,
        speculate_lists: bool,
    },
    DecodeDistinctDictValues {
        values_plan: Arc<Plan>,
        key_dtype: DType,
    },
    Decode,
    Reduce(Reduction),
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

pub(super) enum DecodedOutput {
    Empty,
    Project(OutputBatch, Option<ArrayRef>),
    AcrossSegments(ArrayRef, Box<RowSet>),
    Aggregate(AggregateResult),
}

pub(super) enum ComputeOutcome {
    Cache {
        continuation: cache::KvLookupContinuation,
        output: cache::CacheOutput,
    },
    Metadata(metadata::MetadataResult),
    Summary {
        subtree: PendingSubtree,
        guard: DiscoveryGuard,
        contribution: Contribution,
    },
    Merged(AccumulatorSet),
    Format(crate::plan::FormatReply),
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
    ProjectPending {
        execution: MorselExecution,
        dependencies: ProjectDependencies,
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
        output: Option<OutputBatch>,
    },
    Decoded {
        delivery_row_range: Range<u64>,
        output: DecodedOutput,
        result_cache: Option<ResultCacheCandidate>,
    },
}
