//! Decoupled sans-IO CPU work units (`ScanWorkerProgress`, `ComputeWork`, `ComputeResult`) and per-morsel state.
//!
//! `ScanWorker::step()` runs only cheap metadata/planning work and I/O submission, returning
//! concrete, `Send`, zero-I/O [`ComputeWork`] units for the host to execute (typically inline right
//! after kicking `IoScheduler`, or offloaded to a compute/GPU pool) and feed back via
//! [`super::ScanWorker::complete`].

pub(super) mod cache;
mod columns;
mod decode;
mod execute;
mod issued;
pub use crate::operator::{ComputeResult, ComputeWork};
use crate::scan::planner::evaluation::DictionaryInput;
use crate::scan::planner::evaluation::{BoundFilterInputs, ExactFilterPlan, FilterCursor};
pub(super) mod offers;
pub(super) use issued::ComputeIssuer;
pub(crate) use issued::{ScanResult, ScanWork};
use offers::{Admission, Offers};
mod decode_cache;
mod decode_path;
mod delivery;
pub(crate) use delivery::OutputBatch;
mod dictionary_cache;
mod fields;
mod filter;
#[cfg(test)]
pub(in crate::scan) use filter::RETAINED_DICT_EVALS;
use filter::apply_dict_codes_filter;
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
pub(in crate::scan) use decode_cache::ScanReads;
pub(crate) use decode_cache::{DecodeCache, DecodeInputCollector};
pub(in crate::scan) use staging::ReadGoal;
#[cfg(test)]
mod tests;

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::compile::program::{PartialMergeStrategy, ResidualConjuncts};
use crate::compile::{DictPushdownCompiler, DictPushdownEligibility, ScanProgram};
use crate::morsel::ConjunctEwmaTable;
use crate::morsel::canonical_slots::DynamicConjunctSnapshot;
use crate::plan::{
    AggRequest, ConjunctSatisfaction, DynamicExprUpdates, Plan, ReadBuffers, RowSet,
};
use crate::sync::Waiter;

use super::agg::AccumulatorSet;
use super::frontier::{DiscoveryGuard, PendingSubtree};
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
    apply_residual_filters_to_decoded, cache_remaining_filter_cols, eval_conjunct_mask,
    eval_dict_values_mask, should_use_full_span,
};
pub(crate) use self::lists::{resolve_ready_lists, resolve_ready_lists_at_plan_path};
pub(super) use self::morsel_execution::SpeculativeListCandidate;
pub(crate) use self::morsel_execution::{MorselExecution, ResultCacheCandidate};
pub(crate) use self::project::{
    apply_bound_with_row_idx, eval_expr_with_dict_pushdown, execute_projected_array,
    expr_contains_row_idx,
};
pub(crate) use self::rows::{
    dtype_contains_list, masks_for_plan, peel_dict_plan, resolve_path_in_plan,
    resolve_path_in_struct_ref, selection_contains_path, step_list_element_masks,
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
    Columns(columns::ColumnTask),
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
    pub(super) storage_bytes_read: u64,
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
    pub(crate) output_max_rows: Option<usize>,
    pub(crate) split_chunked_output: bool,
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

    /// Returns the cached per-`(c_idx, dyn_gen)` dynamic conjunct snapshot & pushdown rewrites,
    /// or `None` when conjunct `c_idx` is static.
    /// Returns `(cacheable_gen, snapshot)` for dynamic conjunct `c_idx`.
    ///
    /// Retries snapshotting if a concurrent dynamic update changes the version mid-snapshot;
    /// if retries still observe a concurrent mutation, `cacheable_gen` is `None` so callers
    /// never poison `CanonicalSlots::eval_map` under a newer generation.
    pub(crate) fn dynamic_conjunct_snapshot(
        &self,
        c_idx: usize,
    ) -> Option<(Option<u64>, Arc<DynamicConjunctSnapshot>)> {
        let expected_gen = self.generation(c_idx)?;
        let cache = &self.bindings.dictionaries.values;
        if let Some(hit) = cache.get_dynamic_conjunct(c_idx, expected_gen) {
            return Some((Some(expected_gen), hit));
        }
        let program = &self.bindings.program;
        let conjunct = program.conjuncts.get(c_idx)?;
        let updater = program.dyn_updates().get(c_idx).and_then(Option::as_ref);

        let mut ver_before = updater.map(DynamicExprUpdates::version);
        let mut eval = ScanProgram::snapshot_dynamic_expr(&conjunct.eval);
        let mut ver_after = updater.map(DynamicExprUpdates::version);
        for _ in 0..8 {
            if ver_before == ver_after {
                break;
            }
            ver_before = updater.map(DynamicExprUpdates::version);
            eval = ScanProgram::snapshot_dynamic_expr(&conjunct.eval);
            ver_after = updater.map(DynamicExprUpdates::version);
        }
        let stable = ver_before == ver_after;
        let effective_gen = ver_after.unwrap_or(expected_gen);
        if stable && let Some(hit) = cache.get_dynamic_conjunct(c_idx, effective_gen) {
            return Some((Some(effective_gen), hit));
        }

        let const_bool = eval.as_opt::<Literal>().and_then(|s| s.as_bool_opt());
        let is_const_false = const_bool.is_some_and(|b| b.value() != Some(true));
        let is_const_true = const_bool.is_some_and(|b| b.value() == Some(true));
        let rewritten = DictPushdownCompiler::rewrite_single_column(&eval);
        let dict_pushdown_nullable = matches!(
            DictPushdownCompiler::check_with_nullability(&eval, true),
            DictPushdownEligibility::Eligible(_)
        );
        let dict_pushdown_non_nullable = if dict_pushdown_nullable {
            true
        } else {
            matches!(
                DictPushdownCompiler::check_with_nullability(&eval, false),
                DictPushdownEligibility::Eligible(_)
            )
        };
        let single_col_expr = rewritten.map(|(_, e)| e);
        let needs_canonical_utf8 =
            filter::expr_needs_canonical_utf8_or_binary(single_col_expr.as_ref().unwrap_or(&eval));

        let snap = Arc::new(DynamicConjunctSnapshot {
            is_const_false,
            is_const_true,
            single_col_expr,
            dict_pushdown_nullable,
            dict_pushdown_non_nullable,
            needs_canonical_utf8,
        });
        if stable {
            cache.insert_dynamic_conjunct(c_idx, effective_gen, Arc::clone(&snap));
            Some((Some(effective_gen), snap))
        } else {
            Some((None, snap))
        }
    }

    /// Evaluates streaming partial `GROUP BY` / `DISTINCT` using the scan-shared sticky
    /// cardinality policy, `Shared`-keyed dictionary hash/distinct cache, and float
    /// reorderability policy from [`ScanProgram`].
    pub(crate) fn eval_group_by_chunk(
        &self,
        batch: &ArrayRef,
        keys: &[BoundExpression],
        aggs: &[AggRequest],
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let program = &self.bindings.program;
        let reorderable_floats = aggs.iter().enumerate().all(|(slot, req)| {
            !req.is_floating_sum()
                || program.partial_merge_strategy(slot) == PartialMergeStrategy::Reorderable
        });
        let slots = &self.bindings.dictionaries.values;
        crate::scan::group_by::eval_group_by_chunk_with_scan_state(
            batch,
            keys,
            aggs,
            slots.group_by_policy(),
            Some(slots),
            reorderable_floats,
            exec_ctx,
        )
    }

    fn resolve(&self, execution: &mut MorselExecution, idx: usize, live: &RowSet) {
        let generation = self.generation(idx);
        Selection::new(live, &mut execution.satisfaction_by_slot).resolve(idx, generation);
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
    BindFilter {
        cursor: FilterCursor,
        eval_rows: RowSet,
        can_chain: bool,
    },
    BindCodes {
        cursor: FilterCursor,
        dictionary: DictionaryInput,
        cached: CachedDictFilter,
        scope: RowSet,
    },
    FilterOffers {
        admission: Box<Admission>,
        speculate_lists: bool,
    },
    FilterStep {
        cursor: FilterCursor,
        binding: BoundFilterInputs,
        kv_store_meta: Option<ResultCacheCandidate>,
    },
    DictValues {
        cursor: FilterCursor,
        dictionary: DictionaryInput,
        gen_before: u64,
    },
    DictCodes {
        cursor: FilterCursor,
        dictionary: DictionaryInput,
        cached: CachedDictFilter,
        kv_store_meta: Option<ResultCacheCandidate>,
    },
    ResolveFilterLists {
        cursor: FilterCursor,
        binding: BoundFilterInputs,
    },
    FilterParents {
        columns: crate::plan::ColumnSelection,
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
    ColumnReady,
    BoundFilter {
        execution: MorselExecution,
        cursor: FilterCursor,
        buffers: ReadBuffers,
        exact: Box<ExactFilterPlan>,
    },
    FilterOffers {
        execution: MorselExecution,
        buffers: ReadBuffers,
        admission: Box<Admission>,
        offers: Offers,
    },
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
        cursor: FilterCursor,
        buffers: ReadBuffers,
        kv_filter_bitmap: Option<ResultCacheCandidate>,
    },
    DictValues {
        execution: MorselExecution,
        cursor: FilterCursor,
        dictionary: DictionaryInput,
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
