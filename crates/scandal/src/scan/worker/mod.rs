//! Multi-slot sans-IO `ScanWorker` (`step` / `complete` / `drive`) and `WorkerStats` (zero syscalls).
//!
//! `ScanWorker::step()` runs only cheap metadata/planning transitions and submits coalescable
//! I/O up to the adaptive per-worker `SegmentBudget` cap across multiple active pipeline slots
//! (including `Plan::Lazy` footers, `RequiresIo` waves, `Filter -> Project`, and `Plan::List` waves),
//! handing pure-CPU [`crate::operator::scan::ComputeWork`] units back to the host via [`ScanWorkerProgress::Compute`].

#![allow(clippy::type_complexity)]

#[cfg(test)]
mod tests;

mod admission;
mod application;
use application::{AppliedFields, AppliedSubtree, ColumnEvidence};
mod dependencies;
mod dispatch;
pub use dependencies::WorkerDependencies;
mod alternative;
mod completion;
mod evidence;
mod expand;
mod filter;
mod kv_cache;
mod metadata_aggregates;
mod morsel;
mod node_tasks;
mod opportunity;
mod pending;
mod project;
mod reads;
mod reduction;
mod reduction_output;
mod retained;
use retained::Recheck;
mod unnest_offsets;
mod unnest_project;

use self::kv_cache::ActiveKvLookup;
use super::compute::cache::KvLookupContinuation;
use super::unnest;
use crate::sync::CallbackPanicGuard;

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Waker};

use rustc_hash::FxHashSet;
use smallvec::SmallVec;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;
use vortex_expr::bound::lit as bound_lit;
use vortex_session::VortexSession;

use crate::budget::segment_budget::{InputProgressGuard, InputWait, SegmentBudget};
use crate::compile::{CompiledConjunct, EvidenceEvaluator, ScanProgram};
use crate::host::HostScanTelemetry;
use crate::io::read_batch::unclaimed::BatchClaimResult;
use crate::io::{FetchPriority, IoIntent, IoRequest, IoSession, ReadBatch, ReadHint};
use crate::kernel::ObjectLatencyProfile;
use crate::morsel::ConjunctEwmaTable;
use crate::plan::{
    AggRequest, AsyncLeafNode, ColMask, ConjunctSatisfaction, DeleteSource, EvidenceCost, FieldId,
    FieldMask, FieldMaskOps, FieldPath, IndexEvidence, IoCx, LazyNode, NodeTask, Plan, ReadBuffers,
    RowSet, ShareId, ZoneBounds, ZoneSelection, ZoneSource,
};
use crate::scan::AccumulatorSet;
use crate::scan::agg::PartialWindow;
use crate::scan::compute::{ComputeTask, OutputBatch, ProjectResume};
use crate::scan::driver::{DeferredInputProgressGuard, OrderedBatch, ResultDelivery};
use crate::scan::planner::expansion::DeleteAction;
use crate::split::WindowedPlan;
use crate::sync::{OrderBuffer, OrderedStep, WaitQueue, WaitRegistration, Waiter};

use super::compute::{
    AsyncLeafCacheKey, CachedDictFilter, ComputeIssuer, ComputeOutcome, ComputeOutput,
    ComputeResult, ComputeSnapshot, DecodedOutput, DictValuesKey, MorselExecution, MorselOperation,
    PendingAsyncLeaf, PlanPath, ReadGoal, ReadyCompute, ScanWorkerProgress, WorkerExecutor,
    masks_for_plan, resolve_path_in_plan,
};
use super::driver::{OutputControl, SharedScan, SubtreeRanking, WorkerRegistration};
use super::frontier::{
    DiscoveryGuard, PartitionRun, PendingSubtree, SatisfactionBySlot, SubtreeContext,
    SubtreeSelection, WorkerReductionPhase, ZoneRecheck,
};
use super::steal::StealableTask;

use super::planner::progress::{PruningEvidence, PruningResult};
use super::planner::{Planner, Selection};

use super::scheduling::turn::WorkerScheduler;

/// Per-worker deterministic execution & pruning counters.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkerStats {
    pub yields: u64,
    pub steals: u64,
    pub batches_emitted: u64,
    pub rows_emitted: u64,
    /// Logical filter bytes offered to the low-priority queue during evidence waits.
    pub offered_filter_bytes: u64,
    pub static_zones_pruned: u64,
    pub dynamic_zones_pruned: u64,
    /// Morsels offered filter and payload reads together, before admission.
    pub morsels_offered_fused_reads: u64,
    pub morsels_with_deferred_reads: u64,
    /// Zones rejected by evidence while aggregating. Evidence may require I/O.
    pub aggregate_zones_pruned: u64,
    /// Whole lazy nodes answered by summaries, independent of their zone count.
    pub nodes_answered_from_metadata: u64,
    /// Live zones whose remaining aggregate inputs were all answered by metadata.
    pub zones_answered_from_metadata: u64,
    /// Live zones with rows still owed for at least one aggregate.
    pub zones_with_residual_rows: u64,
}

#[derive(Debug)]
struct PreFilterEvidenceTask {
    c_idx: usize,
    generation: Option<u64>,
    bounds: Option<ZoneBounds>,
    task: evidence::EvidenceTask,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "WorkerTask already stores inline payload state for other phases. Keep field waves allocation-free."
)]
enum PendingEvidence {
    Resident(NodeTask<evidence::Resident>),
    Retained(NodeTask<retained::Recheck>),
    Subtree {
        subtree: PendingSubtree,
        subtree_evidence: evidence::SubtreeEvidence,
        discovery_guard: DiscoveryGuard,
        task: evidence::EvidenceTask,
    },
    /// Resume at the same filter step after one path probe or a coalesced
    /// wave. Each task identifies its conjunct independently of completion order.
    Fields {
        execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        selection: FieldSelection,
        carried_bufs: ReadBuffers,
        tasks: SmallVec<[PreFilterEvidenceTask; 1]>,
    },
}

// A wave owns exactly one selection. Later siblings cannot apply against
// stale rows while an earlier result is being intersected.
#[derive(Debug)]
enum FieldSelection {
    Ready(RowSet),
    Applying(NodeTask<AppliedFields>),
}

#[derive(Clone, Debug)]
pub(super) struct UnnestElemZonesTaskArgs {
    pub(super) elem_rows: RowSet,
    pub(super) elem_conjuncts: Vec<CompiledConjunct>,
    pub(super) session: VortexSession,
}

/// Only an independent open can race other work without binding a request.
/// A cache entry belongs to a specific expansion, never to an open.
#[derive(Debug)]
enum ExpansionStep {
    RequiredMetadata,
    SpeculativeMetadata,
    Expand {
        scope: crate::plan::ExpansionScope,
        cache: Option<super::compute::ResultCacheCandidate>,
    },
}

#[derive(Debug)]
enum PendingNodeTask {
    Delete {
        subtree: PendingSubtree,
        discovery_guard: DiscoveryGuard,
        task: NodeTask<RowSet>,
    },
    Lazy {
        subtree: PendingSubtree,
        discovery_guard: DiscoveryGuard,
        step: ExpansionStep,
        task: NodeTask<Arc<Plan>>,
    },
    AsyncLeafReads {
        execution: MorselExecution,
        carried_bufs: ReadBuffers,
        tasks: Vec<(AsyncLeafCacheKey, NodeTask<ArrayRef>)>,
        resume_point: MorselResumePoint,
    },
    AsyncLeafFilter {
        generation: Option<u64>,
        execution: MorselExecution,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        eval_rows: RowSet,
        carried_bufs: ReadBuffers,
        task: NodeTask<Option<RowSet>>,
    },
    UnnestElemZones {
        execution: MorselExecution,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        carried_bufs: ReadBuffers,
        task: NodeTask<(RowSet, u64)>,
    },
}

#[derive(Debug)]
enum MorselResumePoint {
    Filter {
        binding: Box<filter::BoundFields>,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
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
        kv_store_meta: Option<super::compute::ResultCacheCandidate>,
    },
    DistinctDictValues {
        values_plan: Arc<Plan>,
        key_dtype: DType,
    },
    UnnestOffsets {
        target: super::unnest::UnnestListTarget,
    },
    UnnestElemFilter {
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        elem_rows: RowSet,
    },
    UnnestProject {
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
    },
    Project(ProjectResume),
}

#[derive(Debug)]
pub(crate) struct PendingMorselReads {
    pub(crate) execution: MorselExecution,
    resume_point: MorselResumePoint,
    pub(crate) batch: ReadBatch,
    carried_bufs: ReadBuffers,
}

impl PendingMorselReads {
    pub(super) fn delivery_row_start(&self) -> u64 {
        self.execution.morsel.delivery_row_range().start
    }
}

/// Transfer live operations intact, including read batches, delivery cursors,
/// proofs and grants. Their next poll registers the receiving worker's waker.
#[derive(Debug)]
pub(super) struct WorkerHandoff {
    slots: Vec<WorkerTask>,
    queued: Vec<StealableTask>,
    retired_accumulators: Option<AccumulatorSet>,
}

/// One active in-flight pipeline slot on a [`ScanWorker`].
#[derive(Debug)]
enum WorkerTask {
    /// A multi-page interval must reach the ordered head before reading elements.
    AwaitHead(Box<unnest_offsets::PendingUnnestPage>),
    PendingEvidence {
        pending: PendingEvidence,
        estimated_bytes: usize,
    },
    PendingNodeTask {
        pending: PendingNodeTask,
        estimated_bytes: usize,
    },
    PendingKv {
        pending: ActiveKvLookup,
        estimated_bytes: usize,
    },
    ReadyCompute {
        work: ReadyCompute,
        estimated_bytes: usize,
    },
}

impl WorkerTask {
    #[inline]
    fn estimated_bytes(&self) -> usize {
        match self {
            Self::AwaitHead(page) => page.buffers.total_bytes(),
            Self::PendingEvidence {
                estimated_bytes, ..
            }
            | Self::PendingNodeTask {
                estimated_bytes, ..
            }
            | Self::PendingKv {
                estimated_bytes, ..
            }
            | Self::ReadyCompute {
                estimated_bytes, ..
            } => *estimated_bytes,
        }
    }

    #[inline]
    fn is_pending(&self) -> bool {
        !matches!(self, Self::ReadyCompute { .. }) && !self.has_runnable_node()
    }

    #[inline]
    fn is_ready_unlock(&self) -> bool {
        matches!(self, Self::ReadyCompute { work, .. } if work.unlocks_io())
            || self.has_runnable_node()
    }

    #[inline]
    fn counts_as_pending_expansion(&self) -> bool {
        matches!(
            self,
            Self::PendingNodeTask {
                pending: PendingNodeTask::Lazy { .. },
                ..
            }
        ) || matches!(
            self,
            Self::PendingKv {
                pending,
                ..
            } if pending.counts_as_pending_expansion()
        )
    }
}

pub(crate) static WORKER_SESSION: LazyLock<VortexSession> =
    LazyLock::new(|| EvidenceEvaluator::default_session().clone());

// Only actual dependencies can arm a storage pull. A cooperative
// continuation owns runnable input until the host drives or pauses it.
enum WorkerSuspension {
    Private {
        _input: Arc<DeferredInputProgressGuard>,
    },
    Queued,
    Park {
        _registrations: SmallVec<[WaitRegistration; 4]>,
        wait: Option<Arc<InputWait>>,
    },
}

// What would be lost if this host call unwound? A peer can retire
// speculative input at LIMIT. Only a delivery survives that boundary.
enum Obligation {
    None,
    Input,
    Delivery,
}

/// Multi-slot sans-IO scan worker with deterministic RAII `Drop`.
pub struct ScanWorker {
    steal_victim_hint: usize,
    /// The compiled request shared by execution and lazy expansion.
    planner: Planner,
    /// The plan's root, when lazy: the one node that gets the request's deletes.
    root: Option<Arc<dyn LazyNode>>,
    /// A local bound cannot justify reordering outside this domain.
    reduction_row_count: Option<u64>,
    io_session: IoSession,
    io_dirty: bool,
    scheduling: WorkerScheduler,
    flushed_telemetry: HostScanTelemetry,
    slots: Vec<WorkerTask>,
    wake_queue: Arc<WaitQueue>,
    suspension: Option<WorkerSuspension>,
    /// LIFO stack of claimed `PartitionRun`s: top is the deepest active run (e.g. current file's
    /// chunks for DFS low-memory execution); bottom is the outer run (e.g. multi-file `Lazy`
    /// table list, enabling 1-ahead footer overlap without losing DFS locality).
    local_runs: Vec<Arc<PartitionRun>>,
    ready_batches: VecDeque<OutputBatch>,
    obligation: Obligation,
    stats: WorkerStats,
    compute_issuer: ComputeIssuer,
    reduction_phase: WorkerReductionPhase,
    accumulators: AccumulatorSet,
    exec_ctx: ExecutionCtx,
    subtree_ranking: Option<SubtreeRanking>,
    // Retire after the handoff and every private worker field.
    registration: WorkerRegistration,
}

impl fmt::Debug for ScanWorker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanWorker")
            .field("slots", &self.slots.len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

/// Ready work stays local until the host explicitly requests a handoff.
enum ReadyStep {
    Compute(ReadyCompute),
    Report(ScanWorkerProgress),
}

impl ScanWorker {
    /// Attach worker-local slots, dynamic proofs and pending operations to one execution.
    #[must_use]
    pub(in crate::scan) fn bind(
        registration: WorkerRegistration,
        subtree_ranking: Option<SubtreeRanking>,
        root: &Plan,
        root_domain: crate::RowDomain,
    ) -> Self {
        let shared_scan = &registration.shared_scan;
        let program = shared_scan.request.program();
        let session = shared_scan.request.session().clone();
        let io_session = shared_scan.io_scope.session();
        let wake_queue = Arc::new(WaitQueue::new());
        let mut exec_ctx = ExecutionCtx::new(session.clone());
        let planner = Planner::new(Arc::clone(&shared_scan.request), &session, &mut exec_ctx);
        let reduction_phase = match shared_scan.delivery {
            ResultDelivery::WorkerAccumulators if planner.ordered_reduction => {
                WorkerReductionPhase::AwaitOwner
            }
            ResultDelivery::WorkerAccumulators => {
                WorkerReductionPhase::Independent { contributed: false }
            }
            _ => WorkerReductionPhase::Bypass,
        };
        Self {
            steal_victim_hint: registration.index.wrapping_add(1),
            root: match root {
                Plan::Lazy(lazy) => Some(Arc::clone(lazy)),
                _ => None,
            },
            reduction_row_count: if planner.ordered_reduction {
                root_domain.exact_rows()
            } else {
                None
            },
            compute_issuer: ComputeIssuer::new(shared_scan),
            reduction_phase,
            planner,
            io_session,
            io_dirty: false,
            scheduling: WorkerScheduler::default(),
            flushed_telemetry: HostScanTelemetry::default(),
            slots: Vec::with_capacity(4),
            wake_queue,
            suspension: None,
            local_runs: Vec::with_capacity(2),
            ready_batches: VecDeque::new(),
            obligation: Obligation::None,
            stats: WorkerStats::default(),
            accumulators: AccumulatorSet::new(program.aggregates()),
            exec_ctx,
            subtree_ranking,
            registration,
        }
    }

    pub(super) fn refresh_all_dynamic_proofs(&mut self) {
        self.planner.refresh(
            self.registration.request.session(),
            &mut self.exec_ctx,
            |idx, generation| {
                self.registration
                    .bindings
                    .ewma
                    .advance_dyn_gen(idx, generation);
            },
        );
    }

    pub(super) fn resolve_dynamic_snapshots_on_morsel(
        &mut self,
        execution: &mut MorselExecution,
    ) -> bool {
        if !self.planner.has_any_dynamic_conjunct() {
            return true;
        }
        self.refresh_all_dynamic_proofs();
        for (c_idx, upd_opt) in self.planner.updates.iter().enumerate() {
            if upd_opt.is_none() {
                continue;
            }
            let Some(cached) = self.planner.proofs.get(c_idx).and_then(Option::as_ref) else {
                continue;
            };
            if let Some(sc) = cached.snap_eval.as_opt::<Literal>()
                && let Some(b) = sc.as_bool_opt()
            {
                match b.value() {
                    Some(true) => {
                        if let Some(slot) = execution.satisfaction_by_slot.get_mut(c_idx)
                            && !slot.is_all()
                        {
                            *slot = ConjunctSatisfaction::AllAtGen(cached.dyn_gen);
                        }
                    }
                    Some(false) | None => {
                        self.registration.bindings.ewma.record(
                            c_idx,
                            0,
                            execution.morsel.live_rows.len(),
                            0,
                        );
                        self.registration.bindings.ewma.record_dynamic_selectivity(
                            c_idx,
                            cached.dyn_gen,
                            0,
                        );
                        self.registration
                            .output
                            .mark_pruned(execution.morsel.delivery_row_range());
                        return false;
                    }
                }
            }
        }
        true
    }

    #[inline]
    fn compute_snapshot(&self) -> ComputeSnapshot {
        ComputeSnapshot {
            bindings: Arc::clone(&self.registration.bindings),
            conjunct_dyn_gens: self.planner.current_dyn_gens_arc(),
        }
    }

    #[inline]
    fn ensure_satisfaction_len(&self, sat: &mut SatisfactionBySlot) {
        let want = self.planner.request.program().conjuncts.len();
        if sat.len() < want {
            sat.resize(want, ConjunctSatisfaction::None);
        }
    }

    #[inline]
    fn has_unsatisfied_conjuncts(&self, sat: &[ConjunctSatisfaction]) -> bool {
        self.planner.residuals(sat).any_remaining()
    }

    #[inline]
    fn flush_telemetry(&mut self) {
        let cur = HostScanTelemetry {
            static_zones_pruned: self.stats.static_zones_pruned,
            dynamic_zones_pruned: self.stats.dynamic_zones_pruned,
            rows_emitted: self.stats.rows_emitted,
            morsels_offered_fused_reads: self.stats.morsels_offered_fused_reads,
            morsels_with_deferred_reads: self.stats.morsels_with_deferred_reads,
            cancelled_early: false,
            aggregate_zones_pruned: self.stats.aggregate_zones_pruned,
            nodes_answered_from_metadata: self.stats.nodes_answered_from_metadata,
            zones_answered_from_metadata: self.stats.zones_answered_from_metadata,
            zones_with_residual_rows: self.stats.zones_with_residual_rows,
        };
        self.registration
            .telemetry
            .record_delta(&self.flushed_telemetry, &cur);
        self.flushed_telemetry = cur;
    }

    #[inline]
    fn is_past_limit_cutoff(&self, delivery_row_start: u64) -> bool {
        if self.planner.request.program().is_unnest() {
            // Under `Emit::Unnest`, parent row ordinals do not 1:1 bound unnested output rows
            // (early parent rows can unnest to 0 rows), so disable speculative parent cutoff.
            return self.registration.output.is_done();
        }
        self.registration
            .output
            .is_past_limit_cutoff(delivery_row_start)
    }

    #[inline]
    fn is_pioneer(&self, delivery_row_start: u64) -> bool {
        self.registration.output.is_pioneer(delivery_row_start)
    }

    #[inline]
    fn has_ready_unlock(&self) -> bool {
        self.slots.iter().any(WorkerTask::is_ready_unlock)
            || self.registration.deque.summary().has_ready_unlock
    }

    #[inline]
    fn flush_io_if_dirty(&mut self) -> bool {
        if self.io_dirty {
            self.io_dirty = false;
            self.registration.io_scope.flush(&mut self.io_session);
            true
        } else {
            false
        }
    }

    /// Returns this worker's [`IoSession`] identifier.
    #[must_use]
    pub fn session_id(&self) -> crate::io::SessionId {
        self.io_session.id()
    }

    /// Returns the `ConjunctEwmaTable`.
    #[must_use]
    pub fn ewma(&self) -> &Arc<ConjunctEwmaTable> {
        &self.registration.bindings.ewma
    }

    /// Returns a snapshot of `WorkerStats`.
    #[must_use]
    pub fn stats(&self) -> WorkerStats {
        self.stats
    }

    /// Returns the worker's resident aggregate state. An ordered decode or
    /// an independent merge can own it until completion. Collect only after Done.
    #[must_use]
    pub fn accumulators(&self) -> &crate::scan::AccumulatorSet {
        &self.accumulators
    }

    /// Collect this worker's partial exactly once after `Done`. Earlier
    /// retirement transfers the contribution inside the scan. Collecting
    /// an unfinished prefix could split a checked sum across an overflow.
    pub fn take_accumulators(&mut self) -> VortexResult<AccumulatorSet> {
        if self.registration.cancelled() {
            if let Some(err) = self.registration.failure() {
                return Err(err);
            }
            vortex_error::vortex_bail!("cannot collect an incomplete reduction after cancellation");
        }
        if !matches!(
            self.registration.shared_scan.delivery,
            ResultDelivery::WorkerAccumulators
        ) {
            vortex_error::vortex_bail!("this execution delivers results through output batches");
        }
        self.reduction_phase.collect()?;
        Ok(std::mem::take(&mut self.accumulators))
    }

    /// Finalize one worker's complete input. For multiple contributions,
    /// merge all states from [`Self::take_accumulators`] before finalizing.
    pub fn finish_aggregates(&mut self) -> VortexResult<Vec<Scalar>> {
        self.take_accumulators()?.finish()
    }

    #[inline]
    fn push_ready_compute(&mut self, work: ReadyCompute, estimated_bytes: usize) {
        if self.slots.is_empty() {
            self.slots.push(WorkerTask::ReadyCompute {
                work,
                estimated_bytes,
            });
        } else {
            self.registration
                .deque
                .push_back(StealableTask::ReadyCompute {
                    work,
                    estimated_bytes,
                });
        }
    }

    #[inline]
    fn push_pending_morsel_reads(&mut self, pending: PendingMorselReads, estimated_bytes: usize) {
        if estimated_bytes > 0 {
            self.scheduling.saw_payload = true;
        }
        self.registration
            .deque
            .push_back(StealableTask::PendingMorselReads {
                pool_wake: None,
                pending: Box::new(pending),
                estimated_bytes,
            });
    }

    fn release_all_slots(&mut self) {
        self.ready_batches.clear();
        self.local_runs.clear();
        self.slots.clear();
        self.registration.deque.clear();
        self.io_dirty = false;
        self.scheduling = WorkerScheduler::default();
    }

    #[inline]
    pub(super) fn push_ready_batch(&mut self, batch: impl Into<OutputBatch>) {
        let batch = batch.into();
        if !batch.is_empty() {
            self.ready_batches.push_back(batch);
        }
    }

    pub(super) fn stage_metadata_batch(
        &mut self,
        delivery_row_range: Option<Range<u64>>,
        batch: OutputBatch,
    ) -> VortexResult<()> {
        if batch.is_empty() {
            self.registration
                .output
                .retire_if_placed(delivery_row_range);
        } else if let Some(buffer) = self.registration.output.order_buffer() {
            let range = delivery_row_range.ok_or_else(|| {
                vortex_error::vortex_err!("ordered batch lacks a delivery interval")
            })?;
            self.publish_ordered(buffer, range, batch, true);
        } else {
            self.push_ready_batch(batch);
        }
        Ok(())
    }

    fn publish_ordered(
        &self,
        buffer: &OrderBuffer<OrderedBatch>,
        range: Range<u64>,
        batch: OutputBatch,
        terminal: bool,
    ) {
        if batch.is_empty() {
            if terminal {
                buffer.guard(range).emit_empty();
            }
            return;
        }
        let rows = batch.len() as u64;
        let payload = if self.planner.request.program().is_unnest() {
            OrderedBatch::Page { batch, terminal }
        } else {
            debug_assert!(terminal);
            OrderedBatch::Whole(batch.into_whole())
        };
        buffer.guard(range).emit(rows, payload);
    }

    fn abort_early(&mut self) {
        self.pause();
        let had_remaining = !self.registration.frontier.is_exhausted()
            || self.local_runs.iter().any(|r| r.cursor.remaining() > 0)
            || !self.slots.is_empty()
            || !self.registration.deque.is_empty();
        self.registration.needs_input();
        if had_remaining {
            self.registration.telemetry.mark_cancelled_early();
        }
        self.release_all_slots();
    }

    fn transition<T>(
        &mut self,
        drive: impl FnOnce(&mut Self) -> VortexResult<T>,
    ) -> VortexResult<T> {
        debug_assert!(matches!(self.obligation, Obligation::None));
        self.obligation = Obligation::Input;
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let callbacks = CallbackPanicGuard::enter();
            let result = drive(self);
            self.registration.finish_publication();
            // Offloaded work owns a completion obligation. Only a claimed
            // batch is still ours until the last deferred callback returns.
            if matches!(self.obligation, Obligation::Input) {
                self.obligation = Obligation::None;
            }
            drop(callbacks);
            result
        }));
        let obligation = std::mem::replace(&mut self.obligation, Obligation::None);
        outcome.unwrap_or_else(|panic| {
            let _callbacks = CallbackPanicGuard::enter();
            match obligation {
                Obligation::None => {}
                Obligation::Input => {
                    self.registration
                        .fail_input(vortex_error::vortex_err!("worker input panicked"));
                }
                Obligation::Delivery => {
                    self.registration
                        .fail(vortex_error::vortex_err!("worker delivery panicked"));
                }
            }
            resume_unwind(panic)
        })
    }

    /// Advance planning, poll I/O and publish completed batches. Independent
    /// work can be issued concurrently and completed in any order.
    /// Return results as they become available. Once the pipeline is full,
    /// this worker waits for a completion before issuing more work.
    pub fn step(&mut self) -> VortexResult<ScanWorkerProgress> {
        self.transition(|worker| {
            let mut turn = worker.begin_turn();
            Ok(match worker.poll_turn(true, &mut turn)? {
                ReadyStep::Compute(ready) => {
                    let mut issued = worker.compute_issuer.issue(ready);
                    issued.handoff(&worker.registration, turn);
                    ScanWorkerProgress::Compute(crate::operator::ComputeWork::scan(issued))
                }
                ReadyStep::Report(progress) => progress,
            })
        })
    }

    // Acquire before disarming a resumed wait. One turn spans all inline
    // continuations, including filter-to-decode and pre-output lookahead.
    fn begin_turn(&self) -> Option<InputProgressGuard> {
        self.registration
            .scheduler
            .budget()
            .and_then(SegmentBudget::input_progress_guard)
    }

    fn poll_turn(
        &mut self,
        await_input: bool,
        turn: &mut Option<InputProgressGuard>,
    ) -> VortexResult<ReadyStep> {
        self.pause();
        let mut pulling = false;
        let mut step = if !self.registration.needs_input() {
            ReadyStep::Report(ScanWorkerProgress::Done)
        } else if self.compute_issuer.outstanding() >= super::scheduling::turn::MAX_PIPELINED_TASKS
            || (self.reduction_phase == WorkerReductionPhase::Driving
                && self.compute_issuer.pending())
        {
            self.wait_for_compute()
        } else if let Some(step) = self
            .reduction_phase
            .before_poll(&self.registration.frontier, &mut self.accumulators)
        {
            ReadyStep::Report(match step {
                ScanWorkerProgress::Blocked(turnover) => self
                    .park_on(self.wake_queue.waiter(), [turnover])
                    .map_or(ScanWorkerProgress::Yield, ScanWorkerProgress::Blocked),
                done => done,
            })
        } else {
            pulling = await_input;
            let polled = self.poll_inner();
            let mut step = self
                .settle_input(polled)?
                .unwrap_or(ReadyStep::Report(ScanWorkerProgress::Done));
            if matches!(step, ReadyStep::Report(ScanWorkerProgress::Done)) {
                if self.compute_issuer.pending() {
                    step = self.wait_for_compute();
                } else {
                    self.reduction_phase.finish(&self.registration.frontier);
                }
            }
            step
        };
        if pulling
            && matches!(step, ReadyStep::Report(ScanWorkerProgress::Blocked(_)))
            && let Some(WorkerSuspension::Park {
                wait: Some(wait), ..
            }) = &self.suspension
        {
            let mut active = self.registration.steal_pool.sponsor(wait);
            for slot in &self.slots {
                active |= slot.sponsor(wait);
            }
            if active {
                self.registration.scheduler.notify_driver();
            }
        }
        if !matches!(step, ReadyStep::Report(ScanWorkerProgress::Batch(_)))
            && !self.registration.needs_input()
        {
            drop(step);
            step = ReadyStep::Report(self.drain_committed()?);
        }
        if let ReadyStep::Report(ScanWorkerProgress::Batch(arr)) = step {
            return Ok(ReadyStep::Report(
                self.finish_batch(arr)?
                    .map_or(ScanWorkerProgress::Done, ScanWorkerProgress::Batch),
            ));
        }
        if matches!(step, ReadyStep::Report(ScanWorkerProgress::Done)) {
            self.flush_telemetry();
        } else if matches!(step, ReadyStep::Report(ScanWorkerProgress::Yield)) {
            // Planning fuel and publication boundaries can also yield
            // after acquiring a payload. All three host entry points share
            // the same continuation contract here.
            self.continue_compute(turn.take());
        }
        Ok(step)
    }

    fn drain_committed(&mut self) -> VortexResult<ScanWorkerProgress> {
        self.abort_early();
        if let Some(err) = self.registration.failure() {
            return Err(err);
        }
        if !self.registration.cancelled()
            && let Some(batch) = self.try_pop_ordered_batch()?
        {
            return Ok(ScanWorkerProgress::Batch(batch));
        }
        Ok(ScanWorkerProgress::Done)
    }

    // Arm the same wake queue used for I/O parks. Completing host work
    // can make progress even when the worker is blocked on another input.
    fn wait_for_compute(&mut self) -> ReadyStep {
        let waiter = self.wake_queue.waiter();
        let frontier = &self.registration.frontier;
        let shared = frontier.waiter_at(frontier.epoch());
        if !self.registration.needs_input() {
            return ReadyStep::Report(ScanWorkerProgress::Done);
        }
        ReadyStep::Report(
            self.park_on(waiter, [shared])
                .map_or(ScanWorkerProgress::Yield, ScanWorkerProgress::Blocked),
        )
    }

    // Arm a single wait transaction. A failed registration or a wake
    // during setup drops every subscription from this attempt.
    fn park_on(
        &mut self,
        local: Waiter,
        dependencies: impl IntoIterator<Item = Waiter>,
    ) -> Option<Waiter> {
        // A waiting peer can also resume on a stolen continuation.
        // Register for this turn before exposing the wake to any source.
        let wait = self
            .registration
            .scheduler
            .budget()
            .filter(|_| self.registration.steal_pool.metered)
            .map(|b| b.input_wait(&Arc::new(WaitQueue::new())));
        let bridge = match &wait {
            Some(wait) => Waker::from(Arc::clone(wait)),
            None => Waker::from(Arc::clone(&self.wake_queue)),
        };
        let mut pending = SmallVec::new();
        // Metadata futures and local completions wake the worker queue
        // directly. Route those through the same one-shot credit as I/O.
        let host = if let Some(wait) = &wait {
            let host = wait.waiter();
            pending.push(local.register_scoped(bridge.clone())?);
            host
        } else {
            local
        };
        for waiter in dependencies {
            pending.push(waiter.register_scoped(bridge.clone())?);
        }
        if host.has_advanced() {
            return None;
        }
        debug_assert!(self.suspension.is_none());
        self.suspension = Some(WorkerSuspension::Park {
            _registrations: pending,
            wait,
        });
        Some(host)
    }

    /// Withdraw a pending wait when the host returns buffered output
    /// instead of awaiting this worker. The next poll rechecks all inputs.
    pub fn pause(&mut self) {
        match self.suspension.take() {
            Some(WorkerSuspension::Park {
                _registrations,
                wait,
            }) => {
                drop(_registrations);
                if let Some(wait) = wait {
                    wait.invalidate();
                } else {
                    self.wake_queue.notify_all();
                }
            }
            Some(WorkerSuspension::Queued) => self.registration.deque.pause_queued(),
            Some(WorkerSuspension::Private { .. }) | None => {}
        }
    }

    fn continue_compute(&mut self, turn: Option<InputProgressGuard>) {
        let Some(turn) = turn else { return };
        debug_assert!(self.suspension.is_none());
        let private = self.slots.iter().any(|slot| !slot.is_pending());
        if !private && self.registration.deque.is_empty() {
            return;
        }
        let Some(input) = self.registration.defer(turn) else {
            return;
        };
        if private {
            self.suspension = Some(WorkerSuspension::Private { _input: input });
        } else if self.registration.deque.defer_queued(input) {
            self.suspension = Some(WorkerSuspension::Queued);
        }
    }

    /// A failed input operation can race successful LIMIT or cancellation.
    /// Delivery errors are latched at the claim and always survive input closure.
    fn settle_input<T>(&mut self, result: VortexResult<T>) -> VortexResult<Option<T>> {
        match result {
            Ok(value) => Ok(Some(value)),
            Err(error) => {
                self.registration.fail_input(error);
                self.flush_telemetry();
                self.abort_early();
                self.registration.failure().map_or(Ok(None), Err)
            }
        }
    }

    fn finish_batch(&mut self, batch: ArrayRef) -> VortexResult<Option<ArrayRef>> {
        self.obligation = Obligation::Delivery;
        if self.registration.needs_input() {
            let lookahead = self.stage_pre_batch_lookahead();
            self.settle_input(lookahead)?;
        }
        if !self.registration.needs_input() {
            self.abort_early();
            if self.registration.cancelled() {
                return self.registration.failure().map_or(Ok(None), Err);
            }
        }
        self.pause();
        if let Some(observer) = &self.registration.bindings.evidence_observer {
            observer.emit(super::EvidenceEvent::Output {
                rows: batch.len() as u64,
            });
        }
        self.stats.batches_emitted += 1;
        self.stats.rows_emitted = self.stats.rows_emitted.saturating_add(batch.len() as u64);
        if self.subtree_ranking.is_some() && self.registration.topk_gate.release() {
            self.registration.steal_pool.notify_all();
        }
        self.flush_telemetry();
        Ok(Some(batch))
    }

    /// Settle a task on its issuing worker. The next step claims any output,
    /// so completing a task never consumes a row from the shared limit.
    pub fn complete(&mut self, result: ComputeResult) -> VortexResult<()> {
        self.transition(|worker| {
            let turn = worker.begin_turn();
            let output = worker.compute_issuer.accept(result.into_scan()?)?;
            let completed = worker.complete_turn::<false>(output)?;
            debug_assert!(completed.is_none());
            worker.continue_compute(turn);
            Ok(())
        })
    }

    fn complete_turn<const INLINE: bool>(
        &mut self,
        result: ComputeOutput,
    ) -> VortexResult<Option<ArrayRef>> {
        self.pause();
        if !self.registration.needs_input() {
            self.abort_early();
            return self.registration.failure().map_or(Ok(None), Err);
        }
        let completed = self.complete_inner::<INLINE>(result);
        let out = self.settle_input(completed)?.flatten();
        if self.registration.needs_input() {
            self.flush_io_if_dirty();
        }
        self.wake_queue.notify_all();
        if let Some(batch) = out {
            if !INLINE {
                self.push_ready_batch(batch);
                return Ok(None);
            }
            self.finish_batch(batch)
        } else if !self.registration.needs_input() {
            self.abort_early();
            self.registration.failure().map_or(Ok(None), Err)
        } else {
            Ok(None)
        }
    }

    /// Refills and flushes the next lookahead I/O wave right before returning an output batch when
    /// no background wave is currently in flight (skipping row-limit scans, unset dynamic bounds,
    /// or pure in-memory zero-I/O mocks), overlapping next-chunk reads with downstream CPU.
    fn stage_pre_batch_lookahead(&mut self) -> VortexResult<()> {
        if self.partial_window().is_some()
            || self.registration.cancelled()
            || self.registration.output.is_done()
            || self.registration.output.has_row_limit()
            || (self.subtree_ranking.is_some() && {
                self.refresh_all_dynamic_proofs();
                self.planner.has_unset_dynamic_bound()
            })
            || (!self.scheduling.saw_payload
                && !self.registration.frontier.has_discovery()
                && !self.registration.frontier.has_lazy_prefix()
                && !self.local_runs.iter().any(|r| r.may_need_expansion_permit))
        {
            let _ = self.flush_io_if_dirty();
            return Ok(());
        }
        let has_pending =
            self.slots.iter().any(WorkerTask::is_pending) || self.registration.deque.flags().2;
        if !has_pending && !self.has_ready_unlock() {
            let mut fuel = dispatch::PLANNING_QUANTUM;
            let _ = self.advance_subtrees(&mut fuel)?;
        }
        let _ = self.flush_io_if_dirty();
        Ok(())
    }

    /// Run inline until a batch, cooperative yield, wait or end of input.
    /// When reads can be submitted, kick I/O before compute and before returning a batch.
    /// A yield requires another turn without waiting for a wake.
    pub fn drive(
        &mut self,
        exec_ctx: &mut ExecutionCtx,
        exec: &mut impl WorkerExecutor,
    ) -> VortexResult<ScanWorkerProgress> {
        self.drive_inline(exec.compute_budget(), exec, |work| {
            work.execute_with(exec_ctx)
        })
    }

    /// Execute at most one CPU task. Hosts retaining an execution context
    /// can use [Self::drive] for context reuse and I/O kicks.
    pub fn step_inline(&mut self) -> VortexResult<ScanWorkerProgress> {
        self.drive_inline(1, &mut crate::scan::InlineExecutor, ReadyCompute::execute)
    }

    fn topk_pioneer_blocked(&mut self) -> bool {
        if self.subtree_ranking.is_none()
            || self.registration.output.order_buffer().is_some()
            || !self.planner.has_unset_dynamic_bound()
        {
            return false;
        }
        self.refresh_all_dynamic_proofs();
        if !self.planner.has_unset_dynamic_bound() {
            if self.registration.topk_gate.release() {
                self.registration.steal_pool.notify_all();
            }
            return false;
        }
        self.registration.peers() > 1
            && !self
                .registration
                .topk_gate
                .try_enter(self.registration.index)
    }

    fn release_topk_pioneer_on_done(&self) {
        if self.subtree_ranking.is_some()
            && self.registration.topk_gate.abandon(self.registration.index)
        {
            self.registration.steal_pool.notify_all();
        }
    }

    fn drive_inline(
        &mut self,
        budget: usize,
        exec: &mut impl WorkerExecutor,
        mut execute: impl FnMut(ReadyCompute) -> VortexResult<ComputeOutput>,
    ) -> VortexResult<ScanWorkerProgress> {
        self.transition(|worker| {
            let mut turn = worker.begin_turn();
            let mut remaining = budget.max(1);
            loop {
                match worker.poll_turn(!exec.has_buffered_output(), &mut turn)? {
                    ReadyStep::Report(progress) => {
                        if matches!(progress, ScanWorkerProgress::Batch(_))
                            && worker.registration.scheduler.has_formable_io()
                        {
                            exec.kick_io();
                        }
                        return Ok(progress);
                    }
                    ReadyStep::Compute(work) => {
                        if worker.registration.scheduler.has_formable_io() {
                            exec.kick_io();
                        }
                        if worker.settle_input(exec.before_compute())?.is_none()
                            || !worker.registration.needs_input()
                        {
                            continue;
                        }
                        let Some(res) = worker.settle_input(execute(work))? else {
                            continue;
                        };
                        if let Some(arr) = worker.complete_turn::<true>(res)? {
                            if worker.registration.scheduler.has_formable_io() {
                                exec.kick_io();
                            }
                            return Ok(ScanWorkerProgress::Batch(arr));
                        }
                        remaining -= 1;
                        if remaining == 0 {
                            worker.stats.yields += 1;
                            let _ = worker.flush_io_if_dirty();
                            worker.continue_compute(turn);
                            return Ok(ScanWorkerProgress::Yield);
                        }
                    }
                }
            }
        })
    }

    fn poll_inner(&mut self) -> VortexResult<ReadyStep> {
        let mut fuel = dispatch::PLANNING_QUANTUM;
        self.accumulators.check_valid()?;

        loop {
            // A format can self-wake until the host drives a read. Bound
            // retries as well as admissions with the same turn budget.
            if fuel == 0 {
                self.flush_io_if_dirty();
                return Ok(ReadyStep::Report(ScanWorkerProgress::Yield));
            }
            fuel -= 1;
            if !self.registration.needs_input() {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Yield));
            }
            if let Some(batch) = self.pop_ready_batch()? {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(batch)));
            }

            // 1. Snapshot worker + steal-pool wake epochs BEFORE polling/admitting slots so any
            //    concurrent `PendingNodeTask`, `PendingEvidence`, or stealable `PendingMorselReads` completion
            //    is guaranteed to advance them, then poll all active slots + own deque.
            let wake_epoch = self.wake_queue.epoch();
            let steal_epoch = self.registration.steal_pool.epoch();
            // A peer can complete the current prefix with a tombstone.
            // Observe its epoch before polling parked pages and inspecting output.
            let prefix_waiter = self
                .registration
                .output
                .order_buffer()
                .filter(|_| {
                    self.registration.steal_pool.metered || self.registration.frontier.uses_prefix()
                })
                .map(|ob| ob.progress_waiter());

            let polled_progress = self.poll_slots()?;
            // 2. Drain any batches answered by metadata or ready contiguous `OrderBuffer` batches before extra planning.
            if let Some(batch) = self.pop_ready_batch()? {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(batch)));
            }
            if let Some(batch) = self.try_pop_ordered_batch()? {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(batch)));
            }
            if self.registration.output.is_done() {
                self.release_topk_pioneer_on_done();
                self.abort_early();
                return Ok(ReadyStep::Report(ScanWorkerProgress::Done));
            }

            let pioneer_blocked = self.topk_pioneer_blocked();

            // 3. If idle locally, steal already-ready in-RAM work (`UnlockIo` > `EmitBatch` >
            //    completed `PendingMorselReads`) from peer deques BEFORE bisect-stealing unstarted
            //    `PartitionRun` chunks — draining `SegmentBudget` RAM and eliminating stragglers.
            if !pioneer_blocked
                && (self.slots.iter().all(WorkerTask::is_pending)
                    && !self.registration.deque.has_any_ready())
                && let Some(stolen) = self
                    .registration
                    .steal_pool
                    .try_steal(&self.registration.deque, &mut self.steal_victim_hint)
            {
                self.stats.steals += 1;
                match stolen {
                    StealableTask::ReadyCompute { work, .. } => {
                        let Some(work) = self.try_revalidate_ready_compute(work)? else {
                            let _ = self.flush_io_if_dirty();
                            continue;
                        };
                        return Ok(ReadyStep::Compute(work));
                    }
                    StealableTask::PendingMorselReads { pending, .. } => {
                        self.complete_pending_morsel_reads(*pending)?;
                        let _ = self.flush_io_if_dirty();
                        continue;
                    }
                    StealableTask::BenchDummy { .. } => {
                        unreachable!("BenchDummy is only used in BenchStealPool");
                    }
                }
            }

            // 4. Snapshot before checking returned operations or discovering work.
            let frontier_epoch = self.registration.frontier.epoch();
            if let Some(batch) = self.pop_ready_batch()? {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(batch)));
            }
            if let Some(WorkerHandoff {
                mut slots,
                queued,
                retired_accumulators,
            }) = self.registration.frontier.take_pending()
            {
                self.slots.append(&mut slots);
                for slot in queued {
                    self.registration.deque.push_back(slot);
                }
                if let Some(retired_accumulators) = retired_accumulators {
                    self.accept_partial(retired_accumulators);
                }
                continue;
            }

            // 5. Unified planner = stealable lookahead: admit demand + budget-bounded lookahead
            //    slots into our stealable `WorkerDeque` (including 1-ahead `Plan::Lazy` footer
            //    overlap) and flush ONCE so `IoScheduler` coalesces the entire wave.
            //    Publish resolved demand promptly whenever `io_dirty` is set, coalescing
            //    what is already available without waiting for unrelated `UnlockIo` compute.
            let admitted = if pioneer_blocked {
                false
            } else {
                self.advance_subtrees(&mut fuel)?
            };
            let flushed = self.flush_io_if_dirty();
            if self.scheduling.stop_reason == Some(super::SchedulingStopReason::PublishReads) {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Yield));
            }
            if !self.ready_batches.is_empty() || (flushed && self.poll_slots()?) {
                continue;
            }

            // 6. Hand back the highest-priority ready CPU work unit (`UnlockIo` first, else
            //    earliest `EmitBatch`) AFTER lookahead I/O has been staged and flushed!
            if let Some(work) = self.pick_ready_compute() {
                let Some(work) = self.try_revalidate_ready_compute(work)? else {
                    let _ = self.flush_io_if_dirty();
                    continue;
                };
                let _ = self.flush_io_if_dirty();
                return Ok(ReadyStep::Compute(work));
            }

            if self.flush_io_if_dirty() {
                continue;
            }

            if polled_progress || admitted {
                continue;
            }

            // 7. All active local / deque slots are blocked on I/O/async, or all are empty.
            if !self.slots.is_empty() || !self.registration.deque.is_empty() {
                if let Some(waiter) = self.build_blocked_waiter(
                    self.wake_queue.waiter_at(wake_epoch),
                    self.registration.steal_pool.waiter_at(steal_epoch),
                    frontier_epoch,
                    prefix_waiter.as_ref(),
                ) {
                    self.reconsider_evidence();
                    return Ok(ReadyStep::Report(ScanWorkerProgress::Blocked(waiter)));
                }
                // A slot's waiter advanced concurrently while registering; loop immediately!
                continue;
            }

            // A short, nonblocking probe is enough while local work exists.
            // Sleeping requires a stable check of *every* victim and its epoch.
            if !pioneer_blocked
                && self
                    .registration
                    .steal_pool
                    .ready_peer(&self.registration.deque, &mut self.steal_victim_hint)
            {
                continue;
            }
            let steal_waiter = self.registration.steal_pool.waiter_at(steal_epoch);
            if let Some(ob) = self.registration.output.order_buffer().cloned() {
                match self.pop_ordered(&ob)? {
                    OrderedStep::Batch { payload, .. } => {
                        return Ok(ReadyStep::Report(ScanWorkerProgress::Batch(payload)));
                    }
                    OrderedStep::Blocked(waiter) => {
                        let wake_waiter = self.wake_queue.waiter_at(wake_epoch);
                        if prefix_waiter.as_ref().is_some_and(Waiter::has_advanced) {
                            continue;
                        }
                        // A retiring peer may transfer an outstanding footer
                        // without advancing the ordered output boundary.
                        let frontier = self.registration.frontier.waiter_at(frontier_epoch);
                        if let Some(wait) =
                            self.park_on(wake_waiter, [waiter, steal_waiter, frontier])
                        {
                            return Ok(ReadyStep::Report(ScanWorkerProgress::Blocked(wait)));
                        }
                        continue;
                    }
                    OrderedStep::Done => {
                        self.release_topk_pioneer_on_done();
                        return Ok(ReadyStep::Report(ScanWorkerProgress::Done));
                    }
                }
            }

            if !self.registration.needs_input() {
                self.release_topk_pioneer_on_done();
                self.abort_early();
                return Ok(ReadyStep::Report(ScanWorkerProgress::Done));
            }
            if !pioneer_blocked
                && self.registration.steal_pool.total_len() == 0
                && self.registration.frontier.is_exhausted()
                && !steal_waiter.has_advanced()
            {
                self.release_topk_pioneer_on_done();
                return Ok(ReadyStep::Report(ScanWorkerProgress::Done));
            }
            let wake_waiter = self.wake_queue.waiter_at(wake_epoch);
            let frontier = self.registration.frontier.waiter_at(frontier_epoch);
            if let Some(wait) = self.park_on(wake_waiter, [steal_waiter, frontier]) {
                return Ok(ReadyStep::Report(ScanWorkerProgress::Blocked(wait)));
            }
        }
    }

    fn complete_inner<const INLINE: bool>(
        &mut self,
        result: ComputeOutput,
    ) -> VortexResult<Option<ArrayRef>> {
        match *result.outcome {
            ComputeOutcome::Cache {
                continuation,
                output,
            } => {
                self.complete_cache(continuation, output)?;
                Ok(None)
            }
            ComputeOutcome::Merged(state) => {
                self.accept_partial(state);
                Ok(None)
            }
            ComputeOutcome::Summary {
                subtree,
                guard,
                contribution,
            } => {
                self.complete_summary(subtree, guard, contribution);
                Ok(None)
            }
            ComputeOutcome::Metadata(result) => {
                self.complete_metadata(result)?;
                Ok(None)
            }
            ComputeOutcome::Format(reply) => {
                reply.deliver();
                Ok(None)
            }
            ComputeOutcome::AggregatePartial { batch, next } => {
                if let Some((work, estimated_bytes)) = next {
                    // Retain the continuation locally until the consumer
                    // requests more. Worker handoff transfers the same slot.
                    self.slots.push(WorkerTask::ReadyCompute {
                        work,
                        estimated_bytes,
                    });
                }
                Ok(Some(batch))
            }
            ComputeOutcome::Pruned {
                delivery_row_range,
                kv_empty_filter,
                result_cache,
            } => {
                if let Some(meta) = kv_empty_filter {
                    self.maybe_enqueue_filter_bitmap_write(meta, RowSet::empty());
                }
                if let Some(rc) = result_cache {
                    self.maybe_enqueue_empty_result_cache(rc);
                }
                self.registration.output.mark_pruned(delivery_row_range);
                Ok(None)
            }
            ComputeOutcome::FilterStep {
                mut execution,
                order,
                next_step,
                active_rows,
                buffers,
                kv_filter_bitmap,
            } => {
                if let Some((meta, matched_rows)) = kv_filter_bitmap {
                    self.maybe_enqueue_filter_bitmap_write(meta, matched_rows);
                }
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    execution.morsel.live_rows = active_rows;
                    self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
                } else {
                    self.advance_filter_step(execution, order, next_step, active_rows, &buffers)?;
                }
                Ok(None)
            }
            ComputeOutcome::DictValues {
                mut execution,
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                share_id,
                cached,
                buffers,
            } => {
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    execution.morsel.live_rows = active_rows;
                    self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
                } else {
                    self.apply_cached_dict_values_step(
                        execution,
                        order,
                        step,
                        active_rows,
                        target_path,
                        top_col,
                        ancestor_validities,
                        codes_plan,
                        share_id,
                        cached,
                        &buffers,
                    )?;
                }
                Ok(None)
            }
            ComputeOutcome::ParentsFiltered {
                mut execution,
                target,
                buffers,
            } => {
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
                } else {
                    self.start_unnest_offsets_phase(execution, *target, &buffers)?;
                }
                Ok(None)
            }
            ComputeOutcome::ProjectPending {
                mut execution,
                dependencies,
                buffers,
            } => {
                if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
                    self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
                } else {
                    self.register_projection(execution, dependencies, buffers)?;
                }
                Ok(None)
            }
            ComputeOutcome::UnnestOffsetsResolved {
                execution,
                target,
                offsets_plan,
                buffers,
            } => {
                self.after_unnest_offsets_resolved(execution, target, offsets_plan, &buffers)?;
                Ok(None)
            }
            ComputeOutcome::UnnestElemFilterListsResolved {
                execution,
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
                buffers,
            } => {
                self.finish_unnest_elem_filter_io(
                    execution,
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                    &buffers,
                )?;
                Ok(None)
            }
            ComputeOutcome::UnnestElemFiltered {
                execution,
                target,
                final_plan,
                buffers,
            } => {
                self.start_unnest_project_phase(execution, target, final_plan, &buffers)?;
                Ok(None)
            }
            ComputeOutcome::UnnestPage {
                execution,
                target,
                next_offsets,
                output,
            } => self.complete_unnest_page::<INLINE>(execution, target, next_offsets, output),
            ComputeOutcome::Decoded {
                delivery_row_range,
                output,
                result_cache,
            } => match output {
                DecodedOutput::Empty => {
                    if let Some(rc) = result_cache {
                        self.maybe_enqueue_empty_result_cache(rc);
                    }
                    self.registration.output.mark_pruned(delivery_row_range);
                    Ok(None)
                }
                DecodedOutput::Aggregate(aggregate) => self.complete_reduction(
                    aggregate,
                    delivery_row_range,
                    result_cache,
                    result.expansion_permit,
                ),
                DecodedOutput::AcrossSegments(arr, rows) => {
                    let ob = self
                        .registration
                        .output
                        .order_buffer()
                        .ok_or_else(|| vortex_error::vortex_err!("missing ordered output"))?;
                    ob.guard(delivery_row_range)
                        .emit(arr.len() as u64, OrderedBatch::Selected(arr, rows));
                    if INLINE {
                        self.try_pop_ordered_batch()
                    } else {
                        Ok(None)
                    }
                }
                DecodedOutput::Project(batch, physical) => {
                    if let (Some(rc), Some(array)) = (result_cache, physical) {
                        self.maybe_enqueue_array_result_cache(rc, &array);
                    }
                    if let Some(buffer) = self.registration.output.order_buffer() {
                        self.publish_ordered(buffer, delivery_row_range, batch, true);
                        if INLINE {
                            self.try_pop_ordered_batch()
                        } else {
                            Ok(None)
                        }
                    } else if !self.registration.output.has_row_limit()
                        && self.ready_batches.is_empty()
                        && batch.is_whole()
                    {
                        Ok(Some(batch.into_whole()))
                    } else {
                        self.push_ready_batch(batch);
                        if INLINE {
                            self.pop_ready_batch()
                        } else {
                            Ok(None)
                        }
                    }
                }
            },
        }
    }

    fn pop_ready_batch(&mut self) -> VortexResult<Option<ArrayRef>> {
        self.claim_unordered()
            .map_err(|err| self.registration.fail(err))
    }

    fn claim_unordered(&mut self) -> VortexResult<Option<ArrayRef>> {
        while let Some(mut batch) = self
            .ready_batches
            .pop_front()
            .or_else(|| self.registration.frontier.take_output())
        {
            let batch = if let Some(first) = batch.take_prefix() {
                self.ready_batches.push_front(batch);
                first
            } else {
                batch
            };
            if batch.is_empty() {
                continue;
            }
            if let OutputControl::Unordered {
                remaining: Some(rem),
                ..
            } = self.registration.output.clone()
            {
                let n = u64::try_from(batch.len()).unwrap_or(u64::MAX);
                let mut cur = rem.load(Ordering::Acquire);
                let claimed = loop {
                    if cur == 0 {
                        break 0;
                    }
                    let take = cur.min(n);
                    match rem.compare_exchange_weak(
                        cur,
                        cur - take,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => break take,
                        Err(actual) => cur = actual,
                    }
                };
                if claimed == 0 {
                    self.abort_early();
                    return Ok(None);
                }
                self.obligation = Obligation::Delivery;
                if rem.load(Ordering::Acquire) == 0 {
                    self.registration.needs_input();
                }
                if claimed < n {
                    self.registration.telemetry.mark_cancelled_early();
                    let take_usize = usize::try_from(claimed).unwrap_or(batch.len());
                    return Ok(Some(batch.into_view(take_usize)?));
                }
            }
            let rows = batch.len();
            return Ok(Some(batch.into_view(rows)?));
        }
        Ok(None)
    }

    // Once claimed, the slice is a delivery obligation. A failing slice
    // cannot be discarded as a late input error, even after LIMIT.
    fn pop_ordered(
        &mut self,
        buffer: &OrderBuffer<OrderedBatch>,
    ) -> VortexResult<OrderedStep<ArrayRef>> {
        // Both segmented drain and slicing can unwind after advancing
        // the shared prefix. They own delivery throughout the operation.
        self.obligation = Obligation::Delivery;
        let step = if let Some(segments) = self.registration.output.segments() {
            segments.pop_next(buffer)
        } else {
            match buffer.pop_with(OrderedBatch::claim) {
                OrderedStep::Batch {
                    delivery_row_range: range,
                    emitted_rows,
                    row_limit_take,
                    payload,
                } => Self::delivery_slice(payload, row_limit_take as usize).map(|payload| {
                    OrderedStep::Batch {
                        delivery_row_range: range,
                        emitted_rows,
                        row_limit_take,
                        payload,
                    }
                }),
                OrderedStep::Blocked(waiter) => Ok(OrderedStep::Blocked(waiter)),
                OrderedStep::Done => Ok(OrderedStep::Done),
            }
        };
        if !matches!(step, Ok(OrderedStep::Batch { .. })) {
            self.obligation = Obligation::Input;
        }
        step.map_err(|err| self.registration.fail(err))
    }

    // A LIMIT may cut a prepared chunk. As for a plain projection, return a
    // constant-time view and leave any further execution to the consumer.
    fn delivery_slice(payload: OrderedBatch, take: usize) -> VortexResult<ArrayRef> {
        let array = match payload {
            OrderedBatch::Page { batch, .. } => return batch.into_view(take),
            OrderedBatch::Whole(array) => array,
            OrderedBatch::Selected(..) => {
                return Err(vortex_error::vortex_err!("missing segmented consumer"));
            }
        };
        if take < array.len() {
            array.slice(0..take)
        } else {
            Ok(array)
        }
    }

    fn try_pop_ordered_batch(&mut self) -> VortexResult<Option<ArrayRef>> {
        let Some(ob) = self.registration.output.order_buffer().cloned() else {
            return Ok(None);
        };
        match self.pop_ordered(&ob)? {
            OrderedStep::Batch { payload, .. } => Ok(Some(payload)),
            OrderedStep::Blocked(_) | OrderedStep::Done => Ok(None),
        }
    }

    /// Picks the highest-priority [`ReadyCompute`] across `self.slots` and `self.registration.deque`:
    /// 1. `unlocks_io == true` first (lowest `delivery_row_start`) so dependent I/O waves launch before
    ///    entering a terminal `Project` decode.
    /// 2. Earliest `EmitBatch` (lowest `delivery_row_start`) so `OrderBuffer` / `Pioneer` advances first.
    fn pick_ready_compute(&mut self) -> Option<ReadyCompute> {
        let mut best_idx: Option<usize> = None;
        let mut best_key: (u8, u64) = (u8::MAX, u64::MAX);
        for (idx, slot) in self.slots.iter().enumerate() {
            // Format requests stay with their suspended owner through handoff.
            // Its existing slot holds all retained-input and expansion charges.
            if let Some(job) = slot.take_format_job() {
                return Some(ReadyCompute::format(
                    job,
                    self.registration.request.session().clone(),
                ));
            }
            if let WorkerTask::ReadyCompute { work, .. } = slot {
                // Drain paired states before admitting more terminal partials.
                if matches!(work.task, ComputeTask::Merge(_)) {
                    best_idx = Some(idx);
                    best_key = (0, 0);
                    break;
                }
                let key = (u8::from(!work.unlocks_io()), work.delivery_row_start());
                if best_idx.is_none() || key < best_key {
                    best_idx = Some(idx);
                    best_key = key;
                }
            }
        }
        if let Some(work) = self
            .registration
            .deque
            .pop_best_ready_compute(best_idx.map(|_| best_key))
        {
            return Some(work);
        }
        let idx = best_idx?;
        match self.slots.swap_remove(idx) {
            WorkerTask::ReadyCompute { work, .. } => Some(work),
            other => {
                self.slots.push(other);
                None
            }
        }
    }

    /// Builds a single [`Waiter`] that fires as soon as ANY active local or stealable deque slot
    /// makes progress. Returns `None` if a slot already became ready during registration.
    fn build_blocked_waiter(
        &mut self,
        worker_waiter: Waiter,
        steal_waiter: Waiter,
        frontier_epoch: u64,
        prefix_waiter: Option<&Waiter>,
    ) -> Option<Waiter> {
        // A sibling can satisfy LIMIT while this worker is waiting for a slow
        // footer. Register against the epochs captured before admission.
        let limited = self.registration.output.has_row_limit();
        if limited && self.registration.output.is_done() {
            return None;
        }
        let has_deque = !self.registration.deque.is_empty();
        // A peer may have taken the last queued read since our poll.
        // Re-enter the idle protocol instead of parking without a wake source.
        if !has_deque && self.slots.is_empty() {
            return None;
        }
        // Register before sleeping even for a single pending read. The host
        // may cancel without completing that read until the scan has drained.
        if self.registration.cancelled() {
            return None;
        }
        if worker_waiter.has_advanced() {
            return None;
        }
        if (has_deque && self.registration.deque.has_any_ready())
            || self
                .registration
                .steal_pool
                .ready_peer(&self.registration.deque, &mut self.steal_victim_hint)
        {
            return None;
        }
        let frontier = self.registration.frontier.waiter_at(frontier_epoch);
        self.park_on(
            worker_waiter,
            std::iter::once(frontier)
                .chain(prefix_waiter.cloned())
                .chain([steal_waiter]),
        )
    }

    fn complete_pending_morsel_reads(
        &mut self,
        mut pending: PendingMorselReads,
    ) -> VortexResult<()> {
        let mut entries = pending.carried_bufs.into_placed_entries();
        let hints = match pending.batch.claim(&mut self.io_session)? {
            BatchClaimResult::Ready(delivered, hints) => {
                entries.extend(delivered);
                hints
            }
            BatchClaimResult::Restaged {
                batch,
                retained,
                bytes,
            } => {
                self.io_dirty = true;
                pending.execution.record_storage_bytes_read(bytes);
                pending.batch = batch;
                pending.carried_bufs = ReadBuffers::from_placed_entries(entries);
                let estimate = pending
                    .carried_bufs
                    .total_bytes()
                    .saturating_add(retained)
                    .saturating_add(usize::try_from(bytes).unwrap_or(usize::MAX));
                self.push_pending_morsel_reads(pending, estimate);
                return Ok(());
            }
        };
        if let Some(ahead) = hints {
            let mut arrived = 0u64;
            for (key, handle) in ahead.ready() {
                arrived = arrived.saturating_add(handle.len() as u64);
                entries.push((key, handle));
            }
            pending.execution.record_storage_bytes_read(arrived);
            // Keep earlier interests live through publication of this
            // batch, even for a stolen continuation on another worker.
            pending.execution.read_ahead = Some(ahead);
        }
        let buffers = ReadBuffers::from_placed_entries(entries);
        self.resume_morsel(pending.execution, pending.resume_point, buffers)
    }

    /// Polls every pending slot in `self.slots` and completed `PendingMorselReads`s in `self.registration.deque`.
    /// Returns `true` if at least one slot transitioned or completed.
    fn poll_slots(&mut self) -> VortexResult<bool> {
        let mut progressed = false;
        // Leave surplus successes in their original slots while compute
        // is ready. A thief may consume them, or pressure may reclaim them.
        let claim = !self.registration.steal_pool.metered
            || (!self.slots.iter().any(|s| !s.is_pending())
                && self.registration.deque.summary().ready_count == 0);
        // Preserve the allocation on the common synchronous path. The stealable
        // deque still needs polling even when local compute is already ready.
        let slots = match self.slots.as_slice() {
            [] | [WorkerTask::ReadyCompute { .. }] => Vec::new(),
            _ => std::mem::take(&mut self.slots),
        };
        let mut iter = slots.into_iter();
        while let Some(slot) = iter.next() {
            match slot {
                WorkerTask::AwaitHead(page) => {
                    if !self
                        .registration
                        .output
                        .order_buffer()
                        .is_some_and(|buffer| {
                            buffer
                                .await_head(page.execution.morsel.delivery_row_range().start, true)
                        })
                    {
                        self.resume_unnest_page(*page)?;
                        progressed = true;
                    } else {
                        self.slots.push(WorkerTask::AwaitHead(page));
                    }
                }
                ready @ WorkerTask::ReadyCompute { .. } => {
                    self.slots.push(ready);
                }
                WorkerTask::PendingEvidence {
                    pending,
                    estimated_bytes,
                } => match self.poll_pending_evidence_slot(pending, estimated_bytes) {
                    Ok(did_progress) => progressed |= did_progress,
                    Err(e) => {
                        self.slots.extend(iter);
                        return Err(e);
                    }
                },
                WorkerTask::PendingNodeTask {
                    pending,
                    estimated_bytes,
                } => match self.poll_pending_node_slot(pending, estimated_bytes) {
                    Ok(did_progress) => progressed |= did_progress,
                    Err(e) => {
                        self.slots.extend(iter);
                        return Err(e);
                    }
                },
                WorkerTask::PendingKv {
                    pending,
                    estimated_bytes,
                } => match self.poll_pending_kv_slot(pending, estimated_bytes) {
                    Ok(did_progress) => progressed |= did_progress,
                    Err(e) => {
                        self.slots.extend(iter);
                        return Err(e);
                    }
                },
            }
            if self.partial_window().is_some() && !self.ready_batches.is_empty() {
                self.slots.extend(iter);
                return Ok(true);
            }
        }

        if claim && !self.registration.deque.is_empty() {
            let mut ready_io = Vec::new();
            self.registration.deque.drain_ready_io(&mut ready_io);
            for pending in ready_io {
                progressed = true;
                self.complete_pending_morsel_reads(pending)?;
            }
        }
        Ok(progressed)
    }

    pub(super) fn revalidate_satisfaction(&self, sat: &mut [ConjunctSatisfaction]) -> bool {
        if !self.planner.has_any_dynamic_conjunct() {
            return false;
        }
        let mut invalidated = false;
        for (c_idx, slot) in sat.iter_mut().enumerate() {
            if self.planner.expired(c_idx, slot) {
                if let Some(observer) = &self.registration.bindings.evidence_observer
                    && let ConjunctSatisfaction::AllAtGen(generation) = slot
                {
                    observer.emit(super::EvidenceEvent::ProofExpired {
                        conjunct: c_idx,
                        generation: *generation,
                    });
                }
                *slot = ConjunctSatisfaction::None;
                invalidated = true;
            }
        }
        invalidated
    }

    #[inline]
    fn has_stale_dynamic_satisfaction(&self, sat: &[ConjunctSatisfaction]) -> bool {
        if !self.planner.has_any_dynamic_conjunct() {
            return false;
        }
        sat.iter()
            .enumerate()
            .any(|(c_idx, slot)| self.planner.expired(c_idx, slot))
    }

    fn try_revalidate_ready_compute(
        &mut self,
        work: ReadyCompute,
    ) -> VortexResult<Option<ReadyCompute>> {
        // A partial continuation owns a committed selection. A newer
        // predicate cannot change only the tail of that selection.
        let morsel_task = match work.task {
            ComputeTask::Summary(task)
                if self.has_stale_dynamic_satisfaction(&task.subtree.satisfaction_by_slot) =>
            {
                self.registration.publish(task.subtree, None);
                return Ok(None);
            }
            ComputeTask::Metadata(task)
                if self.has_stale_dynamic_satisfaction(task.scope.satisfaction()) =>
            {
                self.discard_metadata(task.scope)?;
                return Ok(None);
            }
            ComputeTask::Morsel(morsel_task)
                if self.has_stale_dynamic_satisfaction(
                    &morsel_task.execution.satisfaction_by_slot,
                ) =>
            {
                morsel_task
            }
            _ => return Ok(Some(self.bind_reduction(work))),
        };
        let crate::scan::compute::MorselTask {
            mut execution,
            buffers,
            operation,
            ..
        } = *morsel_task;
        match operation {
            MorselOperation::FilterStep { active_rows, .. }
            | MorselOperation::ResolveFilterLists { active_rows, .. }
            | MorselOperation::DictValues { active_rows, .. }
            | MorselOperation::DictCodes { active_rows, .. } => {
                execution.morsel.live_rows = active_rows;
            }
            _ => {}
        }
        self.revalidate_satisfaction(&mut execution.satisfaction_by_slot);
        self.rerun_invalidated_dynamic_filter(execution, &buffers)?;
        Ok(None)
    }

    fn rerun_invalidated_dynamic_filter(
        &mut self,
        mut execution: MorselExecution,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        if self.planner.request.program().unnest_spec().is_some() {
            execution.finish_unnest_page();
        }
        if let Some(resume) = execution.unnest_resume {
            execution.morsel.live_rows = resume.remaining(
                &execution.morsel.live_rows,
                self.registration.output.is_reverse_rows(),
            );
        }
        if let Some(missing) = self.missing_proofs(&execution.morsel.subtree_context) {
            return self.schedule_recheck(missing, Recheck::Filter(execution, buffers.clone()));
        }
        self.resume_invalidated_filter(execution, buffers)
    }

    fn resume_invalidated_filter(
        &mut self,
        mut execution: MorselExecution,
        buffers: &ReadBuffers,
    ) -> VortexResult<()> {
        let physical_row_range = execution.morsel.physical_row_range();
        if !self.prune_live_rows_with_retained_evidence(
            &physical_row_range,
            &mut execution.morsel.live_rows,
            &mut execution.morsel.subtree_context,
        )? {
            self.prune_morsel(execution);
            return Ok(());
        }
        let order = self
            .registration
            .bindings
            .ewma
            .ordered_conjuncts_with_priors(
                self.planner.request.program().conjuncts.len(),
                0,
                &self.planner.request.program().conjunct_priors,
            );
        let active_rows = execution.morsel.live_rows.clone();
        self.advance_filter_step(execution, order.to_vec(), 0, active_rows, buffers)
    }

    fn resume_morsel(
        &mut self,
        mut execution: MorselExecution,
        resume_point: MorselResumePoint,
        buffers: ReadBuffers,
    ) -> VortexResult<()> {
        if self.revalidate_satisfaction(&mut execution.satisfaction_by_slot) {
            if let MorselResumePoint::Filter { active_rows, .. }
            | MorselResumePoint::DictValues { active_rows, .. }
            | MorselResumePoint::DictCodes { active_rows, .. } = resume_point
            {
                execution.morsel.live_rows = active_rows;
            }
            return self.rerun_invalidated_dynamic_filter(execution, &buffers);
        }
        match resume_point {
            MorselResumePoint::Filter {
                order,
                step,
                active_rows,
                binding,
            } => self.queue_bound_filter(execution, order, step, active_rows, buffers, *binding),
            MorselResumePoint::DictValues {
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                values_plan,
                share_id,
            } => self.queue_dict_values_compute(
                execution,
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                values_plan,
                share_id,
                buffers,
            ),
            MorselResumePoint::DictCodes {
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                share_id,
                cached,
                kv_store_meta,
            } => {
                let estimated_bytes = buffers.total_bytes();
                let work = ReadyCompute::new(
                    self.compute_snapshot(),
                    execution,
                    buffers,
                    MorselOperation::DictCodes {
                        order,
                        step,
                        active_rows,
                        target_path,
                        top_col,
                        ancestor_validities,
                        codes_plan,
                        share_id,
                        cached,
                        kv_store_meta,
                    },
                );
                self.push_ready_compute(work, estimated_bytes);
                Ok(())
            }
            MorselResumePoint::DistinctDictValues {
                values_plan,
                key_dtype,
            } => self.finish_distinct_dict_values_io(execution, values_plan, key_dtype, &buffers),
            MorselResumePoint::UnnestOffsets { target } => {
                self.finish_unnest_offsets_io(execution, target, buffers)
            }
            MorselResumePoint::UnnestElemFilter {
                target,
                offsets_plan,
                rem_offsets,
                elem_rows,
            } => self.finish_unnest_elem_filter_io(
                execution,
                target,
                offsets_plan,
                rem_offsets,
                elem_rows,
                &buffers,
            ),
            MorselResumePoint::UnnestProject { target, final_plan } => {
                self.finish_unnest_project_io(execution, target, final_plan, &buffers, false)
            }
            MorselResumePoint::Project(resume) => self.resume_project(execution, resume, buffers),
        }
    }

    fn adopt_partition_run(&mut self, run: Arc<PartitionRun>) {
        let Some(run) = self.registration.frontier.publish_run(run, true) else {
            return;
        };
        self.local_runs.push(run);
    }
}

impl Drop for ScanWorker {
    fn drop(&mut self) {
        let _callbacks = CallbackPanicGuard::enter();
        self.registration.handoff = self.begin_turn();
        self.compute_issuer.retire();
        // The last deque removal can synchronously wake a peer. Keep
        // discovery live until transferred work is visible on the frontier.
        let publication = (!self.registration.deque.is_empty()
            || !self.slots.is_empty()
            || !self.ready_batches.is_empty()
            || !self.local_runs.is_empty())
        .then(|| self.registration.frontier.publishing());
        self.pause();
        self.flush_telemetry();
        let preserve_work = self.registration.needs_input();
        if preserve_work && !self.ready_batches.is_empty() {
            self.registration
                .frontier
                .return_output(&mut self.ready_batches);
        }
        if preserve_work {
            // Staged demand belongs to the retiring IoSession. A transferred
            // ReadBatch must not wait on a request only that session can flush.
            let _ = self.flush_io_if_dirty();
            let mut returned_any = false;
            for run in self.local_runs.drain(..) {
                run.owned.store(false, Ordering::Release);
                if run.cursor.remaining() > 0 {
                    returned_any = true;
                }
            }
            let slots = std::mem::take(&mut self.slots);
            let queued = self.registration.deque.drain_all();
            let retired_accumulators = self.retire_partial();
            if !slots.is_empty() || !queued.is_empty() || retired_accumulators.is_some() {
                self.registration.frontier.return_pending(WorkerHandoff {
                    slots,
                    queued,
                    retired_accumulators,
                });
                returned_any = true;
            }
            if returned_any {
                self.registration.frontier.notify_waiters();
            }
        }
        drop(publication);
        self.release_all_slots();
        self.reduction_phase
            .retire(&self.registration.frontier, &mut self.accumulators);
    }
}
