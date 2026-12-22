//! Sans-IO scan worker and host entry points. Use [`ScanWorker::step`] and
//! [`ScanWorker::complete`] to offload compute or [`ScanWorker::drive`] to run inline.
//!
//! `turn` manages host calls, waits and delivery obligations. `poll` chooses
//! the next action using `pipeline` for local tasks and `dispatch` for admission.
//! `outcome` applies compute results and `delivery` claims output batches.

#![allow(clippy::type_complexity)]

mod admission;
mod alternative;
mod application;
mod completion;
mod continuation;
mod delivery;
mod dependencies;
mod dispatch;
mod evidence;
mod expand;
mod filter;
mod kv_cache;
mod metadata_aggregates;
mod morsel;
mod node_tasks;
mod opportunity;
mod outcome;
mod pending;
mod pipeline;
mod poll;
mod project;
mod reads;
mod reduction;
mod reduction_output;
mod retained;
mod revalidation;
mod task;
mod turn;
mod unnest_offsets;
mod unnest_project;

#[cfg(test)]
mod tests;

use std::fmt;
use std::ops::Range;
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

use crate::budget::segment_budget::InputWait;
use crate::compile::{CompiledConjunct, EvidenceEvaluator, ScanProgram};
use crate::host::HostScanTelemetry;
use crate::io::{FetchPriority, IoIntent, IoRequest, IoSession, ReadBatch, ReadHint};
use crate::kernel::ObjectLatencyProfile;
use crate::morsel::ConjunctEwmaTable;
use crate::plan::{
    AggRequest, AsyncLeafNode, ColumnSelection, ConjunctSatisfaction, DeleteSource, EvidenceCost,
    FieldMask, FieldOrdinal, IndexEvidence, IoContext, LazyNode, NodeTask, Plan, ReadBuffers,
    RowSet, ShareId, ZoneBounds, ZoneSelection, ZoneSource,
};
use crate::scan::AccumulatorSet;
use crate::scan::agg::PartialWindow;
use crate::scan::compute::{ComputeTask, OutputBatch, ProjectResume};
use crate::scan::driver::ResultDelivery;
use crate::scan::planner::expansion::DeleteAction;
use crate::split::WindowedPlan;
use crate::sync::{CallbackPanicGuard, WaitQueue, Waiter};

use self::application::{AppliedFields, AppliedSubtree, ColumnEvidence};
use self::delivery::ReadyBatches;
pub use self::dependencies::{WorkerDependencies, WorkerWaitReason};
pub(super) use self::pipeline::WorkerHandoff;
use self::pipeline::WorkerPipeline;
use self::retained::Recheck;
pub(crate) use self::task::PendingMorselReads;
use self::task::{
    ExpansionStep, FieldSelection, PendingEvidence, PendingNodeTask, PreFilterEvidenceTask,
    UnnestElemZonesTaskArgs, WorkerTask,
};
use self::turn::{Obligation, ReadyStep, WorkerSuspension};
use super::compute::cache::KvLookupContinuation;
use super::compute::offers::{FilterContinuation, MorselContinuation};
use super::compute::{
    AsyncLeafCacheKey, CachedDictFilter, ComputeIssuer, ComputeOutput, ComputeResult,
    ComputeSnapshot, DictValuesKey, MorselExecution, MorselOperation, PendingAsyncLeaf, ReadGoal,
    ReadyCompute, ScanWorkerProgress, WorkerExecutor, masks_for_plan, resolve_path_in_plan,
};
use super::driver::{SharedScan, SubtreeRanking, WorkerRegistration};
use super::frontier::{
    DiscoveryGuard, PartitionRun, PendingSubtree, SatisfactionBySlot, SubtreeContext,
    SubtreeSelection, WorkerReductionPhase, ZoneRecheck,
};
use super::planner::progress::{PruningEvidence, PruningResult};
use super::planner::{Planner, Selection};
use super::scheduling::turn::WorkerScheduler;
use super::unnest;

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
    pub kv_cache_hits: u64,
    pub kv_cache_misses: u64,
}

pub(crate) static WORKER_SESSION: LazyLock<VortexSession> =
    LazyLock::new(|| EvidenceEvaluator::default_session().clone());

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
    pipeline: WorkerPipeline,
    wake_queue: Arc<WaitQueue>,
    suspension: Option<WorkerSuspension>,
    /// LIFO stack of claimed `PartitionRun`s: top is the deepest active run (e.g. current file's
    /// chunks for DFS low-memory execution); bottom is the outer run (e.g. multi-file `Lazy`
    /// table list, enabling 1-ahead footer overlap without losing DFS locality).
    local_runs: Vec<Arc<PartitionRun>>,
    ready_batches: ReadyBatches,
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
            .field("slots", &self.pipeline.local().len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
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
            pipeline: WorkerPipeline::new(),
            wake_queue,
            suspension: None,
            local_runs: Vec::with_capacity(2),
            ready_batches: ReadyBatches::default(),
            obligation: Obligation::None,
            stats: WorkerStats::default(),
            accumulators: AccumulatorSet::new(program.aggregates()),
            exec_ctx,
            subtree_ranking,
            registration,
        }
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
            kv_cache_hits: self.stats.kv_cache_hits,
            kv_cache_misses: self.stats.kv_cache_misses,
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
        Ok(std::mem::take(&mut self.accumulators).collected(&self.registration.shared_scan))
    }

    /// Finalize one worker's complete input. For multiple contributions,
    /// merge all states from [`Self::take_accumulators`] before finalizing.
    pub fn finish_aggregates(&mut self) -> VortexResult<Vec<Scalar>> {
        self.take_accumulators()?.finish()
    }

    fn release_all_slots(&mut self) {
        self.ready_batches.clear();
        self.local_runs.clear();
        self.pipeline.clear();
        self.registration.deque.clear();
        self.io_dirty = false;
        self.scheduling = WorkerScheduler::default();
    }

    fn abort_early(&mut self) {
        self.pause();
        let had_remaining = !self.registration.frontier.is_exhausted()
            || self.local_runs.iter().any(|r| r.cursor.remaining() > 0)
            || !self.pipeline.local().is_empty()
            || !self.registration.deque.is_empty();
        self.registration.needs_input();
        if had_remaining {
            self.registration.telemetry.mark_cancelled_early();
        }
        self.release_all_slots();
    }

    /// Advance planning, poll I/O and publish completed batches. Independent
    /// work can be issued concurrently and completed in any order.
    /// Return results as they become available. Once the pipeline is full,
    /// this worker waits for a completion before issuing more work.
    pub fn step(&mut self) -> VortexResult<ScanWorkerProgress> {
        self.transition(|worker| {
            let mut turn = worker.begin_turn();
            Ok(match worker.poll_turn::<false>(true, &mut turn)? {
                ReadyStep::Compute(ready) => {
                    let mut issued = worker.compute_issuer.issue(ready);
                    issued.handoff(&worker.registration, turn);
                    ScanWorkerProgress::Compute(crate::operator::ComputeWork::scan(issued))
                }
                ReadyStep::Report(progress) => progress,
            })
        })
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
                match worker.poll_turn::<true>(!exec.has_buffered_output(), &mut turn)? {
                    ReadyStep::Report(progress) => {
                        if matches!(progress, ScanWorkerProgress::Batch(_)) {
                            let _ = worker.flush_io_if_dirty();
                            if worker.registration.scheduler.has_formable_io() {
                                exec.kick_io();
                            }
                        }
                        return Ok(progress);
                    }
                    ReadyStep::Compute(work) => {
                        // Do not kick I/O before `UnlockIo` steps that are still gathering
                        // adjacent morsel reads into `self.io_session`.
                        if !work.unlocks_io() && worker.registration.scheduler.has_formable_io() {
                            exec.kick_io();
                        }
                        // Early discard here only happens on cancellation, failure, or
                        // completed row limit (never while collecting `Reduction::InPlace`).
                        if worker.settle_input(exec.before_compute())?.is_none()
                            || !worker.registration.needs_input()
                        {
                            continue;
                        }
                        if let Some(arr) = worker.complete_turn::<true>(execute(work))? {
                            let _ = worker.flush_io_if_dirty();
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
            || !self.pipeline.local().is_empty()
            || !self.ready_batches.is_empty()
            || !self.local_runs.is_empty())
        .then(|| self.registration.frontier.publishing());
        self.pause();
        self.flush_telemetry();
        let preserve_work = self.registration.needs_input();
        if preserve_work {
            self.ready_batches.handoff(&self.registration);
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
            if self.return_pending_work() || returned_any {
                self.registration.frontier.notify_waiters();
            }
        }
        drop(publication);
        self.release_all_slots();
        self.reduction_phase
            .retire(&self.registration.frontier, &mut self.accumulators);
    }
}
