//! Multi-slot sans-IO `Worker` (`poll` / `complete` / `step`) and `WorkerStats` (zero syscalls).
//!
//! `Worker::poll()` runs only cheap metadata/planning transitions and submits coalescable
//! I/O up to the adaptive per-worker `SegmentBudget` cap across multiple active pipeline slots
//! (including `Plan::Lazy` footers, `IoIndex` waves, `Filter -> Project`, and `Plan::List` waves),
//! handing pure-CPU [`crate::scan::ComputeWork`] units back to the host via [`Step::Compute`].

#![allow(clippy::type_complexity)]

#[cfg(test)]
mod tests;

mod admission;
mod dependencies;
mod dispatch;
pub use dependencies::WorkerDependencies;
mod alternative;
mod completion;
mod evidence;
mod expand;
mod filter;
mod folding;
mod kv_cache;
mod lease;
mod node_tasks;
mod opportunity;
mod pending;
mod project;
mod reads;
mod reduction;
mod reduction_output;
use reduction_output::ReductionOutput;
mod retained;
mod unnest_offsets;
mod unnest_project;

use self::kv_cache::ActiveKvLookup;
use super::unnest;

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Waker};

use rustc_hash::FxHashSet;
use smallvec::SmallVec;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::{Chunked, PrimitiveArray};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::bound::lit as bound_lit;
use vortex_session::VortexSession;

use crate::budget::segment_budget::{ConsumerTurn, InputWait, SegmentBudget};
use crate::cache::ScanKvCache;
use crate::compile::dict_pushdown::DictPathPushdownEligibility;
use crate::compile::{
    Blueprint, CompiledConjunct, DictPushdownCompiler, EvidenceEvaluator, IneligibleReason,
};
use crate::host::HostScanTelemetry;
use crate::io::read_batch::InputPull;
use crate::io::read_batch::unclaimed::Claim;
use crate::io::{IoIntent, IoRequest, IoSession, Priority, ReadBatch};
use crate::kernel::{LateMatCostGate, ObjectLatencyProfile};
use crate::morsel::ConjunctEwmaTable;
use crate::plan::{
    AggRequest, Chunking, ColMask, ConjunctSatisfaction, DeleteSource, EvidenceCost,
    EvidenceSource, Field, FieldId, FieldMask, FieldMaskOps, FieldPath, IndexEvidence, IoCx,
    LazyNode, NestedNode, NodeTask, Plan, ReadBuffers, RowSet, ShareId, ZoneBounds, ZoneSelection,
};
use crate::scan::ScanAggState;
use crate::scan::agg::PartialWindow;
use crate::scan::compute::ComputeTask;
use crate::scan::driver::DeliveryBatch;
use crate::scan::planner::expansion::DeleteAction;
use crate::scan::planner::fields::ProjectInput;
use crate::split::WindowedPlan;
use crate::sync::{OrderBuffer, OrderedStep, WaitQueue, WaitRegistration, Waiter};

use super::compute::{
    CachedDictFilter, ComputeKind, ComputeOutcome, ComputeResult, Computed, DecodedOutput,
    DictValuesKey, DriveStep, Issuer, LeaseRuntime, LeaseState, NestedCacheKey, PendingNestedNode,
    PlanPath, ReadGoal, ReadyCompute, Step, WorkerExecutor, col_mask_contains_path, masks_for_plan,
    peel_dict_plan, resolve_path_in_plan,
};
use super::driver::{OutputControl, PriorityOrder, Progress, Work};
use super::frontier::{
    DiscoveryHold, FoldTurn, PartitionRun, RegionContext, RetainedEvidence, SatisfactionVec,
    Selection, Visit,
};
use super::steal::{StealableSlot, WorkerDeque};

use super::planner::Planner;
use super::planner::progress::{EvidenceProgress, RegionDecision};

use super::scheduling::turn::RunScheduler;

/// Per-worker deterministic execution & pruning counters.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkerStats {
    pub yields: u64,
    pub steals: u64,
    pub batches_emitted: u64,
    pub rows_emitted: u64,
    /// Logical filter bytes offered to the low-priority queue during evidence waits.
    pub evidence_prefetch_bytes: u64,
    pub zones_pruned_static: u64,
    pub zones_pruned_dynamic: u64,
    /// Morsels offered filter and payload reads together, before admission.
    pub fused_single_rtt_morsels: u64,
    pub late_mat_morsels: u64,
    pub zones_folded_zero_io: u64,
    pub zones_scanned_fallback: u64,
}

#[derive(Debug)]
struct PreFilterEvidenceTask {
    c_idx: usize,
    bounds: ZoneBounds,
    task: evidence::EvidenceTask,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "PipelineSlot already stores inline payload state for other phases. Keep field waves allocation-free."
)]
enum PendingEvidence {
    Index {
        visit: Visit,
        index: evidence::IndexScope,
        hold: DiscoveryHold,
        task: evidence::EvidenceTask,
    },
    /// Resume at the same filter step after one path probe or a coalesced
    /// wave. Each task identifies its conjunct independently of completion order.
    Fields {
        state: LeaseState,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        carried_bufs: ReadBuffers,
        tasks: SmallVec<[PreFilterEvidenceTask; 1]>,
    },
}

#[derive(Clone, Debug)]
pub(super) struct UnnestElemZonesTaskArgs {
    pub(super) elem_rows: RowSet,
    pub(super) elem_conjuncts: Vec<CompiledConjunct>,
    pub(super) session: VortexSession,
}

/// Only an independent open can race other work without binding a query.
/// A cache entry belongs to a specific expansion, never to an open.
#[derive(Debug)]
enum LazyStep {
    Metadata,
    Prefetch,
    Expand(Option<super::compute::PendingResultCacheMeta>),
}

#[derive(Debug)]
enum PendingNode {
    Delete {
        visit: Visit,
        hold: DiscoveryHold,
        task: NodeTask<RowSet>,
    },
    Lazy {
        visit: Visit,
        hold: DiscoveryHold,
        step: LazyStep,
        task: NodeTask<Arc<Plan>>,
    },
    LeaseNested {
        state: LeaseState,
        carried_bufs: ReadBuffers,
        tasks: Vec<(NestedCacheKey, NodeTask<ArrayRef>)>,
        phase: LeasePhase,
    },
    NestedFilter {
        generation: Option<u64>,
        state: LeaseState,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        eval_rows: RowSet,
        is_partial: bool,
        carried_bufs: ReadBuffers,
        task: NodeTask<Option<RowSet>>,
    },
    UnnestElemZones {
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        carried_bufs: ReadBuffers,
        task: NodeTask<(RowSet, u64)>,
    },
}

#[derive(Debug)]
enum LeasePhase {
    Filter {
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
        kv_store_meta: Option<super::compute::PendingResultCacheMeta>,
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
    Project(ProjectInput),
}

#[derive(Debug)]
pub(crate) struct PendingIo {
    pub(crate) state: LeaseState,
    phase: LeasePhase,
    pub(crate) batch: ReadBatch,
    carried_bufs: ReadBuffers,
}

/// Transfer live operations intact, including read batches, delivery cursors,
/// proofs and grants. Their next poll registers the receiving worker's waker.
#[derive(Debug)]
pub(super) struct Handoff {
    slots: Vec<PipelineSlot>,
    fold: Option<ScanAggState>,
}

/// One active in-flight pipeline slot on a [`Worker`].
#[derive(Debug)]
enum PipelineSlot {
    /// A multi-page interval must reach the ordered head before reading elements.
    AwaitHead(Box<unnest_offsets::PagedLease>),
    PendingIo {
        pending: PendingIo,
        est_bytes: usize,
    },
    PendingEvidence {
        pending: PendingEvidence,
        est_bytes: usize,
    },
    PendingNode {
        pending: PendingNode,
        est_bytes: usize,
    },
    PendingKv {
        pending: ActiveKvLookup,
        est_bytes: usize,
    },
    ReadyCompute {
        work: ReadyCompute,
        est_bytes: usize,
    },
}

impl PipelineSlot {
    #[inline]
    fn est_bytes(&self) -> usize {
        match self {
            Self::AwaitHead(page) => page.bufs.total_bytes(),
            Self::PendingIo { est_bytes, .. }
            | Self::PendingEvidence { est_bytes, .. }
            | Self::PendingNode { est_bytes, .. }
            | Self::PendingKv { est_bytes, .. }
            | Self::ReadyCompute { est_bytes, .. } => *est_bytes,
        }
    }

    #[inline]
    fn is_pending(&self) -> bool {
        !matches!(self, Self::ReadyCompute { .. })
    }

    #[inline]
    fn is_ready_unlock(&self) -> bool {
        matches!(self, Self::ReadyCompute { work, .. } if work.unlocks_io())
    }

    #[inline]
    fn is_scout_lazy(&self) -> bool {
        matches!(
            self,
            Self::PendingNode {
                pending: PendingNode::Lazy { .. },
                ..
            }
        ) || matches!(
            self,
            Self::PendingKv {
                pending,
                ..
            } if pending.is_scout_lazy()
        )
    }
}

pub(crate) static WORKER_SESSION: LazyLock<VortexSession> =
    LazyLock::new(|| EvidenceEvaluator::default_session().clone());

// Only actual dependencies can arm a storage pull. A cooperative
// continuation owns runnable input until the host drives or pauses it.
enum Suspension {
    Continue(ConsumerTurn),
    Park {
        _registrations: SmallVec<[WaitRegistration; 4]>,
        wait: Option<Arc<InputWait>>,
    },
}

/// Multi-slot sans-IO scan worker with deterministic RAII `Drop`.
pub struct Worker {
    shared: Arc<Work>,
    deque: Arc<WorkerDeque>,
    steal_victim_hint: usize,
    /// The compiled query shared by execution and lazy expansion.
    planner: Planner,
    /// The plan's root, when lazy: the one node that gets the request's deletes.
    root: Option<Arc<dyn LazyNode>>,
    /// A local bound cannot justify reordering outside this domain.
    reduction_row_count: Option<u64>,
    io_session: IoSession,
    io_dirty: bool,
    scheduling: RunScheduler,
    flushed_telemetry: HostScanTelemetry,
    slots: Vec<PipelineSlot>,
    wake_queue: Arc<WaitQueue>,
    suspension: Option<Suspension>,
    input_pull: Option<Arc<InputPull>>,
    /// LIFO stack of claimed `PartitionRun`s: top is the deepest active run (e.g. current file's
    /// chunks for DFS low-memory execution); bottom is the outer run (e.g. multi-file `Lazy`
    /// table list, enabling 1-ahead footer overlap without losing DFS locality).
    local_runs: Vec<Arc<PartitionRun>>,
    ready_batches: VecDeque<ArrayRef>,
    stats: WorkerStats,
    issuer: Issuer,
    fold_turn: FoldTurn,
    reduction: ReductionOutput,
    agg_state: ScanAggState,
    exec_ctx: ExecutionCtx,
    priority_order: Option<PriorityOrder>,
    chunking: Chunking,
    evidence_policy: super::EvidencePolicy,
    late_mat_gate: LateMatCostGate,
    kv_cache: Option<Arc<ScanKvCache>>,
    max_concurrent_lazy_scouts: usize,
}

impl fmt::Debug for Worker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Worker")
            .field("slots", &self.slots.len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl Worker {
    /// Attach worker-local slots, dynamic proofs and pending operations to one execution.
    #[must_use]
    pub(in crate::scan) fn bind(
        work: &Arc<Work>,
        priority_order: Option<PriorityOrder>,
        root: &Plan,
    ) -> Self {
        let blueprint = work.request.blueprint();
        let session = work.request.session().clone();
        let worker_idx = work.active_workers.fetch_add(1, Ordering::AcqRel);
        let deque = work.steal_pool.register();
        let io_session = work.io_scope.session();
        let wake_queue = Arc::new(WaitQueue::new());
        let mut exec_ctx = ExecutionCtx::new(session.clone());
        let planner = Planner::new(Arc::clone(&work.request), &session, &mut exec_ctx);
        Self {
            shared: Arc::clone(work),
            deque,
            steal_victim_hint: worker_idx.wrapping_add(1),
            root: match root {
                Plan::Lazy(lazy) => Some(Arc::clone(lazy)),
                _ => None,
            },
            reduction_row_count: if planner.ordered_reduction {
                root.row_domain().exact_count()
            } else {
                None
            },
            issuer: Issuer::new(work),
            fold_turn: if planner.ordered_reduction {
                FoldTurn::AwaitOwner
            } else if blueprint.is_aggregate() {
                FoldTurn::Independent { contributed: false }
            } else {
                FoldTurn::Bypass
            },
            planner,
            io_session,
            io_dirty: false,
            scheduling: RunScheduler::default(),
            flushed_telemetry: HostScanTelemetry::default(),
            slots: Vec::with_capacity(4),
            wake_queue,
            suspension: None,
            input_pull: work
                .scheduler
                .budget()
                .and_then(SegmentBudget::accountant)
                .map(|_| Arc::new(InputPull::default())),
            local_runs: Vec::with_capacity(2),
            ready_batches: VecDeque::new(),
            stats: WorkerStats::default(),
            reduction: ReductionOutput::new(blueprint, work.partials.clone()),
            agg_state: ScanAggState::new(blueprint.aggregates()),
            exec_ctx,
            priority_order,
            chunking: work.options.chunking,
            late_mat_gate: work.options.late_mat_gate,
            evidence_policy: work.options.evidence_policy,
            kv_cache: work.options.kv_cache.clone(),
            max_concurrent_lazy_scouts: work.options.max_concurrent_lazy_scouts,
        }
    }

    pub(super) fn refresh_all_dynamic_proofs(&mut self) {
        self.planner.refresh(
            self.shared.request.session(),
            &mut self.exec_ctx,
            |idx, generation| {
                self.shared.bindings.ewma.advance_dyn_gen(idx, generation);
            },
        );
    }

    pub(super) fn resolve_dynamic_snapshots_on_lease(&mut self, state: &mut LeaseState) -> bool {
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
                        if let Some(slot) = state.satisfaction.get_mut(c_idx)
                            && !slot.is_all()
                        {
                            *slot = ConjunctSatisfaction::AllAtGen(cached.dyn_gen);
                        }
                    }
                    Some(false) | None => {
                        self.shared
                            .bindings
                            .ewma
                            .record(c_idx, 0, state.lease.live_rows.len(), 0);
                        self.shared.bindings.ewma.record_dynamic_selectivity(
                            c_idx,
                            cached.dyn_gen,
                            0,
                        );
                        self.shared.output.mark_pruned(state.lease.row_range());
                        return false;
                    }
                }
            }
        }
        true
    }

    #[inline]
    fn lease_runtime(&self) -> LeaseRuntime {
        LeaseRuntime {
            bindings: Arc::clone(&self.shared.bindings),
            conjunct_dyn_gens: self.planner.current_dyn_gens_arc(),
        }
    }

    #[inline]
    fn ensure_satisfaction_len(&self, sat: &mut SatisfactionVec) {
        let want = self.planner.request.blueprint().conjuncts.len();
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
            zones_pruned_static: self.stats.zones_pruned_static,
            zones_pruned_dynamic: self.stats.zones_pruned_dynamic,
            rows_emitted: self.stats.rows_emitted,
            fused_single_rtt_morsels: self.stats.fused_single_rtt_morsels,
            late_mat_morsels: self.stats.late_mat_morsels,
            cancelled_early: false,
            zones_folded_zero_io: self.stats.zones_folded_zero_io,
            zones_scanned_fallback: self.stats.zones_scanned_fallback,
        };
        self.shared
            .telemetry
            .record_delta(&self.flushed_telemetry, &cur);
        self.flushed_telemetry = cur;
    }

    #[inline]
    fn is_past_limit_cutoff(&self, row_start: u64) -> bool {
        if self.planner.request.blueprint().is_unnest() {
            // Under `Emit::Unnest`, parent row ordinals do not 1:1 bound unnested output rows
            // (early parent rows can unnest to 0 rows), so disable speculative parent cutoff.
            return self.shared.output.is_done();
        }
        self.shared.output.is_past_limit_cutoff(row_start)
    }

    #[inline]
    fn unnest_chunk_max_rows(&self) -> usize {
        match self.chunking {
            Chunking::Aligned { max_rows } => max_rows.max(1),
            Chunking::Unaligned { target_rows } => target_rows.max(1),
        }
    }

    fn stage_unordered(&mut self, arr: ArrayRef) -> VortexResult<()> {
        if self.planner.request.blueprint().is_unnest() {
            if let Some(chunked) = arr.as_opt::<Chunked>() {
                for sub_chunk in chunked.chunks() {
                    self.stage_unordered(sub_chunk.clone())?;
                }
                return Ok(());
            }
            let max_rows = self.unnest_chunk_max_rows();
            if arr.len() > max_rows {
                for start in (0..arr.len()).step_by(max_rows) {
                    let end = start.saturating_add(max_rows).min(arr.len());
                    let sub =
                        super::unnest::slice_unnest_batch(&arr, start..end, &mut self.exec_ctx)?;
                    self.ready_batches.push_back(sub);
                }
                return Ok(());
            }
        }
        self.push_ready_batch(arr);
        Ok(())
    }

    #[inline]
    fn is_pioneer(&self, row_start: u64) -> bool {
        self.shared.output.is_pioneer(row_start)
    }

    #[inline]
    fn has_ready_unlock(&self) -> bool {
        self.slots.iter().any(PipelineSlot::is_ready_unlock)
            || self.deque.summary().has_ready_unlock
    }

    #[inline]
    fn flush_io_if_dirty(&mut self) -> bool {
        if self.io_dirty {
            self.io_dirty = false;
            self.shared.io_scope.flush(&mut self.io_session);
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
        &self.shared.bindings.ewma
    }

    /// Returns a snapshot of `WorkerStats`.
    #[must_use]
    pub fn stats(&self) -> WorkerStats {
        self.stats
    }

    /// Returns the worker's accumulated pushdown aggregate state.
    #[must_use]
    pub fn agg_state(&self) -> &crate::scan::ScanAggState {
        &self.agg_state
    }

    /// Collect this worker's partial exactly once after `Done`. Earlier
    /// retirement transfers the contribution inside the scan. Collecting
    /// an unfinished prefix could split a checked sum across an overflow.
    pub fn take_agg_state(&mut self) -> VortexResult<ScanAggState> {
        if self.shared.cancelled() {
            if let Some(err) = self.shared.failure() {
                return Err(err);
            }
            vortex_error::vortex_bail!("cannot collect an incomplete reduction after cancellation");
        }
        if self.reduction.window().is_some() {
            vortex_error::vortex_bail!("streamed partials are collected through output batches");
        }
        self.fold_turn.collect()?;
        Ok(std::mem::take(&mut self.agg_state))
    }

    /// Finalize the completed worker's partial instead of merging it in the host.
    pub fn finish_aggregates(&mut self) -> VortexResult<Vec<Scalar>> {
        self.take_agg_state()?.finish()
    }

    #[inline]
    fn push_ready_compute(&mut self, work: ReadyCompute, est_bytes: usize) {
        if self.slots.is_empty() {
            self.slots
                .push(PipelineSlot::ReadyCompute { work, est_bytes });
        } else {
            self.deque
                .push_back(StealableSlot::ReadyCompute { work, est_bytes });
        }
    }

    #[inline]
    fn push_pending_io(&mut self, pending: PendingIo, est_bytes: usize) {
        if est_bytes > 0 {
            self.scheduling.last_bytes = est_bytes;
        }
        if self.slots.is_empty() {
            self.slots
                .push(PipelineSlot::PendingIo { pending, est_bytes });
        } else {
            self.deque.push_back(StealableSlot::PendingIo {
                pool_wake: None,
                pending: Box::new(pending),
                est_bytes,
            });
        }
    }

    fn release_all_slots(&mut self) {
        self.ready_batches.clear();
        self.local_runs.clear();
        self.slots.clear();
        self.deque.clear();
        self.io_dirty = false;
        self.scheduling = RunScheduler::default();
    }

    #[inline]
    pub(super) fn push_ready_batch(&mut self, batch: ArrayRef) {
        if !batch.is_empty() {
            self.ready_batches.push_back(batch);
        }
    }

    fn in_delivery_order(&self, arr: ArrayRef) -> VortexResult<ArrayRef> {
        if self.shared.output.is_reverse_rows() && arr.len() > 1 {
            arr.take(PrimitiveArray::from_iter((0..arr.len() as u64).rev()).into_array())
        } else {
            Ok(arr)
        }
    }

    pub(super) fn stage_folded_batch(
        &mut self,
        row_range: Range<u64>,
        arr: ArrayRef,
    ) -> VortexResult<()> {
        if arr.is_empty() {
            self.shared.output.mark_pruned(row_range);
            return Ok(());
        }
        if let Some(buffer) = self.shared.output.order_buffer() {
            self.publish_ordered(buffer, row_range, arr, true)
        } else {
            self.stage_unordered(arr)
        }
    }

    fn publish_ordered(
        &self,
        buffer: &OrderBuffer<DeliveryBatch>,
        range: Range<u64>,
        arr: ArrayRef,
        terminal: bool,
    ) -> VortexResult<()> {
        if arr.is_empty() {
            if terminal {
                buffer.guard(range).emit_empty();
            }
            return Ok(());
        }
        let array = self.in_delivery_order(arr)?;
        let rows = array.len() as u64;
        let payload = if self.planner.request.blueprint().is_unnest() {
            DeliveryBatch::Page {
                array,
                offset: 0,
                terminal,
            }
        } else {
            debug_assert!(terminal);
            DeliveryBatch::Whole(array)
        };
        buffer.guard(range).emit(rows, payload);
        Ok(())
    }

    fn abort_early(&mut self) {
        self.end_park();
        self.issuer.stop();
        let had_remaining = !self.shared.frontier.is_exhausted()
            || self.local_runs.iter().any(|r| r.cursor.remaining() > 0)
            || !self.slots.is_empty()
            || !self.deque.is_empty();
        self.shared.needs_input();
        if had_remaining {
            self.shared.telemetry.mark_cancelled_early();
        }
        self.release_all_slots();
    }

    /// Non-blocking planning step: advances metadata, `Plan::Lazy` footers, `EvidenceSource`
    /// waves, and multi-lease I/O submission up to the adaptive per-worker `SegmentBudget` cap,
    /// returning the highest-priority ready `Batch`, `Compute(ComputeWork)`, `Blocked(Waiter)`,
    /// or `Done`.
    /// A cooperative turn boundary is reported as an immediately ready waiter.
    /// Hosts using `drive` receive an explicit `DriveStep::Yield`.
    pub fn poll(&mut self) -> VortexResult<Step> {
        let turn = self.begin_turn();
        let mut step = self
            .poll_turn(true)?
            .unwrap_or_else(|| Step::Blocked(Waiter::ready()));
        if let Step::Compute(work) = &mut step {
            self.issuer.handoff(work, turn);
        }
        Ok(step)
    }

    // Acquire before disarming a resumed wait. One turn spans all inline
    // continuations, including filter-to-decode and pre-output lookahead.
    fn begin_turn(&mut self) -> Option<ConsumerTurn> {
        if let Some(Suspension::Continue(turn)) = self
            .suspension
            .take_if(|s| matches!(s, Suspension::Continue(_)))
        {
            return Some(turn);
        }

        self.shared
            .scheduler
            .budget()
            .and_then(SegmentBudget::consumer_turn)
    }

    fn poll_turn(&mut self, await_input: bool) -> VortexResult<Option<Step>> {
        self.end_park();
        let mut step = if !self.shared.needs_input() {
            None
        } else if self.fold_turn == FoldTurn::Driving && self.issuer.pending() {
            self.wait_for_compute()
        } else if let Some(step) = self
            .fold_turn
            .before_poll(&self.shared.frontier, &mut self.agg_state)
        {
            match step {
                Step::Blocked(turnover) => self
                    .park_on(self.wake_queue.waiter(), [turnover])
                    .map(Step::Blocked),
                done => Some(done),
            }
        } else {
            let polled = self.poll_inner();
            let mut step = self.settle_input(polled)?.flatten();
            if matches!(step, Some(Step::Done)) {
                if self.issuer.pending() {
                    step = self.wait_for_compute();
                } else {
                    self.fold_turn.finish(&self.shared.frontier);
                }
            }
            step
        };
        if await_input
            && matches!(step, Some(Step::Blocked(_)))
            && let (
                Some(pull),
                Some(Suspension::Park {
                    wait: Some(wait), ..
                }),
            ) = (&self.input_pull, &self.suspension)
        {
            pull.park(Arc::clone(wait));
            if self.deque.flags().2
                || self
                    .slots
                    .iter()
                    .any(|s| matches!(s, PipelineSlot::PendingIo { .. }))
            {
                self.shared.scheduler.notify_driver();
            }
        }
        if !matches!(step, Some(Step::Batch(_))) && !self.shared.needs_input() {
            drop(step);
            step = Some(self.drain_committed()?);
        }
        if let Some(Step::Batch(arr)) = step {
            return Ok(Some(
                self.finish_batch(arr)?.map_or(Step::Done, Step::Batch),
            ));
        }
        if matches!(step, Some(Step::Done)) {
            self.flush_telemetry();
        }
        Ok(step)
    }

    fn drain_committed(&mut self) -> VortexResult<Step> {
        self.abort_early();
        if let Some(err) = self.shared.failure() {
            return Err(err);
        }
        if !self.shared.cancelled()
            && let Some(batch) = self.try_pop_ordered_batch()?
        {
            return Ok(Step::Batch(batch));
        }
        Ok(Step::Done)
    }

    // Arm the same wake queue used for I/O parks. Completing host work
    // can make progress even when the worker is blocked on another input.
    fn wait_for_compute(&mut self) -> Option<Step> {
        let waiter = self.wake_queue.waiter();
        let frontier = &self.shared.frontier;
        let shared = frontier.waiter_at(frontier.epoch());
        if !self.shared.needs_input() {
            return Some(Step::Done);
        }
        self.park_on(waiter, [shared]).map(Step::Blocked)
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
            .shared
            .scheduler
            .budget()
            .filter(|_| self.input_pull.is_some())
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
            // Once this wait is signalled, an idle peer can take over
            // even if the host drops its pending pull without resuming.
            if self.deque.flags().2 {
                pending.push(host.register_scoped(self.shared.steal_pool.adoption_waker())?);
            }
            host
        } else {
            local
        };
        for waiter in dependencies {
            pending.push(waiter.register_scoped(bridge.clone())?);
        }
        for slot in &self.slots {
            if let PipelineSlot::PendingIo { pending: io, .. } = slot {
                if io.batch.is_ready() && self.await_delivery_head(io) {
                    continue;
                }
                pending.push(io.batch.waiter()?.register_scoped(bridge.clone())?);
            }
        }
        if host.has_advanced() {
            return None;
        }
        debug_assert!(self.suspension.is_none());
        self.suspension = Some(Suspension::Park {
            _registrations: pending,
            wait,
        });
        Some(host)
    }

    /// Withdraw a pending wait when the host returns buffered output
    /// instead of awaiting this worker. The next poll rechecks all inputs.
    pub fn pause(&mut self) {
        self.end_park();
        if self.input_pull.is_some() && self.deque.flags().2 {
            self.shared.steal_pool.notify_all();
        }
    }

    fn end_park(&mut self) {
        if let Some(Suspension::Park {
            _registrations,
            wait,
        }) = self.suspension.take()
        {
            drop(_registrations);
            if let Some(pull) = &self.input_pull {
                pull.pause();
            }
            if let Some(wait) = wait {
                wait.invalidate();
            } else {
                self.wake_queue.notify_all();
            }
        }
    }

    fn continue_compute(&mut self, turn: Option<ConsumerTurn>) {
        if let Some(turn) = turn
            && (self
                .slots
                .iter()
                .any(|s| matches!(s, PipelineSlot::ReadyCompute { .. }))
                || {
                    let (unlock, emit, _) = self.deque.flags();
                    unlock || emit
                })
        {
            debug_assert!(self.suspension.is_none());
            self.suspension = Some(Suspension::Continue(turn));
        }
    }

    /// A failed input operation can race successful LIMIT or cancellation.
    /// Delivery errors are latched at the claim and always survive input closure.
    fn settle_input<T>(&mut self, result: VortexResult<T>) -> VortexResult<Option<T>> {
        match result {
            Ok(value) => Ok(Some(value)),
            Err(error) => {
                self.shared.fail_input(error);
                self.flush_telemetry();
                self.abort_early();
                self.shared.failure().map_or(Ok(None), Err)
            }
        }
    }

    fn finish_batch(&mut self, batch: ArrayRef) -> VortexResult<Option<ArrayRef>> {
        if self.shared.needs_input() {
            let lookahead = self.stage_pre_batch_lookahead();
            self.settle_input(lookahead)?;
        }
        if !self.shared.needs_input() {
            self.abort_early();
            if self.shared.cancelled() {
                return self.shared.failure().map_or(Ok(None), Err);
            }
        }
        self.pause();
        self.stats.batches_emitted += 1;
        self.stats.rows_emitted = self.stats.rows_emitted.saturating_add(batch.len() as u64);
        self.flush_telemetry();
        Ok(Some(batch))
    }

    /// Return a [`ComputeResult`] to the worker that issued its computation.
    ///
    /// Returns `Ok(Some(batch))` immediately if it produced a ready output batch, or `Ok(None)`
    /// if it narrowed a filter, resolved list offsets, folded an aggregate, or buffered into
    /// `OrderBuffer`. Any follow-up or pre-batch lookahead I/O wave is staged and flushed into
    /// `IoScheduler` before returning so downstream operators overlap CPU with next-wave I/O!
    pub fn complete(&mut self, result: ComputeResult) -> VortexResult<Option<ArrayRef>> {
        let turn = self.begin_turn();
        let out = self.complete_turn(result)?;
        if out.is_none() {
            self.continue_compute(turn);
        }
        Ok(out)
    }

    fn complete_turn(&mut self, result: ComputeResult) -> VortexResult<Option<ArrayRef>> {
        let (result, _turn) = self.issuer.accept(result)?;
        self.end_park();
        if !self.shared.needs_input() {
            self.abort_early();
            return self.shared.failure().map_or(Ok(None), Err);
        }
        let completed = self.complete_inner(result);
        let out = self.settle_input(completed)?.flatten();
        if self.shared.needs_input() {
            self.flush_io_if_dirty();
        }
        self.wake_queue.notify_all();
        if let Some(batch) = out {
            self.finish_batch(batch)
        } else if !self.shared.needs_input() {
            self.abort_early();
            self.shared.failure().map_or(Ok(None), Err)
        } else {
            Ok(None)
        }
    }

    /// Refills and flushes the next lookahead I/O wave right before returning an output batch when
    /// no background wave is currently in flight (skipping row-limit scans or pure in-memory
    /// zero-I/O mocks), overlapping next-chunk reads with downstream CPU even on dynamic-filter scans.
    fn stage_pre_batch_lookahead(&mut self) -> VortexResult<()> {
        if self.reduction.window().is_some()
            || self.shared.cancelled()
            || self.shared.output.is_done()
            || self.shared.output.has_row_limit()
            || (self.scheduling.coalesce_bytes.is_none()
                && !self.shared.frontier.has_discovery()
                && !self.shared.frontier.has_lazy_prefix()
                && !self.local_runs.iter().any(|r| r.is_lazy_parent))
        {
            let _ = self.flush_io_if_dirty();
            return Ok(());
        }
        let has_pending = self.slots.iter().any(PipelineSlot::is_pending) || self.deque.flags().2;
        if !has_pending && !self.has_ready_unlock() {
            let mut fuel = dispatch::PLANNING_QUANTUM;
            let _ = self.advance_regions(&mut fuel)?;
        }
        let _ = self.flush_io_if_dirty();
        Ok(())
    }

    /// Drives the worker through planning, automatic opportunistic I/O kicks, and CPU compute
    /// until an output [`DriveStep::Batch`], [`DriveStep::Blocked`], or [`DriveStep::Done`] is
    /// reached.
    ///
    /// Guarantees `exec.kick_io()` is called right before every [`crate::scan::ComputeWork`] (overlapping
    /// staged lookahead I/O with CPU decode) and whenever a batch returns with formable reads,
    /// leaving host engines with zero state-machine discretion.
    pub fn drive(
        &mut self,
        exec_ctx: &mut ExecutionCtx,
        exec: &mut impl WorkerExecutor,
    ) -> VortexResult<DriveStep> {
        let turn = self.begin_turn();
        let mut remaining = exec.compute_budget().max(1);
        loop {
            let Some(step) = self.poll_turn(!exec.has_buffered_output())? else {
                return Ok(DriveStep::Yield);
            };
            match step {
                Step::Batch(arr) => {
                    if self.shared.scheduler.has_formable_io() {
                        exec.kick_io();
                    }
                    return Ok(DriveStep::Batch(arr));
                }
                Step::Compute(work) => {
                    if self.shared.scheduler.has_formable_io() {
                        exec.kick_io();
                    }
                    if self.settle_input(exec.before_compute())?.is_none()
                        || !self.shared.needs_input()
                    {
                        continue;
                    }
                    let Some(res) = self.settle_input(work.execute_with(exec_ctx))? else {
                        continue;
                    };
                    if let Some(arr) = self.complete_turn(res)? {
                        if self.shared.scheduler.has_formable_io() {
                            exec.kick_io();
                        }
                        return Ok(DriveStep::Batch(arr));
                    }
                    remaining -= 1;
                    if remaining == 0 {
                        let _ = self.flush_io_if_dirty();
                        self.continue_compute(turn);
                        return Ok(DriveStep::Yield);
                    }
                }
                Step::Blocked(waiter) => return Ok(DriveStep::Blocked(waiter)),
                Step::Done => return Ok(DriveStep::Done),
            }
        }
    }

    /// Convenience wrapper running one `poll` + inline `ComputeWork::execute_with` + `complete`
    /// step for simple synchronous callers and tests.
    pub fn step(&mut self) -> VortexResult<Progress> {
        let turn = self.begin_turn();
        let Some(step) = self.poll_turn(true)? else {
            return Ok(Progress::Yield);
        };
        match step {
            Step::Batch(arr) => Ok(Progress::Batch(arr)),
            Step::Compute(work) => {
                let mut ctx = ExecutionCtx::new(self.shared.request.session().clone());
                let Some(res) = self.settle_input(work.execute_with(&mut ctx))? else {
                    return Ok(Progress::Yield);
                };
                match self.complete_turn(res)? {
                    Some(arr) => Ok(Progress::Batch(arr)),
                    None => {
                        self.stats.yields += 1;
                        self.continue_compute(turn);
                        Ok(Progress::Yield)
                    }
                }
            }
            Step::Blocked(waiter) => Ok(Progress::Blocked(waiter)),
            Step::Done => Ok(Progress::Done),
        }
    }

    fn poll_inner(&mut self) -> VortexResult<Option<Step>> {
        let mut fuel = dispatch::PLANNING_QUANTUM;
        self.agg_state.check_valid()?;

        loop {
            // A format can self-wake until the host drives a read. Bound
            // retries as well as admissions with the same turn budget.
            if fuel == 0 {
                self.flush_io_if_dirty();
                return Ok(None);
            }
            fuel -= 1;
            if !self.shared.needs_input() {
                return Ok(None);
            }
            if let Some(batch) = self.pop_ready_batch()? {
                return Ok(Some(Step::Batch(batch)));
            }

            // 1. Snapshot worker + steal-pool wake epochs BEFORE polling/admitting slots so any
            //    concurrent `PendingNode`, `PendingEvidence`, or stealable `PendingIo` completion
            //    is guaranteed to advance them, then poll all active slots + own deque.
            let wake_epoch = self.wake_queue.epoch();
            let steal_epoch = self.shared.steal_pool.epoch();
            // A peer can complete the current prefix with a tombstone.
            // Observe its epoch before polling parked pages and inspecting output.
            let prefix_waiter = self
                .shared
                .output
                .order_buffer()
                .filter(|_| self.input_pull.is_some() || self.shared.frontier.uses_prefix())
                .map(|ob| ob.progress_waiter());

            let polled_progress = self.poll_slots()?;
            if self.scheduling.background() {
                self.scheduling.completed(
                    self.pipeline(),
                    self.resources(),
                    self.shared.output.has_row_limit(),
                );
            }

            // 2. Drain any zero-I/O folded batches or ready contiguous `OrderBuffer` batches before extra planning.
            if let Some(batch) = self.pop_ready_batch()? {
                return Ok(Some(Step::Batch(batch)));
            }
            if let Some(batch) = self.try_pop_ordered_batch()? {
                return Ok(Some(Step::Batch(batch)));
            }
            if self.shared.output.is_done() {
                self.abort_early();
                return Ok(Some(Step::Done));
            }

            // 3. If idle locally, steal already-ready in-RAM work (`UnlockIo` > `EmitBatch` >
            //    completed `PendingIo`) from peer deques BEFORE bisect-stealing unstarted
            //    `PartitionRun` chunks — draining `SegmentBudget` RAM and eliminating stragglers.
            if (self.slots.iter().all(PipelineSlot::is_pending) && !self.deque.has_any_ready())
                && let Some(stolen) = self
                    .shared
                    .steal_pool
                    .try_steal(&self.deque, &mut self.steal_victim_hint)
            {
                self.stats.steals += 1;
                match stolen {
                    StealableSlot::ReadyCompute { work, .. } => {
                        let Some(work) = self.try_revalidate_ready_compute(work)? else {
                            let _ = self.flush_io_if_dirty();
                            continue;
                        };
                        return Ok(Some(Step::Compute(self.issuer.issue(work))));
                    }
                    StealableSlot::PendingIo {
                        pending, est_bytes, ..
                    } => {
                        if let Some(pull) = &self.input_pull {
                            pending.batch.handoff(pull);
                        }
                        self.accept_ready_io(*pending, est_bytes)?;
                        let _ = self.flush_io_if_dirty();
                        continue;
                    }
                    StealableSlot::BenchDummy { .. } => {
                        unreachable!("BenchDummy is only used in BenchStealPool");
                    }
                }
            }

            // 4. Snapshot before checking returned operations or discovering work.
            let frontier_epoch = self.shared.frontier.epoch();
            if let Some(batch) = self.pop_ready_batch()? {
                return Ok(Some(Step::Batch(batch)));
            }
            if let Some(Handoff { mut slots, fold }) = self.shared.frontier.take_pending() {
                if let Some(pull) = &self.input_pull {
                    for slot in &slots {
                        if let PipelineSlot::PendingIo { pending, .. } = slot {
                            pending.batch.handoff(pull);
                        }
                    }
                }
                self.slots.append(&mut slots);
                if let Some(fold) = fold {
                    self.resume_partial(fold)?;
                }
                continue;
            }

            // 5. Unified planner = stealable lookahead: admit demand + budget-bounded lookahead
            //    slots into our stealable `WorkerDeque` (including 1-ahead `Plan::Lazy` footer
            //    overlap) and flush ONCE so `IoScheduler` coalesces the entire wave.
            //    Publish resolved demand promptly whenever `io_dirty` is set, coalescing
            //    what is already available without waiting for unrelated `UnlockIo` compute.
            let admitted = self.advance_regions(&mut fuel)?;
            let flushed = self.flush_io_if_dirty();
            if self.scheduling.stopped == Some(super::AdmissionStop::PublishReads) {
                return Ok(None);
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
                return Ok(Some(Step::Compute(self.issuer.issue(work))));
            }

            if self.flush_io_if_dirty() {
                continue;
            }

            if polled_progress || admitted {
                continue;
            }

            // 7. All active local / deque slots are blocked on I/O/async, or all are empty.
            if !self.slots.is_empty() || !self.deque.is_empty() {
                if let Some(waiter) = self.build_blocked_waiter(
                    self.wake_queue.waiter_at(wake_epoch),
                    self.shared.steal_pool.waiter_at(steal_epoch),
                    frontier_epoch,
                    prefix_waiter.as_ref(),
                ) {
                    self.scheduling.stalled(self.resources());
                    self.reconsider_evidence();
                    return Ok(Some(Step::Blocked(waiter)));
                }
                // A slot's waiter advanced concurrently while registering; loop immediately!
                continue;
            }

            // A short, nonblocking probe is enough while local work exists.
            // Sleeping requires a stable check of *every* victim and its epoch.
            if self
                .shared
                .steal_pool
                .ready_peer(&self.deque, &mut self.steal_victim_hint)
            {
                continue;
            }
            if let Some(pull) = &self.input_pull
                && let Some((pending, est_bytes)) = self.shared.steal_pool.adopt_idle(&self.deque)
            {
                pending.batch.handoff(pull);
                self.stats.steals += 1;
                self.slots
                    .push(PipelineSlot::PendingIo { pending, est_bytes });
                continue;
            }
            let steal_waiter = self.shared.steal_pool.waiter_at(steal_epoch);
            if let Some(ob) = self.shared.output.order_buffer().cloned() {
                match self.pop_ordered(&ob)? {
                    OrderedStep::Batch { payload, .. } => return Ok(Some(Step::Batch(payload))),
                    OrderedStep::Blocked(waiter) => {
                        let wake_waiter = self.wake_queue.waiter_at(wake_epoch);
                        if prefix_waiter.as_ref().is_some_and(Waiter::has_advanced) {
                            continue;
                        }
                        // A retiring peer may transfer an outstanding footer
                        // without advancing the ordered output boundary.
                        let frontier = self.shared.frontier.waiter_at(frontier_epoch);
                        if let Some(wait) =
                            self.park_on(wake_waiter, [waiter, steal_waiter, frontier])
                        {
                            return Ok(Some(Step::Blocked(wait)));
                        }
                        continue;
                    }
                    OrderedStep::Done => return Ok(Some(Step::Done)),
                }
            }

            if !self.shared.needs_input() {
                self.abort_early();
                return Ok(Some(Step::Done));
            }
            if self.shared.steal_pool.total_len() == 0
                && self.shared.frontier.is_exhausted()
                && !steal_waiter.has_advanced()
            {
                return Ok(Some(Step::Done));
            }
            let wake_waiter = self.wake_queue.waiter_at(wake_epoch);
            let frontier = self.shared.frontier.waiter_at(frontier_epoch);
            if let Some(wait) = self.park_on(wake_waiter, [steal_waiter, frontier]) {
                return Ok(Some(Step::Blocked(wait)));
            }
        }
    }

    fn complete_inner(&mut self, result: Computed) -> VortexResult<Option<ArrayRef>> {
        match *result.outcome {
            ComputeOutcome::Partial { batch, next } => {
                if let Some((work, est_bytes)) = next {
                    // Retain the continuation locally until the consumer
                    // requests more. Worker handoff transfers the same slot.
                    self.slots
                        .push(PipelineSlot::ReadyCompute { work, est_bytes });
                }
                Ok(Some(batch))
            }
            ComputeOutcome::Pruned {
                row_range,
                kv_empty_filter,
                result_cache,
            } => {
                if let Some(meta) = kv_empty_filter {
                    self.maybe_enqueue_filter_bitmap_write(meta, RowSet::empty());
                }
                if let Some(rc) = result_cache {
                    self.maybe_enqueue_empty_result_cache(rc);
                }
                self.shared.output.mark_pruned(row_range);
                Ok(None)
            }
            ComputeOutcome::FilterStep {
                mut state,
                order,
                next_step,
                active_rows,
                bufs,
                kv_filter_bitmap,
            } => {
                if let Some((meta, matched_rows)) = kv_filter_bitmap {
                    self.maybe_enqueue_filter_bitmap_write(meta, matched_rows);
                }
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    state.lease.live_rows = active_rows;
                    self.rerun_invalidated_dynamic_filter(state, &bufs)?;
                } else {
                    self.advance_filter_step(state, order, next_step, active_rows, &bufs)?;
                }
                Ok(None)
            }
            ComputeOutcome::DictValues {
                mut state,
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                share_id,
                cached,
                bufs,
            } => {
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    state.lease.live_rows = active_rows;
                    self.rerun_invalidated_dynamic_filter(state, &bufs)?;
                } else {
                    self.apply_cached_dict_values_step(
                        state,
                        order,
                        step,
                        active_rows,
                        target_path,
                        top_col,
                        ancestor_validities,
                        codes_plan,
                        share_id,
                        cached,
                        &bufs,
                    )?;
                }
                Ok(None)
            }
            ComputeOutcome::ParentsFiltered {
                mut state,
                target,
                bufs,
            } => {
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    self.rerun_invalidated_dynamic_filter(state, &bufs)?;
                } else {
                    self.start_unnest_offsets_phase(state, *target, &bufs)?;
                }
                Ok(None)
            }
            ComputeOutcome::ProjectListsResolved {
                mut state,
                input,
                bufs,
            } => {
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    self.rerun_invalidated_dynamic_filter(state, &bufs)?;
                } else {
                    self.project_columns(state, input, &bufs, true)?;
                }
                Ok(None)
            }
            ComputeOutcome::UnnestOffsetsResolved {
                state,
                target,
                offsets_plan,
                bufs,
            } => {
                self.after_unnest_offsets_resolved(state, target, offsets_plan, &bufs)?;
                Ok(None)
            }
            ComputeOutcome::UnnestElemFilterListsResolved {
                state,
                target,
                offsets_plan,
                elem_rows,
                rem_offsets,
                bufs,
            } => {
                self.finish_unnest_elem_filter_io(
                    state,
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                    &bufs,
                )?;
                Ok(None)
            }
            ComputeOutcome::UnnestElemFiltered {
                state,
                target,
                final_plan,
                bufs,
            } => {
                self.start_unnest_project_phase(state, target, final_plan, &bufs)?;
                Ok(None)
            }
            ComputeOutcome::UnnestPage {
                state,
                target,
                next_offsets,
                output,
            } => self.complete_unnest_page(state, target, next_offsets, output),
            ComputeOutcome::Decoded {
                row_range,
                output,
                result_cache,
            } => match output {
                DecodedOutput::Empty => {
                    if let Some(rc) = result_cache {
                        self.maybe_enqueue_empty_result_cache(rc);
                    }
                    self.shared.output.mark_pruned(row_range);
                    Ok(None)
                }
                DecodedOutput::AggregateRows(count) => {
                    let batch = self.reduce(
                        &super::frontier::SourcePosition::default(),
                        result_cache.map(|rc| (rc, count)),
                        |state, _| state.fold_row_count(count),
                    )?;
                    Ok(batch)
                }
                DecodedOutput::AggregateBatch(agg_arr, position) => {
                    if let Some(window) = self.reduction.window()
                        && (result_cache.is_none() || agg_arr.row_count() > window.max_rows as u64)
                    {
                        let (work, est_bytes) = ReadyCompute::partial(
                            row_range.start,
                            Arc::clone(&self.shared.bindings),
                            Arc::clone(window),
                            agg_arr,
                            result.grant,
                        )?;
                        self.slots
                            .push(PipelineSlot::ReadyCompute { work, est_bytes });
                        return Ok(None);
                    }
                    let bp = Arc::clone(self.planner.request.blueprint());
                    let batch = self.reduce(
                        &position,
                        result_cache.map(|rc| (rc, agg_arr.row_count())),
                        |state, ctx| state.fold_inputs(&agg_arr, bp.aggregates(), ctx),
                    )?;
                    Ok(batch)
                }
                DecodedOutput::AcrossSegments(arr, rows) => {
                    let arr = self.in_delivery_order(arr)?;
                    let ob = self
                        .shared
                        .output
                        .order_buffer()
                        .ok_or_else(|| vortex_error::vortex_err!("missing ordered output"))?;
                    ob.guard(row_range)
                        .emit(arr.len() as u64, DeliveryBatch::Selected(arr, rows));
                    self.try_pop_ordered_batch()
                }
                DecodedOutput::Project(arr) => {
                    if let Some(rc) = result_cache {
                        self.maybe_enqueue_array_result_cache(rc, &arr);
                    }
                    if let Some(buffer) = self.shared.output.order_buffer() {
                        self.publish_ordered(buffer, row_range, arr, true)?;
                        self.try_pop_ordered_batch()
                    } else if !self.shared.output.has_row_limit()
                        && self.ready_batches.is_empty()
                        && (!self.planner.request.blueprint().is_unnest()
                            || arr.len() <= self.unnest_chunk_max_rows())
                    {
                        Ok(Some(arr))
                    } else {
                        self.stage_unordered(arr)?;
                        self.pop_ready_batch()
                    }
                }
            },
        }
    }

    fn pop_ready_batch(&mut self) -> VortexResult<Option<ArrayRef>> {
        self.claim_unordered().map_err(|err| self.shared.fail(err))
    }

    fn claim_unordered(&mut self) -> VortexResult<Option<ArrayRef>> {
        while let Some(arr) = self
            .ready_batches
            .pop_front()
            .or_else(|| self.shared.frontier.take_output())
        {
            if arr.is_empty() {
                continue;
            }
            if let OutputControl::Unordered {
                remaining: Some(rem),
                ..
            } = self.shared.output.clone()
            {
                let n = u64::try_from(arr.len()).unwrap_or(u64::MAX);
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
                if rem.load(Ordering::Acquire) == 0 {
                    self.shared.needs_input();
                }
                if claimed < n {
                    self.shared.telemetry.mark_cancelled_early();
                    let take_usize = usize::try_from(claimed).unwrap_or(arr.len());
                    if self.planner.request.blueprint().is_unnest() {
                        return Ok(Some(super::unnest::slice_unnest_batch(
                            &arr,
                            0..take_usize,
                            &mut self.exec_ctx,
                        )?));
                    }
                    return Ok(Some(arr.slice(0..take_usize)?));
                }
            }
            return Ok(Some(arr));
        }
        Ok(None)
    }

    // Once claimed, the slice is a delivery obligation. A failing slice
    // cannot be discarded as a late input error, even after LIMIT.
    fn pop_ordered(
        &mut self,
        buffer: &OrderBuffer<DeliveryBatch>,
    ) -> VortexResult<OrderedStep<ArrayRef>> {
        let step = if let Some(segments) = self.shared.output.segments() {
            segments.pop_next(buffer)
        } else {
            let max_rows = self.unnest_chunk_max_rows();
            match buffer.pop_with(|payload, n| payload.claim(n, max_rows)) {
                OrderedStep::Batch {
                    range,
                    emitted_rows,
                    row_limit_take,
                    payload,
                } => self
                    .delivery_slice(payload, row_limit_take as usize)
                    .map(|payload| OrderedStep::Batch {
                        range,
                        emitted_rows,
                        row_limit_take,
                        payload,
                    }),
                OrderedStep::Blocked(waiter) => Ok(OrderedStep::Blocked(waiter)),
                OrderedStep::Done => Ok(OrderedStep::Done),
            }
        };
        step.map_err(|err| self.shared.fail(err))
    }

    fn delivery_slice(&mut self, payload: DeliveryBatch, take: usize) -> VortexResult<ArrayRef> {
        match payload {
            DeliveryBatch::Page { array, offset, .. } if offset != 0 || take < array.len() => {
                super::unnest::slice_unnest_batch(&array, offset..offset + take, &mut self.exec_ctx)
            }
            DeliveryBatch::Whole(array) if take < array.len() => array.slice(0..take),
            DeliveryBatch::Page { array, .. } | DeliveryBatch::Whole(array) => Ok(array),
            DeliveryBatch::Selected(..) => {
                Err(vortex_error::vortex_err!("missing segmented consumer"))
            }
        }
    }

    fn try_pop_ordered_batch(&mut self) -> VortexResult<Option<ArrayRef>> {
        let Some(ob) = self.shared.output.order_buffer().cloned() else {
            return Ok(None);
        };
        match self.pop_ordered(&ob)? {
            OrderedStep::Batch { payload, .. } => Ok(Some(payload)),
            OrderedStep::Blocked(_) | OrderedStep::Done => Ok(None),
        }
    }

    /// Picks the highest-priority ready [`crate::scan::ComputeWork`] across `self.slots` and `self.deque`:
    /// 1. `unlocks_io == true` first (lowest `row_start`) so dependent I/O waves launch before
    ///    entering a terminal `Project` decode.
    /// 2. Earliest `EmitBatch` (lowest `row_start`) so `OrderBuffer` / `Pioneer` advances first.
    fn pick_ready_compute(&mut self) -> Option<ReadyCompute> {
        let mut best_idx: Option<usize> = None;
        let mut best_key: (u8, u64) = (u8::MAX, u64::MAX);
        for (idx, slot) in self.slots.iter().enumerate() {
            if let PipelineSlot::ReadyCompute { work, .. } = slot {
                let key = (u8::from(!work.unlocks_io()), work.row_start());
                if best_idx.is_none() || key < best_key {
                    best_idx = Some(idx);
                    best_key = key;
                }
            }
        }
        if let Some(work) = self
            .deque
            .pop_best_ready_compute(best_idx.map(|_| best_key))
        {
            return Some(work);
        }
        let idx = best_idx?;
        match self.slots.swap_remove(idx) {
            PipelineSlot::ReadyCompute { work, .. } => Some(work),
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
        let limited = self.shared.output.has_row_limit();
        if limited && self.shared.output.is_done() {
            return None;
        }
        let has_deque = !self.deque.is_empty();
        // A peer may have taken the last queued read since our poll.
        // Re-enter the idle protocol instead of parking without a wake source.
        if !has_deque && self.slots.is_empty() {
            return None;
        }
        // Register before sleeping even for a single pending read. The host
        // may cancel without completing that read until the scan has drained.
        if self.shared.cancelled() {
            return None;
        }
        if worker_waiter.has_advanced() {
            return None;
        }
        if (has_deque && self.deque.has_any_ready())
            || self
                .shared
                .steal_pool
                .ready_peer(&self.deque, &mut self.steal_victim_hint)
        {
            return None;
        }
        let frontier = self.shared.frontier.waiter_at(frontier_epoch);
        self.park_on(
            worker_waiter,
            std::iter::once(frontier)
                .chain(prefix_waiter.cloned())
                .chain([steal_waiter]),
        )
    }

    // A zero-copy output behind the delivery head can hold the entire
    // budget while the head still needs input. Leave the later wave
    // reclaimable in a local slot until the order buffer advances.
    fn await_delivery_head(&self, pending: &PendingIo) -> bool {
        self.input_pull.is_some()
            && self.shared.output.order_buffer().is_some_and(|buffer| {
                buffer.await_head(pending.state.lease.row_range().start, true)
            })
    }

    fn accept_ready_io(&mut self, pending: PendingIo, est_bytes: usize) -> VortexResult<()> {
        if self.await_delivery_head(&pending) {
            self.slots
                .push(PipelineSlot::PendingIo { pending, est_bytes });
            return Ok(());
        }
        self.complete_pending_io(pending)
    }

    fn complete_pending_io(&mut self, mut pending: PendingIo) -> VortexResult<()> {
        let mut entries = pending.carried_bufs.into_placed_entries();
        let hints = match pending.batch.claim(&mut self.io_session)? {
            Claim::Ready(delivered, hints) => {
                entries.extend(delivered);
                hints
            }
            Claim::Restaged {
                batch,
                retained,
                bytes,
            } => {
                self.io_dirty = true;
                pending.state.record_storage_bytes_read(bytes);
                pending.batch = batch;
                pending.carried_bufs = ReadBuffers::from_placed_entries(entries);
                let estimate = pending
                    .carried_bufs
                    .total_bytes()
                    .saturating_add(retained)
                    .saturating_add(usize::try_from(bytes).unwrap_or(usize::MAX));
                self.push_pending_io(pending, estimate);
                return Ok(());
            }
        };
        if let Some(ahead) = hints {
            let mut arrived = 0u64;
            for (key, handle) in ahead.ready() {
                arrived = arrived.saturating_add(handle.len() as u64);
                entries.push((key, handle));
            }
            pending.state.record_storage_bytes_read(arrived);
            // Keep earlier interests live through publication of this
            // batch, even for a stolen continuation on another worker.
            pending.state.read_ahead = Some(ahead);
        }
        let bufs = ReadBuffers::from_placed_entries(entries);
        self.resume_phase(pending.state, pending.phase, bufs)
    }

    /// Polls every pending slot in `self.slots` and completed `PendingIo`s in `self.deque`.
    /// Returns `true` if at least one slot transitioned or completed.
    fn poll_slots(&mut self) -> VortexResult<bool> {
        let mut progressed = false;
        // Leave surplus successes in their original slots while compute
        // is ready. A thief may consume them, or pressure may reclaim them.
        let mut claim = self.input_pull.is_none()
            || (!self.slots.iter().any(|s| !s.is_pending())
                && self.deque.summary().ready_count == 0);
        // Preserve the allocation on the common synchronous path. The stealable
        // deque still needs polling even when local compute is already ready.
        let slots = match self.slots.as_slice() {
            [] | [PipelineSlot::ReadyCompute { .. }] => Vec::new(),
            _ => std::mem::take(&mut self.slots),
        };
        let mut iter = slots.into_iter();
        while let Some(slot) = iter.next() {
            match slot {
                PipelineSlot::AwaitHead(page) => {
                    if !self.shared.output.order_buffer().is_some_and(|buffer| {
                        buffer.await_head(page.state.lease.row_range().start, true)
                    }) {
                        self.resume_paged_lease(*page)?;
                        progressed = true;
                    } else {
                        self.slots.push(PipelineSlot::AwaitHead(page));
                    }
                }
                ready @ PipelineSlot::ReadyCompute { .. } => {
                    self.slots.push(ready);
                }
                PipelineSlot::PendingIo { pending, est_bytes } => {
                    if claim && pending.batch.is_ready() && !self.await_delivery_head(&pending) {
                        claim = self.input_pull.is_none();
                        progressed = true;
                        if let Err(e) = self.complete_pending_io(pending) {
                            self.slots.extend(iter);
                            return Err(e);
                        }
                    } else {
                        self.slots
                            .push(PipelineSlot::PendingIo { pending, est_bytes });
                    }
                }
                PipelineSlot::PendingEvidence { pending, est_bytes } => {
                    match self.poll_pending_evidence_slot(pending, est_bytes) {
                        Ok(did_progress) => progressed |= did_progress,
                        Err(e) => {
                            self.slots.extend(iter);
                            return Err(e);
                        }
                    }
                }
                PipelineSlot::PendingNode { pending, est_bytes } => {
                    match self.poll_pending_node_slot(pending, est_bytes) {
                        Ok(did_progress) => progressed |= did_progress,
                        Err(e) => {
                            self.slots.extend(iter);
                            return Err(e);
                        }
                    }
                }
                PipelineSlot::PendingKv { pending, est_bytes } => {
                    match self.poll_pending_kv_slot(pending, est_bytes) {
                        Ok(did_progress) => progressed |= did_progress,
                        Err(e) => {
                            self.slots.extend(iter);
                            return Err(e);
                        }
                    }
                }
            }
            if self.reduction.window().is_some() && !self.ready_batches.is_empty() {
                self.slots.extend(iter);
                return Ok(true);
            }
        }

        if claim && !self.deque.is_empty() {
            let mut ready_io = Vec::new();
            self.deque
                .drain_ready_io(&mut ready_io, self.input_pull.is_some());
            for (pending, est_bytes) in ready_io {
                progressed = true;
                self.accept_ready_io(pending, est_bytes)?;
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
        let inner = match work.inner {
            ComputeTask::Lease(inner)
                if self.has_stale_dynamic_satisfaction(&inner.state.satisfaction) =>
            {
                inner
            }
            _ => return Ok(Some(work)),
        };
        let crate::scan::compute::ComputeWorkInner {
            mut state,
            bufs,
            kind,
            ..
        } = *inner;
        match kind {
            ComputeKind::FilterStep { active_rows, .. }
            | ComputeKind::ResolveFilterLists { active_rows, .. }
            | ComputeKind::DictValues { active_rows, .. }
            | ComputeKind::DictCodes { active_rows, .. } => {
                state.lease.live_rows = active_rows;
            }
            _ => {}
        }
        self.revalidate_satisfaction(&mut state.satisfaction);
        self.rerun_invalidated_dynamic_filter(state, &bufs)?;
        Ok(None)
    }

    fn rerun_invalidated_dynamic_filter(
        &mut self,
        mut state: LeaseState,
        bufs: &ReadBuffers,
    ) -> VortexResult<()> {
        if self.planner.request.blueprint().unnest_spec().is_some() {
            state.finish_unnest_page();
        }
        if let Some(resume) = state.unnest_resume {
            state.lease.live_rows =
                resume.remaining(&state.lease.live_rows, self.shared.output.is_reverse_rows());
        }
        let global_range = state.lease.lease_evidence.placement.physical();
        if !self.prune_live_rows_with_retained_evidence(
            &global_range,
            &mut state.lease.live_rows,
            &mut state.lease.lease_evidence,
        )? {
            self.prune_lease(state);
            return Ok(());
        }
        let order = self.shared.bindings.ewma.ordered_conjuncts_with_priors(
            self.planner.request.blueprint().conjuncts.len(),
            0,
            &self.planner.request.blueprint().conjunct_priors,
        );
        let active_rows = state.lease.live_rows.clone();
        self.advance_filter_step(state, order.to_vec(), 0, active_rows, bufs)
    }

    fn resume_phase(
        &mut self,
        state: LeaseState,
        phase: LeasePhase,
        bufs: ReadBuffers,
    ) -> VortexResult<()> {
        match phase {
            LeasePhase::Filter {
                order,
                step,
                active_rows,
            } => {
                let mut state = state;
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    state.lease.live_rows = active_rows;
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.advance_filter_step(state, order, step, active_rows, &bufs)
            }
            LeasePhase::DictValues {
                order,
                step,
                active_rows,
                target_path,
                top_col,
                ancestor_validities,
                codes_plan,
                values_plan,
                share_id,
            } => {
                let mut state = state;
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    state.lease.live_rows = active_rows;
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.queue_dict_values_compute(
                    state,
                    order,
                    step,
                    active_rows,
                    target_path,
                    top_col,
                    ancestor_validities,
                    codes_plan,
                    values_plan,
                    share_id,
                    bufs,
                )
            }
            LeasePhase::DictCodes {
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
                let mut state = state;
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    state.lease.live_rows = active_rows;
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                let est_bytes = bufs.total_bytes();
                let work = ReadyCompute::new(
                    true,
                    self.lease_runtime(),
                    state,
                    bufs,
                    ComputeKind::DictCodes {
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
                self.push_ready_compute(work, est_bytes);
                Ok(())
            }
            LeasePhase::DistinctDictValues {
                values_plan,
                key_dtype,
            } => {
                let mut state = state;
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.finish_distinct_dict_values_io(state, values_plan, key_dtype, &bufs)
            }
            LeasePhase::UnnestOffsets { target } => {
                let mut state = state;
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.finish_unnest_offsets_io(state, target, bufs)
            }
            LeasePhase::UnnestElemFilter {
                target,
                offsets_plan,
                rem_offsets,
                elem_rows,
            } => {
                let mut state = state;
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.finish_unnest_elem_filter_io(
                    state,
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                    &bufs,
                )
            }
            LeasePhase::UnnestProject { target, final_plan } => {
                let mut state = state;
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.finish_unnest_project_io(state, target, final_plan, &bufs, false)
            }
            LeasePhase::Project(input) => {
                let mut state = state;
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.project_columns(state, input, &bufs, false)
            }
        }
    }

    fn adopt_partition_run(&mut self, run: Arc<PartitionRun>) {
        let Some(run) = self.shared.frontier.publish_run(run, true) else {
            return;
        };
        self.local_runs.push(run);
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _handoff = self.begin_turn();
        self.issuer.retire();
        // The last deque removal can synchronously wake a peer. Keep
        // discovery live until transferred work is visible on the frontier.
        let publication = (!self.deque.is_empty()
            || !self.slots.is_empty()
            || !self.ready_batches.is_empty()
            || !self.local_runs.is_empty())
        .then(|| self.shared.frontier.publishing());
        self.end_park();
        self.flush_telemetry();
        let preserve_work = self.shared.needs_input();
        if preserve_work && !self.ready_batches.is_empty() {
            self.shared.frontier.return_output(&mut self.ready_batches);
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
            let mut slots = std::mem::take(&mut self.slots);
            for slot in self.deque.drain_all() {
                match slot {
                    StealableSlot::PendingIo {
                        pending, est_bytes, ..
                    } => slots.push(PipelineSlot::PendingIo {
                        pending: *pending,
                        est_bytes,
                    }),
                    StealableSlot::ReadyCompute { work, est_bytes } => {
                        slots.push(PipelineSlot::ReadyCompute { work, est_bytes })
                    }
                    StealableSlot::BenchDummy { .. } => {}
                }
            }
            let fold = self.retire_partial();
            if !slots.is_empty() || fold.is_some() {
                self.shared.frontier.return_pending(Handoff { slots, fold });
                returned_any = true;
            }
            if returned_any {
                self.shared.frontier.notify_waiters();
            }
        }
        drop(publication);
        self.release_all_slots();
        self.shared.steal_pool.unregister(&self.deque);
        self.fold_turn
            .retire(&self.shared.frontier, &mut self.agg_state);
        // A surviving Scan handle can outlive every worker. Release its
        // announcements only after staging and handoff are complete and no
        // replacement worker can still need those in-flight reads.
        if self.shared.active_workers.fetch_sub(1, Ordering::AcqRel) == 1
            && self.shared.frontier.is_drained(&self.shared.active_workers)
        {
            self.shared.bindings.dictionaries.close();
            self.shared.io_scope.clear();
        }
    }
}
