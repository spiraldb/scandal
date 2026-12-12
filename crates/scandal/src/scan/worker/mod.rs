//! Multi-slot sans-IO `Worker` (`poll` / `complete` / `step`) and `WorkerStats` (zero syscalls).
//!
//! `Worker::poll()` runs only cheap metadata/planning transitions and submits coalescable
//! I/O up to the adaptive per-worker `SegmentBudget` cap across multiple active pipeline slots
//! (including `Plan::Lazy` footers, `IoIndex` waves, `Filter -> Project`, and `Plan::List` waves),
//! handing pure-CPU [`ComputeWork`] units back to the host via [`Step::Compute`].

#![allow(clippy::type_complexity)]

#[cfg(test)]
mod tests;

mod admission;
mod evidence;
mod filter;
mod kv_cache;
mod planner;
mod project;

use self::kv_cache::{ActiveKvLookup, KvLookupContinuation};
use self::planner::ResidualConjuncts;
use super::unnest;

use std::collections::VecDeque;
use std::fmt;
use std::mem;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Wake, Waker};

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::{Chunked, ChunkedArray, PrimitiveArray};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::bound::lit as bound_lit;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::cache::ScanKvCache;
use crate::compile::dict_pushdown::DictPathPushdownEligibility;
use crate::compile::{
    Blueprint, CompiledConjunct, DictPushdownCompiler, EvidenceEvaluator, IneligibleReason,
};
use crate::format::ScanRequest;
use crate::host::HostScanTelemetry;
use crate::host::telemetry::SharedScanTelemetry;
use crate::io::{
    ByteRead, IoIntent, IoRequest, IoScheduler, IoScope, IoSession, MemoryPlacement, Priority,
    ReadBatch, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use crate::kernel::{LateMatCostGate, ObjectLatencyProfile};
use crate::morsel::{CanonicalSlots, ConjunctEwmaTable};
use crate::plan::{
    AggRequest, Chunking, ColMask, ConjunctSatisfaction, DeleteSource, DynamicExprUpdates,
    EvidenceCost, EvidenceSource, Field, FieldId, FieldMask, FieldMaskOps, FieldPath,
    IndexEvidence, IoCx, LazyNode, NestedNode, PinnedArcKey, Plan, PreloadedDeletes, ReadBuffers,
    RowSet, ScanQuery, SeekGranularity, ShareId, ZoneBounds, ZoneMask,
};
use crate::scan::ScanAggState;
use crate::split::{PinnedNodeFuture, WindowedPlan};
use crate::sync::{OrderBuffer, OrderedStep, RowLimit, WaitQueue, Waiter};

pub(crate) use super::compute::SharedDictFilterCache;
use super::compute::{
    CachedDictFilter, ComputeKind, ComputeOutcome, ComputeResult, ComputeWork, DecodedOutput,
    DictValuesKey, DriveStep, LeaseRuntime, LeaseState, NestedCacheKey, PendingNestedNode,
    PlanPath, Step, WorkerExecutor, col_mask_contains_path, masks_for_plan, peel_dict_plan,
    plan_dtype, resolve_path_in_plan, step_list_element_masks,
};
use super::driver::{OutputControl, PriorityOrder, Progress};
use super::frontier::{
    ConcatRun, Frontier, FrontierWork, LazyScoutPermit, Lease, LeaseEvidenceVec, RetainedEvidence,
    SatisfactionVec, Scout,
};
use super::steal::{StealPool, StealableSlot, WorkerDeque};

const OBJECT_STORE_MIN_LEAF_BYTES_FOR_IO_INDEX: u64 = 1_048_576;
const IO_INDEX_MAX_COST_RATIO: f64 = 0.20;
/// Upper bound on stealable lookahead slots queued per worker (`WorkerDeque`) so small contiguous
/// chunks coalesce into one `PhysicalRead` while remaining stealable by idle peers (real workloads
/// are further governed by `(headroom / active_workers).min(coalesce.max_size)`).
/// Minimum chunk byte floor used when seeding AIMD run-ahead after a stall under `LIMIT`
/// (1 OS page = 4 KiB).
const MIN_RUNAHEAD_FLOOR_BYTES: usize = 4096;

/// Per-worker deterministic execution & pruning counters.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkerStats {
    pub yields: u64,
    pub steals: u64,
    pub batches_emitted: u64,
    pub rows_emitted: u64,
    pub zones_pruned_static: u64,
    pub zones_pruned_dynamic: u64,
    pub fused_single_rtt_morsels: u64,
    pub late_mat_morsels: u64,
    pub zones_folded_zero_io: u64,
    pub zones_scanned_fallback: u64,
}

#[derive(Debug)]
struct WorkerWakeBridge {
    queue: WaitQueue,
}

impl Wake for WorkerWakeBridge {
    fn wake(self: Arc<Self>) {
        let _ = self.queue.notify_all();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.queue.notify_all();
    }
}

#[derive(Debug)]
struct ResolvedEvidence {
    falsified_zones: Vec<bool>,
    falsified_dynamic: Vec<bool>,
    satisfied_per_conjunct: Vec<Option<Mask>>,
    index_per_conjunct: Vec<IndexEvidence>,
}

#[derive(Clone, Debug)]
pub(super) struct CachedDynamicProofs {
    pub(super) dyn_gen: u64,
    pub(super) snap_eval: BoundExpression,
    pub(super) falsify_proof: Option<Arc<crate::compile::evidence::CompiledProof>>,
    pub(super) single_path_snap_eval: Option<BoundExpression>,
    pub(super) single_path_falsify: Option<Arc<crate::compile::evidence::CompiledProof>>,
    pub(super) single_path_null_can_satisfy: bool,
}

#[derive(Clone, Debug)]
pub(super) struct EvidenceConjunctSpec {
    pub(super) eval_expr: BoundExpression,
    pub(super) falsify_opt: Option<Arc<crate::compile::evidence::CompiledProof>>,
    pub(super) satisfy_opt: Option<Arc<crate::compile::evidence::CompiledProof>>,
    pub(super) skip: bool,
    pub(super) run_idx: bool,
    pub(super) prepared_idx: Option<Arc<dyn crate::plan::PreparedIndex>>,
    pub(super) downgrade_exact_index: bool,
    pub(super) is_dynamic: bool,
}

#[derive(Clone, Debug)]
struct EvidenceTaskArgs {
    bounds: ZoneBounds,
    row_range: Range<u64>,
    conjuncts: Vec<EvidenceConjunctSpec>,
    session: VortexSession,
}

#[derive(Debug)]
struct PreFilterEvidenceTask {
    c_idx: usize,
    bounds: ZoneBounds,
    task: PinnedNodeFuture<dyn EvidenceSource, EvidenceTaskArgs, VortexResult<ResolvedEvidence>>,
}

#[derive(Debug)]
enum PendingEvidence {
    Scout {
        row_range: Range<u64>,
        data: Arc<Plan>,
        evidence: Arc<dyn EvidenceSource>,
        satisfaction: SatisfactionVec,
        retained_evidence: LeaseEvidenceVec,
        bounds: ZoneBounds,
        task:
            PinnedNodeFuture<dyn EvidenceSource, EvidenceTaskArgs, VortexResult<ResolvedEvidence>>,
    },
    Column {
        state: LeaseState,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        carried_bufs: ReadBuffers,
        bounds: ZoneBounds,
        task:
            PinnedNodeFuture<dyn EvidenceSource, EvidenceTaskArgs, VortexResult<ResolvedEvidence>>,
    },
    /// Parallel 1-RTT wave evaluating all ROI-approved `Plan::Indexed` columns concurrently so
    /// `IoScheduler` coalesces their zone-stat segments into one physical read before leaf I/O.
    PreFilterWave {
        state: LeaseState,
        order: Vec<usize>,
        active_rows: RowSet,
        tasks: Vec<PreFilterEvidenceTask>,
    },
}

#[derive(Clone, Debug)]
pub(super) struct UnnestElemZonesTaskArgs {
    pub(super) elem_rows: RowSet,
    pub(super) elem_conjuncts: Vec<CompiledConjunct>,
    pub(super) session: VortexSession,
}

#[derive(Debug)]
pub(super) enum LeaseNestedContinuation {
    DecodeLease,
    DistinctDictValues {
        values_plan: Arc<Plan>,
        key_dtype: DType,
    },
    UnnestDecode {
        target: super::unnest::UnnestListTarget,
        final_plan: super::unnest::UnnestFinalPlan,
    },
}

#[derive(Debug)]
enum PendingNode {
    ScoutDelete {
        row_range: Range<u64>,
        data: Arc<Plan>,
        satisfaction: SatisfactionVec,
        retained_evidence: LeaseEvidenceVec,
        live_rows: RowSet,
        delete_digest: Option<[u8; 32]>,
        task: PinnedNodeFuture<dyn DeleteSource, RowSet, VortexResult<RowSet>>,
    },
    ScoutLazy {
        row_range: Range<u64>,
        satisfaction: SatisfactionVec,
        retained_evidence: LeaseEvidenceVec,
        lazy_cache_meta: Option<super::compute::PendingResultCacheMeta>,
        task: PinnedNodeFuture<dyn LazyNode, Arc<ScanRequest>, VortexResult<Arc<Plan>>>,
        // Drop the expansion future before releasing capacity on cancellation.
        _permit: Option<LazyScoutPermit>,
    },
    LeaseDelete {
        state: LeaseState,
        data: Arc<Plan>,
        delete_digest: Option<[u8; 32]>,
        task: PinnedNodeFuture<dyn DeleteSource, RowSet, VortexResult<RowSet>>,
    },
    LeaseLazy {
        state: LeaseState,
        task: PinnedNodeFuture<dyn LazyNode, Arc<ScanRequest>, VortexResult<Arc<Plan>>>,
    },
    LeaseNested {
        state: LeaseState,
        carried_bufs: ReadBuffers,
        tasks: Vec<(
            NestedCacheKey,
            PinnedNodeFuture<dyn NestedNode, (RowSet, Vec<FieldMask>), VortexResult<ArrayRef>>,
        )>,
        continuation: LeaseNestedContinuation,
    },
    NestedFilter {
        state: LeaseState,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        eval_rows: RowSet,
        is_partial: bool,
        carried_bufs: ReadBuffers,
        is_lookahead: bool,
        task: PinnedNodeFuture<dyn NestedNode, (RowSet, BoundExpression), VortexResult<RowSet>>,
    },
    UnnestElemZones {
        state: LeaseState,
        target: super::unnest::UnnestListTarget,
        offsets_plan: super::unnest::UnnestOffsetsPlan,
        rem_offsets: Option<Box<super::unnest::UnnestOffsetsPlan>>,
        carried_bufs: ReadBuffers,
        task: PinnedNodeFuture<Plan, UnnestElemZonesTaskArgs, VortexResult<(RowSet, u64)>>,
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
    Project,
}

#[derive(Debug)]
pub(crate) struct PendingIo {
    pub(crate) state: LeaseState,
    phase: LeasePhase,
    pub(crate) batch: ReadBatch,
    targets: Vec<(ReadTarget, MemoryPlacement)>,
    carried_bufs: ReadBuffers,
}

/// One active in-flight pipeline slot on a [`Worker`].
#[derive(Debug)]
enum PipelineSlot {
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
        work: ComputeWork,
        est_bytes: usize,
    },
}

impl PipelineSlot {
    #[inline]
    fn est_bytes(&self) -> usize {
        match self {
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
                pending: PendingNode::ScoutLazy { .. } | PendingNode::LeaseLazy { .. },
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

    #[inline]
    fn holds_active_scout(&self) -> bool {
        matches!(
            self,
            Self::PendingEvidence {
                pending: PendingEvidence::Scout { .. },
                ..
            } | Self::PendingNode {
                pending: PendingNode::ScoutLazy { .. } | PendingNode::ScoutDelete { .. },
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

/// Multi-slot sans-IO scan worker with deterministic RAII `Drop`.
pub struct Worker {
    frontier: Arc<Frontier>,
    steal_pool: Arc<StealPool>,
    deque: Arc<WorkerDeque>,
    steal_victim_hint: usize,
    blueprint: Arc<Blueprint>,
    /// The request lazy nodes expand for.
    request: Arc<ScanRequest>,
    /// The plan's root, when lazy: the one node that gets the request's deletes.
    root: Option<Arc<dyn LazyNode>>,
    scheduler: Arc<IoScheduler>,
    io_session: IoSession,
    io_scope: Arc<IoScope>,
    io_dirty: bool,
    last_coalesce_max_size: Option<usize>,
    last_object_rtt_ns: u64,
    /// Closed-loop AIMD target byte window for each coalesced lookahead I/O wave.
    ///
    /// Bounded strictly by the live `SegmentBudget` fair share (`total_headroom / active_peers`):
    /// grows multiplicatively when an I/O stall occurs while runahead-capped, and decays when a
    /// background wave finishes before the previous ready wave has drained.
    runahead_bytes: usize,
    runahead_initialized: bool,
    runahead_capped: bool,
    wave_in_flight: bool,
    last_slot_est_bytes: usize,
    /// Set during `admit_pipeline_slots` when a non-Pioneer work unit was deferred by
    /// `OrderBuffer::try_admit` (`reorder_ceiling_bytes`).
    order_buffer_backpressured: bool,
    lazy_scout_blocked: bool,
    canonical_slots: Arc<CanonicalSlots>,
    ewma: Arc<ConjunctEwmaTable>,
    output: OutputControl,
    active_workers: Arc<AtomicUsize>,
    expected_workers: usize,
    telemetry: Arc<SharedScanTelemetry>,
    flushed_telemetry: HostScanTelemetry,
    cancelled: Arc<AtomicBool>,
    slots: Vec<PipelineSlot>,
    dict_filter_cache: SharedDictFilterCache,
    conjunct_dyn_updates: Arc<[Option<DynamicExprUpdates>]>,
    conjunct_dyn_proofs: Vec<Option<CachedDynamicProofs>>,
    cached_dynamic_zone_falsify:
        Option<(PinnedArcKey<dyn EvidenceSource>, SmallVec<[u64; 4]>, Mask)>,
    wake_queue: WaitQueue,
    wake_bridge: Arc<WorkerWakeBridge>,
    /// LIFO stack of claimed `ConcatRun`s: top is the deepest active run (e.g. current file's
    /// chunks for DFS low-memory execution); bottom is the outer run (e.g. multi-file `Lazy`
    /// table list, enabling 1-ahead footer overlap without losing DFS locality).
    local_runs: Vec<Arc<ConcatRun>>,
    ready_batches: VecDeque<ArrayRef>,
    stats: WorkerStats,
    agg_state: ScanAggState,
    session: VortexSession,
    exec_ctx: ExecutionCtx,
    priority_order: Option<PriorityOrder>,
    row_idx_offset: u64,
    chunking: Chunking,
    late_mat_gate: LateMatCostGate,
    kv_cache: Option<Arc<ScanKvCache>>,
    max_concurrent_lazy_scouts: usize,
    cached_lazy_query: Option<(DType, Vec<Option<u64>>, Arc<ScanQuery>)>,
    /// Per-worker cache of prepared secondary indexes keyed by `(EvidenceSource, conjunct_idx, dyn_gen)`.
    prepared_indexes: FxHashMap<
        (
            crate::plan::PinnedArcKey<dyn EvidenceSource>,
            usize,
            Option<u64>,
        ),
        Option<(EvidenceCost, Arc<dyn crate::plan::PreparedIndex>)>,
    >,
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
    /// Creates a new `Worker` attached to `frontier`, `blueprint`, `scheduler`, and shared `canonical_slots`.
    #[must_use]
    pub fn new(
        frontier: Arc<Frontier>,
        blueprint: Arc<Blueprint>,
        scheduler: &Arc<IoScheduler>,
        canonical_slots: Arc<CanonicalSlots>,
        ewma: Arc<ConjunctEwmaTable>,
        order_buffer: Option<Arc<OrderBuffer<ArrayRef>>>,
        row_limit: Option<Arc<RowLimit>>,
    ) -> Self {
        let output = match order_buffer {
            Some(buffer) => OutputControl::RowOrdered {
                buffer,
                reverse_rows: false,
            },
            None => {
                let remaining = row_limit
                    .as_ref()
                    .and_then(|rl| rl.initial_limit().map(|l| Arc::new(AtomicU64::new(l))));
                OutputControl::Unordered {
                    limit: row_limit,
                    remaining,
                }
            }
        };
        let conjunct_dyn_updates: Arc<[Option<DynamicExprUpdates>]> = blueprint
            .conjuncts
            .iter()
            .map(|c| DynamicExprUpdates::new(&c.eval))
            .collect();
        Self::new_with_host(
            frontier,
            StealPool::new(),
            blueprint,
            scheduler,
            Arc::new(scheduler.scope()),
            WORKER_SESSION.clone(),
            canonical_slots,
            ewma,
            output,
            Arc::new(AtomicUsize::new(0)),
            1,
            Arc::new(SharedScanTelemetry::new()),
            Arc::new(AtomicBool::new(false)),
            Arc::new(super::compute::ShardedDictFilterCache::new()),
            conjunct_dyn_updates,
            None,
            0,
            super::Scan::DEFAULT_CHUNKING,
            LateMatCostGate::new(),
            None,
            1,
        )
    }

    #[must_use]
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new_with_host(
        frontier: Arc<Frontier>,
        steal_pool: Arc<StealPool>,
        blueprint: Arc<Blueprint>,
        scheduler: &Arc<IoScheduler>,
        io_scope: Arc<IoScope>,
        session: VortexSession,
        canonical_slots: Arc<CanonicalSlots>,
        ewma: Arc<ConjunctEwmaTable>,
        output: OutputControl,
        active_workers: Arc<AtomicUsize>,
        expected_workers: usize,
        telemetry: Arc<SharedScanTelemetry>,
        cancelled: Arc<AtomicBool>,
        dict_filter_cache: SharedDictFilterCache,
        conjunct_dyn_updates: Arc<[Option<DynamicExprUpdates>]>,
        priority_order: Option<PriorityOrder>,
        row_idx_offset: u64,
        chunking: Chunking,
        late_mat_gate: LateMatCostGate,
        kv_cache: Option<Arc<ScanKvCache>>,
        max_concurrent_lazy_scouts: usize,
    ) -> Self {
        let worker_idx = active_workers.fetch_add(1, Ordering::AcqRel);
        let deque = steal_pool.register();
        let io_session = scheduler.session(io_scope.as_ref());
        let wake_queue = WaitQueue::new();
        let wake_bridge = Arc::new(WorkerWakeBridge {
            queue: wake_queue.clone(),
        });
        let mut conjunct_dyn_proofs = vec![None; conjunct_dyn_updates.len()];
        let mut init_exec_ctx = ExecutionCtx::new(session.clone());
        for (c_idx, upd_opt) in conjunct_dyn_updates.iter().enumerate() {
            if let Some(upd) = upd_opt.as_ref() {
                let cur_gen = upd.version();
                let conj = &blueprint.conjuncts[c_idx];
                let snap_eval = Blueprint::snapshot_dynamic_expr(&conj.eval);
                let falsify_proof = EvidenceEvaluator::compile_falsify_with_session(
                    &snap_eval, &session,
                )
                .and_then(|p| {
                    crate::compile::evidence::CompiledProof::compile(p)
                        .ok()
                        .map(Arc::new)
                });
                let (single_path_snap_eval, single_path_falsify, single_path_null_can_satisfy) =
                    match &conj.single_path_expr {
                        Some((_, path_expr)) => {
                            let path_snap = Blueprint::snapshot_dynamic_expr(path_expr);
                            let path_falsify = EvidenceEvaluator::compile_falsify_with_session(
                                &path_snap, &session,
                            )
                            .and_then(|p| {
                                crate::compile::evidence::CompiledProof::compile(p)
                                    .ok()
                                    .map(Arc::new)
                            });
                            let null_sat = Blueprint::leaf_expr_null_can_satisfy(
                                &path_snap,
                                &mut init_exec_ctx,
                            );
                            (Some(path_snap), path_falsify, null_sat)
                        }
                        None => (None, None, true),
                    };
                conjunct_dyn_proofs[c_idx] = Some(CachedDynamicProofs {
                    dyn_gen: cur_gen,
                    snap_eval,
                    falsify_proof,
                    single_path_snap_eval,
                    single_path_falsify,
                    single_path_null_can_satisfy,
                });
            }
        }
        Self {
            frontier,
            steal_pool,
            deque,
            steal_victim_hint: worker_idx.wrapping_add(1),
            request: Arc::new(ScanRequest::new(Arc::clone(&blueprint))),
            root: None,
            blueprint: Arc::clone(&blueprint),
            scheduler: Arc::clone(scheduler),
            io_session,
            io_scope,
            io_dirty: false,
            last_coalesce_max_size: None,
            last_object_rtt_ns: 0,
            runahead_bytes: 0,
            runahead_initialized: false,
            runahead_capped: false,
            wave_in_flight: false,
            last_slot_est_bytes: 0,
            order_buffer_backpressured: false,
            lazy_scout_blocked: false,
            canonical_slots,
            ewma,
            output,
            active_workers,
            expected_workers: expected_workers.max(1),
            telemetry,
            flushed_telemetry: HostScanTelemetry::default(),
            cancelled,
            slots: Vec::with_capacity(4),
            dict_filter_cache,
            conjunct_dyn_updates,
            conjunct_dyn_proofs,
            cached_dynamic_zone_falsify: None,
            wake_queue,
            wake_bridge,
            local_runs: Vec::with_capacity(2),
            ready_batches: VecDeque::new(),
            stats: WorkerStats::default(),
            agg_state: ScanAggState::new(blueprint.aggregates()),
            exec_ctx: ExecutionCtx::new(session.clone()),
            session,
            priority_order,
            row_idx_offset,
            chunking,
            late_mat_gate,
            kv_cache,
            max_concurrent_lazy_scouts: max_concurrent_lazy_scouts.max(1),
            cached_lazy_query: None,
            prepared_indexes: FxHashMap::default(),
        }
    }

    #[inline]
    pub(super) fn has_any_dynamic_conjunct(&self) -> bool {
        self.conjunct_dyn_updates.iter().any(Option::is_some)
    }

    pub(super) fn current_dyn_gens_vec(&self) -> Vec<Option<u64>> {
        self.conjunct_dyn_updates
            .iter()
            .map(|opt| opt.as_ref().map(DynamicExprUpdates::version))
            .collect()
    }

    pub(super) fn current_dyn_gens_arc(&self) -> Option<Arc<[Option<u64>]>> {
        if !self.has_any_dynamic_conjunct() {
            return None;
        }
        Some(Arc::from(self.current_dyn_gens_vec()))
    }

    pub(super) fn refresh_all_dynamic_proofs(&mut self) {
        if !self.has_any_dynamic_conjunct() {
            return;
        }
        let compile_falsify = |expr: &BoundExpression, session: &VortexSession| {
            if let Some(sc) = expr.as_opt::<Literal>()
                && let Some(b) = sc.as_bool_opt()
            {
                return match b.value() {
                    Some(true) => None,
                    Some(false) | None => Some(bound_lit(true)),
                };
            }
            EvidenceEvaluator::compile_falsify_with_session(expr, session)
        };
        for (c_idx, upd_opt) in self.conjunct_dyn_updates.iter().enumerate() {
            let Some(upd) = upd_opt.as_ref() else {
                continue;
            };
            let cur_gen = upd.version();
            if self
                .conjunct_dyn_proofs
                .get(c_idx)
                .and_then(Option::as_ref)
                .is_some_and(|p| p.dyn_gen == cur_gen)
            {
                continue;
            }
            self.ewma.advance_dyn_gen(c_idx, cur_gen);
            let conj = &self.blueprint.conjuncts[c_idx];
            let snap_eval = Blueprint::snapshot_dynamic_expr(&conj.eval);
            let falsify_proof = compile_falsify(&snap_eval, &self.session).and_then(|p| {
                crate::compile::evidence::CompiledProof::compile(p)
                    .ok()
                    .map(Arc::new)
            });
            let (single_path_snap_eval, single_path_falsify, single_path_null_can_satisfy) =
                match &conj.single_path_expr {
                    Some((_, path_expr)) => {
                        let path_snap = Blueprint::snapshot_dynamic_expr(path_expr);
                        let path_falsify =
                            compile_falsify(&path_snap, &self.session).and_then(|p| {
                                crate::compile::evidence::CompiledProof::compile(p)
                                    .ok()
                                    .map(Arc::new)
                            });
                        let null_sat =
                            Blueprint::leaf_expr_null_can_satisfy(&path_snap, &mut self.exec_ctx);
                        (Some(path_snap), path_falsify, null_sat)
                    }
                    None => (None, None, true),
                };
            self.conjunct_dyn_proofs[c_idx] = Some(CachedDynamicProofs {
                dyn_gen: cur_gen,
                snap_eval,
                falsify_proof,
                single_path_snap_eval,
                single_path_falsify,
                single_path_null_can_satisfy,
            });
        }
    }

    pub(super) fn resolve_dynamic_snapshots_on_lease(&mut self, state: &mut LeaseState) -> bool {
        if !self.has_any_dynamic_conjunct() {
            return true;
        }
        self.refresh_all_dynamic_proofs();
        for (c_idx, upd_opt) in self.conjunct_dyn_updates.iter().enumerate() {
            if upd_opt.is_none() {
                continue;
            }
            let Some(cached) = self.conjunct_dyn_proofs.get(c_idx).and_then(Option::as_ref) else {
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
                        self.ewma.record(c_idx, 0, state.lease.live_rows.len(), 0);
                        self.ewma
                            .record_dynamic_selectivity(c_idx, cached.dyn_gen, 0);
                        state.span_guard.take();
                        self.output.mark_pruned(state.lease.row_range.clone());
                        return false;
                    }
                }
            }
        }
        true
    }

    pub(super) fn get_or_prepare_index(
        &mut self,
        evidence: &Arc<dyn EvidenceSource>,
        c_idx: usize,
    ) -> Option<(EvidenceCost, Arc<dyn crate::plan::PreparedIndex>)> {
        let dyn_gen = self.current_dyn_gens_vec().get(c_idx).copied().flatten();
        let key = (
            crate::plan::PinnedArcKey::new(Arc::clone(evidence)),
            c_idx,
            dyn_gen,
        );
        if let Some(cached) = self.prepared_indexes.get(&key) {
            return cached.clone();
        }
        let prepared = self
            .blueprint
            .conjuncts
            .get(c_idx)
            .and_then(|conj| evidence.prepare_index(conj))
            .map(|(cost, idx)| (cost, Arc::from(idx)));
        self.prepared_indexes.insert(key, prepared.clone());
        prepared
    }

    pub(super) fn lazy_scan_query(
        &mut self,
        lazy_dtype: &DType,
        satisfaction: &[ConjunctSatisfaction],
        has_row_restriction: bool,
    ) -> Arc<crate::plan::ScanQuery> {
        let cur_gens = self.current_dyn_gens_vec();
        let base = if let Some((cached_dt, cached_gens, cached_q)) = &self.cached_lazy_query
            && cached_dt == lazy_dtype
            && cached_gens == &cur_gens
        {
            Arc::clone(cached_q)
        } else {
            let built = Arc::new(crate::plan::ScanQuery::from_blueprint(
                &self.blueprint,
                lazy_dtype,
            ));
            self.cached_lazy_query = Some((lazy_dtype.clone(), cur_gens, Arc::clone(&built)));
            built
        };
        let conjuncts = &self.blueprint.conjuncts;
        ResidualConjuncts::new(conjuncts.len(), satisfaction).lazy_query(
            base,
            has_row_restriction,
            |idx| Blueprint::snapshot_dynamic_expr(&conjuncts[idx].eval),
        )
    }

    #[inline]
    fn lease_runtime(&self) -> LeaseRuntime {
        LeaseRuntime {
            blueprint: Arc::clone(&self.blueprint),
            canonical_slots: Arc::clone(&self.canonical_slots),
            ewma: Arc::clone(&self.ewma),
            dict_filter_cache: Arc::clone(&self.dict_filter_cache),
            conjunct_dyn_gens: self.current_dyn_gens_arc(),
            row_idx_offset: self.row_idx_offset,
            session: self.session.clone(),
        }
    }

    #[inline]
    fn ensure_satisfaction_len(&self, sat: &mut SatisfactionVec) {
        let want = self.blueprint.conjuncts.len();
        if sat.len() < want {
            sat.resize(want, ConjunctSatisfaction::None);
        }
    }

    #[inline]
    fn has_unsatisfied_conjuncts(&self, sat: &[ConjunctSatisfaction]) -> bool {
        ResidualConjuncts::new(self.blueprint.conjuncts.len(), sat).any_remaining()
    }

    #[inline]
    fn needs_residual_filter(&self, state: &LeaseState) -> bool {
        self.has_unsatisfied_conjuncts(&state.satisfaction)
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
        self.telemetry.record_delta(&self.flushed_telemetry, &cur);
        self.flushed_telemetry = cur;
    }

    #[inline]
    fn is_past_limit_cutoff(&self, row_start: u64) -> bool {
        if self.blueprint.is_unnest() {
            // Under `Emit::Unnest`, parent row ordinals do not 1:1 bound unnested output rows
            // (early parent rows can unnest to 0 rows), so disable speculative parent cutoff.
            return self.output.is_done();
        }
        self.output.is_past_limit_cutoff(row_start)
    }

    #[inline]
    fn unnest_chunk_max_rows(&self) -> usize {
        match self.chunking {
            Chunking::Aligned { max_rows } => max_rows.max(1),
            Chunking::Unaligned { target_rows } => target_rows.max(1),
        }
    }

    fn stage_emitted_chunks(&mut self, arr: ArrayRef, take_opt: Option<u64>) -> VortexResult<()> {
        let total = match take_opt {
            Some(take) => usize::try_from(take).unwrap_or(arr.len()).min(arr.len()),
            None => arr.len(),
        };
        if total == 0 {
            return Ok(());
        }
        if self.blueprint.is_unnest() {
            if let Some(chunked) = arr.as_opt::<Chunked>() {
                let mut rem = total;
                for sub_chunk in chunked.chunks() {
                    if rem == 0 {
                        break;
                    }
                    let take = rem.min(sub_chunk.len());
                    self.stage_emitted_chunks(sub_chunk.clone(), Some(take as u64))?;
                    rem -= take;
                }
                return Ok(());
            }
            let max_rows = self.unnest_chunk_max_rows();
            if total > max_rows {
                let mut start = 0usize;
                while start < total {
                    let end = (start + max_rows).min(total);
                    let sub =
                        super::unnest::slice_unnest_batch(&arr, start..end, &mut self.exec_ctx)?;
                    self.ready_batches.push_back(sub);
                    start = end;
                }
                return Ok(());
            }
            if total < arr.len() {
                let sub = super::unnest::slice_unnest_batch(&arr, 0..total, &mut self.exec_ctx)?;
                self.ready_batches.push_back(sub);
                return Ok(());
            }
            self.ready_batches.push_back(arr);
            return Ok(());
        }
        if total < arr.len() {
            self.ready_batches.push_back(arr.slice(0..total)?);
        } else {
            self.ready_batches.push_back(arr);
        }
        Ok(())
    }

    #[inline]
    fn is_pioneer(&self, row_start: u64) -> bool {
        self.output.is_pioneer(row_start)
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
            self.scheduler
                .flush(&mut self.io_session, Some(self.io_scope.as_ref()));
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
        &self.ewma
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

    /// Returns a mutable reference to the worker's accumulated pushdown aggregate state.
    pub fn agg_state_mut(&mut self) -> &mut crate::scan::ScanAggState {
        &mut self.agg_state
    }

    /// Takes ownership of the worker's accumulated pushdown aggregate state.
    pub fn take_agg_state(&mut self) -> crate::scan::ScanAggState {
        std::mem::take(&mut self.agg_state)
    }

    /// Finalizes and returns the worker's accumulated aggregate output scalars.
    pub fn finish_aggregates(&mut self) -> VortexResult<Vec<Scalar>> {
        self.agg_state.finish()
    }

    #[inline]
    fn push_ready_compute(&mut self, work: ComputeWork, est_bytes: usize) {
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
            self.last_slot_est_bytes = est_bytes;
        }
        if self.slots.is_empty() {
            self.slots
                .push(PipelineSlot::PendingIo { pending, est_bytes });
        } else {
            self.deque.push_back(StealableSlot::PendingIo {
                pending: Box::new(pending),
                est_bytes,
            });
        }
    }

    fn release_all_slots(&mut self) {
        for slot in self.slots.drain(..) {
            if slot.holds_active_scout() {
                self.frontier.finish_scout();
            }
        }
        self.deque.clear();
        self.ready_batches.clear();
        self.io_dirty = false;
        self.wave_in_flight = false;
        self.runahead_capped = false;
        self.order_buffer_backpressured = false;
    }

    #[inline]
    pub(super) fn push_ready_batch(&mut self, batch: ArrayRef) {
        if !batch.is_empty() {
            self.ready_batches.push_back(batch);
        }
    }

    pub(super) fn stage_folded_batch(
        &mut self,
        row_range: Range<u64>,
        span_guard: Option<crate::sync::SpanGuard<ArrayRef>>,
        arr: ArrayRef,
    ) -> VortexResult<()> {
        if arr.is_empty() {
            if let Some(guard) = span_guard {
                drop(guard);
            } else {
                self.output.mark_pruned(row_range);
            }
            return Ok(());
        }
        match self.output.clone() {
            OutputControl::RowOrdered {
                buffer: ob,
                reverse_rows,
            } => {
                let arr = if reverse_rows && arr.len() > 1 {
                    let rev_idx =
                        PrimitiveArray::from_iter((0..arr.len() as u64).rev()).into_array();
                    arr.take(rev_idx)?
                } else {
                    arr
                };
                let n = u64::try_from(arr.len()).unwrap_or(u64::MAX);
                let guard = span_guard.unwrap_or_else(|| ob.guard(row_range));
                guard.emit_batch(n, arr, 0);
            }
            OutputControl::Unordered { .. } => {
                drop(span_guard);
                self.stage_emitted_chunks(arr, None)?;
            }
        }
        Ok(())
    }

    fn abort_early(&mut self) {
        let had_remaining = !self.frontier.is_exhausted()
            || self.local_runs.iter().any(|r| r.cursor.remaining() > 0)
            || !self.slots.is_empty()
            || !self.deque.is_empty();
        if had_remaining {
            self.telemetry.mark_cancelled_early();
        }
        self.release_all_slots();
        self.local_runs.clear();
    }

    /// Non-blocking planning step: advances metadata, `Plan::Lazy` footers, `EvidenceSource`
    /// waves, and multi-lease I/O submission up to the adaptive per-worker `SegmentBudget` cap,
    /// returning the highest-priority ready `Batch`, `Compute(ComputeWork)`, `Blocked(Waiter)`,
    /// or `Done`.
    pub fn poll(&mut self) -> VortexResult<Step> {
        let res = self.poll_inner();
        match &res {
            Ok(Step::Batch(arr)) => {
                let n = u64::try_from(arr.len()).unwrap_or(u64::MAX);
                self.stats.batches_emitted += 1;
                self.stats.rows_emitted = self.stats.rows_emitted.saturating_add(n);
                self.flush_telemetry();
            }
            Ok(Step::Done) | Err(_) => {
                self.flush_telemetry();
            }
            Ok(Step::Compute(_) | Step::Blocked(_)) => {}
        }
        res
    }

    /// Feeds a finished [`ComputeResult`] back into the worker.
    ///
    /// Returns `Ok(Some(batch))` immediately if it produced a ready output batch, or `Ok(None)`
    /// if it narrowed a filter, resolved list offsets, folded an aggregate, or buffered into
    /// `OrderBuffer`. Any follow-up or pre-batch lookahead I/O wave is staged and flushed into
    /// `IoScheduler` before returning so downstream operators overlap CPU with next-wave I/O!
    pub fn complete(&mut self, result: ComputeResult) -> VortexResult<Option<ArrayRef>> {
        let out = self.complete_inner(result);
        if let Ok(Some(arr)) = &out {
            let n = u64::try_from(arr.len()).unwrap_or(u64::MAX);
            self.stats.batches_emitted += 1;
            self.stats.rows_emitted = self.stats.rows_emitted.saturating_add(n);
            if let Err(err) = self.stage_pre_batch_lookahead() {
                self.flush_telemetry();
                return Err(err);
            }
            self.flush_telemetry();
        } else if out.is_err() {
            self.flush_telemetry();
        }
        out
    }

    /// Refills and flushes the next lookahead I/O wave right before returning an output batch when
    /// no background wave is currently in flight (skipping row-limit scans or pure in-memory
    /// zero-I/O mocks), overlapping next-chunk reads with downstream CPU even on dynamic-filter scans.
    fn stage_pre_batch_lookahead(&mut self) -> VortexResult<()> {
        if self.cancelled.load(Ordering::Acquire)
            || self.output.is_done()
            || self.output.has_row_limit()
            || (self.last_coalesce_max_size.is_none()
                && !self.local_runs.iter().any(|r| r.is_lazy_parent))
        {
            let _ = self.flush_io_if_dirty();
            return Ok(());
        }
        let has_pending = self.slots.iter().any(PipelineSlot::is_pending) || self.deque.flags().2;
        if !has_pending && !self.has_ready_unlock() {
            let _ = self.admit_pipeline_slots()?;
        }
        let _ = self.flush_io_if_dirty();
        Ok(())
    }

    /// Drives the worker through planning, automatic opportunistic I/O kicks, and CPU compute
    /// until an output [`DriveStep::Batch`], [`DriveStep::Blocked`], or [`DriveStep::Done`] is
    /// reached.
    ///
    /// Guarantees `exec.kick_io()` is called right before every [`ComputeWork`] (overlapping
    /// staged lookahead I/O with CPU decode) and whenever a batch returns with formable reads,
    /// leaving host engines with zero state-machine discretion.
    pub fn drive(
        &mut self,
        exec_ctx: &mut ExecutionCtx,
        exec: &mut impl WorkerExecutor,
    ) -> VortexResult<DriveStep> {
        loop {
            match self.poll()? {
                Step::Batch(arr) => {
                    if self.scheduler.has_formable_io() {
                        exec.kick_io();
                    }
                    return Ok(DriveStep::Batch(arr));
                }
                Step::Compute(work) => {
                    if self.scheduler.has_formable_io() {
                        exec.kick_io();
                    }
                    let res = exec.execute_compute(work, exec_ctx)?;
                    if let Some(arr) = self.complete(res)? {
                        if self.scheduler.has_formable_io() {
                            exec.kick_io();
                        }
                        return Ok(DriveStep::Batch(arr));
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
        match self.poll()? {
            Step::Batch(arr) => Ok(Progress::Batch(arr)),
            Step::Compute(work) => {
                let mut ctx = ExecutionCtx::new(self.session.clone());
                let res = work.execute_with(&mut ctx)?;
                match self.complete(res)? {
                    Some(arr) => Ok(Progress::Batch(arr)),
                    None => {
                        self.stats.yields += 1;
                        Ok(Progress::Yield)
                    }
                }
            }
            Step::Blocked(waiter) => Ok(Progress::Blocked(waiter)),
            Step::Done => Ok(Progress::Done),
        }
    }

    fn poll_inner(&mut self) -> VortexResult<Step> {
        self.agg_state.check_valid()?;

        if self.cancelled.load(Ordering::Acquire) {
            self.telemetry.mark_cancelled_early();
            self.abort_early();
            return Ok(Step::Done);
        }
        if let Some(batch) = self.pop_ready_batch()? {
            self.stage_pre_batch_lookahead()?;
            return Ok(Step::Batch(batch));
        }
        if self.output.is_done() {
            self.abort_early();
            return Ok(Step::Done);
        }

        loop {
            if self.cancelled.load(Ordering::Acquire) {
                self.abort_early();
                return Ok(Step::Done);
            }
            if let Some(batch) = self.pop_ready_batch()? {
                self.stage_pre_batch_lookahead()?;
                return Ok(Step::Batch(batch));
            }
            if self.output.is_done() {
                self.abort_early();
                return Ok(Step::Done);
            }

            // 1. Snapshot worker + steal-pool wake epochs BEFORE polling/admitting slots so any
            //    concurrent `PendingNode`, `PendingEvidence`, or stealable `PendingIo` completion
            //    is guaranteed to advance them, then poll all active slots + own deque.
            let wake_waiter = self.wake_queue.waiter();
            let steal_waiter = self.steal_pool.waiter();
            let polled_progress = self.poll_slots()?;
            if self.wave_in_flight {
                let dq = self.deque.summary();
                let pending_now =
                    self.slots.iter().filter(|s| s.is_pending()).count() + dq.pending_count;
                if pending_now == 0 {
                    self.wave_in_flight = false;
                    let ready_now =
                        self.slots.iter().filter(|s| !s.is_pending()).count() + dq.ready_count;
                    // Background wave finished while `>= 2` ready compute slots are still queued:
                    // I/O is ahead of compute/consumer, so gently pull back `runahead_bytes`.
                    if ready_now >= 2 && self.runahead_initialized {
                        let total_headroom = self.scheduler.prefetch_headroom_bytes();
                        let active_workers = self.active_workers.load(Ordering::Relaxed).max(1);
                        let peer_floor = active_workers.max(self.expected_workers);
                        let active_peers = peer_floor.max(self.scheduler.active_sessions()).max(1);
                        let fair_share = total_headroom / active_peers;
                        let coalesce_cap = self.current_coalesce_max_size();
                        let min_floor = if self.output.has_row_limit() {
                            self.last_slot_est_bytes
                                .max(MIN_RUNAHEAD_FLOOR_BYTES)
                                .min(fair_share)
                        } else {
                            fair_share
                                .min(coalesce_cap)
                                .max(self.last_slot_est_bytes.max(MIN_RUNAHEAD_FLOOR_BYTES))
                                .min(fair_share)
                        };
                        self.runahead_bytes = (self.runahead_bytes / 4 * 3).max(min_floor);
                    }
                }
            }

            // 2. Drain any zero-I/O folded batches or ready contiguous `OrderBuffer` batches before extra planning.
            if let Some(batch) = self.pop_ready_batch()? {
                self.stage_pre_batch_lookahead()?;
                return Ok(Step::Batch(batch));
            }
            if let Some(batch) = self.try_pop_ordered_batch()? {
                self.stage_pre_batch_lookahead()?;
                return Ok(Step::Batch(batch));
            }
            if self.output.is_done() {
                self.abort_early();
                return Ok(Step::Done);
            }

            // 3. If idle locally, steal already-ready in-RAM work (`UnlockIo` > `EmitBatch` >
            //    completed `PendingIo`) from peer deques BEFORE bisect-stealing unstarted
            //    `ConcatRun` chunks — draining `SegmentBudget` RAM and eliminating stragglers.
            if self.slots.is_empty()
                && self.deque.is_empty()
                && let Some(stolen) = self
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
                        return Ok(Step::Compute(work));
                    }
                    StealableSlot::PendingIo { pending, .. } => {
                        self.complete_pending_io(*pending)?;
                        let _ = self.flush_io_if_dirty();
                        continue;
                    }
                    StealableSlot::BenchDummy { .. } => {
                        unreachable!("BenchDummy is only used in BenchStealPool");
                    }
                }
            }

            // 4. Snapshot frontier epoch BEFORE admission so we never miss a wake if empty.
            let frontier_epoch = self.frontier.epoch();

            let limit_waiter = self
                .output
                .order_buffer()
                .filter(|ob| ob.row_limit().initial_limit().is_some())
                .map(|ob| ob.progress_waiter());

            // 5. Unified planner = stealable lookahead: admit demand + budget-bounded lookahead
            //    slots into our stealable `WorkerDeque` (including 1-ahead `Plan::Lazy` footer
            //    overlap) and flush ONCE so `IoScheduler` coalesces the entire wave.
            //    Publish resolved demand promptly whenever `io_dirty` is set, coalescing
            //    what is already available without waiting for unrelated `UnlockIo` compute.
            let admitted = self.admit_pipeline_slots()?;
            let flushed = self.flush_io_if_dirty();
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
                return Ok(Step::Compute(work));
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
                    wake_waiter,
                    steal_waiter,
                    frontier_epoch,
                    limit_waiter.as_ref(),
                ) {
                    // Closed-loop AIMD stall feedback: we hit an I/O stall while our wave was
                    // capped by `runahead_bytes` (not memory budget), so double `runahead_bytes`
                    // up to our live `SegmentBudget` fair share (except while `runahead_initialized`
                    // is still `false` during a cold EWMA probe wave, which expands to full
                    // `fair_share.min(coalesce_cap)` once EWMA warms!).
                    if self.runahead_capped && self.runahead_initialized {
                        let total_headroom = self.scheduler.prefetch_headroom_bytes();
                        let active_workers = self.active_workers.load(Ordering::Relaxed).max(1);
                        let peer_floor = active_workers.max(self.expected_workers);
                        let active_peers = peer_floor.max(self.scheduler.active_sessions()).max(1);
                        let fair_share = total_headroom / active_peers;
                        let grown = if self.runahead_bytes == 0 {
                            self.last_slot_est_bytes
                                .max(MIN_RUNAHEAD_FLOOR_BYTES)
                                .min(fair_share)
                        } else {
                            self.runahead_bytes.saturating_mul(2).min(fair_share)
                        };
                        self.runahead_bytes = grown;
                        self.runahead_capped = false;
                        self.order_buffer_backpressured = false;
                    } else if self.runahead_capped {
                        self.runahead_capped = false;
                        self.order_buffer_backpressured = false;
                    }
                    return Ok(Step::Blocked(waiter));
                }
                // A slot's waiter advanced concurrently while registering; loop immediately!
                continue;
            }

            if let Some(ob) = self.output.order_buffer().cloned() {
                match ob.pop_next() {
                    OrderedStep::Batch {
                        payload,
                        row_limit_take,
                        ..
                    } => {
                        self.stage_emitted_chunks(payload, Some(row_limit_take))?;
                        if let Some(out) = self.ready_batches.pop_front() {
                            return Ok(Step::Batch(out));
                        }
                        continue;
                    }
                    OrderedStep::Blocked(waiter) => {
                        if limit_waiter.as_ref().is_some_and(Waiter::has_advanced) {
                            continue;
                        }
                        if self.order_buffer_backpressured && !self.frontier.is_exhausted() {
                            let bridge_waker = Waker::from(Arc::clone(&self.wake_bridge));
                            if waiter.register(bridge_waker.clone())
                                || self
                                    .frontier
                                    .waiter_at(frontier_epoch)
                                    .register(bridge_waker)
                                || wake_waiter.has_advanced()
                            {
                                continue;
                            }
                            return Ok(Step::Blocked(wake_waiter));
                        }
                        return Ok(Step::Blocked(waiter));
                    }
                    OrderedStep::Done => return Ok(Step::Done),
                }
            }

            if self.cancelled.load(Ordering::Acquire) || self.output.is_done() {
                self.abort_early();
                return Ok(Step::Done);
            }
            if self.steal_pool.total_len() > 0 {
                if steal_waiter.has_advanced() {
                    continue;
                }
                if self.frontier.is_exhausted() {
                    return Ok(Step::Blocked(steal_waiter));
                }
                // Wait on EITHER a stealable peer slot becoming ready/draining OR new frontier work.
                let bridge_waker = Waker::from(Arc::clone(&self.wake_bridge));
                if steal_waiter.register(bridge_waker.clone())
                    || self
                        .frontier
                        .waiter_at(frontier_epoch)
                        .register(bridge_waker)
                    || wake_waiter.has_advanced()
                {
                    continue;
                }
                return Ok(Step::Blocked(wake_waiter));
            }
            if self.frontier.is_exhausted() {
                return Ok(Step::Done);
            }
            return Ok(Step::Blocked(self.frontier.waiter_at(frontier_epoch)));
        }
    }

    fn complete_inner(&mut self, result: ComputeResult) -> VortexResult<Option<ArrayRef>> {
        match *result.outcome {
            ComputeOutcome::Pruned {
                row_range,
                span_guard,
                kv_empty_filter,
                result_cache,
            } => {
                if let Some(meta) = kv_empty_filter {
                    self.maybe_enqueue_filter_bitmap_write(meta, RowSet::empty());
                }
                if let Some(rc) = result_cache {
                    self.maybe_enqueue_empty_result_cache(rc);
                }
                if let Some(guard) = span_guard {
                    drop(guard);
                } else {
                    self.output.mark_pruned(row_range);
                }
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
                    self.advance_filter_step(state, order, next_step, active_rows, &bufs, false)?;
                }
                if !self.has_ready_unlock() {
                    self.flush_io_if_dirty();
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
                values_plan,
                share_id,
                gen_before,
                cached,
                bufs,
            } => {
                let c_idx = order[step];
                let gen_after = self.conjunct_dyn_gen(c_idx);
                if gen_before == gen_after {
                    self.insert_dict_filter_cache(
                        share_id,
                        &values_plan,
                        c_idx,
                        gen_before,
                        cached.clone(),
                    );
                }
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
                        false,
                    )?;
                }
                if !self.has_ready_unlock() {
                    self.flush_io_if_dirty();
                }
                Ok(None)
            }
            ComputeOutcome::ProjectListsResolved { state, bufs } => {
                self.finish_project_io(state, &bufs, true, false)?;
                if !self.has_ready_unlock() {
                    self.flush_io_if_dirty();
                }
                Ok(None)
            }
            ComputeOutcome::UnnestOffsetsResolved {
                state,
                target,
                offsets_plan,
                bufs,
            } => {
                self.after_unnest_offsets_resolved(state, target, offsets_plan, &bufs, false)?;
                if !self.has_ready_unlock() {
                    self.flush_io_if_dirty();
                }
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
                self.start_unnest_elem_filter_phase(
                    state,
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                    &bufs,
                    false,
                )?;
                if !self.has_ready_unlock() {
                    self.flush_io_if_dirty();
                }
                Ok(None)
            }
            ComputeOutcome::UnnestElemFiltered {
                state,
                target,
                final_plan,
                bufs,
            } => {
                self.start_unnest_project_phase(state, target, final_plan, &bufs, false)?;
                if !self.has_ready_unlock() {
                    self.flush_io_if_dirty();
                }
                Ok(None)
            }
            ComputeOutcome::UnnestPageContinue {
                state,
                target,
                next_offsets,
            } => {
                self.after_unnest_offsets_resolved(
                    state,
                    target,
                    next_offsets,
                    &ReadBuffers::empty(),
                    false,
                )?;
                if !self.has_ready_unlock() {
                    self.flush_io_if_dirty();
                }
                Ok(None)
            }
            ComputeOutcome::UnnestPageDecoded {
                mut state,
                target,
                next_offsets,
                next_uncompleted_parent,
                output,
            } => {
                if self.cancelled.load(Ordering::Acquire) || self.output.is_done() {
                    self.finish_terminal_empty_unnest(state)?;
                    return Ok(None);
                }
                match output {
                    DecodedOutput::Empty => {
                        if !state.pending_unnest_subpages.is_empty()
                            && let OutputControl::RowOrdered { .. } = &self.output
                            && let Some(next_p) = next_uncompleted_parent
                        {
                            let sub_end = state.lease.row_range.start.saturating_add(next_p);
                            if let Some(guard) = &mut state.span_guard
                                && sub_end > guard.range().start
                                && sub_end < guard.range().end
                            {
                                let mut chunks = mem::take(&mut state.pending_unnest_subpages);
                                let combined = if chunks.len() == 1 {
                                    chunks.remove(0)
                                } else {
                                    let dtype = chunks[0].dtype().clone();
                                    ChunkedArray::try_new(chunks, dtype)?.into_array()
                                };
                                let n = u64::try_from(combined.len()).unwrap_or(u64::MAX);
                                guard.advance(sub_end, n, combined);
                            }
                        }
                        self.after_unnest_offsets_resolved(
                            state,
                            target,
                            next_offsets,
                            &ReadBuffers::empty(),
                            false,
                        )?;
                        if !self.has_ready_unlock() {
                            self.flush_io_if_dirty();
                        }
                        if let OutputControl::RowOrdered { buffer: ob, .. } = self.output.clone() {
                            match ob.pop_next() {
                                OrderedStep::Batch {
                                    payload,
                                    row_limit_take,
                                    ..
                                } => {
                                    self.stage_emitted_chunks(payload, Some(row_limit_take))?;
                                    return Ok(self.ready_batches.pop_front());
                                }
                                OrderedStep::Blocked(_) => return Ok(None),
                                OrderedStep::Done => {
                                    self.abort_early();
                                    return Ok(None);
                                }
                            }
                        }
                        Ok(None)
                    }
                    DecodedOutput::Project(arr) => match self.output.clone() {
                        OutputControl::Unordered {
                            remaining: None, ..
                        } => {
                            self.after_unnest_offsets_resolved(
                                state,
                                target,
                                next_offsets,
                                &ReadBuffers::empty(),
                                false,
                            )?;
                            if !self.has_ready_unlock() {
                                self.flush_io_if_dirty();
                            }
                            if self.ready_batches.is_empty()
                                && arr.len() <= self.unnest_chunk_max_rows()
                            {
                                return Ok(Some(arr));
                            }
                            self.stage_emitted_chunks(arr, None)?;
                            self.pop_ready_batch()
                        }
                        OutputControl::Unordered {
                            remaining: Some(_), ..
                        } => {
                            self.stage_emitted_chunks(arr, None)?;
                            let out = self.pop_ready_batch()?;
                            if self.output.is_done() {
                                drop(state);
                            } else {
                                self.after_unnest_offsets_resolved(
                                    state,
                                    target,
                                    next_offsets,
                                    &ReadBuffers::empty(),
                                    false,
                                )?;
                                if !self.has_ready_unlock() {
                                    self.flush_io_if_dirty();
                                }
                            }
                            Ok(out)
                        }
                        OutputControl::RowOrdered { buffer: ob, .. } => {
                            let lease_range = state.lease.row_range.clone();
                            let sub_end_opt = next_uncompleted_parent
                                .map(|p| lease_range.start.saturating_add(p));
                            let guard_range = state
                                .span_guard
                                .get_or_insert_with(|| ob.guard(lease_range))
                                .range();

                            if let Some(sub_end) = sub_end_opt
                                && sub_end > guard_range.start
                                && sub_end < guard_range.end
                            {
                                let combined = if state.pending_unnest_subpages.is_empty() {
                                    arr
                                } else {
                                    let mut chunks = mem::take(&mut state.pending_unnest_subpages);
                                    chunks.push(arr);
                                    let dtype = chunks[0].dtype().clone();
                                    ChunkedArray::try_new(chunks, dtype)?.into_array()
                                };
                                let n = u64::try_from(combined.len()).unwrap_or(u64::MAX);
                                if let Some(guard) = &mut state.span_guard {
                                    guard.advance(sub_end, n, combined);
                                }
                                if ob.is_done() {
                                    drop(state);
                                } else {
                                    self.after_unnest_offsets_resolved(
                                        state,
                                        target,
                                        next_offsets,
                                        &ReadBuffers::empty(),
                                        false,
                                    )?;
                                    if !self.has_ready_unlock() {
                                        self.flush_io_if_dirty();
                                    }
                                }
                                match ob.pop_next() {
                                    OrderedStep::Batch {
                                        payload,
                                        row_limit_take,
                                        ..
                                    } => {
                                        self.stage_emitted_chunks(payload, Some(row_limit_take))?;
                                        Ok(self.ready_batches.pop_front())
                                    }
                                    OrderedStep::Blocked(_) => Ok(None),
                                    OrderedStep::Done => {
                                        self.abort_early();
                                        Ok(None)
                                    }
                                }
                            } else if !self.output.has_row_limit()
                                && state.pending_unnest_subpages.is_empty()
                                && guard_range.start == ob.next_expected_row()
                            {
                                self.after_unnest_offsets_resolved(
                                    state,
                                    target,
                                    next_offsets,
                                    &ReadBuffers::empty(),
                                    false,
                                )?;
                                if !self.has_ready_unlock() {
                                    self.flush_io_if_dirty();
                                }
                                if self.ready_batches.is_empty()
                                    && arr.len() <= self.unnest_chunk_max_rows()
                                {
                                    return Ok(Some(arr));
                                }
                                self.stage_emitted_chunks(arr, None)?;
                                Ok(self.ready_batches.pop_front())
                            } else {
                                state.pending_unnest_subpages.push(arr);
                                let limit_satisfied =
                                    ob.row_limit().initial_limit().is_some_and(|init_lim| {
                                        guard_range.start == ob.next_expected_row()
                                            && state
                                                .pending_unnest_subpages
                                                .iter()
                                                .map(|c| c.len() as u64)
                                                .sum::<u64>()
                                                >= init_lim
                                    });
                                if limit_satisfied {
                                    self.finish_terminal_empty_unnest(state)?;
                                    match ob.pop_next() {
                                        OrderedStep::Batch {
                                            payload,
                                            row_limit_take,
                                            ..
                                        } => {
                                            self.stage_emitted_chunks(
                                                payload,
                                                Some(row_limit_take),
                                            )?;
                                            Ok(self.ready_batches.pop_front())
                                        }
                                        OrderedStep::Blocked(_) => Ok(None),
                                        OrderedStep::Done => {
                                            self.abort_early();
                                            Ok(None)
                                        }
                                    }
                                } else {
                                    self.after_unnest_offsets_resolved(
                                        state,
                                        target,
                                        next_offsets,
                                        &ReadBuffers::empty(),
                                        false,
                                    )?;
                                    if !self.has_ready_unlock() {
                                        self.flush_io_if_dirty();
                                    }
                                    Ok(None)
                                }
                            }
                        }
                    },
                    DecodedOutput::AggregateRows(count) => {
                        self.agg_state.fold_row_count(count)?;
                        self.after_unnest_offsets_resolved(
                            state,
                            target,
                            next_offsets,
                            &ReadBuffers::empty(),
                            false,
                        )?;
                        if !self.has_ready_unlock() {
                            self.flush_io_if_dirty();
                        }
                        Ok(None)
                    }
                    DecodedOutput::AggregateBatch(agg_arr) => {
                        let bp = Arc::clone(&self.blueprint);
                        let reqs = bp.aggregates();
                        self.agg_state
                            .fold_batch(&agg_arr, reqs, &mut self.exec_ctx)?;
                        self.after_unnest_offsets_resolved(
                            state,
                            target,
                            next_offsets,
                            &ReadBuffers::empty(),
                            false,
                        )?;
                        if !self.has_ready_unlock() {
                            self.flush_io_if_dirty();
                        }
                        Ok(None)
                    }
                }
            }
            ComputeOutcome::Decoded {
                row_range,
                span_guard,
                output,
                result_cache,
            } => match output {
                DecodedOutput::Empty => {
                    if let Some(rc) = result_cache {
                        self.maybe_enqueue_empty_result_cache(rc);
                    }
                    if let Some(guard) = span_guard {
                        drop(guard);
                    } else {
                        self.output.mark_pruned(row_range);
                    }
                    Ok(None)
                }
                DecodedOutput::AggregateRows(count) => {
                    if let Some(rc) = result_cache {
                        let reqs = self.blueprint.aggregates();
                        let mut lease_agg = ScanAggState::try_new(reqs)?;
                        lease_agg.fold_row_count(count)?;
                        if let Ok(partials) = lease_agg.export_partials() {
                            self.maybe_enqueue_agg_partials_cache(rc, partials, count);
                        }
                        self.agg_state.merge_from(&mut lease_agg)?;
                    } else {
                        self.agg_state.fold_row_count(count)?;
                    }
                    if let Some(guard) = span_guard {
                        drop(guard);
                    } else {
                        self.output.mark_pruned(row_range);
                    }
                    Ok(None)
                }
                DecodedOutput::AggregateBatch(agg_arr) => {
                    let bp = Arc::clone(&self.blueprint);
                    let reqs = bp.aggregates();
                    if let Some(rc) = result_cache {
                        let mut lease_agg = ScanAggState::try_new(reqs)?;
                        lease_agg.fold_batch(&agg_arr, reqs, &mut self.exec_ctx)?;
                        let rows_out = u64::try_from(agg_arr.len()).unwrap_or(u64::MAX);
                        if let Ok(partials) = lease_agg.export_partials() {
                            self.maybe_enqueue_agg_partials_cache(rc, partials, rows_out);
                        }
                        self.agg_state.merge_from(&mut lease_agg)?;
                    } else {
                        self.agg_state
                            .fold_batch(&agg_arr, reqs, &mut self.exec_ctx)?;
                    }
                    if let Some(guard) = span_guard {
                        drop(guard);
                    } else {
                        self.output.mark_pruned(row_range);
                    }
                    Ok(None)
                }
                DecodedOutput::Project(arr) => {
                    if let Some(rc) = result_cache {
                        self.maybe_enqueue_array_result_cache(rc, &arr);
                    }
                    match self.output.clone() {
                        OutputControl::RowOrdered {
                            buffer: ob,
                            reverse_rows,
                        } => {
                            let arr = if reverse_rows && arr.len() > 1 {
                                let rev_idx =
                                    PrimitiveArray::from_iter((0..arr.len() as u64).rev())
                                        .into_array();
                                arr.take(rev_idx)?
                            } else {
                                arr
                            };
                            let n = u64::try_from(arr.len()).unwrap_or(u64::MAX);
                            let guard = span_guard.unwrap_or_else(|| ob.guard(row_range));
                            guard.emit_batch(n, arr, 0);
                            match ob.pop_next() {
                                OrderedStep::Batch {
                                    payload,
                                    row_limit_take,
                                    ..
                                } => {
                                    self.stage_emitted_chunks(payload, Some(row_limit_take))?;
                                    Ok(self.ready_batches.pop_front())
                                }
                                OrderedStep::Blocked(_) => Ok(None),
                                OrderedStep::Done => {
                                    self.abort_early();
                                    Ok(None)
                                }
                            }
                        }
                        OutputControl::Unordered {
                            remaining: None, ..
                        } => {
                            if self.ready_batches.is_empty()
                                && (!self.blueprint.is_unnest()
                                    || arr.len() <= self.unnest_chunk_max_rows())
                            {
                                return Ok(Some(arr));
                            }
                            self.stage_emitted_chunks(arr, None)?;
                            self.pop_ready_batch()
                        }
                        OutputControl::Unordered {
                            remaining: Some(_), ..
                        } => {
                            self.stage_emitted_chunks(arr, None)?;
                            self.pop_ready_batch()
                        }
                    }
                }
            },
        }
    }

    fn pop_ready_batch(&mut self) -> VortexResult<Option<ArrayRef>> {
        while let Some(arr) = self.ready_batches.pop_front() {
            if arr.is_empty() {
                continue;
            }
            if let OutputControl::Unordered {
                remaining: Some(rem),
                ..
            } = self.output.clone()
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
                    self.frontier.notify_waiters();
                    self.steal_pool.notify_all();
                    self.abort_early();
                    return Ok(None);
                }
                if rem.load(Ordering::Acquire) == 0 {
                    self.frontier.notify_waiters();
                    self.steal_pool.notify_all();
                }
                if claimed < n {
                    if !self.frontier.is_exhausted()
                        || self.local_runs.iter().any(|r| r.cursor.remaining() > 0)
                        || !self.slots.is_empty()
                        || !self.deque.is_empty()
                        || !self.ready_batches.is_empty()
                    {
                        self.telemetry.mark_cancelled_early();
                    }
                    let take_usize = usize::try_from(claimed).unwrap_or(arr.len());
                    if self.blueprint.is_unnest() {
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

    fn try_pop_ordered_batch(&mut self) -> VortexResult<Option<ArrayRef>> {
        let Some(ob) = self.output.order_buffer().cloned() else {
            return Ok(None);
        };
        match ob.pop_next() {
            OrderedStep::Batch {
                payload,
                row_limit_take,
                ..
            } => {
                self.stage_emitted_chunks(payload, Some(row_limit_take))?;
                Ok(self.ready_batches.pop_front())
            }
            OrderedStep::Blocked(_) | OrderedStep::Done => Ok(None),
        }
    }

    /// Picks the highest-priority ready [`ComputeWork`] across `self.slots` and `self.deque`:
    /// 1. `unlocks_io == true` first (lowest `row_start`) so dependent I/O waves launch before
    ///    entering a terminal `Project` decode.
    /// 2. Earliest `EmitBatch` (lowest `row_start`) so `OrderBuffer` / `Pioneer` advances first.
    fn pick_ready_compute(&mut self) -> Option<ComputeWork> {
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
        &self,
        worker_waiter: Waiter,
        steal_waiter: Waiter,
        frontier_epoch: u64,
        ordered_limit: Option<&Waiter>,
    ) -> Option<Waiter> {
        // A sibling can satisfy LIMIT while this worker is waiting for a slow
        // footer. Register against the epochs captured before admission.
        let limited = self.output.has_row_limit();
        if limited && self.output.is_done() {
            return None;
        }
        let has_deque = !self.deque.is_empty();
        // Fast path: 1 local `PendingIo` slot and empty deque returns its `ReadBatch` waiter
        // directly (zero bridging, zero draining).
        if !limited
            && !self.lazy_scout_blocked
            && !has_deque
            && self.slots.len() == 1
            && let PipelineSlot::PendingIo { pending, .. } = &self.slots[0]
        {
            return pending.batch.waiter();
        }
        if !has_deque && self.slots.is_empty() {
            return None;
        }
        if !limited && !self.lazy_scout_blocked && has_deque && self.slots.is_empty() {
            if steal_waiter.has_advanced() || self.deque.has_any_ready() {
                return None;
            }
            return Some(steal_waiter);
        }

        if worker_waiter.has_advanced() {
            return None;
        }
        let bridge_waker = Waker::from(Arc::clone(&self.wake_bridge));
        if ordered_limit.is_some_and(|waiter| waiter.register(bridge_waker.clone())) {
            return None;
        }
        if (self.lazy_scout_blocked || (limited && ordered_limit.is_none()))
            && self
                .frontier
                .waiter_at(frontier_epoch)
                .register(bridge_waker.clone())
        {
            return None;
        }
        if has_deque && (self.deque.has_any_ready() || steal_waiter.register(bridge_waker.clone()))
        {
            return None;
        }
        for slot in &self.slots {
            if let PipelineSlot::PendingIo { pending, .. } = slot {
                let w = pending.batch.waiter()?;
                if w.register(bridge_waker.clone()) {
                    return None;
                }
            }
        }
        if worker_waiter.has_advanced() {
            None
        } else {
            Some(worker_waiter)
        }
    }

    fn complete_pending_io(&mut self, pending: PendingIo) -> VortexResult<()> {
        match pending.batch.poll() {
            ReadBatchStep::Ready(Ok(handles)) => {
                let mut entries = pending.carried_bufs.into_placed_entries();
                entries.extend(pending.targets.into_iter().zip(handles));
                let bufs = ReadBuffers::from_placed_entries(entries);
                self.on_pending_io_ready(pending.state, pending.phase, bufs)
            }
            ReadBatchStep::Ready(Err(e)) => Err(vortex_error::vortex_err!("{e}")),
            ReadBatchStep::Blocked(_) => {
                let est_bytes = pending.carried_bufs.total_bytes();
                self.push_pending_io(pending, est_bytes);
                Ok(())
            }
        }
    }

    /// Polls every pending slot in `self.slots` and completed `PendingIo`s in `self.deque`.
    /// Returns `true` if at least one slot transitioned or completed.
    fn poll_slots(&mut self) -> VortexResult<bool> {
        let mut progressed = false;
        let slots = std::mem::take(&mut self.slots);
        let mut iter = slots.into_iter();
        while let Some(slot) = iter.next() {
            match slot {
                ready @ PipelineSlot::ReadyCompute { .. } => {
                    self.slots.push(ready);
                }
                PipelineSlot::PendingIo { pending, est_bytes } => match pending.batch.poll() {
                    ReadBatchStep::Blocked(_) => {
                        self.slots
                            .push(PipelineSlot::PendingIo { pending, est_bytes });
                    }
                    ReadBatchStep::Ready(results) => {
                        progressed = true;
                        let handles = match results {
                            Ok(h) => h,
                            Err(e) => {
                                self.slots.extend(iter);
                                return Err(vortex_error::vortex_err!("{e}"));
                            }
                        };
                        let mut entries = pending.carried_bufs.into_placed_entries();
                        entries.extend(pending.targets.into_iter().zip(handles));
                        let bufs = ReadBuffers::from_placed_entries(entries);
                        if let Err(e) = self.on_pending_io_ready(pending.state, pending.phase, bufs)
                        {
                            self.slots.extend(iter);
                            return Err(e);
                        }
                    }
                },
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
        }

        if !self.deque.is_empty() {
            let mut ready_io = Vec::new();
            self.deque.drain_ready_io(&mut ready_io);
            for pending in ready_io {
                progressed = true;
                self.complete_pending_io(pending)?;
            }
        }
        Ok(progressed)
    }

    pub(super) fn revalidate_satisfaction(&self, sat: &mut [ConjunctSatisfaction]) -> bool {
        if !self.has_any_dynamic_conjunct() {
            return false;
        }
        let mut invalidated = false;
        for (c_idx, slot) in sat.iter_mut().enumerate() {
            if let ConjunctSatisfaction::AllAtGen(g) = *slot
                && self.conjunct_dyn_gen(c_idx) != g
            {
                *slot = ConjunctSatisfaction::None;
                invalidated = true;
            }
        }
        invalidated
    }

    #[inline]
    fn has_stale_dynamic_satisfaction(&self, sat: &[ConjunctSatisfaction]) -> bool {
        if !self.has_any_dynamic_conjunct() {
            return false;
        }
        sat.iter().enumerate().any(|(c_idx, slot)| {
            matches!(*slot, ConjunctSatisfaction::AllAtGen(g) if self.conjunct_dyn_gen(c_idx) != g)
        })
    }

    fn try_revalidate_ready_compute(
        &mut self,
        work: ComputeWork,
    ) -> VortexResult<Option<ComputeWork>> {
        if !work.inner.state.pending_unnest_subpages.is_empty()
            || !self.has_stale_dynamic_satisfaction(&work.inner.state.satisfaction)
        {
            return Ok(Some(work));
        }
        let crate::scan::compute::ComputeWorkInner {
            mut state,
            bufs,
            kind,
            ..
        } = *work.inner;
        match kind {
            ComputeKind::FilterStep { active_rows, .. }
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
        let global_range = state.lease.row_range.clone();
        if !self.prune_live_rows_with_retained_evidence(
            &global_range,
            &mut state.lease.live_rows,
            &mut state.lease.lease_evidence,
        )? {
            if let Some(guard) = state.span_guard.take() {
                drop(guard);
            } else {
                self.output.mark_pruned(state.lease.row_range);
            }
            return Ok(());
        }
        let order = self.ewma.ordered_conjuncts_with_priors(
            self.blueprint.conjuncts.len(),
            0,
            &self.blueprint.conjunct_priors,
        );
        let active_rows = state.lease.live_rows.clone();
        self.advance_filter_step(state, order.to_vec(), 0, active_rows, bufs, false)
    }

    fn on_pending_io_ready(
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
                self.advance_filter_step(state, order, step, active_rows, &bufs, false)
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
                let work = ComputeWork::new(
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
                if state.pending_unnest_subpages.is_empty()
                    && self.revalidate_satisfaction(&mut state.satisfaction)
                {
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
                if state.pending_unnest_subpages.is_empty()
                    && self.revalidate_satisfaction(&mut state.satisfaction)
                {
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.finish_unnest_elem_filter_io(
                    state,
                    target,
                    offsets_plan,
                    rem_offsets,
                    elem_rows,
                    &bufs,
                    false,
                )
            }
            LeasePhase::UnnestProject { target, final_plan } => {
                let mut state = state;
                if state.pending_unnest_subpages.is_empty()
                    && self.revalidate_satisfaction(&mut state.satisfaction)
                {
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.finish_unnest_project_io(state, target, final_plan, &bufs, false, false)
            }
            LeasePhase::Project => {
                let mut state = state;
                if self.revalidate_satisfaction(&mut state.satisfaction) {
                    return self.rerun_invalidated_dynamic_filter(state, &bufs);
                }
                self.finish_project_io(state, &bufs, false, false)
            }
        }
    }

    /// Returns the `CoalesceConfig::max_size` observed on the active object's `ObjectSpec`
    /// (`0` when coalescing is explicitly disabled via `coalesce: None`), so per-worker lookahead
    /// adapts automatically to NVMe (`2 MiB`), cloud object storage (`16 MiB`), or in-memory
    /// (`64 KiB`) with zero magic constants and zero probes on unpruned future chunks.
    #[inline]
    fn current_coalesce_max_size(&self) -> usize {
        match self.last_coalesce_max_size {
            Some(cap) => cap,
            None if self.max_concurrent_lazy_scouts > 1 => {
                MIN_RUNAHEAD_FLOOR_BYTES.saturating_mul(self.max_concurrent_lazy_scouts)
            }
            None => 0,
        }
    }

    /// Unified budget-driven double-buffered AIMD planner (= lookahead):
    /// - Always admits a demand slot when `self.slots.is_empty()`.
    /// - Launches coalesced lookahead waves bounded strictly by live `SegmentBudget` headroom
    ///   (`fair_share = total_headroom / active_peers`) and the closed-loop AIMD `runahead_bytes`
    ///   target (no hardcoded slot counts), avoiding trickle 1-chunk refills while a background
    ///   wave is already in flight and overlapping 1-ahead `Plan::Lazy` footers.
    fn admit_pipeline_slots(&mut self) -> VortexResult<bool> {
        let mut admitted_any = false;
        let mut zero_io_lookahead_admits = 0usize;
        let mut wave_lookahead_claims = 0u64;
        self.lazy_scout_blocked = false;
        self.runahead_capped = false;
        self.order_buffer_backpressured = false;
        let initial_has_pending_io = self.slots.iter().any(PipelineSlot::is_pending)
            || self.deque.summary().pending_count > 0;
        let mut launched_bg_wave = false;

        loop {
            // Prune any exhausted runs from the top of `self.local_runs`.
            while self
                .local_runs
                .last()
                .is_some_and(|r| r.cursor.remaining() == 0)
            {
                self.local_runs.pop();
            }

            let is_lookahead = !self.slots.is_empty() || !self.deque.is_empty();
            if is_lookahead {
                let active_lazy_scouts = self.slots.iter().filter(|s| s.is_scout_lazy()).count();
                let total_headroom = self.scheduler.prefetch_headroom_bytes();
                if total_headroom == 0 {
                    break;
                }
                let active_workers = self.active_workers.load(Ordering::Relaxed).max(1);
                let peer_floor = active_workers.max(self.expected_workers);
                let active_peers = peer_floor.max(self.scheduler.active_sessions()).max(1);
                let fair_share = total_headroom / active_peers;
                let coalesce_cap = self.current_coalesce_max_size();
                if fair_share == 0 || coalesce_cap == 0 {
                    break;
                }

                if !self.runahead_initialized {
                    let ewma_cold = (0..self.blueprint.conjuncts.len())
                        .all(|c_idx| self.ewma.selectivity_ppm(c_idx, 0).is_none());
                    let cold_ewma_probe = ewma_cold
                        && self.stats.late_mat_morsels > 0
                        && self.stats.fused_single_rtt_morsels == 0
                        && self.late_mat_gate.mode
                            == crate::kernel::LateMaterializationMode::Adaptive
                        && !self.blueprint.conjuncts.is_empty();
                    if cold_ewma_probe {
                        // Cold EWMA probe wave on adaptive late materialization: cap Wave 1 at
                        // 2 morsels (`last_slot_est_bytes * 2`) without marking
                        // `runahead_initialized = true` yet so Wave 1 warms EWMA, and as soon as
                        // EWMA records its first filter selectivity (`!ewma_cold`), Wave 2
                        // immediately expands to the full `fair_share.min(coalesce_cap)` window.
                        self.runahead_bytes = self
                            .last_slot_est_bytes
                            .max(MIN_RUNAHEAD_FLOOR_BYTES)
                            .saturating_mul(2)
                            .min(fair_share.min(coalesce_cap));
                    } else {
                        self.runahead_bytes = if self.output.has_row_limit() {
                            0
                        } else {
                            fair_share.min(coalesce_cap)
                        };
                        self.runahead_initialized = true;
                    }
                }
                let target_wave_bytes = self.runahead_bytes.min(fair_share);

                let dq = self.deque.summary();
                let mut slot_ready_bytes = 0usize;
                let mut slot_pending_bytes = 0usize;
                let mut has_ready_unlock = dq.has_ready_unlock;
                let mut has_ready_emit = dq.has_ready_emit;
                let mut pending_count = dq.pending_count;
                for s in &self.slots {
                    if s.is_pending() {
                        pending_count += 1;
                        slot_pending_bytes = slot_pending_bytes
                            .saturating_add(s.est_bytes().max(MIN_RUNAHEAD_FLOOR_BYTES));
                    } else {
                        slot_ready_bytes = slot_ready_bytes.saturating_add(s.est_bytes());
                        if s.is_ready_unlock() {
                            has_ready_unlock = true;
                        } else {
                            has_ready_emit = true;
                        }
                    }
                }
                let pending_bytes = slot_pending_bytes.saturating_add(dq.pending_bytes);
                let in_flight_bytes = slot_ready_bytes
                    .saturating_add(dq.ready_bytes)
                    .saturating_add(pending_bytes);

                // Prioritize running a ready `UnlockIo` compute step (filter, dict values, list
                // offsets) before admitting extra lookahead chunks so it populates caches/EWMA
                // and launches its own next I/O wave immediately.
                if has_ready_unlock {
                    break;
                }
                // Double-buffered wave discipline: if a terminal batch is ready AND a background
                // I/O wave was ALREADY in flight when we entered (or the scan is zero-I/O
                // in-memory), hand the CPU task to the host immediately without trickle-refilling
                // 1 chunk at a time! Conversely, if the prior background wave just finished
                // (`!initial_has_pending_io`), let this loop stage a full coalesced next wave up
                // to `target_wave_bytes` before flushing ONCE.
                if has_ready_emit
                    && (initial_has_pending_io || (in_flight_bytes == 0 && pending_count == 0))
                {
                    break;
                }
                // Avoid queuing unbounded cached chunks when zero I/O is being generated.
                if has_ready_emit && zero_io_lookahead_admits >= 1 {
                    break;
                }

                // 1-ahead `Plan::Lazy` overlap: when we have a parent run beneath the current
                // chunk run, the current run has `<= 1` unclaimed chunk left, and no `ScoutLazy`
                // is already in flight, open the next lazy child from the immediate non-empty
                // parent (guarding against `RowOrdered` `LIMIT` cutoffs!).
                if !self.output.has_row_limit()
                    && active_lazy_scouts < self.max_concurrent_lazy_scouts
                    && in_flight_bytes < fair_share
                    && self.local_runs.len() >= 2
                    && self
                        .local_runs
                        .last()
                        .is_some_and(|top| top.cursor.remaining() <= 1)
                {
                    let parent_opt = self.local_runs[..self.local_runs.len() - 1]
                        .iter()
                        .rev()
                        .find(|r| r.cursor.remaining() > 0)
                        .cloned();
                    if let Some(parent) = parent_opt {
                        let (claimed, end) = parent.cursor.snapshot();
                        let rem = end.saturating_sub(claimed);
                        let next_i = usize::try_from(claimed).unwrap_or(usize::MAX);
                        let blocked = parent.row_range(next_i).is_some_and(|r| {
                            self.is_past_limit_cutoff(r.start)
                                || self
                                    .output
                                    .order_buffer()
                                    .is_some_and(|ob| ob.try_admit(r.start).is_err())
                        });
                        if rem > 0
                            && parent.is_lazy_child(next_i)
                            && !blocked
                            && (peer_floor == 1 || rem >= 2)
                            && self.claim_from_run(&parent, true)?
                        {
                            admitted_any = true;
                            continue;
                        }
                    }
                }

                // LIMIT suppresses speculative payloads, but a stalled footer
                // must not prevent another admitted file from producing the
                // first result. With only lazy scouts pending, allow a bounded
                // discovery wave and one demand slot for a ready descendant.
                let discovering = self.max_concurrent_lazy_scouts > 1
                    && active_lazy_scouts > 0
                    && self.slots.len() == active_lazy_scouts
                    && self.deque.is_empty()
                    && self.output.order_buffer().is_none()
                    && self.priority_order.is_none()
                    && !self.has_any_dynamic_conjunct();
                let target_wave_bytes = if discovering {
                    let discovery = crate::kernel::admission::AdmissionWindow::new(
                        self.max_concurrent_lazy_scouts,
                        fair_share,
                    );
                    target_wave_bytes.max(discovery.discovery_bytes(
                        active_lazy_scouts,
                        pending_bytes,
                        MIN_RUNAHEAD_FLOOR_BYTES,
                    ))
                } else {
                    target_wave_bytes
                };

                // Stop once this wave reaches our AIMD target byte window (flagging
                // `runahead_capped` if memory headroom would allow a larger wave on stall).
                if pending_bytes >= target_wave_bytes {
                    if target_wave_bytes < fair_share {
                        self.runahead_capped = true;
                    }
                    break;
                }
                // Hard memory-budget cap (still allow 1 next-wave slot when `has_ready_emit &&
                // pending_count == 0 && in_flight_bytes < total_headroom` so giant single chunks
                // still overlap I/O).
                if in_flight_bytes >= fair_share
                    && !(has_ready_emit && pending_count == 0 && in_flight_bytes < total_headroom)
                {
                    break;
                }

                if self.output.has_row_limit() && self.output.order_buffer().is_some() {
                    // Prefix claims share the demand path. Never bypass the limit via a
                    // queued tail lease, and never issue optional work past a dynamic update.
                    if self.has_any_dynamic_conjunct()
                        || active_lazy_scouts >= self.max_concurrent_lazy_scouts
                        || wave_lookahead_claims > 0
                        || !self.admit_prefix(true)?
                    {
                        break;
                    }
                    wave_lookahead_claims += 1;
                    admitted_any = true;
                    continue;
                }

                // First drain any ready `Lease` or non-lazy `Scout` on `self.frontier` (such as
                // `Plan::Indexed` children unwrapped during lookahead or sliced zone `Lease`s
                // pushed by an enclosing `Plan::Indexed`) into our stealable `WorkerDeque` so
                // multi-window Parquet and zoned Vortex plans coalesce into a single RTT!
                // Skip when `priority_order` or any dynamic filter conjunct is active (Top-K /
                // HashJoin dynamic pruning): zones queued on `frontier` must wait for the first
                // batch to tighten the dynamic threshold before later zones are admitted.
                if self.priority_order.is_none()
                    && !self.has_any_dynamic_conjunct()
                    && let Some((work, satisfaction, retained_evidence)) =
                        self.frontier.pop_front_if(|front_rs, is_lazy_scout| {
                            let lazy_ok = active_lazy_scouts < self.max_concurrent_lazy_scouts
                                || !is_lazy_scout;
                            let ob_ok = self
                                .output
                                .order_buffer()
                                .is_none_or(|ob| ob.try_admit(front_rs).is_ok());
                            lazy_ok && !self.is_past_limit_cutoff(front_rs) && ob_ok
                        })
                {
                    let prev_pending = pending_count;
                    let was_scout = matches!(work, FrontierWork::Scout(_));
                    admitted_any = true;
                    match work {
                        FrontierWork::Lease(mut lease) => {
                            if lease.lease_evidence.is_empty() && !retained_evidence.is_empty() {
                                lease.lease_evidence = retained_evidence;
                            }
                            self.start_lease(LeaseState::new(lease, satisfaction), true)?;
                        }
                        FrontierWork::Scout(scout) => {
                            self.expand_scout(scout, satisfaction, retained_evidence, true, None)?;
                        }
                    }
                    let now_pending = self
                        .slots
                        .iter()
                        .filter(|s| s.is_pending())
                        .count()
                        .saturating_add(self.deque.summary().pending_count);
                    if now_pending == prev_pending {
                        if !was_scout || self.frontier.peek_front_row_start().is_none() {
                            zero_io_lookahead_admits += 1;
                        }
                    } else if has_ready_emit && !initial_has_pending_io {
                        launched_bg_wave = true;
                    }
                    continue;
                }

                // Claim next lookahead chunk into our stealable `WorkerDeque` so contiguous small
                // chunks coalesce into 1 `PhysicalRead` while remaining stealable by idle peers!
                let Some(top_run) = self.local_runs.last().cloned() else {
                    break;
                };
                let (claimed, end) = top_run.cursor.snapshot();
                let rem = u64::from(end.saturating_sub(claimed));
                if rem == 0 {
                    continue;
                }
                if peer_floor > 1 {
                    // When an outer `Plan::Lazy` multi-file run still has unclaimed files
                    // (`self.local_runs.len() >= 2 && self.local_runs[0].cursor.remaining() > 0`),
                    // each worker owns its own file and should stage full `target_wave_bytes`
                    // coalesced reads across its file's chunks. Otherwise (`local_runs.len() == 1`
                    // or tail files after the outer table run empties), cap per-wave lookahead
                    // claims using the run's original `initial_len` (preserved across `try_split`)
                    // rather than double-dividing an already-bisected sub-run's `rem`.
                    let outer_has_files =
                        self.local_runs.len() >= 2 && self.local_runs[0].cursor.remaining() > 0;
                    if !outer_has_files {
                        let peers_u64 = peer_floor as u64;
                        let mut max_wave_claims = u64::from(top_run.initial_len)
                            .div_ceil(peers_u64)
                            .saturating_sub(1);
                        if self.last_object_rtt_ns > 0
                            && self.last_object_rtt_ns < self.late_mat_gate.min_rtt_ns_for_fusion
                        {
                            // Local NVMe: cap at 1 lookahead morsel (2 total) to avoid L2 thrash
                            // and tail stragglers when synchronous `pread` gets no DMA overlap.
                            max_wave_claims = max_wave_claims.min(1);
                        }
                        if wave_lookahead_claims >= max_wave_claims {
                            break;
                        }
                    }
                }
                let next_i = usize::try_from(claimed).unwrap_or(usize::MAX);
                let Some(range) = top_run.row_range(next_i) else {
                    break;
                };
                if self.is_past_limit_cutoff(range.start) {
                    break;
                }
                if self
                    .output
                    .order_buffer()
                    .is_some_and(|ob| !ob.can_admit(range.start))
                {
                    break;
                }
                // Cap concurrent `Plan::Lazy` scouts per worker according to `ScanOptions`
                // (default `1`, configurable higher for high-RTT object stores).
                if active_lazy_scouts >= self.max_concurrent_lazy_scouts
                    && (top_run.is_lazy_parent || top_run.sequence_dtype().is_some())
                {
                    break;
                }

                let prev_pending = pending_count;
                if !self.claim_from_run(&top_run, true)? {
                    break;
                }
                admitted_any = true;
                wave_lookahead_claims += 1;
                let now_pending = self
                    .slots
                    .iter()
                    .filter(|s| s.is_pending())
                    .count()
                    .saturating_add(self.deque.summary().pending_count);
                if now_pending == prev_pending {
                    if self.frontier.peek_front_row_start().is_none() {
                        zero_io_lookahead_admits += 1;
                    }
                } else if has_ready_emit && !initial_has_pending_io {
                    launched_bg_wave = true;
                }
                continue;
            }

            if self.output.has_row_limit() && self.output.order_buffer().is_some() {
                if !self.admit_prefix(false)? {
                    self.order_buffer_backpressured = true;
                    break;
                }
                admitted_any = true;
                continue;
            }

            // Demand admission (`self.slots.is_empty()`):
            // 1. Pop pruned `Lease` or `Scout` from `Frontier` first (DFS priority), gating
            //    non-Pioneer spans behind `OrderBuffer::reorder_ceiling_bytes`.
            if let Some(front_rs) = self.frontier.peek_front_row_start() {
                if self
                    .output
                    .order_buffer()
                    .is_some_and(|ob| ob.try_admit(front_rs).is_err())
                {
                    self.order_buffer_backpressured = true;
                } else if let Some((work, satisfaction, retained_evidence)) =
                    self.frontier.pop_with_context()
                {
                    admitted_any = true;
                    match work {
                        FrontierWork::Lease(mut lease) => {
                            if lease.lease_evidence.is_empty() && !retained_evidence.is_empty() {
                                lease.lease_evidence = retained_evidence;
                            }
                            self.start_lease(LeaseState::new(lease, satisfaction), false)?;
                        }
                        FrontierWork::Scout(scout) => {
                            self.expand_scout(scout, satisfaction, retained_evidence, false, None)?;
                        }
                    }
                    continue;
                }
            }

            // 2. Claim next chunk from the top of `self.local_runs` if admitted by `OrderBuffer`.
            if let Some(top_run) = self.local_runs.last().cloned() {
                let (claimed, end) = top_run.cursor.snapshot();
                let next_i = usize::try_from(claimed).unwrap_or(usize::MAX);
                let blocked_by_ob = claimed < end
                    && top_run.row_range(next_i).is_some_and(|r| {
                        self.output
                            .order_buffer()
                            .is_some_and(|ob| ob.try_admit(r.start).is_err())
                    });
                if blocked_by_ob {
                    self.order_buffer_backpressured = true;
                    break;
                }
                if self.claim_from_run(&top_run, false)? {
                    admitted_any = true;
                    continue;
                }
                if self.lazy_scout_blocked && top_run.cursor.remaining() > 0 {
                    // Keep the unclaimed run in place. Re-adopting it here would spin.
                    let Some((run, stolen)) = self.frontier.steal_non_lazy_run() else {
                        break;
                    };
                    if stolen {
                        self.stats.steals += 1;
                    }
                    self.local_runs.push(run);
                    continue;
                }
                // `top_run` was concurrently drained by a peer; pop it and fall through to steal!
                self.local_runs.pop();
                continue;
            }

            // 3. Steal or adopt a `ConcatRun` from `Frontier` unless already backpressured on `OrderBuffer`.
            if !self.order_buffer_backpressured
                && let Some((run, stolen)) = self.frontier.steal_run()
            {
                if stolen {
                    self.stats.steals += 1;
                }
                self.local_runs.push(run);
                admitted_any = true;
                continue;
            }

            break;
        }

        if launched_bg_wave {
            self.wave_in_flight = true;
        }
        Ok(admitted_any)
    }

    fn adopt_concat_run(&mut self, run: Arc<ConcatRun>) {
        if self.output.has_row_limit() && self.output.order_buffer().is_some() {
            self.frontier.push_concat_run(run);
            return;
        }
        // Mark owned on this worker and register in `Frontier` so idle peers can still bisect-steal
        // via `Cursor::try_split()`, while preserving Pioneer order on `local_runs`: if an
        // existing unexhausted run on top of `local_runs` has an earlier unclaimed `row_range.start`,
        // insert `run` beneath it so the earliest row range always stays on top!
        run.owned.store(true, Ordering::Release);
        self.frontier.push_concat_run(Arc::clone(&run));
        let new_start = run.row_range(0).map(|r| r.start);
        let mut insert_at = self.local_runs.len();
        if let Some(ns) = new_start {
            while insert_at > 0 {
                let existing = &self.local_runs[insert_at - 1];
                let (claimed, end) = existing.cursor.snapshot();
                if claimed < end
                    && let Some(ex_range) = existing.row_range(claimed as usize)
                    && ex_range.start < ns
                {
                    insert_at -= 1;
                } else {
                    break;
                }
            }
        }
        self.local_runs.insert(insert_at, run);
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.active_workers.fetch_sub(1, Ordering::AcqRel);
        self.flush_telemetry();
        let preserve_work = !self.cancelled.load(Ordering::Acquire) && !self.output.is_done();
        if preserve_work {
            let mut returned_any = false;
            for run in self.local_runs.drain(..) {
                run.owned.store(false, Ordering::Release);
                if run.cursor.remaining() > 0 {
                    returned_any = true;
                }
            }
            for slot in self.slots.drain(..) {
                if slot.holds_active_scout() {
                    self.frontier.finish_scout();
                }
                match slot {
                    PipelineSlot::PendingIo { pending, .. } => {
                        if pending.state.span_guard.is_none() {
                            self.frontier.push_lease_with_satisfaction(
                                pending.state.lease,
                                pending.state.satisfaction,
                            );
                            returned_any = true;
                        }
                    }
                    PipelineSlot::ReadyCompute { work, .. } => {
                        if let Some((lease, sat)) = work.into_reclaimable_lease() {
                            self.frontier.push_lease_with_satisfaction(lease, sat);
                            returned_any = true;
                        }
                    }
                    PipelineSlot::PendingKv { pending, .. } => match pending.into_continuation() {
                        KvLookupContinuation::LeaseResult { state, .. }
                        | KvLookupContinuation::LeaseFilterBitmap { state, .. } => {
                            if state.span_guard.is_none() {
                                self.frontier
                                    .push_lease_with_satisfaction(state.lease, state.satisfaction);
                                returned_any = true;
                            }
                        }
                        KvLookupContinuation::ScoutLazyResult { .. } => {}
                    },
                    PipelineSlot::PendingEvidence { .. } | PipelineSlot::PendingNode { .. } => {}
                }
            }
            for slot in self.deque.drain_all() {
                match slot {
                    StealableSlot::PendingIo { pending, .. } => {
                        if pending.state.span_guard.is_none() {
                            self.frontier.push_lease_with_satisfaction(
                                pending.state.lease,
                                pending.state.satisfaction,
                            );
                            returned_any = true;
                        }
                    }
                    StealableSlot::ReadyCompute { work, .. } => {
                        if let Some((lease, sat)) = work.into_reclaimable_lease() {
                            self.frontier.push_lease_with_satisfaction(lease, sat);
                            returned_any = true;
                        }
                    }
                    StealableSlot::BenchDummy { .. } => {}
                }
            }
            if returned_any {
                self.frontier.notify_waiters();
            }
        }
        self.release_all_slots();
        self.steal_pool.unregister(&self.deque);
    }
}
