//! `Worker` and `WorkerStats` (tracked strictly via explicit `now_ns: u64`, zero syscalls).

#![allow(clippy::type_complexity)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::NumericalAggregateOpts;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::scalar_fn::AnyScalarFn;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, ConstantArray, DictArray, StructArray};
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Columnar, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::VortexResult;
use vortex_expr::ArrayExprExt;
use vortex_functions::select::{FieldSelection, Select};
use vortex_mask::Mask;

use crate::compile::{
    Blueprint, DictPushdownCompiler, DictPushdownEligibility, EvidenceEvaluator, IneligibleReason,
};
use crate::host::telemetry::SharedScanTelemetry;
use crate::host::{
    DynamicFilter as RuntimeDynamicFilter, DynamicFilterSnapshot, HostScanTelemetry,
};
use crate::io::{
    ByteRead, IoRequest, IoScheduler, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use crate::morsel::{CanonicalSlots, ColumnCache, ConjunctEwmaTable};
use crate::plan::{
    AggRequest, ColMask, ConjunctSatisfaction, DeleteSource, DynamicExprUpdates, Emit, EvalCx,
    EvidenceCost, EvidenceSource, Field, FieldId, FieldMask, FieldMaskOps, IndexEvidence, IoCx,
    LazyNode, LeafNode, NestedNode, Plan, ReadBuffers, RowSet, SeekGranularity, ShareId,
    ZoneBounds, ZoneMask,
};
use crate::split::{PinnedNodeFuture, WindowedPlan};
use crate::sync::{OrderBuffer, OrderedStep, RowLimit, SpanGuard, WaitQueue};

use super::driver::Progress;
use super::frontier::{ConcatRun, Frontier, FrontierWork, Lease, SatisfactionVec, Scout};

const OBJECT_STORE_MIN_LEAF_BYTES_FOR_IO_INDEX: u64 = 1_048_576;
const IO_INDEX_MAX_COST_RATIO: f64 = 0.20;

/// Per-worker execution & stall telemetry (tracked via explicit `now_ns: u64`).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct WorkerStats {
    pub cpu_work_ns: u64,
    pub io_blocked_ns: u64,
    pub budget_blocked_ns: u64,
    pub frontier_blocked_ns: u64,
    pub yields: u64,
    pub steals: u64,
    pub batches_emitted: u64,
    pub rows_emitted: u64,
    pub zones_pruned_static: u64,
    pub zones_pruned_dynamic: u64,
}

impl WorkerStats {
    /// Returns CPU utilization percentage `[0.0, 100.0]`.
    #[must_use]
    pub fn utilization_pct(&self) -> f64 {
        let total = self
            .cpu_work_ns
            .saturating_add(self.io_blocked_ns)
            .saturating_add(self.budget_blocked_ns)
            .saturating_add(self.frontier_blocked_ns);
        if total == 0 {
            0.0
        } else {
            (self.cpu_work_ns as f64) * 100.0 / (total as f64)
        }
    }

    /// Returns I/O wait percentage `[0.0, 100.0]`.
    #[must_use]
    pub fn io_wait_pct(&self) -> f64 {
        let total = self
            .cpu_work_ns
            .saturating_add(self.io_blocked_ns)
            .saturating_add(self.budget_blocked_ns)
            .saturating_add(self.frontier_blocked_ns);
        if total == 0 {
            0.0
        } else {
            (self.io_blocked_ns as f64) * 100.0 / (total as f64)
        }
    }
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
    satisfied_per_conjunct: Vec<Option<Mask>>,
    index_per_conjunct: Vec<IndexEvidence>,
}

#[derive(Clone, Debug)]
struct EvidenceTaskArgs {
    bounds: ZoneBounds,
    row_range: Range<u64>,
    conjuncts: Vec<(
        BoundExpression,
        Option<BoundExpression>,
        Option<BoundExpression>,
        bool,
        bool,
    )>,
    session: vortex_session::VortexSession,
}

#[derive(Debug)]
enum PendingEvidence {
    Scout {
        row_range: Range<u64>,
        data: Arc<Plan>,
        evidence: Arc<dyn EvidenceSource>,
        satisfaction: SatisfactionVec,
        bounds: ZoneBounds,
        task:
            PinnedNodeFuture<dyn EvidenceSource, EvidenceTaskArgs, VortexResult<ResolvedEvidence>>,
    },
    Column {
        lease: Lease,
        satisfaction: SatisfactionVec,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        carried_bufs: ReadBuffers,
        bounds: ZoneBounds,
        task:
            PinnedNodeFuture<dyn EvidenceSource, EvidenceTaskArgs, VortexResult<ResolvedEvidence>>,
    },
}

#[derive(Debug)]
enum PendingNode {
    ScoutDelete {
        row_range: Range<u64>,
        data: Arc<Plan>,
        satisfaction: SatisfactionVec,
        live_rows: RowSet,
        task: PinnedNodeFuture<dyn DeleteSource, RowSet, VortexResult<RowSet>>,
    },
    ScoutLazy {
        row_range: Range<u64>,
        satisfaction: SatisfactionVec,
        task: PinnedNodeFuture<dyn LazyNode, Vec<FieldMask>, VortexResult<Arc<Plan>>>,
    },
    LeaseDelete {
        lease: Lease,
        data: Arc<Plan>,
        satisfaction: SatisfactionVec,
        task: PinnedNodeFuture<dyn DeleteSource, RowSet, VortexResult<RowSet>>,
    },
    LeaseLazy {
        lease: Lease,
        satisfaction: SatisfactionVec,
        task: PinnedNodeFuture<dyn LazyNode, Vec<FieldMask>, VortexResult<Arc<Plan>>>,
    },
    LeaseNested {
        lease: Lease,
        satisfaction: SatisfactionVec,
        carried_bufs: ReadBuffers,
        remaining: Vec<(usize, RowSet, Vec<FieldMask>, Arc<dyn NestedNode>)>,
        current_key: (usize, RowSet, Vec<FieldMask>),
        task: PinnedNodeFuture<dyn NestedNode, (RowSet, Vec<FieldMask>), VortexResult<ArrayRef>>,
    },
}

#[derive(Clone, Debug)]
enum DictValuesOwner {
    Leaf(std::sync::Weak<dyn LeafNode>),
    Plan(std::sync::Weak<Plan>),
}

impl DictValuesOwner {
    fn from_values_plan(values: &Arc<Plan>) -> (usize, Self) {
        match values.as_ref() {
            Plan::Leaf(leaf) => (
                Arc::as_ptr(leaf) as *const () as usize,
                Self::Leaf(Arc::downgrade(leaf)),
            ),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => Self::from_values_plan(data),
            _ => (
                Arc::as_ptr(values) as *const () as usize,
                Self::Plan(Arc::downgrade(values)),
            ),
        }
    }

    #[inline]
    fn is_alive(&self) -> bool {
        match self {
            Self::Leaf(w) => w.strong_count() > 0,
            Self::Plan(w) => w.strong_count() > 0,
        }
    }

    #[inline]
    fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Leaf(a), Self::Leaf(b)) => std::sync::Weak::ptr_eq(a, b),
            (Self::Plan(a), Self::Plan(b)) => std::sync::Weak::ptr_eq(a, b),
            _ => false,
        }
    }
}

const MAX_DICT_FILTER_CACHE_ENTRIES: usize = 64;

#[derive(Clone, Debug)]
struct CachedDictFilter {
    values_arr: ArrayRef,
    val_mask: Mask,
    val_bools: ArrayRef,
}

#[derive(Clone, Debug)]
struct CachedDictFilterEntry {
    owner: DictValuesOwner,
    dyn_gen: u64,
    cached: CachedDictFilter,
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
        target_col: FieldId,
        codes_plan: Arc<Plan>,
        values_plan: Arc<Plan>,
        share_id: ShareId,
    },
    DictCodes {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_col: FieldId,
        codes_plan: Arc<Plan>,
        cached: CachedDictFilter,
    },
    DynamicFilter {
        snap: Arc<crate::host::DynamicFilterSnapshot>,
        dyn_order: Vec<usize>,
        dyn_pos: usize,
        active_rows: RowSet,
        remaining_static: Vec<usize>,
        all_dyn_applied: bool,
    },
    Project,
}

#[derive(Debug)]
struct PendingIo {
    lease: Lease,
    satisfaction: SatisfactionVec,
    phase: LeasePhase,
    batch: ReadBatch,
    targets: Vec<(ReadTarget, crate::io::MemoryPlacement)>,
    carried_bufs: ReadBuffers,
}

pub(crate) static WORKER_SESSION: std::sync::LazyLock<vortex_session::VortexSession> =
    std::sync::LazyLock::new(|| EvidenceEvaluator::default_session().clone());

/// Sans-IO scan worker with deterministic RAII `Drop`.
pub struct Worker {
    frontier: Arc<Frontier>,
    blueprint: Arc<Blueprint>,
    scheduler: Arc<IoScheduler>,
    io_session: IoSession,
    io_scope: IoScope,
    canonical_slots: Arc<CanonicalSlots>,
    col_cache: ColumnCache,
    ewma: Arc<ConjunctEwmaTable>,
    order_buffer: Option<Arc<OrderBuffer<ArrayRef>>>,
    row_limit: Option<Arc<RowLimit>>,
    unordered_remaining: Option<Arc<AtomicU64>>,
    runtime_filter: Arc<RuntimeDynamicFilter>,
    cached_dyn_gen: u64,
    cached_dyn_snap: Option<Arc<DynamicFilterSnapshot>>,
    telemetry: Arc<SharedScanTelemetry>,
    flushed_telemetry: HostScanTelemetry,
    cancelled: Arc<AtomicBool>,
    span_guard: Option<SpanGuard<ArrayRef>>,
    pending_io: Option<PendingIo>,
    pending_evidence: Option<PendingEvidence>,
    pending_node: Option<PendingNode>,
    nested_cache: Vec<((usize, RowSet, Vec<FieldMask>), ArrayRef)>,
    dict_filter_cache: FxHashMap<(ShareId, usize, usize), CachedDictFilterEntry>,
    conjunct_dyn_updates: Vec<Option<DynamicExprUpdates>>,
    dyn_filtered_this_lease: bool,
    dyn_attempted_this_lease: bool,
    evaluated_col_evidence: FxHashSet<(usize, usize)>,
    wake_queue: WaitQueue,
    wake_bridge: Arc<WorkerWakeBridge>,
    local_run: Option<Arc<ConcatRun>>,
    stats: WorkerStats,
    last_ns: Option<u64>,
    last_returned_batch: bool,
    agg_state: crate::scan::ScanAggState,
    session: vortex_session::VortexSession,
    exec_ctx: ExecutionCtx,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("stats", &self.stats)
            .field("cached_dyn_gen", &self.cached_dyn_gen)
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
        let unordered_remaining = if order_buffer.is_none() {
            row_limit
                .as_ref()
                .and_then(|rl| rl.initial_limit().map(|l| Arc::new(AtomicU64::new(l))))
        } else {
            None
        };
        Self::new_with_host(
            frontier,
            blueprint,
            scheduler,
            WORKER_SESSION.clone(),
            canonical_slots,
            ewma,
            order_buffer,
            row_limit,
            unordered_remaining,
            Arc::new(RuntimeDynamicFilter::new()),
            Arc::new(SharedScanTelemetry::new()),
            Arc::new(AtomicBool::new(false)),
        )
    }

    #[must_use]
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new_with_host(
        frontier: Arc<Frontier>,
        blueprint: Arc<Blueprint>,
        scheduler: &Arc<IoScheduler>,
        session: vortex_session::VortexSession,
        canonical_slots: Arc<CanonicalSlots>,
        ewma: Arc<ConjunctEwmaTable>,
        order_buffer: Option<Arc<OrderBuffer<ArrayRef>>>,
        row_limit: Option<Arc<RowLimit>>,
        unordered_remaining: Option<Arc<AtomicU64>>,
        runtime_filter: Arc<RuntimeDynamicFilter>,
        telemetry: Arc<SharedScanTelemetry>,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        let io_scope = scheduler.scope();
        let io_session = scheduler.session(&io_scope);
        let wake_queue = WaitQueue::new();
        let wake_bridge = Arc::new(WorkerWakeBridge {
            queue: wake_queue.clone(),
        });
        let conjunct_dyn_updates = blueprint
            .conjuncts
            .iter()
            .map(|c| DynamicExprUpdates::new(&c.eval))
            .collect();
        Self {
            frontier,
            blueprint: Arc::clone(&blueprint),
            scheduler: Arc::clone(scheduler),
            io_session,
            io_scope,
            canonical_slots,
            col_cache: ColumnCache::new(),
            ewma,
            order_buffer,
            row_limit,
            unordered_remaining,
            runtime_filter,
            cached_dyn_gen: 0,
            cached_dyn_snap: None,
            telemetry,
            flushed_telemetry: HostScanTelemetry::default(),
            cancelled,
            span_guard: None,
            pending_io: None,
            pending_evidence: None,
            pending_node: None,
            nested_cache: Vec::new(),
            dict_filter_cache: FxHashMap::default(),
            conjunct_dyn_updates,
            dyn_filtered_this_lease: false,
            dyn_attempted_this_lease: false,
            evaluated_col_evidence: FxHashSet::default(),
            wake_queue,
            wake_bridge,
            local_run: None,
            stats: WorkerStats::default(),
            last_ns: None,
            last_returned_batch: false,
            agg_state: crate::scan::ScanAggState::new(blueprint.aggregates()),
            exec_ctx: ExecutionCtx::new(session.clone()),
            session,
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
        (0..self.blueprint.conjuncts.len()).any(|idx| sat.get(idx).is_none_or(|s| !s.is_all()))
    }

    #[inline]
    fn refresh_dynamic_snapshot(&mut self) {
        let cur_gen = self.runtime_filter.generation();
        if cur_gen != self.cached_dyn_gen {
            let snap = self.runtime_filter.snapshot();
            self.cached_dyn_gen = snap.generation();
            self.cached_dyn_snap = Some(snap);
        }
    }

    #[inline]
    fn has_active_dynamic_cols(&self) -> bool {
        self.cached_dyn_snap.as_ref().is_some_and(|s| !s.is_empty())
    }

    #[inline]
    fn needs_residual_filter(&self, sat: &[ConjunctSatisfaction]) -> bool {
        self.has_unsatisfied_conjuncts(sat)
            || (self.has_active_dynamic_cols() && !self.dyn_filtered_this_lease)
    }

    #[inline]
    fn flush_telemetry(&mut self) {
        let cur = HostScanTelemetry {
            cpu_work_ns: self.stats.cpu_work_ns,
            io_blocked_ns: self.stats.io_blocked_ns,
            frontier_blocked_ns: self.stats.frontier_blocked_ns,
            zones_pruned_static: self.stats.zones_pruned_static,
            zones_pruned_dynamic: self.stats.zones_pruned_dynamic,
            rows_emitted: self.stats.rows_emitted,
            cancelled_early: false,
        };
        self.telemetry.record_delta(&self.flushed_telemetry, &cur);
        self.flushed_telemetry = cur;
    }

    #[inline]
    fn is_past_limit_cutoff(&self, row_start: u64) -> bool {
        if let Some(ref ob) = self.order_buffer
            && row_start >= ob.row_limit().speculative_cutoff_row()
        {
            return true;
        }
        if let Some(ref rl) = self.row_limit
            && row_start >= rl.speculative_cutoff_row()
        {
            return true;
        }
        false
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

    /// Advances the worker by one step using explicit `now_ns: u64` (zero syscalls).
    pub fn step(&mut self, now_ns: u64) -> VortexResult<Progress> {
        let res = self.step_inner(now_ns);
        match res {
            Ok(Progress::Batch(ref arr)) => {
                let n = u64::try_from(arr.len()).unwrap_or(u64::MAX);
                self.stats.batches_emitted += 1;
                self.stats.rows_emitted = self.stats.rows_emitted.saturating_add(n);
                self.last_returned_batch = true;
                self.flush_telemetry();
            }
            Ok(Progress::Done) | Err(_) => {
                self.last_returned_batch = false;
                self.flush_telemetry();
            }
            Ok(Progress::Yield | Progress::Blocked(_)) => {
                self.last_returned_batch = false;
            }
        }
        res
    }

    fn abort_early(&mut self) -> Progress {
        let had_remaining = !self.frontier.is_exhausted()
            || self
                .local_run
                .as_ref()
                .is_some_and(|r| r.cursor.remaining() > 0)
            || self.pending_io.is_some()
            || self.pending_evidence.is_some()
            || self.pending_node.is_some();
        if had_remaining {
            self.telemetry.mark_cancelled_early();
        }
        let _ = self.pending_io.take();
        let _ = self.pending_evidence.take();
        let _ = self.pending_node.take();
        self.nested_cache.clear();
        self.dict_filter_cache.clear();
        let _ = self.span_guard.take();
        self.local_run = None;
        Progress::Done
    }

    fn step_inner(&mut self, now_ns: u64) -> VortexResult<Progress> {
        let dt = self.last_ns.map_or(0, |prev| now_ns.saturating_sub(prev));
        self.last_ns = Some(now_ns);
        self.agg_state.check_valid()?;

        if self.cancelled.load(Ordering::Acquire) {
            self.telemetry.mark_cancelled_early();
            return Ok(self.abort_early());
        }
        if let Some(ref ob) = self.order_buffer
            && ob.is_done()
        {
            return Ok(self.abort_early());
        }
        if let Some(ref rem) = self.unordered_remaining
            && rem.load(Ordering::Acquire) == 0
        {
            return Ok(self.abort_early());
        }

        if let Some(pending_node) = self.pending_node.take() {
            return self.poll_pending_node(pending_node, dt);
        }

        if let Some(pending_ev) = self.pending_evidence.take() {
            return self.poll_pending_evidence(pending_ev, dt);
        }

        if let Some(pending) = self.pending_io.take() {
            return self.poll_pending_io(pending, dt);
        }

        match self.frontier.pop_with_satisfaction() {
            Some((FrontierWork::Lease(lease), satisfaction)) => {
                self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
                self.start_lease(lease, satisfaction)
            }
            Some((FrontierWork::Scout(scout), satisfaction)) => {
                self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
                self.expand_scout_step(scout, satisfaction)
            }
            None => {
                if let Some(ref run) = self.local_run {
                    let run_sat = run.satisfaction.clone();
                    self.frontier.begin_scout();
                    if let Some(idx) = run.cursor.claim_next()
                        && let Some(child) =
                            run.children.get(usize::try_from(idx).unwrap_or(usize::MAX))
                    {
                        let i = usize::try_from(idx).unwrap_or(0);
                        let scout = Scout {
                            row_range: run.row_offsets[i]..run.row_offsets[i + 1],
                            plan: Arc::clone(child),
                        };
                        self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
                        return self.expand_scout_step(scout, run_sat);
                    }
                    self.frontier.finish_scout();
                }
                self.local_run = None;
                if let Some((run, stolen)) = self.frontier.steal_run() {
                    if stolen {
                        self.stats.steals += 1;
                    }
                    self.local_run = Some(run);
                    self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }
                if self.last_returned_batch {
                    self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
                } else {
                    self.stats.frontier_blocked_ns =
                        self.stats.frontier_blocked_ns.saturating_add(dt);
                }
                if let Some(ref ob) = self.order_buffer {
                    match ob.pop_next() {
                        OrderedStep::Batch {
                            payload,
                            row_limit_take,
                            ..
                        } => {
                            let out = if row_limit_take < payload.len() as u64 {
                                let take = usize::try_from(row_limit_take).unwrap_or(payload.len());
                                payload.slice(0..take)?
                            } else {
                                payload
                            };
                            return Ok(Progress::Batch(out));
                        }
                        OrderedStep::Blocked(waiter) => {
                            return Ok(Progress::Blocked(waiter));
                        }
                        OrderedStep::Done => return Ok(Progress::Done),
                    }
                }
                if self.frontier.is_exhausted() {
                    Ok(Progress::Done)
                } else {
                    self.stats.yields += 1;
                    Ok(Progress::Yield)
                }
            }
        }
    }

    fn expand_scout_step(
        &mut self,
        scout: Scout,
        mut satisfaction: SatisfactionVec,
    ) -> VortexResult<Progress> {
        self.ensure_satisfaction_len(&mut satisfaction);
        if self.is_past_limit_cutoff(scout.row_range.start) {
            self.telemetry.mark_cancelled_early();
            if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(scout.row_range));
            }
            self.frontier.finish_scout();
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }

        match scout.plan.as_ref() {
            Plan::Concat { children, .. } => {
                if children.len() > 1 {
                    let run = Arc::new(
                        ConcatRun::new(
                            scout.row_range.start,
                            children.clone(),
                            SeekGranularity::Row,
                        )
                        .with_satisfaction(satisfaction),
                    );
                    self.frontier.push_concat_run(run);
                } else {
                    let mut offset = scout.row_range.start;
                    for child in children {
                        let len = child.row_count();
                        let end = offset.saturating_add(len);
                        self.frontier.push_scout_with_satisfaction(
                            Scout {
                                row_range: offset..end,
                                plan: Arc::clone(child),
                            },
                            satisfaction.clone(),
                        );
                        offset = end;
                    }
                }
                self.frontier.finish_scout();
                self.stats.yields += 1;
                Ok(Progress::Yield)
            }
            Plan::Indexed { data, evidence } => {
                let bounds = evidence.zone_bounds();
                let nzones = bounds.len();
                let total_rows = data.row_count();
                if nzones == 0 || total_rows == 0 {
                    if let Some(ref ob) = self.order_buffer
                        && total_rows == 0
                    {
                        drop(ob.guard(scout.row_range));
                        self.frontier.finish_scout();
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                    self.frontier.push_scout_with_satisfaction(
                        Scout {
                            row_range: scout.row_range,
                            plan: Arc::clone(data),
                        },
                        satisfaction,
                    );
                    self.frontier.finish_scout();
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }

                let live_rows = RowSet::from_range(0..total_rows);
                if self.blueprint.conjuncts.is_empty()
                    || !self.has_unsatisfied_conjuncts(&satisfaction)
                {
                    let empty_res = ResolvedEvidence {
                        falsified_zones: vec![false; nzones],
                        satisfied_per_conjunct: vec![None; self.blueprint.conjuncts.len()],
                        index_per_conjunct: vec![
                            IndexEvidence::Unknown;
                            self.blueprint.conjuncts.len()
                        ],
                    };
                    let out = self.finish_scout_indexed(
                        scout.row_range,
                        Arc::clone(data),
                        Arc::clone(evidence),
                        satisfaction,
                        &bounds,
                        empty_res,
                    );
                    self.frontier.finish_scout();
                    out?;
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }

                // Fast synchronous path for `EvidenceCost::InMemory` (`0` `PinnedNodeFuture` allocs).
                if evidence.evidence_cost() == EvidenceCost::InMemory
                    && let Some(sync_res) = self.try_eval_evidence_sync(
                        evidence.as_ref(),
                        data,
                        &bounds,
                        0..total_rows,
                        &live_rows,
                        &satisfaction,
                        None,
                    )
                {
                    let resolved = match sync_res {
                        Ok(r) => r,
                        Err(e) => {
                            self.frontier.finish_scout();
                            return Err(e);
                        }
                    };
                    let res = self.finish_scout_indexed(
                        scout.row_range,
                        Arc::clone(data),
                        Arc::clone(evidence),
                        satisfaction,
                        &bounds,
                        resolved,
                    );
                    self.frontier.finish_scout();
                    res?;
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }

                // Async `PinnedNodeFuture` path for `IoIndex` or un-preloaded stats segment.
                let task = self.spawn_evidence_task(
                    Arc::clone(evidence),
                    data,
                    &bounds,
                    0..total_rows,
                    &live_rows,
                    &satisfaction,
                    None,
                );
                let pending = PendingEvidence::Scout {
                    row_range: scout.row_range,
                    data: Arc::clone(data),
                    evidence: Arc::clone(evidence),
                    satisfaction,
                    bounds,
                    task,
                };
                self.poll_pending_evidence(pending, 0)
            }
            Plan::Deleted { data, deletes } => {
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                let live = RowSet::from_range(0..len);
                if let Some(init) = deletes.initial_mask() {
                    let surviving = live.difference(init);
                    if surviving.is_empty() {
                        if let Some(ref ob) = self.order_buffer {
                            drop(ob.guard(scout.row_range));
                        }
                        self.frontier.finish_scout();
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                    self.frontier.push_lease_with_satisfaction(
                        Lease {
                            row_range: scout.row_range,
                            live_rows: surviving,
                            plan: Arc::clone(data),
                        },
                        satisfaction,
                    );
                    self.frontier.finish_scout();
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }
                let task = self.spawn_delete_task(Arc::clone(deletes), live.clone());
                let pending = PendingNode::ScoutDelete {
                    row_range: scout.row_range,
                    data: Arc::clone(data),
                    satisfaction,
                    live_rows: live,
                    task,
                };
                self.poll_pending_node(pending, 0)
            }
            Plan::Lazy(lazy) => {
                if lazy
                    .summarize(&AggRequest::row_count())
                    .and_then(|s| s.as_primitive_opt()?.as_::<u64>())
                    == Some(0)
                {
                    if let Some(ref ob) = self.order_buffer {
                        drop(ob.guard(scout.row_range));
                    }
                    self.frontier.finish_scout();
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }
                let has_any_filter =
                    self.has_unsatisfied_conjuncts(&satisfaction) || self.has_active_dynamic_cols();
                if self.blueprint.is_aggregate() && !has_any_filter {
                    let reqs = self.blueprint.aggregates().to_vec();
                    let summaries: Vec<Option<Scalar>> =
                        reqs.iter().map(|req| lazy.summarize(req)).collect();
                    if summaries.iter().all(Option::is_some) {
                        for (idx, part_opt) in summaries.into_iter().enumerate() {
                            if let Some(ref partial) = part_opt {
                                self.agg_state.fold_partial(idx, partial)?;
                            }
                        }
                        if let Some(ref ob) = self.order_buffer {
                            drop(ob.guard(scout.row_range));
                        }
                        self.frontier.finish_scout();
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                }
                let masks = self.blueprint.masks.total_cols.to_field_masks(lazy.dtype());
                let task = self.spawn_lazy_task(Arc::clone(lazy), masks);
                let pending = PendingNode::ScoutLazy {
                    row_range: scout.row_range,
                    satisfaction,
                    task,
                };
                self.poll_pending_node(pending, 0)
            }
            Plan::Struct { .. } | Plan::Leaf(_) | Plan::Dict { .. } | Plan::Nested(_) => {
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                self.frontier.push_lease_with_satisfaction(
                    Lease {
                        row_range: scout.row_range,
                        live_rows: RowSet::from_range(0..len),
                        plan: scout.plan,
                    },
                    satisfaction,
                );
                self.frontier.finish_scout();
                self.stats.yields += 1;
                Ok(Progress::Yield)
            }
        }
    }

    fn finish_scout_indexed(
        &mut self,
        row_range: Range<u64>,
        data: Arc<Plan>,
        evidence: Arc<dyn EvidenceSource>,
        mut satisfaction: SatisfactionVec,
        bounds: &ZoneBounds,
        resolved: ResolvedEvidence,
    ) -> VortexResult<()> {
        let nzones = bounds.len();
        let total_rows = data.row_count();
        let mut zone_live = vec![true; nzones];
        let prev_pruned = self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic;

        for (z, &falsified) in resolved.falsified_zones.iter().enumerate().take(nzones) {
            if falsified {
                zone_live[z] = false;
                self.stats.zones_pruned_static += 1;
            }
        }

        // Apply any secondary-index `Candidates` / `Exact` row sets before dynamic pruning.
        let mut index_narrowed: Option<RowSet> = None;
        for (c_idx, idx_ev) in resolved.index_per_conjunct.iter().enumerate() {
            match idx_ev {
                IndexEvidence::Unknown => {}
                IndexEvidence::Candidates(cand) => {
                    let base = index_narrowed.unwrap_or_else(|| RowSet::from_range(0..total_rows));
                    index_narrowed = Some(base.intersect(cand));
                }
                IndexEvidence::Exact(exact) => {
                    let base = index_narrowed.unwrap_or_else(|| RowSet::from_range(0..total_rows));
                    index_narrowed = Some(base.intersect(exact));
                    if let Some(slot) = satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                }
            }
        }
        if let Some(ref idx_rows) = index_narrowed {
            for (z, is_live) in zone_live.iter_mut().enumerate() {
                if *is_live
                    && let Some(r) = bounds.range(z)
                    && idx_rows.intersect(&RowSet::from_range(r)).is_empty()
                {
                    *is_live = false;
                    self.stats.zones_pruned_static += 1;
                }
            }
        }

        if zone_live.iter().all(|&b| !b) {
            self.flush_telemetry();
            if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(row_range));
            }
            return Ok(());
        }

        // 2. Runtime `DynamicFilter` mid-scan zone pruning (`0` leaf I/O).
        self.refresh_dynamic_snapshot();
        if nzones > 0
            && let Some(snap) = self.cached_dyn_snap.clone()
            && !snap.is_empty()
        {
            if snap.is_always_false() {
                let newly_pruned =
                    u64::try_from(zone_live.iter().filter(|&&b| b).count()).unwrap_or(0);
                self.stats.zones_pruned_dynamic =
                    self.stats.zones_pruned_dynamic.saturating_add(newly_pruned);
                self.flush_telemetry();
                if let Some(ref ob) = self.order_buffer {
                    drop(ob.guard(row_range));
                }
                return Ok(());
            }

            let mut io_cx = IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            let cur_mask = ZoneMask {
                live: zone_live.clone(),
            };
            let data_dt = data.dtype();

            for (col_id, col_filter) in snap.columns() {
                let Ok(min_req) = AggRequest::top_field(
                    data_dt,
                    *col_id,
                    Min.bind(NumericalAggregateOpts::default()),
                ) else {
                    continue;
                };
                let Ok(max_req) = AggRequest::top_field(
                    data_dt,
                    *col_id,
                    Max.bind(NumericalAggregateOpts::default()),
                ) else {
                    continue;
                };
                let mins = {
                    let mut fut = evidence.eval_aggregate(&min_req, &cur_mask, &mut io_cx);
                    match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(Ok(v)) if v.len() == nzones => Some(v),
                        Poll::Ready(Err(e)) => return Err(e),
                        _ => None,
                    }
                };
                let maxs = {
                    let mut fut = evidence.eval_aggregate(&max_req, &cur_mask, &mut io_cx);
                    match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(Ok(v)) if v.len() == nzones => Some(v),
                        Poll::Ready(Err(e)) => return Err(e),
                        _ => None,
                    }
                };
                if mins.is_none() && maxs.is_none() {
                    continue;
                }
                for (z, live_slot) in zone_live.iter_mut().enumerate().take(nzones) {
                    if !*live_slot {
                        continue;
                    }
                    let z_min: Option<&Scalar> = mins
                        .as_ref()
                        .and_then(|v| v.get(z))
                        .and_then(Option::as_ref)
                        .filter(|s| !s.is_null());
                    let z_max: Option<&Scalar> = maxs
                        .as_ref()
                        .and_then(|v| v.get(z))
                        .and_then(Option::as_ref)
                        .filter(|s| !s.is_null());
                    if col_filter.falsifies_zone(z_min, z_max) {
                        *live_slot = false;
                        self.stats.zones_pruned_dynamic += 1;
                    }
                }
                if zone_live.iter().all(|&b| !b) {
                    self.flush_telemetry();
                    if let Some(ref ob) = self.order_buffer {
                        drop(ob.guard(row_range));
                    }
                    return Ok(());
                }
            }
        }

        if self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic > prev_pruned {
            self.flush_telemetry();
        }

        // Surviving row set across live zones (intersected with any `eval_index` rows).
        let surviving_zone_ranges: Vec<Range<u64>> = (0..nzones)
            .filter(|&z| zone_live[z])
            .filter_map(|z| bounds.range(z))
            .collect();
        let mut live_rs = RowSet::from_ranges(surviving_zone_ranges);
        if let Some(idx_rows) = index_narrowed {
            live_rs = live_rs.intersect(&idx_rows);
        }
        if live_rs.is_empty() {
            if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(row_range));
            }
            return Ok(());
        }

        // Update `ConjunctSatisfaction` (`All` or `Partial(RowSet)`) per conjunct!
        for (c_idx, sat_mask_opt) in resolved.satisfied_per_conjunct.iter().enumerate() {
            if satisfaction
                .get(c_idx)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                continue;
            }
            let Some(sat_mask) = sat_mask_opt else {
                continue;
            };
            let live_zone_count = zone_live.iter().filter(|&&b| b).count();
            let mut sat_ranges = Vec::new();
            let mut sat_live_count = 0usize;
            for (z, &is_live) in zone_live.iter().enumerate() {
                if is_live && z < sat_mask.len() && sat_mask.value(z) {
                    sat_live_count += 1;
                    if let Some(r) = bounds.range(z) {
                        sat_ranges.push(r);
                    }
                }
            }
            if live_zone_count > 0 && sat_live_count == live_zone_count {
                satisfaction[c_idx] = ConjunctSatisfaction::All;
            } else if !sat_ranges.is_empty() {
                let sat_rs = RowSet::from_ranges(sat_ranges);
                satisfaction[c_idx].merge_satisfied(&sat_rs, &live_rs);
            }
        }

        // 3. Zero-I/O aggregate summaries on per-zone satisfied zones when no dynamic filter is active.
        if self.blueprint.is_aggregate()
            && !self.has_active_dynamic_cols()
            && resolved
                .index_per_conjunct
                .iter()
                .all(|ev| matches!(ev, IndexEvidence::Unknown))
        {
            let zone_satisfied: Vec<bool> = (0..nzones)
                .map(|z| {
                    zone_live[z]
                        && crate::scan::ScanAggState::can_pushdown(
                            !self.has_unsatisfied_conjuncts(&satisfaction)
                                || (0..self.blueprint.conjuncts.len()).all(|c_idx| {
                                    satisfaction
                                        .get(c_idx)
                                        .is_some_and(ConjunctSatisfaction::is_all)
                                        || resolved
                                            .satisfied_per_conjunct
                                            .get(c_idx)
                                            .and_then(Option::as_ref)
                                            .is_some_and(|m| z < m.len() && m.value(z))
                                }),
                        )
                })
                .collect();

            if zone_satisfied.iter().any(|&b| b) {
                let live_mask = ZoneMask {
                    live: zone_satisfied.clone(),
                };
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);

                let reqs = self.blueprint.aggregates().to_vec();
                let mut per_agg_partials: Vec<Option<Vec<Option<Scalar>>>> =
                    Vec::with_capacity(reqs.len());
                for req in &reqs {
                    let mut fut = evidence.eval_aggregate(req, &live_mask, &mut io_cx);
                    let partials = match fut.as_mut().poll(&mut cx) {
                        Poll::Ready(Ok(s)) if s.len() == nzones => Some(s),
                        Poll::Ready(Err(e)) => return Err(e),
                        _ => None,
                    };
                    per_agg_partials.push(partials);
                }

                let mut fallback_rows = RowSet::empty();
                for z in 0..nzones {
                    if !zone_live[z] {
                        continue;
                    }
                    let all_ok = zone_satisfied[z]
                        && per_agg_partials.iter().all(|opt| {
                            opt.as_ref()
                                .and_then(|v| v.get(z))
                                .and_then(Option::as_ref)
                                .is_some()
                        });
                    if all_ok {
                        for (idx, opt) in per_agg_partials.iter().enumerate() {
                            if let Some(partial) =
                                opt.as_ref().and_then(|v| v.get(z)).and_then(Option::as_ref)
                            {
                                self.agg_state.fold_partial(idx, partial)?;
                            }
                        }
                    } else if let Some(r) = bounds.range(z) {
                        fallback_rows = fallback_rows.union(&RowSet::from_range(r));
                    }
                }

                if fallback_rows.is_empty() {
                    if let Some(ref ob) = self.order_buffer {
                        drop(ob.guard(row_range));
                    }
                    return Ok(());
                }
                self.push_sliced_leases(row_range, &data, fallback_rows, &satisfaction);
                return Ok(());
            }
        }

        // 4. Push sliced `Lease`s whenever rows were narrowed OR any conjunct is partially satisfied!
        let has_partial_sat = satisfaction
            .iter()
            .any(|s| matches!(s, ConjunctSatisfaction::Partial(_)));
        if live_rs.len() < total_rows || has_partial_sat {
            self.push_sliced_leases(row_range, &data, live_rs, &satisfaction);
            return Ok(());
        }

        self.frontier.push_scout_with_satisfaction(
            Scout {
                row_range,
                plan: data,
            },
            satisfaction,
        );
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    fn try_eval_evidence_sync(
        &mut self,
        evidence: &dyn EvidenceSource,
        data: &Plan,
        bounds: &ZoneBounds,
        row_range: Range<u64>,
        live_rows: &RowSet,
        satisfaction: &[ConjunctSatisfaction],
        only_conjunct: Option<usize>,
    ) -> Option<VortexResult<ResolvedEvidence>> {
        let nzones = bounds.len();
        let n_conj = self.blueprint.conjuncts.len();
        let mut falsified_zones = vec![false; nzones];
        let mut satisfied_per_conjunct = vec![None; n_conj];
        let mut index_per_conjunct = vec![IndexEvidence::Unknown; n_conj];

        let waker = Waker::noop();
        let mut task_cx = Context::from_waker(waker);

        for c_idx in 0..n_conj {
            if only_conjunct.is_some_and(|only| only != c_idx) {
                continue;
            }
            if satisfaction
                .get(c_idx)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                continue;
            }
            let conj = &self.blueprint.conjuncts[c_idx];
            let (eval_expr, falsify_opt, satisfy_opt) = if only_conjunct.is_some() {
                let Some((_, ref col_expr)) = conj.single_col_expr else {
                    continue;
                };
                (
                    col_expr,
                    conj.single_col_falsify.as_ref(),
                    conj.single_col_satisfy.as_ref(),
                )
            } else {
                (
                    &conj.eval,
                    conj.falsify_proof.as_ref(),
                    conj.satisfy_proof.as_ref(),
                )
            };

            if let Some(proof) = falsify_opt {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                match EvidenceEvaluator::eval_proof_now(
                    proof,
                    evidence,
                    bounds,
                    &mut io_cx,
                    &mut self.exec_ctx,
                ) {
                    Some(Ok(mask)) => {
                        for (z, f_slot) in falsified_zones
                            .iter_mut()
                            .enumerate()
                            .take(nzones.min(mask.len()))
                        {
                            if mask.value(z) {
                                *f_slot = true;
                            }
                        }
                        if falsified_zones.iter().all(|&b| b) {
                            return Some(Ok(ResolvedEvidence {
                                falsified_zones,
                                satisfied_per_conjunct,
                                index_per_conjunct,
                            }));
                        }
                    }
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                }
            }

            if let Some(proof) = satisfy_opt {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                match EvidenceEvaluator::eval_proof_now(
                    proof,
                    evidence,
                    bounds,
                    &mut io_cx,
                    &mut self.exec_ctx,
                ) {
                    Some(Ok(mask)) => satisfied_per_conjunct[c_idx] = Some(mask),
                    Some(Err(e)) => return Some(Err(e)),
                    None => return None,
                }
            }

            if self.passes_eval_index_roi_gate(evidence, data, live_rows, &conj.filter_cols) {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let mut fut = evidence.eval_index(eval_expr, row_range.clone(), &mut io_cx);
                match fut.as_mut().poll(&mut task_cx) {
                    Poll::Ready(Ok(ev)) => index_per_conjunct[c_idx] = ev,
                    Poll::Ready(Err(e)) => return Some(Err(e)),
                    Poll::Pending => return None,
                }
            }
        }

        Some(Ok(ResolvedEvidence {
            falsified_zones,
            satisfied_per_conjunct,
            index_per_conjunct,
        }))
    }

    #[expect(clippy::too_many_arguments)]
    fn spawn_evidence_task(
        &self,
        evidence: Arc<dyn EvidenceSource>,
        data: &Plan,
        bounds: &ZoneBounds,
        row_range: Range<u64>,
        live_rows: &RowSet,
        satisfaction: &[ConjunctSatisfaction],
        only_conjunct: Option<usize>,
    ) -> PinnedNodeFuture<dyn EvidenceSource, EvidenceTaskArgs, VortexResult<ResolvedEvidence>>
    {
        let mut conj_specs = Vec::with_capacity(self.blueprint.conjuncts.len());
        for (c_idx, conj) in self.blueprint.conjuncts.iter().enumerate() {
            let skip = only_conjunct.is_some_and(|only| only != c_idx)
                || satisfaction
                    .get(c_idx)
                    .is_some_and(ConjunctSatisfaction::is_all);
            let run_idx = !skip
                && self.passes_eval_index_roi_gate(
                    evidence.as_ref(),
                    data,
                    live_rows,
                    &conj.filter_cols,
                );
            if only_conjunct.is_some() {
                if !skip && let Some((_, ref col_expr)) = conj.single_col_expr {
                    conj_specs.push((
                        col_expr.clone(),
                        conj.single_col_falsify.clone(),
                        conj.single_col_satisfy.clone(),
                        skip,
                        run_idx,
                    ));
                } else {
                    conj_specs.push((conj.eval.clone(), None, None, true, false));
                }
            } else {
                conj_specs.push((
                    conj.eval.clone(),
                    conj.falsify_proof.clone(),
                    conj.satisfy_proof.clone(),
                    skip,
                    run_idx,
                ));
            }
        }

        let args = EvidenceTaskArgs {
            bounds: bounds.clone(),
            row_range,
            conjuncts: conj_specs,
            session: self.session.clone(),
        };

        PinnedNodeFuture::new(evidence, args, &self.scheduler, |src, a, io_cx| {
            Box::pin(async move {
                let nzones = a.bounds.len();
                let n_conj = a.conjuncts.len();
                let mut falsified_zones = vec![false; nzones];
                let mut satisfied_per_conjunct = vec![None; n_conj];
                let mut index_per_conjunct = vec![IndexEvidence::Unknown; n_conj];
                let mut exec_ctx = ExecutionCtx::new(a.session.clone());

                for (c_idx, (eval_expr, falsify_opt, satisfy_opt, skip, run_idx)) in
                    a.conjuncts.iter().enumerate()
                {
                    if *skip {
                        continue;
                    }
                    if let Some(proof) = falsify_opt {
                        let mask = EvidenceEvaluator::eval_proof(
                            proof,
                            src,
                            &a.bounds,
                            io_cx,
                            &mut exec_ctx,
                        )
                        .await?;
                        for (z, f_slot) in falsified_zones
                            .iter_mut()
                            .enumerate()
                            .take(nzones.min(mask.len()))
                        {
                            if mask.value(z) {
                                *f_slot = true;
                            }
                        }
                        if falsified_zones.iter().all(|&b| b) {
                            return Ok(ResolvedEvidence {
                                falsified_zones,
                                satisfied_per_conjunct,
                                index_per_conjunct,
                            });
                        }
                    }
                    if let Some(proof) = satisfy_opt {
                        let mask = EvidenceEvaluator::eval_proof(
                            proof,
                            src,
                            &a.bounds,
                            io_cx,
                            &mut exec_ctx,
                        )
                        .await?;
                        satisfied_per_conjunct[c_idx] = Some(mask);
                    }
                    if *run_idx {
                        index_per_conjunct[c_idx] = src
                            .eval_index(eval_expr, a.row_range.clone(), io_cx)
                            .await?;
                    }
                }

                Ok(ResolvedEvidence {
                    falsified_zones,
                    satisfied_per_conjunct,
                    index_per_conjunct,
                })
            })
        })
    }

    fn poll_pending_evidence(
        &mut self,
        mut pending: PendingEvidence,
        dt: u64,
    ) -> VortexResult<Progress> {
        self.stats.io_blocked_ns = self.stats.io_blocked_ns.saturating_add(dt);
        let waiter = self.wake_queue.waiter();
        let waker = Waker::from(Arc::clone(&self.wake_bridge));
        let mut cx = Context::from_waker(&waker);

        match &mut pending {
            PendingEvidence::Scout { task, .. } | PendingEvidence::Column { task, .. } => {
                match task.poll(&mut cx) {
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            self.pending_evidence = Some(pending);
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        self.pending_evidence = Some(pending);
                        Ok(Progress::Blocked(waiter))
                    }
                    Poll::Ready(Err(e)) => {
                        if matches!(pending, PendingEvidence::Scout { .. }) {
                            self.frontier.finish_scout();
                        }
                        Err(e)
                    }
                    Poll::Ready(Ok(resolved)) => match pending {
                        PendingEvidence::Scout {
                            row_range,
                            data,
                            evidence,
                            satisfaction,
                            bounds,
                            ..
                        } => {
                            let res = self.finish_scout_indexed(
                                row_range,
                                data,
                                evidence,
                                satisfaction,
                                &bounds,
                                resolved,
                            );
                            self.frontier.finish_scout();
                            res?;
                            self.stats.yields += 1;
                            Ok(Progress::Yield)
                        }
                        PendingEvidence::Column {
                            lease,
                            mut satisfaction,
                            order,
                            step,
                            mut active_rows,
                            carried_bufs,
                            bounds,
                            ..
                        } => {
                            let c_idx = order[step];
                            if !self.apply_column_evidence(
                                c_idx,
                                &bounds,
                                resolved,
                                &mut active_rows,
                                &mut satisfaction,
                            ) {
                                let _ = self.span_guard.take();
                                self.stats.yields += 1;
                                return Ok(Progress::Yield);
                            }
                            self.advance_filter_step(
                                lease,
                                satisfaction,
                                order,
                                step,
                                active_rows,
                                &carried_bufs,
                            )
                        }
                    },
                }
            }
        }
    }

    /// Two-factor Tier-1 `eval_index` ROI gate (`#536` / `#537` / `#538`):
    /// - `EvidenceCost::InMemory`: always eligible.
    /// - `EvidenceCost::IoIndex { estimated_bytes }`: eligible iff
    ///   `(estimated_bytes / est_leaf_bytes) <= 0.20` AND (when high-TTFB object-store coalescing
    ///   is active on the object) `est_leaf_bytes >= 1 MiB`.
    fn passes_eval_index_roi_gate(
        &self,
        evidence: &dyn EvidenceSource,
        data: &Plan,
        live_rows: &RowSet,
        filter_cols: &ColMask,
    ) -> bool {
        self.passes_eval_index_roi_gate_with_fallback(evidence, data, None, live_rows, filter_cols)
    }

    fn passes_eval_index_roi_gate_with_fallback(
        &self,
        evidence: &dyn EvidenceSource,
        data: &Plan,
        fallback_plan: Option<&Plan>,
        live_rows: &RowSet,
        filter_cols: &ColMask,
    ) -> bool {
        match evidence.evidence_cost() {
            EvidenceCost::InMemory => true,
            EvidenceCost::IoIndex { estimated_bytes } => {
                let est_leaf_bytes = self.estimate_leaf_bytes(data, live_rows, filter_cols);
                if est_leaf_bytes == 0 {
                    return false;
                }
                if (estimated_bytes as f64) > (est_leaf_bytes as f64) * IO_INDEX_MAX_COST_RATIO {
                    return false;
                }
                let is_object_store = WindowedPlan::discover_single_object(data)
                    .or_else(|| fallback_plan.and_then(WindowedPlan::discover_single_object))
                    .and_then(|oid| self.scheduler.registration(oid))
                    .and_then(|spec| spec.coalesce)
                    .is_some_and(|cfg| cfg.distance >= 256 * 1024);
                !is_object_store || est_leaf_bytes >= OBJECT_STORE_MIN_LEAF_BYTES_FOR_IO_INDEX
            }
        }
    }

    fn estimate_leaf_bytes(&self, data: &Plan, live_rows: &RowSet, filter_cols: &ColMask) -> u64 {
        let mut reqs = Vec::new();
        if self
            .collect_reads_masked(data, live_rows, filter_cols, &mut reqs)
            .is_ok()
            && !reqs.is_empty()
        {
            let mut seen = FxHashSet::default();
            let mut total = 0_u64;
            for r in reqs {
                if seen.insert(r.target) {
                    let len = match r.target.read {
                        ByteRead::Range { len, .. } | ByteRead::Suffix { len } => u64::from(len),
                    };
                    total = total.saturating_add(len);
                }
            }
            if total > 0 {
                return total;
            }
        }
        let elem_bytes = Self::leaf_row_elem_bytes(data, filter_cols);
        live_rows.len().saturating_mul(elem_bytes)
    }

    fn leaf_row_elem_bytes(data: &Plan, filter_cols: &ColMask) -> u64 {
        match data {
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::leaf_row_elem_bytes(data, filter_cols)
            }
            Plan::Dict { codes, .. } => Self::dtype_elem_bytes(&WindowedPlan::dtype(codes)),
            _ => match Self::plan_dtype(data) {
                Some(DType::Struct(sf, _)) => {
                    let masks = filter_cols.to_field_masks(data.dtype());
                    let indices = FieldMaskOps::resolve_struct_indices(data.dtype(), &masks);
                    indices
                        .into_iter()
                        .filter_map(|idx| sf.field_by_index(idx))
                        .map(|dt| Self::dtype_elem_bytes(&dt))
                        .sum::<u64>()
                        .max(1)
                }
                Some(dt) => Self::dtype_elem_bytes(dt),
                None => 4,
            },
        }
    }

    fn dtype_elem_bytes(dt: &DType) -> u64 {
        match dt {
            DType::Bool(_) => 1,
            DType::Primitive(pt, _) => u64::try_from(pt.byte_width()).unwrap_or(8),
            DType::Utf8(_) | DType::Binary(_) => 16,
            DType::Decimal(d, _) => {
                if d.precision() <= 18 {
                    8
                } else {
                    16
                }
            }
            DType::FixedSizeBinary(sz, _) => u64::from(*sz),
            _ => 8,
        }
    }

    fn apply_column_evidence(
        &mut self,
        c_idx: usize,
        bounds: &ZoneBounds,
        resolved: ResolvedEvidence,
        active_rows: &mut RowSet,
        satisfaction: &mut SatisfactionVec,
    ) -> bool {
        let nzones = bounds.len();
        let mut falsified_ranges = Vec::new();
        let prev_pruned = self.stats.zones_pruned_static;
        for (z, &falsified) in resolved.falsified_zones.iter().enumerate().take(nzones) {
            if falsified
                && let Some(r) = bounds.range(z)
                && !active_rows
                    .intersect(&RowSet::from_range(r.clone()))
                    .is_empty()
            {
                falsified_ranges.push(r);
                self.stats.zones_pruned_static += 1;
            }
        }
        if self.stats.zones_pruned_static > prev_pruned {
            self.flush_telemetry();
        }
        if !falsified_ranges.is_empty() {
            *active_rows = active_rows.difference(&RowSet::from_ranges(falsified_ranges));
            if active_rows.is_empty() {
                return false;
            }
        }

        if let Some(idx_ev) = resolved.index_per_conjunct.get(c_idx) {
            match idx_ev {
                IndexEvidence::Unknown => {}
                IndexEvidence::Candidates(cand) => {
                    *active_rows = active_rows.intersect(cand);
                    if active_rows.is_empty() {
                        return false;
                    }
                }
                IndexEvidence::Exact(exact) => {
                    *active_rows = active_rows.intersect(exact);
                    if active_rows.is_empty() {
                        return false;
                    }
                    if let Some(slot) = satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    return true;
                }
            }
        }

        if let Some(Some(sat_mask)) = resolved.satisfied_per_conjunct.get(c_idx) {
            let mut sat_ranges = Vec::new();
            for z in 0..nzones.min(sat_mask.len()) {
                if sat_mask.value(z)
                    && let Some(r) = bounds.range(z)
                {
                    sat_ranges.push(r);
                }
            }
            if !sat_ranges.is_empty()
                && let Some(slot) = satisfaction.get_mut(c_idx)
            {
                slot.merge_satisfied(&RowSet::from_ranges(sat_ranges), active_rows);
            }
        }
        true
    }

    fn peel_dict_plan(plan: &Plan) -> Option<(&Arc<Plan>, &Arc<Plan>, ShareId)> {
        match plan {
            Plan::Dict {
                codes,
                values,
                share_id,
                ..
            } => Some((codes, values, *share_id)),
            Plan::Indexed { data, .. } => Self::peel_dict_plan(data),
            _ => None,
        }
    }

    fn lookup_dict_filter_cache(
        &self,
        share_id: ShareId,
        values_plan: &Arc<Plan>,
        c_idx: usize,
    ) -> Option<CachedDictFilter> {
        let (values_ptr, owner) = DictValuesOwner::from_values_plan(values_plan);
        let cur_gen = self.conjunct_dyn_gen(c_idx);
        let entry = self.dict_filter_cache.get(&(share_id, values_ptr, c_idx))?;
        if entry.dyn_gen == cur_gen && entry.owner.is_alive() && entry.owner.ptr_eq(&owner) {
            Some(entry.cached.clone())
        } else {
            None
        }
    }

    fn insert_dict_filter_cache(
        &mut self,
        share_id: ShareId,
        values_plan: &Arc<Plan>,
        c_idx: usize,
        dyn_gen: u64,
        cached: CachedDictFilter,
    ) {
        let (values_ptr, owner) = DictValuesOwner::from_values_plan(values_plan);
        let key = (share_id, values_ptr, c_idx);
        if !self.dict_filter_cache.contains_key(&key) {
            self.dict_filter_cache.retain(|_, v| v.owner.is_alive());
            if self.dict_filter_cache.len() >= MAX_DICT_FILTER_CACHE_ENTRIES
                && let Some(&evict_key) = self.dict_filter_cache.keys().next()
            {
                self.dict_filter_cache.remove(&evict_key);
            }
        }
        self.dict_filter_cache.insert(
            key,
            CachedDictFilterEntry {
                owner,
                dyn_gen,
                cached,
            },
        );
    }

    #[inline]
    fn conjunct_dyn_gen(&self, c_idx: usize) -> u64 {
        match self
            .conjunct_dyn_updates
            .get(c_idx)
            .and_then(Option::as_ref)
        {
            Some(updates) => updates
                .version()
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .wrapping_add(self.runtime_filter.generation()),
            None => 0,
        }
    }

    fn narrow_active_rows(active_rows: &RowSet, mask: &Mask, surv: usize) -> RowSet {
        let runs = active_rows.to_runs_vec();
        let mut narrowed = Vec::with_capacity(surv);
        let mut run_idx = 0usize;
        let mut prefix = 0usize;
        for pos in mask.to_bit_buffer().set_indices() {
            while run_idx < runs.len() {
                let r_len = usize::try_from(runs[run_idx].end - runs[run_idx].start).unwrap_or(0);
                if pos < prefix + r_len {
                    narrowed.push(runs[run_idx].start + u64::try_from(pos - prefix).unwrap_or(0));
                    break;
                }
                prefix += r_len;
                run_idx += 1;
            }
        }
        RowSet::from_indices(narrowed)
    }

    /// Builds a positional `Mask` of length `superset.len()` marking every ordinal in `subset`
    /// (`subset` MUST be a subset of `superset`).
    fn subset_positional_mask(superset: &RowSet, subset: &RowSet) -> Mask {
        let total = usize::try_from(superset.len()).unwrap_or(0);
        if subset.is_empty() || total == 0 {
            return Mask::new_false(total);
        }
        if subset.len() == superset.len() {
            return Mask::new_true(total);
        }
        let sub_runs = subset.to_runs_vec();
        let mut sub_idx = 0usize;
        let mut bits = BitBufferMut::with_capacity(total);
        for run in superset.to_runs_vec() {
            for ord in run {
                while sub_idx < sub_runs.len() && sub_runs[sub_idx].end <= ord {
                    sub_idx += 1;
                }
                let hit = sub_idx < sub_runs.len() && sub_runs[sub_idx].start <= ord;
                bits.append(hit);
            }
        }
        Mask::from_buffer(bits.freeze())
    }

    #[expect(clippy::too_many_arguments)]
    fn apply_dict_codes_filter(
        &mut self,
        bp: &Blueprint,
        satisfaction: &[ConjunctSatisfaction],
        c_idx: usize,
        order: &[usize],
        step: usize,
        active_rows: &mut RowSet,
        target_col: FieldId,
        codes_plan: &Plan,
        cached: CachedDictFilter,
        bufs: &ReadBuffers,
        root_dtype: Option<&DType>,
    ) -> VortexResult<bool> {
        let codes_arr = self.decode_column_plan(codes_plan, active_rows, bufs)?;
        let len = codes_arr.len();
        let row_bools = DictArray::try_new(codes_arr.clone(), cached.val_bools)?.into_array();
        let mask = row_bools
            .execute::<BoolArray>(&mut self.exec_ctx)?
            .to_mask_fill_null_false(&mut self.exec_ctx)?;
        let surv = mask.true_count();
        let sel_ppm = (surv * 1_000_000)
            .checked_div(len)
            .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
        self.ewma.record(c_idx, 0, 1_000, sel_ppm);
        if surv == 0 {
            return Ok(false);
        }
        let decode_cols = bp.masks.decode_cols(bp.is_aggregate());
        let in_decode = match root_dtype {
            Some(dt) => decode_cols.contains_in_dtype(target_col, dt),
            None => decode_cols.contains(target_col),
        };
        let still_needed = in_decode
            || order[step + 1..].iter().any(|&next_c| {
                satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                    && bp.conjuncts[next_c].filter_cols.contains(target_col)
            });
        let target_slot = bp.slot_for_field_id(target_col);
        if surv < len {
            let prev_rows = active_rows.clone();
            *active_rows = Self::narrow_active_rows(&prev_rows, &mask, surv);
            self.col_cache.narrow_rows(&prev_rows, active_rows, &mask);
            if still_needed {
                let filtered_codes = codes_arr.filter(mask)?;
                let filtered_dict =
                    DictArray::try_new(filtered_codes, cached.values_arr)?.into_array();
                self.col_cache
                    .insert(target_slot, active_rows.clone(), filtered_dict);
            }
        } else if still_needed {
            let full_dict = DictArray::try_new(codes_arr, cached.values_arr)?.into_array();
            self.col_cache
                .insert(target_slot, active_rows.clone(), full_dict);
        }
        Ok(true)
    }

    fn push_sliced_leases(
        &self,
        row_range: Range<u64>,
        plan: &Arc<Plan>,
        live_rows: RowSet,
        satisfaction: &[ConjunctSatisfaction],
    ) {
        if let Plan::Concat { children, .. } = plan.as_ref() {
            let mut offset = 0_u64;
            let mut sub_leases: Vec<(Range<u64>, Arc<Plan>, RowSet, SatisfactionVec)> =
                Vec::with_capacity(children.len());
            for child in children {
                let child_len = child.row_count();
                let end = offset.saturating_add(child_len);
                let global_range = row_range.start.saturating_add(offset)
                    ..row_range.start.saturating_add(end).min(row_range.end);
                let local_rows = live_rows.intersect(&RowSet::from_range(offset..end));
                if local_rows.is_empty() {
                    if let Some(ref ob) = self.order_buffer
                        && global_range.start < global_range.end
                    {
                        drop(ob.guard(global_range));
                    }
                } else {
                    let shifted = Self::shift_rows_left(&local_rows, offset);
                    let sub_sat: SatisfactionVec = satisfaction
                        .iter()
                        .map(|s| s.slice_to_window(offset, end, &shifted))
                        .collect();
                    sub_leases.push((global_range, Arc::clone(child), shifted, sub_sat));
                }
                offset = end;
            }
            for (sub_range, sub_plan, sub_rows, sub_sat) in sub_leases.into_iter().rev() {
                self.push_sliced_leases(sub_range, &sub_plan, sub_rows, &sub_sat);
            }
            return;
        }
        self.frontier.push_lease_with_satisfaction(
            Lease {
                row_range,
                live_rows,
                plan: Arc::clone(plan),
            },
            satisfaction.iter().cloned().collect(),
        );
    }

    fn spawn_delete_task(
        &self,
        deletes: Arc<dyn DeleteSource>,
        surviving: RowSet,
    ) -> PinnedNodeFuture<dyn DeleteSource, RowSet, VortexResult<RowSet>> {
        PinnedNodeFuture::new(deletes, surviving, &self.scheduler, |src, rows, io_cx| {
            src.fetch_deleted(rows, io_cx)
        })
    }

    fn spawn_lazy_task(
        &self,
        lazy: Arc<dyn LazyNode>,
        masks: Vec<FieldMask>,
    ) -> PinnedNodeFuture<dyn LazyNode, Vec<FieldMask>, VortexResult<Arc<Plan>>> {
        PinnedNodeFuture::new(lazy, masks, &self.scheduler, |node, m, io_cx| {
            node.expand(m, io_cx)
        })
    }

    fn spawn_nested_task(
        &self,
        nested: Arc<dyn NestedNode>,
        rows: RowSet,
        masks: Vec<FieldMask>,
    ) -> PinnedNodeFuture<dyn NestedNode, (RowSet, Vec<FieldMask>), VortexResult<ArrayRef>> {
        PinnedNodeFuture::new(
            nested,
            (rows, masks),
            &self.scheduler,
            |node, (r, m), io_cx| node.execute(r, m, io_cx),
        )
    }

    fn poll_pending_node(&mut self, mut pending: PendingNode, dt: u64) -> VortexResult<Progress> {
        self.stats.io_blocked_ns = self.stats.io_blocked_ns.saturating_add(dt);
        loop {
            let waiter = self.wake_queue.waiter();
            let waker = Waker::from(Arc::clone(&self.wake_bridge));
            let mut cx = Context::from_waker(&waker);

            match &mut pending {
                PendingNode::ScoutDelete { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            self.pending_node = Some(pending);
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            self.frontier.finish_scout();
                            vortex_error::vortex_bail!(
                                "DeleteSource::fetch_deleted returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.pending_node = Some(pending);
                        return Ok(Progress::Blocked(waiter));
                    }
                    Poll::Ready(Err(e)) => {
                        self.frontier.finish_scout();
                        return Err(e);
                    }
                    Poll::Ready(Ok(deleted)) => {
                        let PendingNode::ScoutDelete {
                            row_range,
                            data,
                            satisfaction,
                            live_rows,
                            ..
                        } = pending
                        else {
                            vortex_error::vortex_bail!("PendingNode variant mismatch");
                        };
                        let surviving = live_rows.difference(&deleted);
                        if surviving.is_empty() {
                            if let Some(ref ob) = self.order_buffer {
                                drop(ob.guard(row_range));
                            }
                            self.frontier.finish_scout();
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        self.frontier.push_lease_with_satisfaction(
                            Lease {
                                row_range,
                                live_rows: surviving,
                                plan: data,
                            },
                            satisfaction,
                        );
                        self.frontier.finish_scout();
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                },
                PendingNode::ScoutLazy { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            self.pending_node = Some(pending);
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            self.frontier.finish_scout();
                            vortex_error::vortex_bail!(
                                "LazyNode::expand returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.pending_node = Some(pending);
                        return Ok(Progress::Blocked(waiter));
                    }
                    Poll::Ready(Err(e)) => {
                        self.frontier.finish_scout();
                        return Err(e);
                    }
                    Poll::Ready(Ok(expanded)) => {
                        let PendingNode::ScoutLazy {
                            row_range,
                            satisfaction,
                            ..
                        } = pending
                        else {
                            vortex_error::vortex_bail!("PendingNode variant mismatch");
                        };
                        self.frontier.push_scout_with_satisfaction(
                            Scout {
                                row_range,
                                plan: expanded,
                            },
                            satisfaction,
                        );
                        self.frontier.finish_scout();
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                },
                PendingNode::LeaseDelete { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            self.pending_node = Some(pending);
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            let _ = self.span_guard.take();
                            vortex_error::vortex_bail!(
                                "DeleteSource::fetch_deleted returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.pending_node = Some(pending);
                        return Ok(Progress::Blocked(waiter));
                    }
                    Poll::Ready(Err(e)) => {
                        let _ = self.span_guard.take();
                        return Err(e);
                    }
                    Poll::Ready(Ok(deleted)) => {
                        let PendingNode::LeaseDelete {
                            mut lease,
                            data,
                            satisfaction,
                            ..
                        } = pending
                        else {
                            vortex_error::vortex_bail!("PendingNode variant mismatch");
                        };
                        lease.live_rows = lease.live_rows.difference(&deleted);
                        if lease.live_rows.is_empty() {
                            if let Some(guard) = self.span_guard.take() {
                                drop(guard);
                            } else if let Some(ref ob) = self.order_buffer {
                                drop(ob.guard(lease.row_range));
                            }
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        lease.plan = data;
                        return self.start_lease(lease, satisfaction);
                    }
                },
                PendingNode::LeaseLazy { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            self.pending_node = Some(pending);
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            let _ = self.span_guard.take();
                            vortex_error::vortex_bail!(
                                "LazyNode::expand returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.pending_node = Some(pending);
                        return Ok(Progress::Blocked(waiter));
                    }
                    Poll::Ready(Err(e)) => {
                        let _ = self.span_guard.take();
                        return Err(e);
                    }
                    Poll::Ready(Ok(expanded)) => {
                        let PendingNode::LeaseLazy {
                            mut lease,
                            satisfaction,
                            ..
                        } = pending
                        else {
                            vortex_error::vortex_bail!("PendingNode variant mismatch");
                        };
                        lease.plan = expanded;
                        return self.start_lease(lease, satisfaction);
                    }
                },
                PendingNode::LeaseNested { task, .. } => match task.poll(&mut cx) {
                    Poll::Pending => {
                        if waiter.has_advanced() {
                            self.pending_node = Some(pending);
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        if task.flushed_fetches() == 0
                            && !self.scheduler.has_pending_io()
                            && !waiter.has_advanced()
                        {
                            let _ = self.span_guard.take();
                            vortex_error::vortex_bail!(
                                "NestedNode::execute returned Poll::Pending with zero I/O submitted or in flight"
                            );
                        }
                        self.pending_node = Some(pending);
                        return Ok(Progress::Blocked(waiter));
                    }
                    Poll::Ready(Err(e)) => {
                        let _ = self.span_guard.take();
                        return Err(e);
                    }
                    Poll::Ready(Ok(arr)) => {
                        let PendingNode::LeaseNested {
                            lease,
                            satisfaction,
                            carried_bufs,
                            mut remaining,
                            current_key,
                            ..
                        } = pending
                        else {
                            vortex_error::vortex_bail!("PendingNode variant mismatch");
                        };
                        self.nested_cache.push((current_key, arr));
                        if let Some((next_ptr, next_rows, next_masks, next_node)) = remaining.pop()
                        {
                            let next_task = self.spawn_nested_task(
                                next_node,
                                next_rows.clone(),
                                next_masks.clone(),
                            );
                            pending = PendingNode::LeaseNested {
                                lease,
                                satisfaction,
                                carried_bufs,
                                remaining,
                                current_key: (next_ptr, next_rows, next_masks),
                                task: next_task,
                            };
                            continue;
                        }
                        return self.decode_lease(&lease, &satisfaction, &carried_bufs);
                    }
                },
            }
        }
    }

    /// Unwraps synchronous `Plan::Indexed` on `lease` (`0` allocation).
    fn apply_sync_lease_indexed(
        &mut self,
        lease: &mut Lease,
        satisfaction: &mut SatisfactionVec,
        data: &Arc<Plan>,
        evidence: &Arc<dyn EvidenceSource>,
    ) -> VortexResult<bool> {
        let bounds = evidence.zone_bounds();
        let nzones = bounds.len();
        if nzones == 0 {
            lease.plan = Arc::clone(data);
            return Ok(true);
        }
        let local_span = 0..data.row_count();
        if let Some(res) = self.try_eval_evidence_sync(
            evidence.as_ref(),
            data,
            &bounds,
            local_span,
            &lease.live_rows,
            satisfaction,
            None,
        ) {
            let resolved = res?;
            let mut zone_live: Vec<bool> = (0..nzones)
                .map(|z| {
                    bounds.range(z).is_some_and(|r| {
                        !lease.live_rows.intersect(&RowSet::from_range(r)).is_empty()
                    })
                })
                .collect();
            let prev_pruned = self.stats.zones_pruned_static;
            let mut pruned_any = false;
            for (z, &falsified) in resolved.falsified_zones.iter().enumerate().take(nzones) {
                if zone_live[z] && falsified {
                    zone_live[z] = false;
                    pruned_any = true;
                    self.stats.zones_pruned_static += 1;
                }
            }
            for (c_idx, idx_ev) in resolved.index_per_conjunct.iter().enumerate() {
                match idx_ev {
                    IndexEvidence::Unknown => {}
                    IndexEvidence::Candidates(cand) => {
                        lease.live_rows = lease.live_rows.intersect(cand);
                        pruned_any = true;
                    }
                    IndexEvidence::Exact(exact) => {
                        lease.live_rows = lease.live_rows.intersect(exact);
                        pruned_any = true;
                        if let Some(slot) = satisfaction.get_mut(c_idx) {
                            *slot = ConjunctSatisfaction::All;
                        }
                    }
                }
            }
            if self.stats.zones_pruned_static > prev_pruned {
                self.flush_telemetry();
            }
            if zone_live.iter().all(|&b| !b) || lease.live_rows.is_empty() {
                return Ok(false);
            }
            if pruned_any {
                let surviving: Vec<_> = (0..nzones)
                    .filter(|&z| zone_live[z])
                    .filter_map(|z| bounds.range(z))
                    .collect();
                lease.live_rows = lease.live_rows.intersect(&RowSet::from_ranges(surviving));
                if lease.live_rows.is_empty() {
                    return Ok(false);
                }
            }
            for (c_idx, sat_opt) in resolved.satisfied_per_conjunct.iter().enumerate() {
                if let Some(sat_mask) = sat_opt
                    && let Some(slot) = satisfaction.get_mut(c_idx)
                    && !slot.is_all()
                {
                    let sat_ranges: Vec<_> = (0..nzones.min(sat_mask.len()))
                        .filter(|&z| zone_live[z] && sat_mask.value(z))
                        .filter_map(|z| bounds.range(z))
                        .collect();
                    if !sat_ranges.is_empty() {
                        slot.merge_satisfied(&RowSet::from_ranges(sat_ranges), &lease.live_rows);
                    }
                }
            }
        }
        lease.plan = Arc::clone(data);
        Ok(true)
    }

    fn start_lease(
        &mut self,
        mut lease: Lease,
        mut satisfaction: SatisfactionVec,
    ) -> VortexResult<Progress> {
        self.ensure_satisfaction_len(&mut satisfaction);
        if self.is_past_limit_cutoff(lease.row_range.start) {
            self.telemetry.mark_cancelled_early();
            if let Some(guard) = self.span_guard.take() {
                drop(guard);
            } else if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(lease.row_range));
            }
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }
        self.col_cache.clear();
        self.nested_cache.clear();
        self.dyn_filtered_this_lease = false;
        self.dyn_attempted_this_lease = false;
        self.evaluated_col_evidence.clear();
        self.refresh_dynamic_snapshot();
        if self
            .cached_dyn_snap
            .as_ref()
            .is_some_and(|s| s.is_always_false())
        {
            if let Some(guard) = self.span_guard.take() {
                drop(guard);
            } else if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(lease.row_range));
            }
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }

        // Unwrap `Deleted`, `Indexed`, `Lazy`, and `Concat` BEFORE acquiring a single-span `SpanGuard`
        // so `Plan::Concat` decomposes into per-child sub-range leases cleanly and `DeleteSource` /
        // `LazyNode` never drop pending I/O or swallow errors!
        loop {
            let cur_plan = Arc::clone(&lease.plan);
            match cur_plan.as_ref() {
                Plan::Deleted { data, deletes } => {
                    if let Some(init) = deletes.initial_mask() {
                        lease.live_rows = lease.live_rows.difference(init);
                        if lease.live_rows.is_empty() {
                            if let Some(guard) = self.span_guard.take() {
                                drop(guard);
                            } else if let Some(ref ob) = self.order_buffer {
                                drop(ob.guard(lease.row_range));
                            }
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        lease.plan = Arc::clone(data);
                    } else {
                        let task =
                            self.spawn_delete_task(Arc::clone(deletes), lease.live_rows.clone());
                        let pending = PendingNode::LeaseDelete {
                            lease,
                            data: Arc::clone(data),
                            satisfaction,
                            task,
                        };
                        return self.poll_pending_node(pending, 0);
                    }
                }
                Plan::Indexed { data, evidence } => {
                    if !self.apply_sync_lease_indexed(
                        &mut lease,
                        &mut satisfaction,
                        data,
                        evidence,
                    )? {
                        if let Some(guard) = self.span_guard.take() {
                            drop(guard);
                        } else if let Some(ref ob) = self.order_buffer {
                            drop(ob.guard(lease.row_range));
                        }
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                }
                Plan::Lazy(lazy) => {
                    let masks = self.blueprint.masks.total_cols.to_field_masks(lazy.dtype());
                    let task = self.spawn_lazy_task(Arc::clone(lazy), masks);
                    let pending = PendingNode::LeaseLazy {
                        lease,
                        satisfaction,
                        task,
                    };
                    return self.poll_pending_node(pending, 0);
                }
                Plan::Concat { children, .. } => {
                    if children.is_empty() {
                        if let Some(guard) = self.span_guard.take() {
                            drop(guard);
                        } else if let Some(ref ob) = self.order_buffer {
                            drop(ob.guard(lease.row_range));
                        }
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                    if children.len() == 1 {
                        lease.plan = Arc::clone(&children[0]);
                        continue;
                    }
                    let _ = self.span_guard.take();
                    self.push_sliced_leases(
                        lease.row_range,
                        &cur_plan,
                        lease.live_rows,
                        &satisfaction,
                    );
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }
                _ => break,
            }
        }

        if self.span_guard.is_none()
            && let Some(ref ob) = self.order_buffer
        {
            self.span_guard = Some(ob.guard(lease.row_range.clone()));
        }

        let has_unsatisfied_static = self.has_unsatisfied_conjuncts(&satisfaction);
        let can_column_filter = matches!(lease.plan.as_ref(), Plan::Struct { .. } | Plan::Leaf(_))
            || Self::peel_dict_plan(&lease.plan).is_some();
        if (has_unsatisfied_static || self.has_active_dynamic_cols()) && can_column_filter {
            return self.start_filter_then_project(lease, satisfaction);
        }

        self.start_project_phase(lease, satisfaction, &ReadBuffers::empty())
    }

    fn start_project_phase(
        &mut self,
        lease: Lease,
        satisfaction: SatisfactionVec,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let residual = self.needs_residual_filter(&satisfaction);
        let needed_cols = if self.has_active_dynamic_cols() && !self.dyn_filtered_this_lease {
            ColMask::all()
        } else if residual {
            self.blueprint.masks.total_cols.clone()
        } else {
            self.blueprint
                .masks
                .decode_cols(self.blueprint.is_aggregate())
                .clone()
        };

        if !residual && self.blueprint.is_aggregate() && needed_cols.is_empty() {
            return self.decode_lease(&lease, &satisfaction, bufs);
        }
        if !residual
            && self.blueprint.is_aggregate()
            && !self.has_active_dynamic_cols()
            && self.try_fold_struct_indexed_aggregates(&lease)?
        {
            if let Some(guard) = self.span_guard.take() {
                drop(guard);
            }
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }

        let mut reqs = Vec::new();
        self.collect_reads_masked(&lease.plan, &lease.live_rows, &needed_cols, &mut reqs)?;
        let missing: Vec<_> = reqs
            .into_iter()
            .filter(|r| bufs.get_request(r).is_none())
            .collect();
        if !missing.is_empty() {
            return self.submit_io(
                lease,
                satisfaction,
                LeasePhase::Project,
                missing,
                bufs.clone(),
            );
        }
        self.finish_project_io(lease, satisfaction, bufs)
    }

    fn finish_project_io(
        &mut self,
        lease: Lease,
        satisfaction: SatisfactionVec,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let needed_cols = if self.has_active_dynamic_cols() && !self.dyn_filtered_this_lease {
            ColMask::all()
        } else if self.needs_residual_filter(&satisfaction) {
            self.blueprint.masks.total_cols.clone()
        } else {
            self.blueprint
                .masks
                .decode_cols(self.blueprint.is_aggregate())
                .clone()
        };
        let masks = Self::masks_for_plan(&lease.plan, &needed_cols);
        let mut uncached_nested = Vec::new();
        self.collect_uncached_nested_nodes(
            &lease.plan,
            &lease.live_rows,
            &masks,
            true,
            &mut uncached_nested,
        )?;
        if let Some((first_ptr, first_rows, first_masks, first_node)) = uncached_nested.pop() {
            let task = self.spawn_nested_task(first_node, first_rows.clone(), first_masks.clone());
            let pending = PendingNode::LeaseNested {
                lease,
                satisfaction,
                carried_bufs: bufs.clone(),
                remaining: uncached_nested,
                current_key: (first_ptr, first_rows, first_masks),
                task,
            };
            return self.poll_pending_node(pending, 0);
        }
        self.decode_lease(&lease, &satisfaction, bufs)
    }

    fn submit_io(
        &mut self,
        lease: Lease,
        satisfaction: SatisfactionVec,
        phase: LeasePhase,
        reqs: Vec<IoRequest>,
        carried_bufs: ReadBuffers,
    ) -> VortexResult<Progress> {
        let mut targets = Vec::with_capacity(reqs.len());
        let mut builder = ReadBatchBuilder::with_capacity(reqs.len());
        for r in reqs {
            let placement = r.placement();
            targets.push((r.target, placement));
            builder.add_fetch_placed(r.target, placement);
        }
        let batch = self.io_session.submit_batch(builder, Priority::Demand);
        self.scheduler
            .flush(&mut self.io_session, Some(&self.io_scope));
        self.poll_pending_io(
            PendingIo {
                lease,
                satisfaction,
                phase,
                batch,
                targets,
                carried_bufs,
            },
            0,
        )
    }

    fn is_multi_col_conjunct(
        conjunct: &crate::compile::CompiledConjunct,
        root_dtype: Option<&DType>,
    ) -> bool {
        match root_dtype {
            Some(dt @ DType::Struct(..)) => {
                let masks = conjunct.filter_cols.to_field_masks(dt);
                FieldMaskOps::resolve_struct_indices(dt, &masks).len() > 1
            }
            _ => conjunct
                .filter_cols
                .indices()
                .is_none_or(|ids| ids.len() > 1),
        }
    }

    #[inline]
    fn has_selective_dynamic_probe(&self) -> bool {
        self.cached_dyn_snap.as_ref().is_some_and(|s| {
            !s.is_always_false() && s.columns().iter().any(|(_, cf)| cf.has_selective_probe())
        })
    }

    fn start_filter_then_project(
        &mut self,
        lease: Lease,
        satisfaction: SatisfactionVec,
    ) -> VortexResult<Progress> {
        self.refresh_dynamic_snapshot();
        let mut order = self
            .ewma
            .ordered_conjuncts(self.blueprint.conjuncts.len(), 0);
        if self.has_selective_dynamic_probe() && order.len() > 1 {
            let root_dtype = Self::plan_dtype(&lease.plan).cloned();
            let bp = &self.blueprint;
            let mut single_col = Vec::with_capacity(order.len());
            let mut multi_col = Vec::new();
            for c_idx in order {
                if Self::is_multi_col_conjunct(&bp.conjuncts[c_idx], root_dtype.as_ref()) {
                    multi_col.push(c_idx);
                } else {
                    single_col.push(c_idx);
                }
            }
            single_col.extend(multi_col);
            order = single_col;
        }
        let active_rows = lease.live_rows.clone();
        self.advance_filter_step(
            lease,
            satisfaction,
            order,
            0,
            active_rows,
            &ReadBuffers::empty(),
        )
    }

    fn advance_filter_step(
        &mut self,
        mut lease: Lease,
        mut satisfaction: SatisfactionVec,
        order: Vec<usize>,
        mut step: usize,
        mut active_rows: RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let bp = Arc::clone(&self.blueprint);
        let decode_cols = bp.masks.decode_cols(bp.is_aggregate());
        let root_dtype = Self::plan_dtype(&lease.plan).cloned();

        while step < order.len() {
            let c_idx = order[step];
            if satisfaction
                .get(c_idx)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                step += 1;
                continue;
            }
            let conjunct = &bp.conjuncts[c_idx];

            // Run selective single-column `DynamicFilter` (`InSet` / `DynamicBloom` / `row_pred`)
            // BEFORE multi-column static conjuncts (e.g. `l_commitdate < l_receiptdate` in Q4 and
            // `l_receiptdate > l_commitdate` in Q21) so expensive multi-column leaf decodes run
            // strictly on rows surviving the join filter!
            if !self.dyn_attempted_this_lease
                && Self::is_multi_col_conjunct(conjunct, root_dtype.as_ref())
            {
                self.refresh_dynamic_snapshot();
                if self.has_selective_dynamic_probe() {
                    self.dyn_attempted_this_lease = true;
                    let remaining_static = order[step..].to_vec();
                    return self.start_dynamic_filter_phase(
                        lease,
                        satisfaction,
                        active_rows,
                        remaining_static,
                        bufs,
                    );
                }
            }

            let is_struct_root = matches!(lease.plan.as_ref(), Plan::Struct { .. });
            let filter_fields_opt: Option<Vec<(FieldId, Arc<Plan>)>> = match lease.plan.as_ref() {
                Plan::Struct { fields, .. } => {
                    let f_masks = conjunct.filter_cols.to_field_masks(fields.dtype());
                    let resolved: Vec<(FieldId, Arc<Plan>)> = fields
                        .fields(&f_masks)?
                        .into_iter()
                        .map(|(idx, p)| (FieldId(idx), p))
                        .collect();
                    if resolved.iter().any(|(_, p)| Self::contains_nested_plan(p)) {
                        None
                    } else {
                        Some(resolved)
                    }
                }
                Plan::Leaf(_) => {
                    if conjunct.filter_cols.is_empty() {
                        Some(Vec::new())
                    } else {
                        Some(vec![(FieldId(0), Arc::clone(&lease.plan))])
                    }
                }
                _ if Self::peel_dict_plan(&lease.plan).is_some() => {
                    if conjunct.filter_cols.is_empty() {
                        Some(Vec::new())
                    } else {
                        Some(vec![(FieldId(0), Arc::clone(&lease.plan))])
                    }
                }
                _ => None,
            };

            if let Some(filter_fields) = filter_fields_opt {
                // 1. Per-column `Plan::Indexed` inspection (e.g. Vortex `StructLayout -> ZonedLayout` per column!):
                //    runs zone falsification + partial-lease `ConjunctSatisfaction` BEFORE reading column leaf data!
                if filter_fields.len() == 1
                    && conjunct.single_col_expr.is_some()
                    && let Plan::Indexed {
                        data: ref col_data,
                        evidence: ref col_ev,
                    } = *filter_fields[0].1
                    && self
                        .evaluated_col_evidence
                        .insert((c_idx, filter_fields[0].0.0))
                {
                    let bounds = col_ev.zone_bounds();
                    if !bounds.is_empty() {
                        let col_span = 0..col_data.row_count();
                        if col_ev.evidence_cost() == EvidenceCost::InMemory
                            && let Some(sync_res) = self.try_eval_evidence_sync(
                                col_ev.as_ref(),
                                col_data,
                                &bounds,
                                col_span.clone(),
                                &active_rows,
                                &satisfaction,
                                Some(c_idx),
                            )
                        {
                            let resolved = sync_res?;
                            if !self.apply_column_evidence(
                                c_idx,
                                &bounds,
                                resolved,
                                &mut active_rows,
                                &mut satisfaction,
                            ) {
                                let _ = self.span_guard.take();
                                self.stats.yields += 1;
                                return Ok(Progress::Yield);
                            }
                            if satisfaction
                                .get(c_idx)
                                .is_some_and(ConjunctSatisfaction::is_all)
                            {
                                step += 1;
                                continue;
                            }
                        } else if col_ev.evidence_cost() == EvidenceCost::InMemory
                            || self.passes_eval_index_roi_gate_with_fallback(
                                col_ev.as_ref(),
                                col_data,
                                Some(&lease.plan),
                                &active_rows,
                                &conjunct.filter_cols,
                            )
                        {
                            let task = self.spawn_evidence_task(
                                Arc::clone(col_ev),
                                col_data,
                                &bounds,
                                col_span,
                                &active_rows,
                                &satisfaction,
                                Some(c_idx),
                            );
                            return self.poll_pending_evidence(
                                PendingEvidence::Column {
                                    lease,
                                    satisfaction,
                                    order,
                                    step,
                                    active_rows,
                                    carried_bufs: bufs.clone(),
                                    bounds,
                                    task,
                                },
                                0,
                            );
                        }
                    }
                }

                let eval_rows = satisfaction
                    .get(c_idx)
                    .map_or_else(|| active_rows.clone(), |s| s.unsatisfied_rows(&active_rows));
                if eval_rows.is_empty() {
                    if let Some(slot) = satisfaction.get_mut(c_idx) {
                        *slot = ConjunctSatisfaction::All;
                    }
                    step += 1;
                    continue;
                }

                let is_partial = eval_rows.len() < active_rows.len();

                // 2. `Plan::Dict` value pushdown when evaluating across `active_rows`
                //    (with cross-morsel `(ShareId, values_id, c_idx, dyn_gen)` caching!).
                if !is_partial
                    && filter_fields.len() == 1
                    && let Some((codes_plan, values_plan, share_id)) =
                        Self::peel_dict_plan(&filter_fields[0].1)
                    && let DictPushdownEligibility::Eligible(target_col) =
                        match conjunct.dict_pushdown() {
                            elig @ DictPushdownEligibility::Eligible(_) => elig,
                            DictPushdownEligibility::Ineligible(
                                IneligibleReason::NotNullStrict,
                            ) if !WindowedPlan::dtype(codes_plan).is_nullable() => {
                                DictPushdownCompiler::check_with_nullability(&conjunct.eval, false)
                            }
                            other => other,
                        }
                    && filter_fields[0].0 == target_col
                    && self
                        .col_cache
                        .get(bp.slot_for_field_id(target_col), &active_rows)
                        .is_none()
                {
                    let codes_plan = Arc::clone(codes_plan);
                    if let Some(cached) =
                        self.lookup_dict_filter_cache(share_id, values_plan, c_idx)
                    {
                        return self.apply_cached_dict_values_step(
                            lease,
                            satisfaction,
                            order,
                            step,
                            active_rows,
                            target_col,
                            codes_plan,
                            cached,
                            bufs,
                        );
                    }
                    let values_plan = Arc::clone(values_plan);
                    let val_rows = RowSet::from_range(0..values_plan.row_count());
                    let mut val_reqs = Vec::new();
                    self.collect_reads(&values_plan, &val_rows, &mut val_reqs)?;
                    let missing_vals: Vec<_> = val_reqs
                        .into_iter()
                        .filter(|r| bufs.get_request(r).is_none())
                        .collect();
                    if !missing_vals.is_empty() {
                        return self.submit_io(
                            lease,
                            satisfaction,
                            LeasePhase::DictValues {
                                order,
                                step,
                                active_rows,
                                target_col,
                                codes_plan,
                                values_plan,
                                share_id,
                            },
                            missing_vals,
                            bufs.clone(),
                        );
                    }
                    return self.finish_dict_values_step(
                        lease,
                        satisfaction,
                        order,
                        step,
                        active_rows,
                        target_col,
                        codes_plan,
                        &values_plan,
                        share_id,
                        bufs,
                    );
                }

                // 3. Projected-filter coalescing (`#536` / `#537`):
                //    - If a column is ALSO needed for `Project`/`Aggregate` (or a later conjunct outside `eval_rows`),
                //      read & cache it ONCE across `active_rows`, then slice to `eval_rows` for predicate evaluation!
                //    - If unprojected, read & decode STRICTLY on `eval_rows` (`0` I/O on satisfied interior zones!).
                let mut col_needs_full: Vec<bool> = Vec::with_capacity(filter_fields.len());
                let mut reqs = Vec::new();
                for (id, child) in &filter_fields {
                    let in_decode = match root_dtype.as_ref() {
                        Some(dt) => decode_cols.contains_in_dtype(*id, dt),
                        None => decode_cols.contains(*id),
                    };
                    let in_later_outside = is_partial
                        && order[step + 1..].iter().any(|&next_c| {
                            let next_referenced = match root_dtype.as_ref() {
                                Some(dt) => {
                                    bp.conjuncts[next_c].filter_cols.contains_in_dtype(*id, dt)
                                }
                                None => bp.conjuncts[next_c].filter_cols.contains(*id),
                            };
                            next_referenced
                                && satisfaction.get(next_c).is_none_or(|s| {
                                    !s.unsatisfied_rows(&active_rows)
                                        .difference(&eval_rows)
                                        .is_empty()
                                })
                        });
                    let read_full = !is_partial || in_decode || in_later_outside;
                    col_needs_full.push(read_full);
                    let target_rows = if read_full { &active_rows } else { &eval_rows };
                    let slot = bp.slot_for_field_id(*id);
                    if self.col_cache.get(slot, target_rows).is_none()
                        && (!is_partial || self.col_cache.get(slot, &active_rows).is_none())
                    {
                        self.collect_reads(child, target_rows, &mut reqs)?;
                    }
                }

                let missing: Vec<_> = reqs
                    .into_iter()
                    .filter(|r| bufs.get_request(r).is_none())
                    .collect();
                if !missing.is_empty() {
                    return self.submit_io(
                        lease,
                        satisfaction,
                        LeasePhase::Filter {
                            order,
                            step,
                            active_rows,
                        },
                        missing,
                        bufs.clone(),
                    );
                }

                let eval_pos_mask = if is_partial {
                    Some(Self::subset_positional_mask(&active_rows, &eval_rows))
                } else {
                    None
                };

                let mut eval_cols: Vec<(FieldId, ArrayRef)> =
                    Vec::with_capacity(filter_fields.len());
                let mut full_decoded_cols: Vec<(FieldId, ArrayRef)> = Vec::new();

                for ((id, child), read_full) in filter_fields.into_iter().zip(col_needs_full) {
                    let slot = bp.slot_for_field_id(id);
                    if let Some(cached_full) = self.col_cache.get(slot, &active_rows) {
                        let full_arr = cached_full.clone();
                        let sub_arr = match &eval_pos_mask {
                            Some(pm) => full_arr.filter(pm.clone())?,
                            None => full_arr.clone(),
                        };
                        full_decoded_cols.push((id, full_arr));
                        eval_cols.push((id, sub_arr));
                    } else if read_full {
                        let full_arr = self.decode_column_plan(&child, &active_rows, bufs)?;
                        let sub_arr = match &eval_pos_mask {
                            Some(pm) => full_arr.filter(pm.clone())?,
                            None => full_arr.clone(),
                        };
                        full_decoded_cols.push((id, full_arr));
                        eval_cols.push((id, sub_arr));
                    } else {
                        let sub_arr = if let Some(cached_sub) = self.col_cache.get(slot, &eval_rows)
                        {
                            cached_sub.clone()
                        } else {
                            self.decode_column_plan(&child, &eval_rows, bufs)?
                        };
                        eval_cols.push((id, sub_arr));
                    }
                }

                let eval_len = usize::try_from(eval_rows.len()).unwrap_or(0);
                let eval_mask = self.eval_conjunct_mask(
                    conjunct,
                    &eval_cols,
                    eval_len,
                    root_dtype.as_ref(),
                    is_struct_root,
                )?;
                let surv_eval_count = eval_mask.true_count();
                let sel_ppm = (surv_eval_count * 1_000_000)
                    .checked_div(eval_len)
                    .map_or(0, |v| u64::try_from(v).unwrap_or(1_000_000));
                self.ewma.record(c_idx, 0, 1_000, sel_ppm);

                if !is_partial {
                    if surv_eval_count == 0 {
                        let _ = self.span_guard.take();
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                    if surv_eval_count < eval_len {
                        let prev_rows = active_rows;
                        active_rows =
                            Self::narrow_active_rows(&prev_rows, &eval_mask, surv_eval_count);
                        self.col_cache
                            .narrow_rows(&prev_rows, &active_rows, &eval_mask);
                        for (id, full_arr) in full_decoded_cols {
                            let slot = bp.slot_for_field_id(id);
                            if self.col_cache.get(slot, &active_rows).is_some() {
                                continue;
                            }
                            let in_decode = match root_dtype.as_ref() {
                                Some(dt) => decode_cols.contains_in_dtype(id, dt),
                                None => decode_cols.contains(id),
                            };
                            let in_dyn = !self.dyn_attempted_this_lease
                                && self
                                    .cached_dyn_snap
                                    .as_ref()
                                    .is_some_and(|s| s.columns().iter().any(|(did, _)| *did == id));
                            let still_needed = in_decode
                                || in_dyn
                                || order[step + 1..].iter().any(|&next_c| {
                                    satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                                        && bp.conjuncts[next_c].filter_cols.contains(id)
                                });
                            if still_needed && let Ok(filtered) = full_arr.filter(eval_mask.clone())
                            {
                                self.col_cache.insert(slot, active_rows.clone(), filtered);
                            }
                        }
                    } else {
                        for (id, full_arr) in full_decoded_cols {
                            let slot = bp.slot_for_field_id(id);
                            if self.col_cache.get(slot, &active_rows).is_some() {
                                continue;
                            }
                            let in_decode = match root_dtype.as_ref() {
                                Some(dt) => decode_cols.contains_in_dtype(id, dt),
                                None => decode_cols.contains(id),
                            };
                            let in_dyn = !self.dyn_attempted_this_lease
                                && self
                                    .cached_dyn_snap
                                    .as_ref()
                                    .is_some_and(|s| s.columns().iter().any(|(did, _)| *did == id));
                            let still_needed = in_decode
                                || in_dyn
                                || order[step + 1..].iter().any(|&next_c| {
                                    satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                                        && bp.conjuncts[next_c].filter_cols.contains(id)
                                });
                            if still_needed {
                                self.col_cache.insert(slot, active_rows.clone(), full_arr);
                            }
                        }
                    }
                } else if surv_eval_count < eval_len {
                    let surv_eval_rows = if surv_eval_count == 0 {
                        RowSet::empty()
                    } else {
                        Self::narrow_active_rows(&eval_rows, &eval_mask, surv_eval_count)
                    };
                    let failed_rows = eval_rows.difference(&surv_eval_rows);
                    let new_active = active_rows.difference(&failed_rows);
                    if new_active.is_empty() {
                        let _ = self.span_guard.take();
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                    let keep_mask = Self::subset_positional_mask(&active_rows, &new_active);
                    self.col_cache
                        .narrow_rows(&active_rows, &new_active, &keep_mask);
                    if !full_decoded_cols.is_empty() {
                        for (id, full_arr) in full_decoded_cols {
                            let slot = bp.slot_for_field_id(id);
                            if self.col_cache.get(slot, &new_active).is_some() {
                                continue;
                            }
                            let in_decode = match root_dtype.as_ref() {
                                Some(dt) => decode_cols.contains_in_dtype(id, dt),
                                None => decode_cols.contains(id),
                            };
                            let in_dyn = !self.dyn_attempted_this_lease
                                && self
                                    .cached_dyn_snap
                                    .as_ref()
                                    .is_some_and(|s| s.columns().iter().any(|(did, _)| *did == id));
                            let still_needed = in_decode
                                || in_dyn
                                || order[step + 1..].iter().any(|&next_c| {
                                    satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                                        && bp.conjuncts[next_c].filter_cols.contains(id)
                                });
                            if still_needed && let Ok(filtered) = full_arr.filter(keep_mask.clone())
                            {
                                self.col_cache.insert(slot, new_active.clone(), filtered);
                            }
                        }
                    }
                    active_rows = new_active;
                } else {
                    for (id, full_arr) in full_decoded_cols {
                        let slot = bp.slot_for_field_id(id);
                        if self.col_cache.get(slot, &active_rows).is_some() {
                            continue;
                        }
                        let in_decode = match root_dtype.as_ref() {
                            Some(dt) => decode_cols.contains_in_dtype(id, dt),
                            None => decode_cols.contains(id),
                        };
                        let in_dyn = !self.dyn_attempted_this_lease
                            && self
                                .cached_dyn_snap
                                .as_ref()
                                .is_some_and(|s| s.columns().iter().any(|(did, _)| *did == id));
                        let still_needed = in_decode
                            || in_dyn
                            || order[step + 1..].iter().any(|&next_c| {
                                satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                                    && bp.conjuncts[next_c].filter_cols.contains(id)
                            });
                        if still_needed {
                            self.col_cache.insert(slot, active_rows.clone(), full_arr);
                        }
                    }
                }

                if let Some(slot) = satisfaction.get_mut(c_idx) {
                    *slot = ConjunctSatisfaction::All;
                }
            }
            step += 1;
        }

        if !self.dyn_attempted_this_lease {
            self.dyn_attempted_this_lease = true;
            self.refresh_dynamic_snapshot();
            return self.start_dynamic_filter_phase(
                lease,
                satisfaction,
                active_rows,
                Vec::new(),
                bufs,
            );
        }
        lease.live_rows = active_rows;
        self.start_project_phase(lease, satisfaction, bufs)
    }

    fn eval_conjunct_mask(
        &mut self,
        conjunct: &crate::compile::CompiledConjunct,
        cols: &[(FieldId, ArrayRef)],
        len: usize,
        root_dtype: Option<&DType>,
        is_struct_root: bool,
    ) -> VortexResult<Mask> {
        if len == 0 {
            return Ok(Mask::new_false(0));
        }
        if cols.is_empty() {
            let dummy = ConstantArray::new(Scalar::null(DType::Null), len).into_array();
            return dummy
                .apply_bound(&conjunct.eval)?
                .execute::<BoolArray>(&mut self.exec_ctx)?
                .to_mask_fill_null_false(&mut self.exec_ctx);
        }
        if !is_struct_root {
            return cols[0]
                .1
                .clone()
                .apply_bound(&conjunct.eval)?
                .execute::<BoolArray>(&mut self.exec_ctx)?
                .to_mask_fill_null_false(&mut self.exec_ctx);
        }
        // Fast single-column path on `Plan::Struct`: apply `col_expr` directly to the decoded column `ArrayRef`
        // (`0` intermediate `StructArray` construction!).
        if let Some((col_id, ref col_expr)) = conjunct.single_col_expr
            && let Some((_, col_arr)) = cols.iter().find(|(id, _)| *id == col_id)
        {
            return col_arr
                .clone()
                .apply_bound(col_expr)?
                .execute::<BoolArray>(&mut self.exec_ctx)?
                .to_mask_fill_null_false(&mut self.exec_ctx);
        }

        let sf_opt = root_dtype.and_then(DType::as_struct_fields_opt);
        let mut names = Vec::with_capacity(cols.len());
        let mut arrays = Vec::with_capacity(cols.len());
        for (id, arr) in cols {
            let fname = sf_opt
                .and_then(|sf| sf.field_name(id.0).cloned())
                .unwrap_or_else(|| format!("c_{}", id.0).into());
            names.push(fname);
            arrays.push(arr.clone());
        }
        let scope =
            StructArray::try_new(FieldNames::from(names), arrays, len, Validity::NonNullable)?
                .into_array();
        scope
            .apply_bound(&conjunct.eval)?
            .execute::<BoolArray>(&mut self.exec_ctx)?
            .to_mask_fill_null_false(&mut self.exec_ctx)
    }

    fn start_dynamic_filter_phase(
        &mut self,
        mut lease: Lease,
        satisfaction: SatisfactionVec,
        active_rows: RowSet,
        remaining_static: Vec<usize>,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let Some(snap) = self.cached_dyn_snap.clone() else {
            self.dyn_filtered_this_lease = true;
            if !remaining_static.is_empty() {
                return self.advance_filter_step(
                    lease,
                    satisfaction,
                    remaining_static,
                    0,
                    active_rows,
                    bufs,
                );
            }
            lease.live_rows = active_rows;
            return self.start_project_phase(lease, satisfaction, bufs);
        };
        if snap.is_always_false() {
            let _ = self.span_guard.take();
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }
        if snap.is_empty() {
            self.dyn_filtered_this_lease = true;
            if !remaining_static.is_empty() {
                return self.advance_filter_step(
                    lease,
                    satisfaction,
                    remaining_static,
                    0,
                    active_rows,
                    bufs,
                );
            }
            lease.live_rows = active_rows;
            return self.start_project_phase(lease, satisfaction, bufs);
        }

        // Order dynamic column probes cheapest/most-selective first:
        // `InSet` (0, smallest set first) -> `DynamicBloom` (1) -> `DynamicRowPredicate` (2) -> bounds-only (3).
        let dyn_cols = snap.columns();
        let mut dyn_order: Vec<usize> = (0..dyn_cols.len()).collect();
        dyn_order.sort_by_key(|&idx| {
            let (_, cf) = &dyn_cols[idx];
            let rank = if let Some(ref set) = cf.in_set {
                (0_u8, set.len())
            } else if !cf.blooms.is_empty() {
                (1_u8, 0)
            } else if cf.row_preds.iter().any(|rp| !rp.is_bypassed()) {
                (2_u8, 0)
            } else {
                (3_u8, 0)
            };
            (rank, idx)
        });
        self.advance_dynamic_filter_step(
            lease,
            satisfaction,
            snap,
            dyn_order,
            0,
            active_rows,
            remaining_static,
            true,
            bufs,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn advance_dynamic_filter_step(
        &mut self,
        mut lease: Lease,
        satisfaction: SatisfactionVec,
        snap: Arc<crate::host::DynamicFilterSnapshot>,
        dyn_order: Vec<usize>,
        mut dyn_pos: usize,
        mut active_rows: RowSet,
        remaining_static: Vec<usize>,
        mut all_dyn_applied: bool,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let decode_cols = self
            .blueprint
            .masks
            .decode_cols(self.blueprint.is_aggregate())
            .clone();
        let root_dtype = Self::plan_dtype(&lease.plan).cloned();
        let dyn_cols = snap.columns();

        while dyn_pos < dyn_order.len() {
            let (col_id, ref col_filter) = dyn_cols[dyn_order[dyn_pos]];
            let slot = self.blueprint.slot_for_field_id(col_id);
            let field_plan_opt: Option<Arc<Plan>> = match lease.plan.as_ref() {
                Plan::Struct { fields, .. } => {
                    let d_masks = FieldMaskOps::from_field_indices(fields.dtype(), &[col_id.0]);
                    fields
                        .fields(&d_masks)?
                        .into_iter()
                        .next()
                        .map(|(_, p)| p)
                        .filter(|p| !Self::contains_nested_plan(p))
                }
                Plan::Leaf(_) | Plan::Dict { .. } if col_id == FieldId(0) => {
                    Some(Arc::clone(&lease.plan))
                }
                _ if col_id == FieldId(0) && Self::peel_dict_plan(&lease.plan).is_some() => {
                    Some(Arc::clone(&lease.plan))
                }
                _ => None,
            };
            if let Some(child_plan) = field_plan_opt {
                if self.col_cache.get(slot, &active_rows).is_none() {
                    let mut reqs = Vec::new();
                    self.collect_reads(&child_plan, &active_rows, &mut reqs)?;
                    let missing: Vec<_> = reqs
                        .into_iter()
                        .filter(|r| bufs.get_request(r).is_none())
                        .collect();
                    if !missing.is_empty() {
                        return self.submit_io(
                            lease,
                            satisfaction,
                            LeasePhase::DynamicFilter {
                                snap,
                                dyn_order,
                                dyn_pos,
                                active_rows,
                                remaining_static,
                                all_dyn_applied,
                            },
                            missing,
                            bufs.clone(),
                        );
                    }
                }
                let (arr, was_cached) = if let Some(cached) = self.col_cache.get(slot, &active_rows)
                {
                    (cached.clone(), true)
                } else {
                    (
                        self.decode_column_plan(&child_plan, &active_rows, bufs)?,
                        false,
                    )
                };
                let len = usize::try_from(active_rows.len()).unwrap_or(0);
                let mask = col_filter.eval_array(&arr, len, &mut self.exec_ctx)?;
                let surv = mask.true_count();
                if surv == 0 {
                    let _ = self.span_guard.take();
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }
                let in_decode = match root_dtype.as_ref() {
                    Some(dt) => decode_cols.contains_in_dtype(col_id, dt),
                    None => decode_cols.contains(col_id),
                };
                let still_needed = in_decode
                    || dyn_order[dyn_pos + 1..]
                        .iter()
                        .any(|&next_i| dyn_cols[next_i].0 == col_id)
                    || remaining_static.iter().any(|&c_idx| {
                        satisfaction.get(c_idx).is_none_or(|s| !s.is_all())
                            && self.blueprint.conjuncts[c_idx].filter_cols.contains(col_id)
                    });
                if surv < len {
                    let prev_rows = active_rows;
                    active_rows = Self::narrow_active_rows(&prev_rows, &mask, surv);
                    self.col_cache.narrow_rows(&prev_rows, &active_rows, &mask);
                    if still_needed
                        && !was_cached
                        && let Ok(filtered) = arr.filter(mask)
                    {
                        self.col_cache.insert(slot, active_rows.clone(), filtered);
                    }
                } else if still_needed && !was_cached {
                    self.col_cache.insert(slot, active_rows.clone(), arr);
                }
            } else {
                all_dyn_applied = false;
            }
            dyn_pos += 1;
        }

        self.dyn_filtered_this_lease = all_dyn_applied;
        if !remaining_static.is_empty() {
            return self.advance_filter_step(
                lease,
                satisfaction,
                remaining_static,
                0,
                active_rows,
                bufs,
            );
        }
        lease.live_rows = active_rows;
        self.start_project_phase(lease, satisfaction, bufs)
    }

    #[expect(clippy::too_many_arguments)]
    fn finish_dict_values_step(
        &mut self,
        lease: Lease,
        satisfaction: SatisfactionVec,
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_col: FieldId,
        codes_plan: Arc<Plan>,
        values_plan: &Arc<Plan>,
        share_id: ShareId,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let bp = Arc::clone(&self.blueprint);
        let c_idx = order[step];
        let conjunct = &bp.conjuncts[c_idx];
        let val_rows = RowSet::from_range(0..values_plan.row_count());
        let values_arr = self.decode_column_plan(values_plan, &val_rows, bufs)?;
        let val_len = values_arr.len();
        let root_dtype = Self::plan_dtype(&lease.plan).cloned();
        let gen_before = self.conjunct_dyn_gen(c_idx);
        let val_mask = if val_len == 0 {
            Mask::new_false(0)
        } else {
            self.eval_conjunct_mask(
                conjunct,
                &[(target_col, values_arr.clone())],
                val_len,
                root_dtype.as_ref(),
                true,
            )?
        };
        let gen_after = self.conjunct_dyn_gen(c_idx);
        let val_bools =
            BoolArray::new(val_mask.to_bit_buffer(), Validity::NonNullable).into_array();
        let cached = CachedDictFilter {
            values_arr,
            val_mask,
            val_bools,
        };
        if gen_before == gen_after {
            self.insert_dict_filter_cache(share_id, values_plan, c_idx, gen_before, cached.clone());
        }
        self.apply_cached_dict_values_step(
            lease,
            satisfaction,
            order,
            step,
            active_rows,
            target_col,
            codes_plan,
            cached,
            bufs,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn apply_cached_dict_values_step(
        &mut self,
        lease: Lease,
        mut satisfaction: SatisfactionVec,
        order: Vec<usize>,
        step: usize,
        mut active_rows: RowSet,
        target_col: FieldId,
        codes_plan: Arc<Plan>,
        cached: CachedDictFilter,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let bp = Arc::clone(&self.blueprint);
        let c_idx = order[step];
        if cached.val_mask.true_count() == 0 {
            self.ewma.record(c_idx, 0, 1_000, 0);
            let _ = self.span_guard.take();
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }
        let root_dtype = Self::plan_dtype(&lease.plan).cloned();
        let decode_cols = bp.masks.decode_cols(bp.is_aggregate());
        let in_decode = match root_dtype.as_ref() {
            Some(dt) => decode_cols.contains_in_dtype(target_col, dt),
            None => decode_cols.contains(target_col),
        };
        let still_needed = in_decode
            || order[step + 1..].iter().any(|&next_c| {
                satisfaction.get(next_c).is_none_or(|s| !s.is_all())
                    && bp.conjuncts[next_c].filter_cols.contains(target_col)
            });
        if cached.val_mask.all_true()
            && !WindowedPlan::dtype(&codes_plan).is_nullable()
            && !still_needed
        {
            self.ewma.record(c_idx, 0, 1_000, 1_000_000);
            if let Some(slot) = satisfaction.get_mut(c_idx) {
                *slot = ConjunctSatisfaction::All;
            }
            return self.advance_filter_step(
                lease,
                satisfaction,
                order,
                step + 1,
                active_rows,
                bufs,
            );
        }
        let mut codes_reqs = Vec::new();
        self.collect_reads(&codes_plan, &active_rows, &mut codes_reqs)?;
        let missing_codes: Vec<_> = codes_reqs
            .into_iter()
            .filter(|r| bufs.get_request(r).is_none())
            .collect();
        if !missing_codes.is_empty() {
            return self.submit_io(
                lease,
                satisfaction,
                LeasePhase::DictCodes {
                    order,
                    step,
                    active_rows,
                    target_col,
                    codes_plan,
                    cached,
                },
                missing_codes,
                bufs.clone(),
            );
        }
        if !self.apply_dict_codes_filter(
            &bp,
            &satisfaction,
            c_idx,
            &order,
            step,
            &mut active_rows,
            target_col,
            &codes_plan,
            cached,
            bufs,
            root_dtype.as_ref(),
        )? {
            let _ = self.span_guard.take();
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }
        if let Some(slot) = satisfaction.get_mut(c_idx) {
            *slot = ConjunctSatisfaction::All;
        }
        self.advance_filter_step(lease, satisfaction, order, step + 1, active_rows, bufs)
    }

    fn poll_pending_io(&mut self, pending: PendingIo, dt: u64) -> VortexResult<Progress> {
        self.stats.io_blocked_ns = self.stats.io_blocked_ns.saturating_add(dt);
        match pending.batch.poll() {
            ReadBatchStep::Ready(results) => {
                let handles = results.map_err(|e| vortex_error::vortex_err!("{e}"))?;
                let mut entries: Vec<_> = pending.carried_bufs.into_placed_entries();
                entries.extend(pending.targets.into_iter().zip(handles));
                let bufs = ReadBuffers::from_placed_entries(entries);
                let mut satisfaction = pending.satisfaction;
                match pending.phase {
                    LeasePhase::Filter {
                        order,
                        step,
                        active_rows,
                    } => self.advance_filter_step(
                        pending.lease,
                        satisfaction,
                        order,
                        step,
                        active_rows,
                        &bufs,
                    ),
                    LeasePhase::DictValues {
                        order,
                        step,
                        active_rows,
                        target_col,
                        codes_plan,
                        values_plan,
                        share_id,
                    } => self.finish_dict_values_step(
                        pending.lease,
                        satisfaction,
                        order,
                        step,
                        active_rows,
                        target_col,
                        codes_plan,
                        &values_plan,
                        share_id,
                        &bufs,
                    ),
                    LeasePhase::DictCodes {
                        order,
                        step,
                        mut active_rows,
                        target_col,
                        codes_plan,
                        cached,
                    } => {
                        let bp = Arc::clone(&self.blueprint);
                        let c_idx = order[step];
                        let root_dtype = Self::plan_dtype(&pending.lease.plan).cloned();
                        if !self.apply_dict_codes_filter(
                            &bp,
                            &satisfaction,
                            c_idx,
                            &order,
                            step,
                            &mut active_rows,
                            target_col,
                            &codes_plan,
                            cached,
                            &bufs,
                            root_dtype.as_ref(),
                        )? {
                            let _ = self.span_guard.take();
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        if let Some(slot) = satisfaction.get_mut(c_idx) {
                            *slot = ConjunctSatisfaction::All;
                        }
                        self.advance_filter_step(
                            pending.lease,
                            satisfaction,
                            order,
                            step + 1,
                            active_rows,
                            &bufs,
                        )
                    }
                    LeasePhase::DynamicFilter {
                        snap,
                        dyn_order,
                        dyn_pos,
                        active_rows,
                        remaining_static,
                        all_dyn_applied,
                    } => self.advance_dynamic_filter_step(
                        pending.lease,
                        satisfaction,
                        snap,
                        dyn_order,
                        dyn_pos,
                        active_rows,
                        remaining_static,
                        all_dyn_applied,
                        &bufs,
                    ),
                    LeasePhase::Project => {
                        self.finish_project_io(pending.lease, satisfaction, &bufs)
                    }
                }
            }
            ReadBatchStep::Blocked(waiter) => {
                self.pending_io = Some(pending);
                Ok(Progress::Blocked(waiter))
            }
        }
    }

    fn shift_rows_left(rows: &RowSet, offset: u64) -> RowSet {
        if offset == 0 {
            rows.clone()
        } else {
            let ranges: Vec<_> = rows
                .to_runs_vec()
                .into_iter()
                .map(|r| (r.start - offset)..(r.end - offset))
                .collect();
            RowSet::from_ranges(ranges)
        }
    }

    fn plan_dtype(plan: &Plan) -> Option<&DType> {
        match plan {
            Plan::Leaf(leaf) => Some(leaf.dtype()),
            Plan::Struct { fields, .. } => Some(fields.dtype()),
            Plan::Concat { dtype, .. } => Some(dtype),
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => Self::plan_dtype(data),
            Plan::Dict { values, .. } => Self::plan_dtype(values),
            Plan::Nested(nested) => Some(nested.dtype()),
            Plan::Lazy(lazy) => Some(lazy.dtype()),
        }
    }

    fn masks_for_plan(plan: &Plan, cols: &ColMask) -> Vec<FieldMask> {
        match Self::plan_dtype(plan) {
            Some(dt) => cols.to_field_masks(dt),
            None => vec![FieldMask::All],
        }
    }

    fn collect_reads_masked(
        &self,
        plan: &Plan,
        rows: &RowSet,
        cols: &ColMask,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        let masks = Self::masks_for_plan(plan, cols);
        self.collect_reads_with_masks(plan, rows, &masks, true, out)
    }

    fn collect_reads_with_masks(
        &self,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        match plan {
            Plan::Leaf(leaf) => {
                let cached = is_root
                    && self
                        .col_cache
                        .get(self.blueprint.slot_for_field_id(FieldId(0)), rows)
                        .is_some();
                if !masks.is_empty() && !cached {
                    leaf.reads(rows, out);
                }
                Ok(())
            }
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in fields.fields(masks)? {
                    let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                        Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    let slot = self.blueprint.slot_for_field_id(FieldId(idx));
                    if !(is_root && is_full_child && self.col_cache.get(slot, rows).is_some()) {
                        self.collect_reads_with_masks(&child, rows, &child_masks, false, out)?;
                    }
                }
                if let Some(val_plan) = fields.validity()? {
                    self.collect_reads_with_masks(&val_plan, rows, &[FieldMask::All], false, out)?;
                }
                Ok(())
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.collect_reads_with_masks(data, rows, masks, is_root, out)
            }
            Plan::Concat { children, .. } => {
                if children.len() == 1 {
                    return self.collect_reads_with_masks(&children[0], rows, masks, is_root, out);
                }
                let mut offset = 0_u64;
                for child in children {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    let local_rows = rows.intersect(&RowSet::from_range(offset..end));
                    if !local_rows.is_empty() {
                        let shifted = Self::shift_rows_left(&local_rows, offset);
                        self.collect_reads_with_masks(child, &shifted, masks, is_root, out)?;
                    }
                    offset = end;
                }
                Ok(())
            }
            _ if is_root
                && Self::peel_dict_plan(plan).is_some()
                && self
                    .col_cache
                    .get(self.blueprint.slot_for_field_id(FieldId(0)), rows)
                    .is_some() =>
            {
                Ok(())
            }
            Plan::Dict { codes, values, .. } => {
                if masks.is_empty() {
                    return Ok(());
                }
                self.collect_reads_with_masks(codes, rows, &[FieldMask::All], false, out)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                self.collect_reads_with_masks(values, &val_rows, masks, false, out)
            }
            _ => Ok(()),
        }
    }

    fn collect_reads(
        &self,
        plan: &Plan,
        rows: &RowSet,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        self.collect_reads_with_masks(plan, rows, &[FieldMask::All], false, out)
    }

    fn contains_nested_plan(plan: &Plan) -> bool {
        match plan {
            Plan::Nested(_) => true,
            Plan::Leaf(_) => false,
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                Self::contains_nested_plan(data)
            }
            Plan::Dict { codes, values, .. } => {
                Self::contains_nested_plan(codes) || Self::contains_nested_plan(values)
            }
            Plan::Concat { children, .. } => children.iter().any(|c| Self::contains_nested_plan(c)),
            Plan::Struct { fields, .. } => fields
                .fields(&[FieldMask::All])
                .is_ok_and(|cols| cols.iter().any(|(_, p)| Self::contains_nested_plan(p))),
            Plan::Lazy(_) => false,
        }
    }

    fn collect_uncached_nested_nodes(
        &self,
        plan: &Plan,
        rows: &RowSet,
        masks: &[FieldMask],
        is_root: bool,
        out: &mut Vec<(usize, RowSet, Vec<FieldMask>, Arc<dyn NestedNode>)>,
    ) -> VortexResult<()> {
        match plan {
            Plan::Leaf(_) => Ok(()),
            Plan::Struct { fields, .. } => {
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in fields.fields(masks)? {
                    let child_masks = match sf_opt.and_then(|sf| sf.field_name(idx)) {
                        Some(name) => FieldMaskOps::step(masks, &Field::Name(name.clone())),
                        None => vec![FieldMask::All],
                    };
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    let slot = self.blueprint.slot_for_field_id(FieldId(idx));
                    if !(is_root && is_full_child && self.col_cache.get(slot, rows).is_some()) {
                        self.collect_uncached_nested_nodes(&child, rows, &child_masks, false, out)?;
                    }
                }
                if let Some(val_plan) = fields.validity()? {
                    self.collect_uncached_nested_nodes(
                        &val_plan,
                        rows,
                        &[FieldMask::All],
                        false,
                        out,
                    )?;
                }
                Ok(())
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.collect_uncached_nested_nodes(data, rows, masks, is_root, out)
            }
            Plan::Concat { children, .. } => {
                if children.len() == 1 {
                    return self.collect_uncached_nested_nodes(
                        &children[0],
                        rows,
                        masks,
                        is_root,
                        out,
                    );
                }
                let mut offset = 0_u64;
                for child in children {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    let local_rows = rows.intersect(&RowSet::from_range(offset..end));
                    if !local_rows.is_empty() {
                        let shifted = Self::shift_rows_left(&local_rows, offset);
                        self.collect_uncached_nested_nodes(child, &shifted, masks, is_root, out)?;
                    }
                    offset = end;
                }
                Ok(())
            }
            Plan::Dict { codes, values, .. } => {
                if masks.is_empty() {
                    return Ok(());
                }
                self.collect_uncached_nested_nodes(codes, rows, &[FieldMask::All], false, out)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                self.collect_uncached_nested_nodes(values, &val_rows, masks, false, out)
            }
            Plan::Nested(nested) => {
                let ptr_id = Arc::as_ptr(nested) as *const () as usize;
                let already_cached = self
                    .nested_cache
                    .iter()
                    .any(|((p, r, m), _)| *p == ptr_id && r == rows && m.as_slice() == masks);
                if !already_cached {
                    out.push((ptr_id, rows.clone(), masks.to_vec(), Arc::clone(nested)));
                }
                Ok(())
            }
            Plan::Lazy(_) => Ok(()),
        }
    }

    /// Attempts 0-leaf-I/O aggregate folding when `lease.plan` is a `Plan::Struct` whose
    /// aggregated columns are `Plan::Indexed` (e.g. Vortex `ZonedLayout`) and `lease.live_rows`
    /// aligns cleanly to complete zones.
    fn try_fold_struct_indexed_aggregates(&mut self, lease: &Lease) -> VortexResult<bool> {
        let Plan::Struct { fields, .. } = lease.plan.as_ref() else {
            return Ok(false);
        };
        if lease.live_rows.is_empty() {
            return Ok(false);
        }
        let reqs = self.blueprint.aggregates().to_vec();
        if reqs.is_empty() {
            return Ok(false);
        }
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut staged_partials: Vec<Vec<Scalar>> = Vec::with_capacity(reqs.len());

        for req in &reqs {
            if req.is_row_count() {
                if let Some(sc) = req.try_satisfy_from_zone_stats(None, lease.live_rows.len(), None)
                {
                    staged_partials.push(vec![sc]);
                    continue;
                }
                return Ok(false);
            }
            let Some(col_id) = req.top_field_id() else {
                return Ok(false);
            };
            if req.pure_field_path().is_none_or(|fp| fp.parts().len() > 1) {
                return Ok(false);
            }
            let masks = FieldMaskOps::from_field_indices(fields.dtype(), &[col_id.0]);
            let Some((_, col_plan)) = fields.fields(&masks)?.into_iter().next() else {
                return Ok(false);
            };
            let Plan::Indexed { data, evidence } = col_plan.as_ref() else {
                return Ok(false);
            };
            if !matches!(evidence.evidence_cost(), EvidenceCost::InMemory) {
                return Ok(false);
            }
            let bounds = evidence.zone_bounds();
            let nzones = bounds.len();
            if nzones == 0 {
                return Ok(false);
            }
            let mut live_mask = vec![false; nzones];
            let mut covered_rows = 0_u64;
            for (z, slot) in live_mask.iter_mut().enumerate() {
                let Some(r) = bounds.range(z) else {
                    return Ok(false);
                };
                let z_len = r.end.saturating_sub(r.start);
                let inter = lease.live_rows.intersect(&RowSet::from_range(r));
                if inter.is_empty() {
                    continue;
                }
                if inter.len() != z_len {
                    // Partial zone survival -> cannot answer from whole-zone stats.
                    return Ok(false);
                }
                *slot = true;
                covered_rows = covered_rows.saturating_add(z_len);
            }
            if covered_rows != lease.live_rows.len() {
                return Ok(false);
            }
            let col_req = AggRequest::root(data.dtype().clone(), req.func.clone());
            let zm = ZoneMask {
                live: live_mask.clone(),
            };
            let mut io_cx = IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
            let mut fut = evidence.eval_aggregate(&col_req, &zm, &mut io_cx);
            let partials = match fut.as_mut().poll(&mut cx) {
                Poll::Ready(Ok(p)) => p,
                Poll::Ready(Err(e)) => return Err(e),
                Poll::Pending => return Ok(false),
            };
            if partials.len() != nzones {
                return Ok(false);
            }
            let mut zone_scalars = Vec::new();
            for (z, &is_live) in live_mask.iter().enumerate() {
                if !is_live {
                    continue;
                }
                let Some(Some(sc)) = partials.get(z) else {
                    return Ok(false);
                };
                zone_scalars.push(sc.clone());
            }
            staged_partials.push(zone_scalars);
        }

        for (idx, zone_scalars) in staged_partials.into_iter().enumerate() {
            for sc in &zone_scalars {
                self.agg_state.fold_partial(idx, sc)?;
            }
        }
        Ok(true)
    }

    fn apply_residual_filters_to_decoded(
        &mut self,
        decoded: &mut ArrayRef,
        live_rows: &RowSet,
        satisfaction: &[ConjunctSatisfaction],
        root_dtype: Option<&DType>,
    ) -> VortexResult<bool> {
        let bp = Arc::clone(&self.blueprint);
        let mut cur_rows = live_rows.clone();
        for (c_idx, conj) in bp.conjuncts.iter().enumerate() {
            if satisfaction
                .get(c_idx)
                .is_some_and(ConjunctSatisfaction::is_all)
            {
                continue;
            }
            let len = decoded.len();
            if len == 0 {
                return Ok(false);
            }
            let eval_mask = decoded
                .clone()
                .apply_bound(&conj.eval)?
                .execute::<BoolArray>(&mut self.exec_ctx)?
                .to_mask_fill_null_false(&mut self.exec_ctx)?;
            let final_mask = match satisfaction.get(c_idx) {
                Some(ConjunctSatisfaction::Partial(sat_rs)) => {
                    let sat_inter = cur_rows.intersect(sat_rs);
                    if sat_inter.is_empty() {
                        eval_mask
                    } else {
                        let sat_pos = Self::subset_positional_mask(&cur_rows, &sat_inter);
                        Mask::from_buffer(&eval_mask.to_bit_buffer() | &sat_pos.to_bit_buffer())
                    }
                }
                _ => eval_mask,
            };
            let surv = final_mask.true_count();
            if surv == 0 {
                return Ok(false);
            }
            if surv < len {
                *decoded = decoded.filter(final_mask.clone())?;
                cur_rows = Self::narrow_active_rows(&cur_rows, &final_mask, surv);
            }
        }

        if !self.dyn_filtered_this_lease
            && let Some(snap) = self.cached_dyn_snap.clone()
            && !snap.is_empty()
        {
            if snap.is_always_false() {
                return Ok(false);
            }
            let root_sf = root_dtype.and_then(DType::as_struct_fields_opt);
            for &(col_id, ref col_filter) in snap.columns() {
                let len = decoded.len();
                if len == 0 {
                    return Ok(false);
                }
                let col_arr_opt = if let Some(st) = decoded.as_opt::<vortex_array::arrays::Struct>()
                {
                    let target_name = root_sf
                        .and_then(|sf| sf.field_name(col_id.0).cloned())
                        .or_else(|| st.names().get(col_id.0).cloned());
                    target_name
                        .and_then(|nm| st.names().iter().position(|n| *n == nm))
                        .map(|pos| st.unmasked_field(pos).clone())
                } else if col_id == FieldId(0) {
                    Some(decoded.clone())
                } else {
                    None
                };
                if let Some(col_arr) = col_arr_opt {
                    let m = col_filter.eval_array(&col_arr, len, &mut self.exec_ctx)?;
                    let surv = m.true_count();
                    if surv == 0 {
                        return Ok(false);
                    }
                    if surv < len {
                        *decoded = decoded.filter(m)?;
                    }
                }
            }
        }

        Ok(!decoded.is_empty())
    }

    fn decode_lease(
        &mut self,
        lease: &Lease,
        satisfaction: &[ConjunctSatisfaction],
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let residual = self.needs_residual_filter(satisfaction);
        let root_dtype = Self::plan_dtype(&lease.plan).cloned();

        if self.blueprint.is_aggregate() {
            let agg_cols = self.blueprint.masks.agg_cols.clone();
            if !residual && agg_cols.is_empty() {
                self.agg_state.fold_row_count(lease.live_rows.len())?;
            } else {
                let needed = if self.has_active_dynamic_cols() && !self.dyn_filtered_this_lease {
                    ColMask::all()
                } else if residual {
                    self.blueprint.masks.total_cols.clone()
                } else {
                    agg_cols.clone()
                };
                let slot0 = self.blueprint.slot_for_field_id(FieldId(0));
                let mut agg_arr = if !residual
                    && (Self::peel_dict_plan(&lease.plan).is_some()
                        || matches!(lease.plan.as_ref(), Plan::Leaf(_)))
                    && let Some(cached) = self.col_cache.get(slot0, &lease.live_rows)
                {
                    cached.clone()
                } else {
                    self.decode_plan_with_cols(&lease.plan, &lease.live_rows, bufs, &needed)?
                };
                if residual
                    && !self.apply_residual_filters_to_decoded(
                        &mut agg_arr,
                        &lease.live_rows,
                        satisfaction,
                        root_dtype.as_ref(),
                    )?
                {
                    if let Some(guard) = self.span_guard.take() {
                        drop(guard);
                    } else if let Some(ref ob) = self.order_buffer {
                        drop(ob.guard(lease.row_range.clone()));
                    }
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }
                if agg_cols.is_empty() {
                    self.agg_state
                        .fold_row_count(u64::try_from(agg_arr.len()).unwrap_or(0))?;
                } else {
                    let reqs = self.blueprint.aggregates().to_vec();
                    self.agg_state
                        .fold_batch(&agg_arr, &reqs, &mut self.exec_ctx)?;
                }
            }
            if let Some(guard) = self.span_guard.take() {
                drop(guard);
            } else if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(lease.row_range.clone()));
            }
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }

        let Emit::Project(proj_expr) = self.blueprint.emit.clone() else {
            vortex_error::vortex_bail!("Expected Emit::Project in non-aggregate decode_lease");
        };

        let slot0 = self.blueprint.slot_for_field_id(FieldId(0));
        let mut decoded = if !residual
            && self.blueprint.masks.project_cols.is_empty()
            && !matches!(lease.plan.as_ref(), Plan::Struct { .. })
        {
            let row_len = usize::try_from(lease.live_rows.len()).unwrap_or(0);
            StructArray::try_new(
                FieldNames::empty(),
                Vec::new(),
                row_len,
                Validity::NonNullable,
            )?
            .into_array()
        } else if !residual
            && (Self::peel_dict_plan(&lease.plan).is_some()
                || matches!(lease.plan.as_ref(), Plan::Leaf(_)))
            && let Some(cached) = self.col_cache.get(slot0, &lease.live_rows)
        {
            cached.clone()
        } else if residual {
            let needed = if self.has_active_dynamic_cols() && !self.dyn_filtered_this_lease {
                ColMask::all()
            } else {
                self.blueprint.masks.total_cols.clone()
            };
            self.decode_plan_with_cols(&lease.plan, &lease.live_rows, bufs, &needed)?
        } else {
            self.decode_plan(&lease.plan, &lease.live_rows, bufs)?
        };

        if residual
            && !self.apply_residual_filters_to_decoded(
                &mut decoded,
                &lease.live_rows,
                satisfaction,
                root_dtype.as_ref(),
            )?
        {
            if let Some(guard) = self.span_guard.take() {
                drop(guard);
            } else if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(lease.row_range.clone()));
            }
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }

        let arr = if Self::is_direct_projection(&proj_expr, decoded.dtype()) {
            decoded
        } else {
            let applied = decoded.apply_bound(&proj_expr)?;
            Self::execute_projected_array(applied, &mut self.exec_ctx)?
        };

        let n = u64::try_from(arr.len()).unwrap_or(u64::MAX);
        if let Some(ref ob) = self.order_buffer {
            let guard = self
                .span_guard
                .take()
                .unwrap_or_else(|| ob.guard(lease.row_range.clone()));
            guard.emit_batch(n, arr, 0);
            match ob.pop_next() {
                OrderedStep::Batch {
                    payload,
                    row_limit_take,
                    ..
                } => {
                    let out = if row_limit_take < payload.len() as u64 {
                        let take = usize::try_from(row_limit_take).unwrap_or(payload.len());
                        payload.slice(0..take)?
                    } else {
                        payload
                    };
                    return Ok(Progress::Batch(out));
                }
                OrderedStep::Blocked(waiter) => {
                    if !self.frontier.is_exhausted() || self.local_run.is_some() {
                        return Ok(Progress::Yield);
                    }
                    return Ok(Progress::Blocked(waiter));
                }
                OrderedStep::Done => return Ok(self.abort_early()),
            }
        }
        if let Some(ref rem) = self.unordered_remaining {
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
                return Ok(self.abort_early());
            }
            if claimed < n {
                if !self.frontier.is_exhausted()
                    || self
                        .local_run
                        .as_ref()
                        .is_some_and(|r| r.cursor.remaining() > 0)
                {
                    self.telemetry.mark_cancelled_early();
                }
                let take_usize = usize::try_from(claimed).unwrap_or(arr.len());
                return Ok(Progress::Batch(arr.slice(0..take_usize)?));
            }
        }
        Ok(Progress::Batch(arr))
    }

    fn is_direct_projection(proj_expr: &BoundExpression, decoded_dtype: &DType) -> bool {
        if proj_expr.is_root() {
            return true;
        }
        if let Some(FieldSelection::Include(_)) = proj_expr.as_opt::<Select>()
            && proj_expr.children().len() == 1
            && proj_expr.child(0).is_root()
            && decoded_dtype == proj_expr.dtype()
        {
            return true;
        }
        false
    }

    fn contains_scalar_fn(arr: &ArrayRef) -> bool {
        if arr.is::<AnyScalarFn>() {
            return true;
        }
        arr.children().iter().any(Self::contains_scalar_fn)
    }

    fn execute_projected_array(arr: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let arr = if arr.is::<AnyScalarFn>() {
            arr.execute::<Columnar>(ctx)?.into_array()
        } else {
            arr
        };
        if !Self::contains_scalar_fn(&arr) {
            return Ok(arr);
        }
        if let Some(st) = arr.as_opt::<vortex_array::arrays::Struct>() {
            let nfields = st.struct_fields().nfields();
            let names = st.names().clone();
            let len = arr.len();
            let validity = st.struct_validity();
            let mut new_fields = Vec::with_capacity(nfields);
            for i in 0..nfields {
                new_fields.push(Self::execute_projected_array(
                    st.unmasked_field(i).clone(),
                    ctx,
                )?);
            }
            return Ok(StructArray::try_new(names, new_fields, len, validity)?.into_array());
        }
        if let Some(dict) = arr.as_opt::<vortex_array::arrays::Dict>() {
            let codes = Self::execute_projected_array(dict.codes().clone(), ctx)?;
            let values = Self::execute_projected_array(dict.values().clone(), ctx)?;
            return Ok(DictArray::try_new(codes, values)?.into_array());
        }
        Ok(arr.execute::<vortex_array::Canonical>(ctx)?.into_array())
    }

    fn decode_column_plan(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        self.decode_plan_with_masks(plan, rows, bufs, &[FieldMask::All], false)
    }

    fn decode_plan(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        let proj = self.blueprint.masks.project_cols.clone();
        self.decode_plan_with_cols(plan, rows, bufs, &proj)
    }

    fn decode_plan_with_cols(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
        project_cols: &ColMask,
    ) -> VortexResult<ArrayRef> {
        let masks = Self::masks_for_plan(plan, project_cols);
        self.decode_plan_with_masks(plan, rows, bufs, &masks, true)
    }

    fn decode_plan_with_masks(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
        masks: &[FieldMask],
        is_root: bool,
    ) -> VortexResult<ArrayRef> {
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = EvalCx::new(&self.canonical_slots, &mut self.col_cache);
                leaf.decode(rows, bufs, &mut cx)
            }
            Plan::Struct { fields, .. } => {
                let projected = fields.fields(masks)?;
                let mut names = Vec::with_capacity(projected.len());
                let mut cols = Vec::with_capacity(projected.len());
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in projected {
                    let name = sf_opt
                        .and_then(|sf| sf.field_name(idx).cloned())
                        .unwrap_or_else(|| format!("c_{idx}").into());
                    let child_masks = FieldMaskOps::step(masks, &Field::Name(name.clone()));
                    let is_full_child = child_masks.iter().any(FieldMask::matches_all);
                    let slot = self.blueprint.slot_for_field_id(FieldId(idx));
                    names.push(name);
                    if is_root
                        && is_full_child
                        && let Some(cached) = self.col_cache.get(slot, rows)
                    {
                        cols.push(cached.clone());
                    } else {
                        let arr =
                            self.decode_plan_with_masks(&child, rows, bufs, &child_masks, false)?;
                        if is_root && is_full_child {
                            self.col_cache.insert(slot, rows.clone(), arr.clone());
                        }
                        cols.push(arr);
                    }
                }
                let len = cols
                    .first()
                    .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
                let validity = if let Some(val_plan) = fields.validity()? {
                    let val_arr = self.decode_plan_with_masks(
                        &val_plan,
                        rows,
                        bufs,
                        &[FieldMask::All],
                        false,
                    )?;
                    let bool_arr = val_arr.execute::<BoolArray>(&mut self.exec_ctx)?;
                    Validity::from(bool_arr.to_bit_buffer())
                } else if fields.dtype().is_nullable() {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                };
                let field_names: FieldNames = names.into_iter().collect();
                Ok(StructArray::try_new(field_names, cols, len, validity)?.into_array())
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.decode_plan_with_masks(data, rows, bufs, masks, is_root)
            }
            Plan::Concat {
                children, dtype, ..
            } => {
                if children.len() == 1 {
                    return self.decode_plan_with_masks(&children[0], rows, bufs, masks, is_root);
                }
                let mut chunks = Vec::with_capacity(children.len());
                let mut offset = 0_u64;
                for child in children {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    let local_rows = rows.intersect(&RowSet::from_range(offset..end));
                    if !local_rows.is_empty() {
                        let shifted = Self::shift_rows_left(&local_rows, offset);
                        self.col_cache.clear();
                        chunks.push(
                            self.decode_plan_with_masks(child, &shifted, bufs, masks, is_root)?,
                        );
                        self.col_cache.clear();
                    }
                    offset = end;
                }
                if chunks.len() == 1 {
                    return Ok(chunks.remove(0));
                }
                let out_dtype = match chunks.first() {
                    Some(first) => first.dtype().clone(),
                    None => FieldMaskOps::project_dtype(dtype, masks),
                };
                Ok(ChunkedArray::try_new(chunks, out_dtype)?.into_array())
            }
            Plan::Dict { codes, values, .. } => {
                let codes_arr =
                    self.decode_plan_with_masks(codes, rows, bufs, &[FieldMask::All], false)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let values_arr =
                    self.decode_plan_with_masks(values, &val_rows, bufs, masks, false)?;
                Ok(DictArray::try_new(codes_arr, values_arr)?.into_array())
            }
            Plan::Nested(nested) => {
                let ptr_id = Arc::as_ptr(nested) as *const () as usize;
                if let Some((_, arr)) = self
                    .nested_cache
                    .iter()
                    .find(|((p, r, m), _)| *p == ptr_id && r == rows && m.as_slice() == masks)
                {
                    return Ok(arr.clone());
                }
                vortex_error::vortex_bail!(
                    "Internal error: NestedNode cache miss in Worker::decode_plan_with_masks"
                )
            }
            Plan::Lazy(_) => {
                vortex_error::vortex_bail!(
                    "Internal error: unexpanded Plan::Lazy in Worker::decode_plan_with_masks"
                )
            }
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.flush_telemetry();
        let _ = self.span_guard.take();
        let _ = self.pending_io.take();
        let _ = self.pending_evidence.take();
        let _ = self.pending_node.take();
        self.nested_cache.clear();
        self.dict_filter_cache.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::future::BoxFuture;
    use parking_lot::Mutex;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{PrimitiveArray, StructArray, VarBinViewArray};
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_array::expr::BoundExpression;
    use vortex_array::scalar::{Scalar, ScalarValue};
    use vortex_array::{ArrayRef, IntoArray};
    use vortex_buffer::ByteBuffer;
    use vortex_error::VortexResult;

    use crate::compile::{Blueprint, EvidenceEvaluator};
    use crate::io::{
        ByteRead, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler, ObjectId,
        ObjectIdentity, ObjectSpec, PhysicalRead, Priority, ReadResult, ReadTarget,
    };
    use crate::kernel::CoalesceConfig;
    use crate::plan::{
        ColMask, CompareOperator, EvalCx, EvidenceCost, EvidenceSource, FieldId, FieldMask,
        FieldMaskOps, FieldTable, IndexEvidence, IoCx, LazyNode, LeafNode, Plan, ReadBuffers,
        RowSet, SeekGranularity, ShareId, ZoneBounds, col, dynamic, eq, lit,
    };
    use crate::scan::{OrderMode, Progress, Scan};

    use super::MAX_DICT_FILTER_CACHE_ENTRIES;

    #[derive(Debug)]
    struct CountingLeaf {
        arr: ArrayRef,
        object: Option<ObjectId>,
        byte_len: u32,
        decodes: Arc<AtomicUsize>,
    }

    impl LeafNode for CountingLeaf {
        fn row_count(&self) -> u64 {
            self.arr.len() as u64
        }

        fn dtype(&self) -> &DType {
            self.arr.dtype()
        }

        fn seekable_granularity(&self) -> SeekGranularity {
            SeekGranularity::Row
        }

        fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
            if !rows.is_empty()
                && let Some(obj) = self.object
            {
                out.push(IoRequest::new(
                    IoRequestId(0),
                    ReadTarget::new(obj, ByteRead::range(0, self.byte_len)),
                    IoIntent::Fetch(Priority::Demand),
                ));
            }
        }

        fn decode(
            &self,
            rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut EvalCx<'_>,
        ) -> VortexResult<ArrayRef> {
            self.decodes.fetch_add(1, Ordering::Relaxed);
            let idx: Vec<u64> = rows.to_runs_vec().into_iter().flatten().collect();
            self.arr.take(PrimitiveArray::from_iter(idx).into_array())
        }
    }

    #[derive(Debug)]
    struct VecFieldTable {
        dtype: DType,
        cols: Vec<Arc<Plan>>,
    }

    impl FieldTable for VecFieldTable {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let indices = FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
            Ok(indices
                .into_iter()
                .filter_map(|i| self.cols.get(i).cloned().map(|p| (i, p)))
                .collect())
        }
    }

    #[derive(Debug)]
    struct CountingColIoIndex {
        bounds: ZoneBounds,
        cost: EvidenceCost,
        eval_calls: Arc<AtomicUsize>,
    }

    impl EvidenceSource for CountingColIoIndex {
        fn zone_bounds(&self) -> ZoneBounds {
            self.bounds.clone()
        }

        fn evidence_cost(&self) -> EvidenceCost {
            self.cost
        }

        fn eval_index(
            &self,
            _predicate: &BoundExpression,
            _row_span: Range<u64>,
            _io: &mut IoCx<'_>,
        ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
            self.eval_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(IndexEvidence::Unknown) })
        }
    }

    fn drain_scan_i64(scan: &Scan, sched: &IoScheduler) -> VortexResult<Vec<i64>> {
        let mut worker = scan.worker();
        let mut now_ns = 1_000_u64;
        let mut out = Vec::new();
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        loop {
            now_ns += 100;
            match worker.step(now_ns)? {
                Progress::Batch(arr) => {
                    let st = arr.execute::<StructArray>(&mut ctx)?;
                    out.extend_from_slice(
                        st.unmasked_field(0)
                            .clone()
                            .execute::<PrimitiveArray>(&mut ctx)?
                            .as_slice::<i64>(),
                    );
                }
                Progress::Yield | Progress::Blocked(_) => {
                    let mut prs: Vec<PhysicalRead> = Vec::new();
                    sched.take_reads(64, &mut prs);
                    for pr in prs {
                        let len = match pr.read {
                            ByteRead::Range { len, .. } | ByteRead::Suffix { len } => len as usize,
                        };
                        let buf = BufferHandle::new_host(ByteBuffer::zeroed(len));
                        sched.complete(pr.id, Ok(ReadResult::new(buf, None)));
                    }
                }
                Progress::Done => break,
            }
        }
        Ok(out)
    }

    #[test]
    fn shared_dict_values_cached_across_morsels_and_invalidated_on_dynamic_update()
    -> VortexResult<()> {
        let st_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["shipmode", "payload"]),
                vec![
                    DType::Utf8(Nullability::NonNullable),
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );

        let val_decodes = Arc::new(AtomicUsize::new(0));
        let shared_values = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: VarBinViewArray::from_iter_str(["RAIL", "AIR", "TRUCK", "SHIP"]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::clone(&val_decodes),
        })));

        let codes_decodes = Arc::new(AtomicUsize::new(0));
        let mut morsels = Vec::with_capacity(8);
        for m in 0..8_i64 {
            let codes = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([0_u16, 1, 2, 3]).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::clone(&codes_decodes),
            })));
            let dict = Arc::new(Plan::Dict {
                codes,
                values: Arc::clone(&shared_values),
                all_values_referenced: true,
                share_id: ShareId(42),
            });
            let pay = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([m * 10, m * 10 + 1, m * 10 + 2, m * 10 + 3])
                    .into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            })));
            morsels.push(Arc::new(Plan::Struct {
                row_count: 4,
                fields: Arc::new(VecFieldTable {
                    dtype: st_dt.clone(),
                    cols: vec![dict, pay],
                }),
            }));
        }
        let concat = Arc::new(Plan::Concat {
            row_count: 32,
            dtype: st_dt.clone(),
            children: morsels,
        });

        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let pred = eq(col("shipmode"), lit("AIR")).bind(&st_dt)?;
        let bp = Arc::new(Blueprint::compile(
            &st_dt,
            Some(pred),
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        let scan = Scan::open_with_scheduler(
            Arc::clone(&concat),
            bp,
            Arc::clone(&sched),
            OrderMode::RowOrdered,
        );
        let got = drain_scan_i64(&scan, &sched)?;
        assert_eq!(got, vec![1, 11, 21, 31, 41, 51, 61, 71]);
        assert_eq!(
            val_decodes.load(Ordering::Relaxed),
            1,
            "Shared ShareId dict values MUST be decoded & evaluated ONCE across all 8 morsels!"
        );
        assert_eq!(codes_decodes.load(Ordering::Relaxed), 8);

        // All-false dictionary match (`shipmode == 'FERRY'`): decodes values ONCE and decodes ZERO codes!
        val_decodes.store(0, Ordering::Relaxed);
        codes_decodes.store(0, Ordering::Relaxed);
        let pred_none = eq(col("shipmode"), lit("FERRY")).bind(&st_dt)?;
        let bp_none = Arc::new(Blueprint::compile(
            &st_dt,
            Some(pred_none),
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        let scan_none = Scan::open_with_scheduler(
            Arc::clone(&concat),
            bp_none,
            Arc::clone(&sched),
            OrderMode::RowOrdered,
        );
        assert!(drain_scan_i64(&scan_none, &sched)?.is_empty());
        assert_eq!(val_decodes.load(Ordering::Relaxed), 1);
        assert_eq!(
            codes_decodes.load(Ordering::Relaxed),
            0,
            "AllFalse dict cache hit must skip codes decode on all 8 morsels!"
        );

        // Dynamic comparison mid-scan generation change must invalidate cached dict mask!
        let dyn_rhs: Arc<Mutex<Option<ScalarValue>>> = Arc::new(Mutex::new(None));
        let dyn_rhs_reader = Arc::clone(&dyn_rhs);
        let dyn_expr = dynamic(
            CompareOperator::Eq,
            move || dyn_rhs_reader.lock().clone(),
            DType::Utf8(Nullability::NonNullable),
            true,
            col("shipmode"),
        )
        .bind(&st_dt)?;
        let bp_dyn = Arc::new(Blueprint::compile(
            &st_dt,
            Some(dyn_expr),
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        val_decodes.store(0, Ordering::Relaxed);
        codes_decodes.store(0, Ordering::Relaxed);
        let scan_dyn =
            Scan::open_with_scheduler(concat, bp_dyn, Arc::clone(&sched), OrderMode::RowOrdered);
        let mut worker = scan_dyn.worker();
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut first_two = Vec::new();
        let mut t = 100_u64;
        while first_two.len() < 2 {
            t += 10;
            if let Progress::Batch(b) = worker.step(t)? {
                first_two.push(b);
            }
        }
        assert_eq!(first_two.len(), 2);
        assert_eq!(
            val_decodes.load(Ordering::Relaxed),
            1,
            "Before dynamic update, morsels 0 and 1 must share 1 values decode!"
        );
        // Tighten dynamic rhs to an unmatched string `'ZZZZ'` mid-scan:
        *dyn_rhs.lock() = Scalar::utf8("ZZZZ", Nullability::NonNullable).into_value();
        let mut rem_rows = 0_usize;
        loop {
            t += 10;
            match worker.step(t)? {
                Progress::Batch(b) => {
                    let st = b.execute::<StructArray>(&mut ctx)?;
                    rem_rows += st.len();
                }
                Progress::Yield | Progress::Blocked(_) => {}
                Progress::Done => break,
            }
        }
        assert_eq!(
            rem_rows, 0,
            "Dynamic generation bump must invalidate dict_filter_cache and prune remaining morsels!"
        );
        assert_eq!(val_decodes.load(Ordering::Relaxed), 2);
        assert_eq!(
            codes_decodes.load(Ordering::Relaxed),
            0,
            "AllTrueNonNullCodes (morsels 0..1) + AllFalse (morsels 2..7) must skip codes decode on all 8 morsels!"
        );
        Ok(())
    }

    #[test]
    fn column_indexed_dict_on_s3_respects_roi_gate_floor() -> VortexResult<()> {
        let st_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["shipmode", "payload"]),
                vec![
                    DType::Utf8(Nullability::NonNullable),
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );

        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let s3_obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("s3://tpch/lineitem.vortex"),
            4096,
            Some(CoalesceConfig::object_store()),
            Some(16 * 1_048_576),
        ));

        // Cached 65,536-row `u16` dict column (`object: None` -> 0 leaf reads on `col_data`):
        // `leaf_row_elem_bytes` uses `codes` width (`2 B` -> `128 KiB < 1 MiB`), NOT `Utf8` (`16 B`),
        // while `payload` sits on `s3_obj`!
        let n = 65_536_usize;
        let codes_vec: Vec<u16> = (0..n)
            .map(|i| if i == 7 || i == 42 { 1 } else { 0 })
            .collect();
        let pay_vec: Vec<i64> = (0..n as i64).map(|i| i * 10).collect();
        let dict_col = Arc::new(Plan::Dict {
            codes: Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter(codes_vec).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            values: Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: VarBinViewArray::from_iter_str(["RAIL", "AIR"]).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            all_values_referenced: true,
            share_id: ShareId(9),
        });
        let eval_calls = Arc::new(AtomicUsize::new(0));
        let indexed_dict = Arc::new(Plan::Indexed {
            data: dict_col,
            evidence: Arc::new(CountingColIoIndex {
                bounds: ZoneBounds::Fixed {
                    zone_len: 8192,
                    row_count: n as u64,
                },
                cost: EvidenceCost::IoIndex {
                    estimated_bytes: 400,
                },
                eval_calls: Arc::clone(&eval_calls),
            }),
        });
        let pay_col = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter(pay_vec).into_array(),
            object: Some(s3_obj),
            byte_len: 4096,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        let root = Arc::new(Plan::Struct {
            row_count: n as u64,
            fields: Arc::new(VecFieldTable {
                dtype: st_dt.clone(),
                cols: vec![indexed_dict, pay_col],
            }),
        });

        let pred = eq(col("shipmode"), lit("AIR")).bind(&st_dt)?;
        let bp = Arc::new(Blueprint::compile(
            &st_dt,
            Some(pred),
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        let scan = Scan::open_with_scheduler(root, bp, Arc::clone(&sched), OrderMode::RowOrdered);
        let got = drain_scan_i64(&scan, &sched)?;
        assert_eq!(got, vec![70, 420]);
        assert_eq!(
            eval_calls.load(Ordering::Relaxed),
            0,
            "Per-column IoIndex on 65,536-row cached u16 S3 dict (128 KiB < 1 MiB) MUST be skipped by ROI gate!"
        );
        Ok(())
    }

    #[derive(Debug)]
    struct EphemeralDictLazyNode {
        dtype: DType,
        morsel_idx: i64,
    }

    impl LazyNode for EphemeralDictLazyNode {
        fn row_count(&self) -> u64 {
            2
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn expand(
            &self,
            _masks: &[FieldMask],
            _io: &mut IoCx<'_>,
        ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
            // Even morsels: code 0 == "AIR", code 1 == "RAIL".
            // Odd morsels:  code 0 == "RAIL", code 1 == "AIR".
            // Every morsel reuses `ShareId(1)` and drops its ephemeral `values` `Arc<Plan>` right after execution!
            let vals = if self.morsel_idx % 2 == 0 {
                ["AIR", "RAIL"]
            } else {
                ["RAIL", "AIR"]
            };
            let dict = Arc::new(Plan::Dict {
                codes: Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    arr: PrimitiveArray::from_iter([0_u16, 1]).into_array(),
                    object: None,
                    byte_len: 0,
                    decodes: Arc::new(AtomicUsize::new(0)),
                }))),
                values: Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    arr: VarBinViewArray::from_iter_str(vals).into_array(),
                    object: None,
                    byte_len: 0,
                    decodes: Arc::new(AtomicUsize::new(0)),
                }))),
                all_values_referenced: true,
                share_id: ShareId(1),
            });
            let pay = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([self.morsel_idx * 10, self.morsel_idx * 10 + 1])
                    .into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            })));
            let plan = Arc::new(Plan::Struct {
                row_count: 2,
                fields: Arc::new(VecFieldTable {
                    dtype: self.dtype.clone(),
                    cols: vec![dict, pay],
                }),
            });
            Box::pin(async move { Ok(plan) })
        }
    }

    #[test]
    fn ephemeral_lazy_dicts_with_colliding_share_id_never_aba_and_bound_cache_size()
    -> VortexResult<()> {
        let st_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["shipmode", "payload"]),
                vec![
                    DType::Utf8(Nullability::NonNullable),
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                ],
            ),
            Nullability::NonNullable,
        );
        let children: Vec<Arc<Plan>> = (0..80_i64)
            .map(|i| {
                Arc::new(Plan::Lazy(Arc::new(EphemeralDictLazyNode {
                    dtype: st_dt.clone(),
                    morsel_idx: i,
                })))
            })
            .collect();
        let root = Arc::new(Plan::Concat {
            row_count: 160,
            dtype: st_dt.clone(),
            children,
        });
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let pred = eq(col("shipmode"), lit("AIR")).bind(&st_dt)?;
        let bp = Arc::new(Blueprint::compile(
            &st_dt,
            Some(pred),
            ColMask::from_indices(vec![FieldId(1)]),
        )?);
        let scan = Scan::open_with_scheduler(root, bp, sched, OrderMode::RowOrdered);
        let mut worker = scan.worker();
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut got = Vec::new();
        let mut t = 1_000_u64;
        loop {
            t += 50;
            match worker.step(t)? {
                Progress::Batch(arr) => {
                    let st = arr.execute::<StructArray>(&mut ctx)?;
                    got.extend_from_slice(
                        st.unmasked_field(0)
                            .clone()
                            .execute::<PrimitiveArray>(&mut ctx)?
                            .as_slice::<i64>(),
                    );
                }
                Progress::Yield | Progress::Blocked(_) => {}
                Progress::Done => break,
            }
        }
        let expected: Vec<i64> = (0..80_i64)
            .map(|i| if i % 2 == 0 { i * 10 } else { i * 10 + 1 })
            .collect();
        assert_eq!(got, expected);
        assert!(
            worker.dict_filter_cache.len() <= MAX_DICT_FILTER_CACHE_ENTRIES,
            "dict_filter_cache len ({}) exceeded MAX_DICT_FILTER_CACHE_ENTRIES ({})",
            worker.dict_filter_cache.len(),
            MAX_DICT_FILTER_CACHE_ENTRIES,
        );
        Ok(())
    }
}
