//! `Worker` and `WorkerStats` (tracked strictly via explicit `now_ns: u64`, zero syscalls).

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::NumericalAggregateOpts;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, ConstantArray, DictArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{
    BooleanOperator, CompareMode as VxCompareMode, CompareOperator, FloatOrder,
};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::compile::{Blueprint, CompareMode, CompareOp, DictPushdownEligibility, PredicateExpr};
use crate::host::telemetry::SharedScanTelemetry;
use crate::host::{
    DynamicFilter as RuntimeDynamicFilter, DynamicFilterSnapshot, HostScanTelemetry,
};
use crate::io::{
    IoRequest, IoScheduler, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use crate::morsel::{CanonicalSlots, ColumnCache, ConjunctEwmaTable};
use crate::plan::{
    AggRequest, ColMask, EvalCx, Field, FieldId, FieldMask, FieldMaskOps, IoCx, Plan, ReadBuffers,
    RowSet, SeekGranularity, StatExpr, StatOp,
};
use crate::sync::{OrderBuffer, OrderedStep, RowLimit, SpanGuard};

use super::driver::Progress;
use super::frontier::{ConcatRun, Frontier, FrontierWork, Lease, Scout};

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
    },
    DictCodes {
        order: Vec<usize>,
        step: usize,
        active_rows: RowSet,
        target_col: FieldId,
        codes_plan: Arc<Plan>,
        values_arr: ArrayRef,
        val_mask: Mask,
    },
    DynamicFilter {
        dyn_step: usize,
        active_rows: RowSet,
    },
    Project,
}

#[derive(Debug)]
struct PendingIo {
    lease: Lease,
    satisfied_mask: u64,
    phase: LeasePhase,
    batch: ReadBatch,
    targets: Vec<(ReadTarget, crate::io::MemoryPlacement)>,
    carried_bufs: ReadBuffers,
}

pub(crate) static WORKER_SESSION: std::sync::LazyLock<vortex_session::VortexSession> =
    std::sync::LazyLock::new(|| {
        let session = vortex_session::VortexSession::empty()
            .with::<vortex_array::dtype::session::DTypeSession>()
            .with::<vortex_array::session::ArraySession>()
            .with::<vortex_array::optimizer::kernels::KernelSession>()
            .with::<vortex_array::scalar_fn::session::ScalarFnSession>()
            .with::<vortex_array::aggregate_fn::session::AggregateFnSession>()
            .with::<vortex_array::memory::MemorySession>()
            .with::<vortex_expr::stats::StatsSession>();
        vortex_expr::initialize(&session);
        vortex_functions::initialize(&session);
        session
    });

/// Sans-IO scan worker with deterministic RAII `Drop`.
#[derive(Debug)]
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
    local_run: Option<Arc<ConcatRun>>,
    stats: WorkerStats,
    last_ns: Option<u64>,
    last_returned_batch: bool,
    agg_state: crate::scan::ScanAggState,
    exec_ctx: ExecutionCtx,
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
            local_run: None,
            stats: WorkerStats::default(),
            last_ns: None,
            last_returned_batch: false,
            agg_state: crate::scan::ScanAggState::new(blueprint.aggregates()),
            exec_ctx: ExecutionCtx::new(session),
        }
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
    fn has_unsatisfied_conjuncts(&self, satisfied_mask: u64) -> bool {
        self.blueprint
            .conjuncts
            .iter()
            .enumerate()
            .any(|(idx, _)| idx >= 64 || (satisfied_mask & (1_u64 << idx)) == 0)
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
            || self.pending_io.is_some();
        if had_remaining {
            self.telemetry.mark_cancelled_early();
        }
        let _ = self.pending_io.take();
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

        if let Some(pending) = self.pending_io.take() {
            return self.poll_pending_io(pending, dt);
        }

        match self.frontier.pop_with_satisfied() {
            Some((FrontierWork::Lease(lease), satisfied_mask)) => {
                self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
                self.start_lease(lease, satisfied_mask)
            }
            Some((FrontierWork::Scout(scout), satisfied_mask)) => {
                self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
                let res = self.expand_scout(scout, satisfied_mask);
                self.frontier.finish_scout();
                res?;
                self.stats.yields += 1;
                Ok(Progress::Yield)
            }
            None => {
                if let Some(ref run) = self.local_run {
                    let run_satisfied = run.satisfied_mask;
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
                        let res = self.expand_scout(scout, run_satisfied);
                        self.frontier.finish_scout();
                        res?;
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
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

    fn expand_scout(&mut self, scout: Scout, mut satisfied_mask: u64) -> VortexResult<()> {
        if self.is_past_limit_cutoff(scout.row_range.start) {
            self.telemetry.mark_cancelled_early();
            if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(scout.row_range));
            }
            return Ok(());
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
                        .with_satisfied_mask(satisfied_mask),
                    );
                    self.frontier.push_concat_run(run);
                } else {
                    let mut offset = scout.row_range.start;
                    for child in children {
                        let len = child.row_count();
                        let end = offset.saturating_add(len);
                        self.frontier.push_scout_with_satisfied(
                            Scout {
                                row_range: offset..end,
                                plan: Arc::clone(child),
                            },
                            satisfied_mask,
                        );
                        offset = end;
                    }
                }
            }
            Plan::Zoned { data, zones } => {
                let bounds = zones.zone_bounds();
                let nzones = bounds.len();
                let mut zone_live = vec![true; nzones];
                let prev_pruned = self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic;

                // 1. Static Stage-1 `Blueprint` conjunct pruning (0 leaf I/O).
                if !self.blueprint.conjuncts.is_empty() && nzones > 0 {
                    let mut io_cx =
                        IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                    let waker = Waker::noop();
                    let mut cx = Context::from_waker(waker);
                    for (c_idx, c) in self.blueprint.conjuncts.iter().enumerate() {
                        if c_idx < 64 && (satisfied_mask & (1_u64 << c_idx)) != 0 {
                            continue;
                        }
                        for (z, is_live) in zone_live.iter_mut().enumerate() {
                            if *is_live && Self::eval_zone_falsify(zones.as_ref(), z, c) {
                                *is_live = false;
                                self.stats.zones_pruned_static += 1;
                            }
                        }
                        if zone_live.iter().all(|&b| !b) {
                            self.flush_telemetry();
                            if let Some(ref ob) = self.order_buffer {
                                drop(ob.guard(scout.row_range));
                            }
                            return Ok(());
                        }
                        if let Some(col) =
                            c.filter_cols.indices().and_then(|ids| ids.first().copied())
                        {
                            let stat_expr = StatExpr {
                                column: col,
                                op: StatOp::Min,
                            };
                            let mut fut = zones.eval_stat_expr(&stat_expr, &mut io_cx);
                            if let Poll::Ready(Ok(mask)) = fut.as_mut().poll(&mut cx)
                                && mask.live.len() == nzones
                            {
                                for (z, &is_live) in mask.live.iter().enumerate() {
                                    if zone_live[z] && !is_live {
                                        zone_live[z] = false;
                                        self.stats.zones_pruned_static += 1;
                                    }
                                }
                                if zone_live.iter().all(|&b| !b) {
                                    self.flush_telemetry();
                                    if let Some(ref ob) = self.order_buffer {
                                        drop(ob.guard(scout.row_range));
                                    }
                                    return Ok(());
                                }
                            }
                        }
                    }
                }

                // 2. Runtime `DynamicFilter` mid-scan zone pruning (1 `Acquire` load when unchanged; 0 leaf I/O).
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
                            drop(ob.guard(scout.row_range));
                        }
                        return Ok(());
                    }

                    let mut io_cx =
                        IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                    let waker = Waker::noop();
                    let mut cx = Context::from_waker(waker);
                    let cur_mask = crate::plan::ZoneMask {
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
                            let mut fut = zones.eval_aggregate(&min_req, &cur_mask, &mut io_cx);
                            match fut.as_mut().poll(&mut cx) {
                                Poll::Ready(Ok(v)) if v.len() == nzones => Some(v),
                                _ => None,
                            }
                        };
                        let maxs = {
                            let mut fut = zones.eval_aggregate(&max_req, &cur_mask, &mut io_cx);
                            match fut.as_mut().poll(&mut cx) {
                                Poll::Ready(Ok(v)) if v.len() == nzones => Some(v),
                                _ => None,
                            }
                        };
                        if mins.is_none() && maxs.is_none() {
                            continue;
                        }
                        for z in 0..nzones {
                            if !zone_live[z] {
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
                                zone_live[z] = false;
                                self.stats.zones_pruned_dynamic += 1;
                            }
                        }
                        if zone_live.iter().all(|&b| !b) {
                            self.flush_telemetry();
                            if let Some(ref ob) = self.order_buffer {
                                drop(ob.guard(scout.row_range));
                            }
                            return Ok(());
                        }
                    }
                }

                if self.stats.zones_pruned_static + self.stats.zones_pruned_dynamic > prev_pruned {
                    self.flush_telemetry();
                }

                // 2b. Symbolic `satisfy(C_i)`: mark conjuncts guaranteed `DefinitelyTrue` across all surviving zones!
                if nzones > 0 {
                    for (c_idx, c) in self.blueprint.conjuncts.iter().enumerate() {
                        if c_idx >= 64 || (satisfied_mask & (1_u64 << c_idx)) != 0 {
                            continue;
                        }
                        let all_satisfied = (0..nzones)
                            .filter(|&z| zone_live[z])
                            .all(|z| Self::eval_zone_satisfy(zones.as_ref(), z, c));
                        if all_satisfied {
                            satisfied_mask |= 1_u64 << c_idx;
                        }
                    }
                }

                // 3. Zero-I/O aggregate summaries on per-zone satisfied zones when no dynamic filter is active.
                if self.blueprint.is_aggregate() && !self.has_active_dynamic_cols() {
                    let zone_satisfied: Vec<bool> = (0..nzones)
                        .map(|z| {
                            zone_live[z]
                                && crate::scan::ScanAggState::can_pushdown(
                                    !self.has_unsatisfied_conjuncts(satisfied_mask)
                                        || self.blueprint.conjuncts.iter().enumerate().all(
                                            |(c_idx, c)| {
                                                (c_idx < 64
                                                    && (satisfied_mask & (1_u64 << c_idx)) != 0)
                                                    || Self::eval_zone_satisfy(zones.as_ref(), z, c)
                                            },
                                        ),
                                )
                        })
                        .collect();

                    if zone_satisfied.iter().any(|&b| b) {
                        let live_mask = crate::plan::ZoneMask {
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
                            let mut fut = zones.eval_aggregate(req, &live_mask, &mut io_cx);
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
                                drop(ob.guard(scout.row_range));
                            }
                            return Ok(());
                        }
                        self.push_sliced_leases(
                            scout.row_range,
                            data,
                            fallback_rows,
                            satisfied_mask,
                        );
                        return Ok(());
                    }
                }

                // 4. Partial-zone pruning: push `Lease`(s) sliced strictly to surviving zone ranges!
                if nzones > 0 && zone_live.iter().any(|&b| !b) {
                    let mut surviving = Vec::new();
                    for (z, &is_live) in zone_live.iter().enumerate() {
                        if is_live && let Some(r) = bounds.range(z) {
                            surviving.push(r);
                        }
                    }
                    let live_rs = RowSet::from_ranges(surviving);
                    if live_rs.is_empty() {
                        if let Some(ref ob) = self.order_buffer {
                            drop(ob.guard(scout.row_range));
                        }
                        return Ok(());
                    }
                    self.push_sliced_leases(scout.row_range, data, live_rs, satisfied_mask);
                    return Ok(());
                }

                self.frontier.push_scout_with_satisfied(
                    Scout {
                        row_range: scout.row_range,
                        plan: Arc::clone(data),
                    },
                    satisfied_mask,
                );
            }
            Plan::Deleted { data, deletes } => {
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                let mut live = RowSet::from_range(0..len);
                if let Some(init) = deletes.initial_mask() {
                    live = live.difference(init);
                } else {
                    let mut io_cx =
                        IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                    let waker = Waker::noop();
                    let mut cx = Context::from_waker(waker);
                    let mut fut = deletes.fetch_deleted(&live, &mut io_cx);
                    if let Poll::Ready(Ok(deleted)) = fut.as_mut().poll(&mut cx) {
                        live = live.difference(&deleted);
                    }
                }
                if live.is_empty() {
                    if let Some(ref ob) = self.order_buffer {
                        drop(ob.guard(scout.row_range));
                    }
                    return Ok(());
                }
                self.frontier.push_lease_with_satisfied(
                    Lease {
                        row_range: scout.row_range,
                        live_rows: live,
                        plan: Arc::clone(data),
                    },
                    satisfied_mask,
                );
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
                    return Ok(());
                }
                let has_any_filter = self.has_unsatisfied_conjuncts(satisfied_mask)
                    || self.has_active_dynamic_cols();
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
                        return Ok(());
                    }
                }
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                self.frontier.push_lease_with_satisfied(
                    Lease {
                        row_range: scout.row_range,
                        live_rows: RowSet::from_range(0..len),
                        plan: scout.plan,
                    },
                    satisfied_mask,
                );
            }
            Plan::Struct { .. } | Plan::Leaf(_) | Plan::Dict { .. } | Plan::Nested(_) => {
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                self.frontier.push_lease_with_satisfied(
                    Lease {
                        row_range: scout.row_range,
                        live_rows: RowSet::from_range(0..len),
                        plan: scout.plan,
                    },
                    satisfied_mask,
                );
            }
        }
        Ok(())
    }

    fn peel_dict_plan(plan: &Plan) -> Option<(&Arc<Plan>, &Arc<Plan>)> {
        match plan {
            Plan::Dict { codes, values, .. } => Some((codes, values)),
            Plan::Zoned { data, .. } => Self::peel_dict_plan(data),
            _ => None,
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

    #[expect(clippy::too_many_arguments)]
    fn apply_dict_codes_filter(
        &mut self,
        bp: &Blueprint,
        satisfied_mask: u64,
        c_idx: usize,
        order: &[usize],
        step: usize,
        active_rows: &mut RowSet,
        target_col: FieldId,
        codes_plan: &Plan,
        values_arr: ArrayRef,
        val_mask: &Mask,
        bufs: &ReadBuffers,
    ) -> VortexResult<bool> {
        let codes_arr = self.decode_column_plan(codes_plan, active_rows, bufs)?;
        let len = codes_arr.len();
        let val_bools =
            BoolArray::new(val_mask.to_bit_buffer(), Validity::NonNullable).into_array();
        let row_bools = DictArray::try_new(codes_arr.clone(), val_bools)?.into_array();
        let mask = row_bools
            .execute::<BoolArray>(&mut self.exec_ctx)?
            .to_mask_fill_null_false(&mut self.exec_ctx)?;
        let surv = mask.true_count();
        let sel_ppm = if len > 0 {
            u64::try_from(surv * 1_000_000 / len).unwrap_or(1_000_000)
        } else {
            0
        };
        self.ewma.record(c_idx, 0, 1_000, sel_ppm);
        if surv == 0 {
            return Ok(false);
        }
        let decode_cols = bp.masks.decode_cols(bp.is_aggregate());
        let still_needed = decode_cols.contains(target_col)
            || order[step + 1..].iter().any(|&next_c| {
                (next_c >= 64 || (satisfied_mask & (1_u64 << next_c)) == 0)
                    && bp.conjuncts[next_c].filter_cols.contains(target_col)
            });
        let target_slot = bp.slot_for_field_id(target_col);
        if surv < len {
            *active_rows = Self::narrow_active_rows(active_rows, &mask, surv);
            if still_needed {
                let filtered_codes = codes_arr.filter(mask)?;
                let filtered_dict = DictArray::try_new(filtered_codes, values_arr)?.into_array();
                self.col_cache
                    .insert(target_slot, active_rows.clone(), filtered_dict);
            }
        } else if still_needed {
            let full_dict = DictArray::try_new(codes_arr, values_arr)?.into_array();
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
        satisfied_mask: u64,
    ) {
        if let Plan::Concat { children, .. } = plan.as_ref() {
            let mut offset = 0_u64;
            let mut sub_leases: Vec<(Range<u64>, Arc<Plan>, RowSet)> =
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
                    sub_leases.push((global_range, Arc::clone(child), shifted));
                }
                offset = end;
            }
            for (sub_range, sub_plan, sub_rows) in sub_leases.into_iter().rev() {
                self.push_sliced_leases(sub_range, &sub_plan, sub_rows, satisfied_mask);
            }
            return;
        }
        self.frontier.push_lease_with_satisfied(
            Lease {
                row_range,
                live_rows,
                plan: Arc::clone(plan),
            },
            satisfied_mask,
        );
    }

    fn eval_zone_falsify(
        zones: &dyn crate::plan::ZoneSource,
        zone_idx: usize,
        conjunct: &crate::compile::CompiledConjunct,
    ) -> bool {
        let Some(ids) = conjunct.filter_cols.indices() else {
            return false;
        };
        let mut map: FxHashMap<FieldId, std::borrow::Cow<'_, crate::compile::ZoneStats>> =
            FxHashMap::default();
        for &col in ids {
            if let Some(st) = zones.zone_stats(zone_idx, col) {
                map.insert(col, st);
            }
        }
        conjunct
            .falsify
            .eval(&|col| map.get(&col).map(AsRef::as_ref))
    }

    fn eval_zone_satisfy(
        zones: &dyn crate::plan::ZoneSource,
        zone_idx: usize,
        conjunct: &crate::compile::CompiledConjunct,
    ) -> bool {
        let Some(ids) = conjunct.filter_cols.indices() else {
            return false;
        };
        let mut map: FxHashMap<FieldId, std::borrow::Cow<'_, crate::compile::ZoneStats>> =
            FxHashMap::default();
        for &col in ids {
            if let Some(st) = zones.zone_stats(zone_idx, col) {
                map.insert(col, st);
            }
        }
        conjunct
            .satisfy
            .eval(&|col| map.get(&col).map(AsRef::as_ref))
    }

    /// Unwraps any nested `Plan::Deleted` or `Plan::Zoned` wrappers on a `Lease`,
    /// refining `lease.live_rows` and updating `satisfied_mask`. Returns `false` if empty.
    fn peel_lease_wrappers(&mut self, lease: &mut Lease, satisfied_mask: &mut u64) -> bool {
        loop {
            let cur_plan = Arc::clone(&lease.plan);
            match cur_plan.as_ref() {
                Plan::Deleted { data, deletes } => {
                    if let Some(init) = deletes.initial_mask() {
                        lease.live_rows = lease.live_rows.difference(init);
                    } else {
                        let mut io_cx =
                            IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                        let waker = Waker::noop();
                        let mut cx = Context::from_waker(waker);
                        let mut fut = deletes.fetch_deleted(&lease.live_rows, &mut io_cx);
                        if let Poll::Ready(Ok(deleted)) = fut.as_mut().poll(&mut cx) {
                            lease.live_rows = lease.live_rows.difference(&deleted);
                        }
                    }
                    if lease.live_rows.is_empty() {
                        return false;
                    }
                    lease.plan = Arc::clone(data);
                }
                Plan::Zoned { data, zones } => {
                    let bounds = zones.zone_bounds();
                    let nzones = bounds.len();
                    if nzones == 0 {
                        lease.plan = Arc::clone(data);
                        continue;
                    }
                    let mut zone_live: Vec<bool> = (0..nzones)
                        .map(|z| {
                            bounds.range(z).is_some_and(|r| {
                                !lease.live_rows.intersect(&RowSet::from_range(r)).is_empty()
                            })
                        })
                        .collect();
                    let prev_pruned = self.stats.zones_pruned_static;
                    let mut pruned_any = false;
                    for (c_idx, c) in self.blueprint.conjuncts.iter().enumerate() {
                        if c_idx < 64 && (*satisfied_mask & (1_u64 << c_idx)) != 0 {
                            continue;
                        }
                        for (z, is_live) in zone_live.iter_mut().enumerate() {
                            if *is_live && Self::eval_zone_falsify(zones.as_ref(), z, c) {
                                *is_live = false;
                                pruned_any = true;
                                self.stats.zones_pruned_static += 1;
                            }
                        }
                    }
                    if self.stats.zones_pruned_static > prev_pruned {
                        self.flush_telemetry();
                    }
                    if zone_live.iter().all(|&b| !b) {
                        return false;
                    }
                    for (c_idx, c) in self.blueprint.conjuncts.iter().enumerate() {
                        if c_idx >= 64 || (*satisfied_mask & (1_u64 << c_idx)) != 0 {
                            continue;
                        }
                        if (0..nzones)
                            .filter(|&z| zone_live[z])
                            .all(|z| Self::eval_zone_satisfy(zones.as_ref(), z, c))
                        {
                            *satisfied_mask |= 1_u64 << c_idx;
                        }
                    }
                    if pruned_any {
                        let surviving: Vec<_> = (0..nzones)
                            .filter(|&z| zone_live[z])
                            .filter_map(|z| bounds.range(z))
                            .collect();
                        lease.live_rows =
                            lease.live_rows.intersect(&RowSet::from_ranges(surviving));
                        if lease.live_rows.is_empty() {
                            return false;
                        }
                    }
                    lease.plan = Arc::clone(data);
                }
                _ => return true,
            }
        }
    }

    fn start_lease(&mut self, mut lease: Lease, mut satisfied_mask: u64) -> VortexResult<Progress> {
        if self.is_past_limit_cutoff(lease.row_range.start) {
            self.telemetry.mark_cancelled_early();
            if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(lease.row_range));
            }
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }
        self.col_cache.clear();
        if let Some(ref ob) = self.order_buffer {
            self.span_guard = Some(ob.guard(lease.row_range.clone()));
        }
        self.refresh_dynamic_snapshot();
        if self
            .cached_dyn_snap
            .as_ref()
            .is_some_and(|s| s.is_always_false())
        {
            let _ = self.span_guard.take();
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }
        if !self.peel_lease_wrappers(&mut lease, &mut satisfied_mask) {
            let _ = self.span_guard.take();
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }
        // Late materialization: if blueprint has unsatisfied conjuncts (or runtime DynamicFilter is active)
        // and plan is Struct, Dict, or single-column Leaf, evaluate filter columns before projection.
        let has_unsatisfied_static = self.has_unsatisfied_conjuncts(satisfied_mask);
        let can_filter_plan = matches!(lease.plan.as_ref(), Plan::Struct { .. })
            || Self::peel_dict_plan(&lease.plan).is_some()
            || (self.has_active_dynamic_cols() && matches!(lease.plan.as_ref(), Plan::Leaf(_)));
        if (has_unsatisfied_static || self.has_active_dynamic_cols()) && can_filter_plan {
            return self.start_filter_then_project(lease, satisfied_mask);
        }
        let decode_cols = self
            .blueprint
            .masks
            .decode_cols(self.blueprint.is_aggregate())
            .clone();
        if self.blueprint.is_aggregate() && decode_cols.is_empty() {
            let bufs = ReadBuffers::empty();
            return self.decode_lease(&lease, &bufs);
        }
        let mut reqs = Vec::new();
        self.collect_reads_masked(&lease.plan, &lease.live_rows, &decode_cols, &mut reqs)?;
        if reqs.is_empty() {
            let bufs = ReadBuffers::empty();
            return self.decode_lease(&lease, &bufs);
        }
        self.submit_io(
            lease,
            satisfied_mask,
            LeasePhase::Project,
            reqs,
            ReadBuffers::empty(),
        )
    }

    fn submit_io(
        &mut self,
        lease: Lease,
        satisfied_mask: u64,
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
                satisfied_mask,
                phase,
                batch,
                targets,
                carried_bufs,
            },
            0,
        )
    }

    fn start_filter_then_project(
        &mut self,
        lease: Lease,
        satisfied_mask: u64,
    ) -> VortexResult<Progress> {
        let order = self
            .ewma
            .ordered_conjuncts(self.blueprint.conjuncts.len(), 0);
        let active_rows = lease.live_rows.clone();
        self.advance_filter_step(
            lease,
            satisfied_mask,
            order,
            0,
            active_rows,
            &ReadBuffers::empty(),
        )
    }

    fn advance_filter_step(
        &mut self,
        lease: Lease,
        satisfied_mask: u64,
        order: Vec<usize>,
        mut step: usize,
        mut active_rows: RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let bp = Arc::clone(&self.blueprint);
        let decode_cols = bp.masks.decode_cols(bp.is_aggregate());

        while step < order.len() {
            let c_idx = order[step];
            if c_idx < 64 && (satisfied_mask & (1_u64 << c_idx)) != 0 {
                step += 1;
                continue;
            }
            let conjunct = &bp.conjuncts[c_idx];
            let filter_fields_opt: Option<Vec<(FieldId, Arc<Plan>)>> = match lease.plan.as_ref() {
                Plan::Struct { fields, .. } => {
                    let f_masks = conjunct.filter_cols.to_field_masks(fields.dtype());
                    Some(
                        fields
                            .fields(&f_masks)?
                            .into_iter()
                            .map(|(idx, p)| (FieldId(idx), p))
                            .collect(),
                    )
                }
                _ if Self::peel_dict_plan(&lease.plan).is_some() => {
                    if conjunct.filter_cols.contains(FieldId(0)) {
                        Some(vec![(FieldId(0), Arc::clone(&lease.plan))])
                    } else {
                        Some(Vec::new())
                    }
                }
                _ => None,
            };
            if let Some(filter_fields) = filter_fields_opt {
                if let DictPushdownEligibility::Eligible(target_col) = conjunct.dict_pushdown()
                    && self
                        .col_cache
                        .get(bp.slot_for_field_id(target_col), &active_rows)
                        .is_none()
                    && filter_fields.len() == 1
                    && filter_fields[0].0 == target_col
                    && let Some((codes_plan, values_plan)) =
                        Self::peel_dict_plan(&filter_fields[0].1)
                {
                    let codes_plan = Arc::clone(codes_plan);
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
                            satisfied_mask,
                            LeasePhase::DictValues {
                                order,
                                step,
                                active_rows,
                                target_col,
                                codes_plan,
                                values_plan,
                            },
                            missing_vals,
                            bufs.clone(),
                        );
                    }
                    return self.finish_dict_values_step(
                        lease,
                        satisfied_mask,
                        order,
                        step,
                        active_rows,
                        target_col,
                        codes_plan,
                        &values_plan,
                        bufs,
                    );
                }

                let mut reqs = Vec::new();
                for (id, child) in &filter_fields {
                    if self
                        .col_cache
                        .get(bp.slot_for_field_id(*id), &active_rows)
                        .is_none()
                    {
                        self.collect_reads(child, &active_rows, &mut reqs)?;
                    }
                }
                let missing: Vec<_> = reqs
                    .into_iter()
                    .filter(|r| bufs.get_request(r).is_none())
                    .collect();
                if !missing.is_empty() {
                    return self.submit_io(
                        lease,
                        satisfied_mask,
                        LeasePhase::Filter {
                            order,
                            step,
                            active_rows,
                        },
                        missing,
                        bufs.clone(),
                    );
                }
                let mut decoded_cols = Vec::with_capacity(filter_fields.len());
                for (id, child) in filter_fields {
                    let slot = bp.slot_for_field_id(id);
                    let arr = if let Some(cached) = self.col_cache.get(slot, &active_rows) {
                        cached.clone()
                    } else {
                        let a = self.decode_column_plan(&child, &active_rows, bufs)?;
                        self.col_cache.insert(slot, active_rows.clone(), a.clone());
                        a
                    };
                    decoded_cols.push((id, arr));
                }
                let len = usize::try_from(active_rows.len()).unwrap_or(0);
                let mask =
                    Self::eval_predicate(&conjunct.eval, &decoded_cols, len, &mut self.exec_ctx)?;
                let surv = mask.true_count();
                let sel_ppm = if len > 0 {
                    u64::try_from(surv * 1_000_000 / len).unwrap_or(1_000_000)
                } else {
                    0
                };
                self.ewma.record(c_idx, 0, 1_000, sel_ppm);
                if surv == 0 {
                    let _ = self.span_guard.take();
                    self.stats.yields += 1;
                    return Ok(Progress::Yield);
                }
                if surv < len {
                    active_rows = Self::narrow_active_rows(&active_rows, &mask, surv);
                    for (id, arr) in decoded_cols {
                        let still_needed = decode_cols.contains(id)
                            || order[step + 1..].iter().any(|&next_c| {
                                (next_c >= 64 || (satisfied_mask & (1_u64 << next_c)) == 0)
                                    && bp.conjuncts[next_c].filter_cols.contains(id)
                            });
                        if still_needed && let Ok(filtered) = arr.filter(mask.clone()) {
                            let slot = bp.slot_for_field_id(id);
                            self.col_cache.insert(slot, active_rows.clone(), filtered);
                        }
                    }
                }
            }
            step += 1;
        }

        self.refresh_dynamic_snapshot();
        self.advance_dynamic_filter_step(lease, satisfied_mask, 0, active_rows, bufs)
    }

    fn advance_dynamic_filter_step(
        &mut self,
        mut lease: Lease,
        satisfied_mask: u64,
        mut dyn_step: usize,
        mut active_rows: RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let decode_cols = self
            .blueprint
            .masks
            .decode_cols(self.blueprint.is_aggregate())
            .clone();

        if let Some(snap) = self.cached_dyn_snap.clone()
            && !snap.is_empty()
        {
            if snap.is_always_false() {
                let _ = self.span_guard.take();
                self.stats.yields += 1;
                return Ok(Progress::Yield);
            }
            let dyn_cols = snap.columns();
            while dyn_step < dyn_cols.len() {
                let (col_id, ref col_filter) = dyn_cols[dyn_step];
                let slot = self.blueprint.slot_for_field_id(col_id);
                let field_plan_opt: Option<Arc<Plan>> = match lease.plan.as_ref() {
                    Plan::Struct { fields, .. } => {
                        let d_masks = FieldMaskOps::from_field_indices(fields.dtype(), &[col_id.0]);
                        fields.fields(&d_masks)?.into_iter().next().map(|(_, p)| p)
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
                                satisfied_mask,
                                LeasePhase::DynamicFilter {
                                    dyn_step,
                                    active_rows,
                                },
                                missing,
                                bufs.clone(),
                            );
                        }
                    }
                    let arr = if let Some(cached) = self.col_cache.get(slot, &active_rows) {
                        cached.clone()
                    } else {
                        let decoded = self.decode_column_plan(&child_plan, &active_rows, bufs)?;
                        self.col_cache
                            .insert(slot, active_rows.clone(), decoded.clone());
                        decoded
                    };
                    let len = usize::try_from(active_rows.len()).unwrap_or(0);
                    let mask = col_filter.eval_array(&arr, len, &mut self.exec_ctx)?;
                    let surv = mask.true_count();
                    if surv == 0 {
                        let _ = self.span_guard.take();
                        self.stats.yields += 1;
                        return Ok(Progress::Yield);
                    }
                    if surv < len {
                        active_rows = Self::narrow_active_rows(&active_rows, &mask, surv);
                        let still_needed = decode_cols.contains(col_id)
                            || dyn_cols[dyn_step + 1..]
                                .iter()
                                .any(|(next_id, _)| *next_id == col_id);
                        if still_needed && let Ok(filtered) = arr.filter(mask) {
                            self.col_cache.insert(slot, active_rows.clone(), filtered);
                        }
                    }
                }
                dyn_step += 1;
            }
        }

        lease.live_rows = active_rows;
        let mut proj_reqs = Vec::new();
        self.collect_reads_masked(&lease.plan, &lease.live_rows, &decode_cols, &mut proj_reqs)?;
        let missing_proj: Vec<_> = proj_reqs
            .into_iter()
            .filter(|r| bufs.get_request(r).is_none())
            .collect();
        if !missing_proj.is_empty() {
            return self.submit_io(
                lease,
                satisfied_mask,
                LeasePhase::Project,
                missing_proj,
                bufs.clone(),
            );
        }
        self.decode_lease(&lease, bufs)
    }

    #[expect(clippy::too_many_arguments)]
    fn finish_dict_values_step(
        &mut self,
        lease: Lease,
        satisfied_mask: u64,
        order: Vec<usize>,
        step: usize,
        mut active_rows: RowSet,
        target_col: FieldId,
        codes_plan: Arc<Plan>,
        values_plan: &Plan,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let bp = Arc::clone(&self.blueprint);
        let c_idx = order[step];
        let conjunct = &bp.conjuncts[c_idx];
        let val_rows = RowSet::from_range(0..values_plan.row_count());
        let values_arr = self.decode_column_plan(values_plan, &val_rows, bufs)?;
        let val_len = values_arr.len();
        let val_mask = if val_len == 0 {
            Mask::new_false(0)
        } else {
            Self::eval_predicate(
                &conjunct.eval,
                &[(target_col, values_arr.clone())],
                val_len,
                &mut self.exec_ctx,
            )?
        };
        if val_mask.true_count() == 0 {
            self.ewma.record(c_idx, 0, 1_000, 0);
            let _ = self.span_guard.take();
            self.stats.yields += 1;
            return Ok(Progress::Yield);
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
                satisfied_mask,
                LeasePhase::DictCodes {
                    order,
                    step,
                    active_rows,
                    target_col,
                    codes_plan,
                    values_arr,
                    val_mask,
                },
                missing_codes,
                bufs.clone(),
            );
        }
        if !self.apply_dict_codes_filter(
            &bp,
            satisfied_mask,
            c_idx,
            &order,
            step,
            &mut active_rows,
            target_col,
            &codes_plan,
            values_arr,
            &val_mask,
            bufs,
        )? {
            let _ = self.span_guard.take();
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }
        self.advance_filter_step(lease, satisfied_mask, order, step + 1, active_rows, bufs)
    }

    fn poll_pending_io(&mut self, pending: PendingIo, dt: u64) -> VortexResult<Progress> {
        self.stats.io_blocked_ns = self.stats.io_blocked_ns.saturating_add(dt);
        match pending.batch.poll() {
            ReadBatchStep::Ready(results) => {
                let handles = results.map_err(|e| vortex_error::vortex_err!("{e}"))?;
                let mut entries: Vec<_> = pending.carried_bufs.into_placed_entries();
                entries.extend(pending.targets.into_iter().zip(handles));
                let bufs = ReadBuffers::from_placed_entries(entries);
                let satisfied_mask = pending.satisfied_mask;
                match pending.phase {
                    LeasePhase::Filter {
                        order,
                        step,
                        active_rows,
                    } => self.advance_filter_step(
                        pending.lease,
                        satisfied_mask,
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
                    } => self.finish_dict_values_step(
                        pending.lease,
                        satisfied_mask,
                        order,
                        step,
                        active_rows,
                        target_col,
                        codes_plan,
                        &values_plan,
                        &bufs,
                    ),
                    LeasePhase::DictCodes {
                        order,
                        step,
                        mut active_rows,
                        target_col,
                        codes_plan,
                        values_arr,
                        val_mask,
                    } => {
                        let bp = Arc::clone(&self.blueprint);
                        let c_idx = order[step];
                        if !self.apply_dict_codes_filter(
                            &bp,
                            satisfied_mask,
                            c_idx,
                            &order,
                            step,
                            &mut active_rows,
                            target_col,
                            &codes_plan,
                            values_arr,
                            &val_mask,
                            &bufs,
                        )? {
                            let _ = self.span_guard.take();
                            self.stats.yields += 1;
                            return Ok(Progress::Yield);
                        }
                        self.advance_filter_step(
                            pending.lease,
                            satisfied_mask,
                            order,
                            step + 1,
                            active_rows,
                            &bufs,
                        )
                    }
                    LeasePhase::DynamicFilter {
                        dyn_step,
                        active_rows,
                    } => self.advance_dynamic_filter_step(
                        pending.lease,
                        satisfied_mask,
                        dyn_step,
                        active_rows,
                        &bufs,
                    ),
                    LeasePhase::Project => self.decode_lease(&pending.lease, &bufs),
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
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => Self::plan_dtype(data),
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
                if !(is_root
                    && self
                        .col_cache
                        .get(self.blueprint.slot_for_field_id(FieldId(0)), rows)
                        .is_some())
                {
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
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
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

    fn decode_lease(&mut self, lease: &Lease, bufs: &ReadBuffers) -> VortexResult<Progress> {
        if self.blueprint.is_aggregate() {
            let agg_cols = self.blueprint.masks.agg_cols.clone();
            if agg_cols.is_empty() {
                self.agg_state.fold_row_count(lease.live_rows.len())?;
            } else {
                let slot0 = self.blueprint.slot_for_field_id(FieldId(0));
                let agg_arr = if (Self::peel_dict_plan(&lease.plan).is_some()
                    || matches!(lease.plan.as_ref(), Plan::Leaf(_)))
                    && let Some(cached) = self.col_cache.get(slot0, &lease.live_rows)
                {
                    cached.clone()
                } else {
                    self.decode_plan_with_cols(&lease.plan, &lease.live_rows, bufs, &agg_cols)?
                };
                let reqs = self.blueprint.aggregates().to_vec();
                self.agg_state
                    .fold_batch(&agg_arr, &reqs, &mut self.exec_ctx)?;
            }
            if let Some(guard) = self.span_guard.take() {
                drop(guard);
            } else if let Some(ref ob) = self.order_buffer {
                drop(ob.guard(lease.row_range.clone()));
            }
            self.stats.yields += 1;
            return Ok(Progress::Yield);
        }

        let slot0 = self.blueprint.slot_for_field_id(FieldId(0));
        let arr = if (Self::peel_dict_plan(&lease.plan).is_some()
            || matches!(lease.plan.as_ref(), Plan::Leaf(_)))
            && let Some(cached) = self.col_cache.get(slot0, &lease.live_rows)
        {
            cached.clone()
        } else {
            self.decode_plan(&lease.plan, &lease.live_rows, bufs)?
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
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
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
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);
                let mut fut = nested.execute(rows, masks, &mut io_cx);
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(res) => res,
                    Poll::Pending => {
                        vortex_error::vortex_bail!(
                            "NestedNode::execute yielded Pending in decode_plan"
                        )
                    }
                }
            }
            _ => vortex_error::vortex_bail!("unsupported Plan variant in Worker::decode_plan"),
        }
    }
}

enum Utf8ByteMatcher<'a> {
    Contains(memchr::memmem::Finder<'a>),
    StartsWith(&'a [u8]),
    EndsWith(&'a [u8]),
}

impl Utf8ByteMatcher<'_> {
    #[inline]
    fn matches(&self, slice: &[u8]) -> bool {
        match self {
            Self::Contains(finder) => finder.find(slice).is_some(),
            Self::StartsWith(prefix) => slice.starts_with(prefix),
            Self::EndsWith(suffix) => slice.ends_with(suffix),
        }
    }
}

impl Worker {
    /// Evaluates a residual `PredicateExpr` vectorized over decoded `(FieldId, ArrayRef)` columns,
    /// preserving SQL 3-valued logic via nullable `BoolArray` + `to_mask_fill_null_false()`.
    pub fn eval_predicate(
        expr: &PredicateExpr,
        cols: &[(FieldId, ArrayRef)],
        len: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        if let PredicateExpr::CustomPredicate {
            cols: arg_cols,
            eval,
        } = expr
        {
            let mut inputs = Vec::with_capacity(arg_cols.len());
            for cid in arg_cols {
                let arr = cols
                    .iter()
                    .find(|(id, _)| id == cid)
                    .map(|(_, a)| a.clone())
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("missing col {:?} for CustomPredicate", cid)
                    })?;
                inputs.push(arr);
            }
            return eval(&inputs, len, ctx);
        }
        let bool_arr = Self::eval_predicate_bool(expr, cols, len, ctx)?;
        bool_arr
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
    }

    fn map_compare_op(op: CompareOp) -> CompareOperator {
        match op {
            CompareOp::Eq => CompareOperator::Eq,
            CompareOp::NotEq => CompareOperator::NotEq,
            CompareOp::Lt => CompareOperator::Lt,
            CompareOp::Lte => CompareOperator::Lte,
            CompareOp::Gt => CompareOperator::Gt,
            CompareOp::Gte => CompareOperator::Gte,
        }
    }

    fn map_compare_mode(mode: CompareMode) -> VxCompareMode {
        match mode {
            CompareMode::Float => VxCompareMode::new(FloatOrder::Ieee754),
            CompareMode::TotalOrder => VxCompareMode::TOTAL_ORDER,
        }
    }

    fn eval_predicate_bool(
        expr: &PredicateExpr,
        cols: &[(FieldId, ArrayRef)],
        len: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        match expr {
            PredicateExpr::Literal(b) => Ok(ConstantArray::new(*b, len).into_array()),
            PredicateExpr::Not(inner) => {
                let v = Self::eval_predicate_bool(inner, cols, len, ctx)?;
                v.not()
            }
            PredicateExpr::And(children) => {
                let mut acc = ConstantArray::new(true, len).into_array();
                for child in children {
                    let rhs = Self::eval_predicate_bool(child, cols, len, ctx)?;
                    acc = acc.boolean(rhs, BooleanOperator::And)?;
                }
                Ok(acc)
            }
            PredicateExpr::Or(lhs, rhs) => {
                let l = Self::eval_predicate_bool(lhs, cols, len, ctx)?;
                let r = Self::eval_predicate_bool(rhs, cols, len, ctx)?;
                l.boolean(r, BooleanOperator::Or)
            }
            PredicateExpr::Contains { col, needle } => {
                let arr = cols
                    .iter()
                    .find(|(id, _)| id == col)
                    .map(|(_, a)| a)
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("missing col {:?} for Contains", col)
                    })?;
                let matcher =
                    Utf8ByteMatcher::Contains(memchr::memmem::Finder::new(needle.as_bytes()));
                Self::eval_utf8_bytes_array(arr, &matcher, ctx)
            }
            PredicateExpr::StartsWith { col, prefix } => {
                let arr = cols
                    .iter()
                    .find(|(id, _)| id == col)
                    .map(|(_, a)| a)
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("missing col {:?} for StartsWith", col)
                    })?;
                let matcher = Utf8ByteMatcher::StartsWith(prefix.as_bytes());
                Self::eval_utf8_bytes_array(arr, &matcher, ctx)
            }
            PredicateExpr::EndsWith { col, suffix } => {
                let arr = cols
                    .iter()
                    .find(|(id, _)| id == col)
                    .map(|(_, a)| a)
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("missing col {:?} for EndsWith", col)
                    })?;
                let matcher = Utf8ByteMatcher::EndsWith(suffix.as_bytes());
                Self::eval_utf8_bytes_array(arr, &matcher, ctx)
            }
            PredicateExpr::IsNull(col) => {
                let arr = cols
                    .iter()
                    .find(|(id, _)| id == col)
                    .map(|(_, a)| a)
                    .ok_or_else(|| vortex_error::vortex_err!("missing col {:?} for IsNull", col))?;
                let mask = !arr.validity()?.execute_mask(len, ctx)?;
                Ok(BoolArray::new(mask.to_bit_buffer(), Validity::NonNullable).into_array())
            }
            PredicateExpr::IsNotNull(col) => {
                let arr = cols
                    .iter()
                    .find(|(id, _)| id == col)
                    .map(|(_, a)| a)
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("missing col {:?} for IsNotNull", col)
                    })?;
                let mask = arr.validity()?.execute_mask(len, ctx)?;
                Ok(BoolArray::new(mask.to_bit_buffer(), Validity::NonNullable).into_array())
            }
            PredicateExpr::Compare { op, mode, col, lit } => {
                let arr = cols
                    .iter()
                    .find(|(id, _)| id == col)
                    .map(|(_, a)| a)
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("missing col {:?} for Compare", col)
                    })?;
                let rhs = ConstantArray::new(lit.clone(), len).into_array();
                arr.compare(
                    rhs,
                    Self::map_compare_op(*op),
                    Self::map_compare_mode(*mode),
                )
            }
            PredicateExpr::ColCmp { lhs, op, rhs, mode } => {
                let lhs_arr = cols
                    .iter()
                    .find(|(id, _)| id == lhs)
                    .map(|(_, a)| a)
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("missing lhs col {:?} for ColCmp", lhs)
                    })?;
                let rhs_arr = cols
                    .iter()
                    .find(|(id, _)| id == rhs)
                    .map(|(_, a)| a.clone())
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("missing rhs col {:?} for ColCmp", rhs)
                    })?;
                lhs_arr.compare(
                    rhs_arr,
                    Self::map_compare_op(*op),
                    Self::map_compare_mode(*mode),
                )
            }
            PredicateExpr::Column(col) => cols
                .iter()
                .find(|(id, _)| id == col)
                .map(|(_, a)| a.clone())
                .ok_or_else(|| vortex_error::vortex_err!("missing col {:?} for Column", col)),
            PredicateExpr::Fallible { op, .. } => {
                vortex_error::vortex_bail!("fallible predicate {op} not supported in residual eval")
            }
            PredicateExpr::CustomScalar {
                func,
                cols: arg_cols,
            } => {
                let mut inputs = Vec::with_capacity(arg_cols.len());
                for cid in arg_cols {
                    let arr = cols
                        .iter()
                        .find(|(id, _)| id == cid)
                        .map(|(_, a)| a.clone())
                        .ok_or_else(|| {
                            vortex_error::vortex_err!(
                                "missing col {:?} for CustomScalar({})",
                                cid,
                                func.name()
                            )
                        })?;
                    inputs.push(arr);
                }
                if inputs.len() == 1
                    && func.is_null_strict()
                    && func.is_infallible()
                    && let Some(dict) = inputs[0].as_opt::<vortex_array::arrays::Dict>()
                {
                    let vals = dict.values().clone();
                    let val_bools = func.eval(std::slice::from_ref(&vals), vals.len())?;
                    return DictArray::try_new(dict.codes().clone(), val_bools)
                        .map(IntoArray::into_array);
                }
                func.eval(&inputs, len)
            }
            PredicateExpr::CustomPredicate {
                cols: arg_cols,
                eval,
            } => {
                let mut inputs = Vec::with_capacity(arg_cols.len());
                for cid in arg_cols {
                    let arr = cols
                        .iter()
                        .find(|(id, _)| id == cid)
                        .map(|(_, a)| a.clone())
                        .ok_or_else(|| {
                            vortex_error::vortex_err!("missing col {:?} for CustomPredicate", cid)
                        })?;
                    inputs.push(arr);
                }
                let mask = eval(&inputs, len, ctx)?;
                Ok(BoolArray::new(mask.to_bit_buffer(), Validity::NonNullable).into_array())
            }
        }
    }

    fn eval_utf8_bytes_array(
        arr: &ArrayRef,
        matcher: &Utf8ByteMatcher<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if let Some(dict) = arr.as_opt::<vortex_array::arrays::Dict>() {
            let val_bools = Self::eval_utf8_bytes_array(dict.values(), matcher, ctx)?;
            return vortex_array::arrays::DictArray::try_new(dict.codes().clone(), val_bools)
                .map(IntoArray::into_array);
        }
        if let Some(chunked) = arr.as_opt::<vortex_array::arrays::Chunked>() {
            let mut out_chunks = Vec::with_capacity(chunked.nchunks());
            for i in 0..chunked.nchunks() {
                out_chunks.push(Self::eval_utf8_bytes_array(chunked.chunk(i), matcher, ctx)?);
            }
            return vortex_array::arrays::ChunkedArray::try_new(
                out_chunks,
                vortex_array::dtype::DType::Bool(arr.dtype().nullability()),
            )
            .map(IntoArray::into_array);
        }
        let vbv = arr
            .clone()
            .execute::<vortex_array::arrays::VarBinViewArray>(ctx)?;
        let views = vbv.views();
        let flags = views.iter().map(|v| {
            let slice: &[u8] = if v.is_inlined() {
                v.as_inlined().value()
            } else {
                let view = v.as_view();
                let off = view.offset as usize;
                let len = view.size as usize;
                &vbv.buffer(view.buffer_index as usize).as_slice()[off..off + len]
            };
            matcher.matches(slice)
        });
        Ok(
            BoolArray::new(vortex_buffer::BitBuffer::from_iter(flags), arr.validity()?)
                .into_array(),
        )
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.flush_telemetry();
        let _ = self.span_guard.take();
        let _ = self.pending_io.take();
    }
}
