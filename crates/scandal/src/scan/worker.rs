//! `Worker` and `WorkerStats` (tracked strictly via explicit `now_ns: u64`, zero syscalls).

use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, ConstantArray, DictArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::scalar_fn::builtin::operators::{
    BooleanOperator, CompareMode as VxCompareMode, CompareOperator, FloatOrder,
};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::compile::{Blueprint, CompareMode, CompareOp, PredicateExpr};
use crate::io::{
    IoRequest, IoScheduler, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use crate::morsel::{CanonicalSlots, ColumnCache, ConjunctEwmaTable};
use crate::plan::{
    EvalCx, FieldId, IoCx, Plan, ReadBuffers, RowSet, SeekGranularity, StatExpr, StatOp,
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
    Project,
}

#[derive(Debug)]
struct PendingIo {
    lease: Lease,
    phase: LeasePhase,
    batch: ReadBatch,
    targets: Vec<ReadTarget>,
    carried_bufs: ReadBuffers,
}

pub(crate) static WORKER_SESSION: std::sync::LazyLock<vortex_session::VortexSession> =
    std::sync::LazyLock::new(vortex_session::VortexSession::empty);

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
    #[allow(dead_code)]
    row_limit: Option<Arc<RowLimit>>,
    span_guard: Option<SpanGuard<ArrayRef>>,
    pending_io: Option<PendingIo>,
    local_run: Option<Arc<ConcatRun>>,
    stats: WorkerStats,
    last_ns: Option<u64>,
    last_returned_batch: bool,
    io_just_submitted: bool,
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
        #[allow(dead_code)]
    row_limit: Option<Arc<RowLimit>>,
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
            span_guard: None,
            pending_io: None,
            local_run: None,
            stats: WorkerStats::default(),
            last_ns: None,
            last_returned_batch: false,
            io_just_submitted: false,
            agg_state: crate::scan::ScanAggState::new(&blueprint.aggregates),
            exec_ctx: ExecutionCtx::new(WORKER_SESSION.clone()),
        }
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

    /// Advances the worker by one step using explicit `now_ns: u64` (zero syscalls).
    pub fn step(&mut self, now_ns: u64) -> VortexResult<Progress> {
        let res = self.step_inner(now_ns);
        self.last_returned_batch = matches!(res, Ok(Progress::Batch(_)));
        res
    }

    fn step_inner(&mut self, now_ns: u64) -> VortexResult<Progress> {
        let dt = self.last_ns.map_or(0, |prev| now_ns.saturating_sub(prev));
        self.last_ns = Some(now_ns);

        if let Some(pending) = self.pending_io.take() {
            return self.poll_pending_io(pending, dt);
        }

        match self.frontier.pop() {
            Some(FrontierWork::Lease(lease)) => {
                self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
                self.start_lease(lease)
            }
            Some(FrontierWork::Scout(scout)) => {
                self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
                self.expand_scout(scout);
                self.frontier.finish_scout();
                self.stats.yields += 1;
                Ok(Progress::Yield)
            }
            None => {
                if let Some(ref run) = self.local_run {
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
                        self.expand_scout(scout);
                        self.frontier.finish_scout();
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
                    self.stats.frontier_blocked_ns = self.stats.frontier_blocked_ns.saturating_add(dt);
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

    fn expand_scout(&mut self, scout: Scout) {
        match scout.plan.as_ref() {
            Plan::Concat { children, .. } => {
                if children.len() > 1 {
                    let run = Arc::new(ConcatRun::new(
                        scout.row_range.start,
                        children.clone(),
                        SeekGranularity::Row,
                    ));
                    self.frontier.push_concat_run(run);
                } else {
                    let mut offset = scout.row_range.start;
                    for child in children {
                        let len = child.row_count();
                        let end = offset.saturating_add(len);
                        self.frontier.push_scout(Scout {
                            row_range: offset..end,
                            plan: Arc::clone(child),
                        });
                        offset = end;
                    }
                }
            }
            Plan::Zoned { data, zones } => {
                // Evaluate Blueprint conjuncts against ZoneSource; prune dead zones in 0 data I/O.
                if !self.blueprint.conjuncts.is_empty() {
                    let mut io_cx = IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                    let waker = Waker::noop();
                    let mut cx = Context::from_waker(waker);
                    for c in &self.blueprint.conjuncts {
                        if let Some(col) = c.filter_cols.indices().and_then(|ids| ids.first().copied()) {
                            let stat_expr = StatExpr {
                                column: col,
                                op: StatOp::Min,
                            };
                            let mut fut = zones.eval_stat_expr(&stat_expr, &mut io_cx);
                            if let Poll::Ready(Ok(mask)) = fut.as_mut().poll(&mut cx)
                                && mask.live.iter().all(|&b| !b)
                            {
                                // All zones pruned -> commit Empty(range) to OrderBuffer and 0 data I/O!
                                if let Some(ref ob) = self.order_buffer {
                                    drop(ob.guard(scout.row_range));
                                }
                                return;
                            }
                        }
                    }
                }
                if !self.blueprint.aggregates.is_empty()
                    && crate::scan::ScanAggState::can_pushdown(
                        self.blueprint.row_space,
                        self.blueprint.conjuncts.is_empty(),
                    )
                {
                    let bounds = zones.zone_bounds();
                    let nzones = bounds.len();
                    let live_mask = crate::plan::ZoneMask {
                        live: vec![true; nzones],
                    };
                    let mut io_cx =
                        IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                    let waker = Waker::noop();
                    let mut cx = Context::from_waker(waker);

                    let mut per_agg_summaries: Vec<Option<Vec<crate::plan::Summary>>> =
                        Vec::with_capacity(self.blueprint.aggregates.len());
                    for kind in &self.blueprint.aggregates {
                        let summaries = if let Some(spec) = crate::scan::ScanAggState::to_agg_spec(kind) {
                            let mut fut = zones.eval_aggregate(&spec, &live_mask, &mut io_cx);
                            match fut.as_mut().poll(&mut cx) {
                                Poll::Ready(Ok(s)) if s.len() == nzones => Some(s),
                                _ => None,
                            }
                        } else {
                            None
                        };
                        per_agg_summaries.push(summaries);
                    }

                    let mut fallback_rows = RowSet::empty();
                    for z in 0..nzones {
                        let all_ok = per_agg_summaries.iter().enumerate().all(|(idx, opt)| {
                            opt.as_ref()
                                .and_then(|v| v.get(z))
                                .is_some_and(|s| self.agg_state.can_fold_summary(idx, s))
                        });
                        if all_ok {
                            for (idx, opt) in per_agg_summaries.iter().enumerate() {
                                if let Some(summary) = opt.as_ref().and_then(|v| v.get(z)) {
                                    self.agg_state.fold_summary(idx, summary);
                                }
                            }
                        } else {
                            if let Some(r) = bounds.range(z) {
                                fallback_rows = fallback_rows.union(&RowSet::from_range(r));
                            }
                        }
                    }

                    if fallback_rows.is_empty() {
                        if let Some(ref ob) = self.order_buffer {
                            drop(ob.guard(scout.row_range));
                        }
                        return;
                    }
                    self.frontier.push_lease(Lease {
                        row_range: scout.row_range,
                        live_rows: fallback_rows,
                        plan: Arc::clone(data),
                    });
                    return;
                }
                self.frontier.push_scout(Scout {
                    row_range: scout.row_range,
                    plan: Arc::clone(data),
                });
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
                    return;
                }
                self.frontier.push_lease(Lease {
                    row_range: scout.row_range,
                    live_rows: live,
                    plan: Arc::clone(data),
                });
            }
            Plan::Struct { .. }
            | Plan::Leaf(_)
            | Plan::Dict { .. }
            | Plan::Nested(_)
            | Plan::Lazy(_) => {
                let len = scout.row_range.end.saturating_sub(scout.row_range.start);
                self.frontier.push_lease(Lease {
                    row_range: scout.row_range,
                    live_rows: RowSet::from_range(0..len),
                    plan: scout.plan,
                });
            }
        }
    }

    fn start_lease(&mut self, lease: Lease) -> VortexResult<Progress> {
        self.col_cache.clear();
        if let Some(ref ob) = self.order_buffer {
            self.span_guard = Some(ob.guard(lease.row_range.clone()));
        }
        // Late materialization: if blueprint has conjuncts and plan is Struct,
        // evaluate filter columns first before fetching projection-only columns.
        if !self.blueprint.conjuncts.is_empty()
            && let Plan::Struct { .. } = lease.plan.as_ref()
        {
            return self.start_filter_then_project(lease);
        }
        let mut reqs = Vec::new();
        self.collect_reads_masked(&lease.plan, &lease.live_rows, &self.blueprint.masks.project_cols, &mut reqs)?;
        if reqs.is_empty() {
            let bufs = ReadBuffers::empty();
            return self.decode_lease(&lease, &bufs);
        }
        self.submit_io(lease, LeasePhase::Project, reqs, ReadBuffers::empty())
    }

    fn submit_io(
        &mut self,
        lease: Lease,
        phase: LeasePhase,
        reqs: Vec<IoRequest>,
        carried_bufs: ReadBuffers,
    ) -> VortexResult<Progress> {
        let mut targets = Vec::with_capacity(reqs.len());
        let mut builder = ReadBatchBuilder::with_capacity(reqs.len());
        for r in reqs {
            targets.push(r.target);
            builder.add_fetch(r.target);
        }
        let batch = self.io_session.submit_batch(builder, Priority::Demand);
        self.scheduler
            .flush(&mut self.io_session, Some(&self.io_scope));
        self.poll_pending_io(
            PendingIo {
                lease,
                phase,
                batch,
                targets,
                carried_bufs,
            },
            0,
        )
    }

    fn start_filter_then_project(&mut self, lease: Lease) -> VortexResult<Progress> {
        let order = self.ewma.ordered_conjuncts(self.blueprint.conjuncts.len(), 0);
        let active_rows = lease.live_rows.clone();
        self.advance_filter_step(lease, order, 0, active_rows, &ReadBuffers::empty())
    }

    fn advance_filter_step(
        &mut self,
        mut lease: Lease,
        order: Vec<usize>,
        mut step: usize,
        mut active_rows: RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<Progress> {
        let bp = Arc::clone(&self.blueprint);

        while step < order.len() {
            let c_idx = order[step];
            let conjunct = &bp.conjuncts[c_idx];
            if let Plan::Struct { fields, .. } = lease.plan.as_ref() {
                let filter_fields = fields.fields(&conjunct.filter_cols)?;
                let mut reqs = Vec::new();
                for (id, child) in &filter_fields {
                    if self.col_cache.get(*id, &active_rows).is_none() {
                        self.collect_reads(child, &active_rows, &mut reqs)?;
                    }
                }
                let missing: Vec<_> = reqs
                    .into_iter()
                    .filter(|r| bufs.get(&r.target).is_none())
                    .collect();
                if !missing.is_empty() {
                    return self.submit_io(
                        lease,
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
                    let arr = if let Some(cached) = self.col_cache.get(id, &active_rows) {
                        cached.clone()
                    } else {
                        let a = self.decode_plan(&child, &active_rows, bufs)?;
                        self.col_cache.insert(id, active_rows.clone(), a.clone());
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
                    let runs = active_rows.to_runs_vec();
                    let mut narrowed = Vec::with_capacity(surv);
                    let mut run_idx = 0usize;
                    let mut prefix = 0usize;
                    for pos in mask.to_bit_buffer().set_indices() {
                        while run_idx < runs.len() {
                            let r_len =
                                usize::try_from(runs[run_idx].end - runs[run_idx].start).unwrap_or(0);
                            if pos < prefix + r_len {
                                narrowed.push(
                                    runs[run_idx].start
                                        + u64::try_from(pos - prefix).unwrap_or(0),
                                );
                                break;
                            }
                            prefix += r_len;
                            run_idx += 1;
                        }
                    }
                    active_rows = RowSet::from_indices(narrowed);
                    for (id, arr) in decoded_cols {
                        let still_needed = bp.masks.project_cols.contains(id)
                            || order[step + 1..]
                                .iter()
                                .any(|&next_c| bp.conjuncts[next_c].filter_cols.contains(id));
                        if still_needed && let Ok(filtered) = arr.filter(mask.clone()) {
                            self.col_cache.insert(id, active_rows.clone(), filtered);
                        }
                    }
                }
            }
            step += 1;
        }

        lease.live_rows = active_rows;
        let mut proj_reqs = Vec::new();
        self.collect_reads_masked(
            &lease.plan,
            &lease.live_rows,
            &bp.masks.project_cols,
            &mut proj_reqs,
        )?;
        let missing_proj: Vec<_> = proj_reqs
            .into_iter()
            .filter(|r| bufs.get(&r.target).is_none())
            .collect();
        if !missing_proj.is_empty() {
            return self.submit_io(lease, LeasePhase::Project, missing_proj, bufs.clone());
        }
        self.decode_lease(&lease, bufs)
    }

    fn poll_pending_io(&mut self, pending: PendingIo, dt: u64) -> VortexResult<Progress> {
        let was_just_submitted = std::mem::take(&mut self.io_just_submitted);
        if was_just_submitted {
            self.stats.cpu_work_ns = self.stats.cpu_work_ns.saturating_add(dt);
        } else {
            self.stats.io_blocked_ns = self.stats.io_blocked_ns.saturating_add(dt);
        }
        match pending.batch.poll() {
            ReadBatchStep::Ready(results) => {
                let handles = results.map_err(|e| vortex_error::vortex_err!("{e}"))?;
                let mut entries: Vec<_> = pending.carried_bufs.into_entries();
                entries.extend(pending.targets.into_iter().zip(handles));
                let bufs = ReadBuffers::from_entries(entries);
                match pending.phase {
                    LeasePhase::Filter {
                        order,
                        step,
                        active_rows,
                    } => self.advance_filter_step(pending.lease, order, step, active_rows, &bufs),
                    LeasePhase::Project => self.decode_lease(&pending.lease, &bufs),
                }
            }
            ReadBatchStep::Blocked(waiter) => {
                self.pending_io = Some(pending);
                Ok(Progress::Blocked(waiter))
            }
        }
    }

    fn collect_reads_masked(
        &self,
        plan: &Plan,
        rows: &RowSet,
        cols: &crate::plan::ColMask,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        match plan {
            Plan::Struct { fields, .. } => {
                for (id, child) in fields.fields(cols)? {
                    if self.col_cache.get(id, rows).is_none() {
                        self.collect_reads(&child, rows, out)?;
                    }
                }
                if let Some(val_plan) = fields.validity()? {
                    self.collect_reads(&val_plan, rows, out)?;
                }
                Ok(())
            }
            _ => self.collect_reads(plan, rows, out),
        }
    }

    fn collect_reads(
        &self,
        plan: &Plan,
        rows: &RowSet,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<()> {
        match plan {
            Plan::Leaf(leaf) => leaf.reads(rows, out),
            Plan::Struct { fields, .. } => {
                for (_, child) in fields.fields(&self.blueprint.masks.total_cols)? {
                    self.collect_reads(&child, rows, out)?;
                }
                if let Some(val_plan) = fields.validity()? {
                    self.collect_reads(&val_plan, rows, out)?;
                }
            }
            Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
                self.collect_reads(data, rows, out)?;
            }
            Plan::Concat { children, .. } => {
                for child in children {
                    self.collect_reads(child, rows, out)?;
                }
            }
            Plan::Dict { codes, values, .. } => {
                self.collect_reads(codes, rows, out)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                self.collect_reads(values, &val_rows, out)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn decode_lease(&mut self, lease: &Lease, bufs: &ReadBuffers) -> VortexResult<Progress> {
        let arr = self.decode_plan(&lease.plan, &lease.live_rows, bufs)?;
        if !self.blueprint.aggregates.is_empty() {
            self.agg_state.fold_batch(
                &arr,
                &self.blueprint.aggregates,
                &self.blueprint.masks.project_cols,
                lease.row_range.start,
            )?;
        }
        let n = u64::try_from(arr.len()).unwrap_or(u64::MAX);
        self.stats.batches_emitted += 1;
        self.stats.rows_emitted = self.stats.rows_emitted.saturating_add(n);
        if let Some(ref ob) = self.order_buffer {
            let guard = self
                .span_guard
                .take()
                .unwrap_or_else(|| ob.guard(lease.row_range.clone()));
            guard.emit_batch(n, arr.clone(), 0);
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
                OrderedStep::Done => return Ok(Progress::Done),
            }
        }
        Ok(Progress::Batch(arr))
    }

    fn decode_plan(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = EvalCx::new(&self.canonical_slots, &mut self.col_cache);
                leaf.decode(rows, bufs, &mut cx)
            }
            Plan::Struct { fields, .. } => {
                let projected = fields.fields(&self.blueprint.masks.project_cols)?;
                let mut names = Vec::with_capacity(projected.len());
                let mut cols = Vec::with_capacity(projected.len());
                let sf_opt = match fields.dtype() {
                    DType::Struct(sf, _) => Some(sf),
                    _ => None,
                };
                for (id, child) in projected {
                    let name = sf_opt
                        .and_then(|sf| sf.field_name(id.0).cloned())
                        .unwrap_or_else(|| format!("c_{}", id.0).into());
                    names.push(name);
                    if let Some(cached) = self.col_cache.get(id, rows) {
                        cols.push(cached.clone());
                    } else {
                        let arr = self.decode_plan(&child, rows, bufs)?;
                        self.col_cache.insert(id, rows.clone(), arr.clone());
                        cols.push(arr);
                    }
                }
                let len = cols.first().map_or(0, ArrayRef::len);
                let validity = if let Some(val_plan) = fields.validity()? {
                    let val_arr = self.decode_plan(&val_plan, rows, bufs)?;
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
                self.decode_plan(data, rows, bufs)
            }
            Plan::Concat { children, dtype, .. } => {
                if children.len() == 1 {
                    return self.decode_plan(&children[0], rows, bufs);
                }
                let mut chunks = Vec::with_capacity(children.len());
                let mut offset = 0_u64;
                for child in children {
                    let child_len = child.row_count();
                    let end = offset.saturating_add(child_len);
                    let local_rows = rows.intersect(&RowSet::from_range(offset..end));
                    if !local_rows.is_empty() {
                        // Shift into chunk-local 0..child_len offsets.
                        let shifted = if offset == 0 {
                            local_rows
                        } else {
                            let ranges: Vec<_> = local_rows
                                .to_runs_vec()
                                .into_iter()
                                .map(|r| (r.start - offset)..(r.end - offset))
                                .collect();
                            RowSet::from_ranges(ranges)
                        };
                        chunks.push(self.decode_plan(child, &shifted, bufs)?);
                    }
                    offset = end;
                }
                if chunks.len() == 1 {
                    return Ok(chunks.remove(0));
                }
                Ok(ChunkedArray::try_new(chunks, dtype.clone())?.into_array())
            }
            Plan::Dict { codes, values, .. } => {
                let codes_arr = self.decode_plan(codes, rows, bufs)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let values_arr = self.decode_plan(values, &val_rows, bufs)?;
                Ok(DictArray::try_new(codes_arr, values_arr)?.into_array())
            }
            Plan::Nested(nested) => {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);
                let mut fut = nested.execute(rows, &self.blueprint.masks.project_cols, &mut io_cx);
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(res) => res,
                    Poll::Pending => {
                        vortex_error::vortex_bail!("NestedNode::execute yielded Pending in decode_plan")
                    }
                }
            }
            _ => vortex_error::vortex_bail!("unsupported Plan variant in Worker::decode_plan"),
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
        let bool_arr = Self::eval_predicate_bool(expr, cols, len, ctx)?;
        bool_arr
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
    }

    fn eval_predicate_bool(
        expr: &PredicateExpr,
        cols: &[(FieldId, ArrayRef)],
        len: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        match expr {
            PredicateExpr::Literal(b) => Ok(ConstantArray::new(*b, len).into_array()),
            PredicateExpr::Exists => Ok(ConstantArray::new(true, len).into_array()),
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
                let finder = memchr::memmem::Finder::new(needle.as_bytes());
                Self::eval_contains_array(arr, &finder, ctx)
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
            PredicateExpr::Compare {
                op,
                mode,
                col,
                lit,
            } => {
                let arr = cols
                    .iter()
                    .find(|(id, _)| id == col)
                    .map(|(_, a)| a)
                    .ok_or_else(|| {
                        vortex_error::vortex_err!("missing col {:?} for Compare", col)
                    })?;
                let rhs = ConstantArray::new(lit.clone(), len).into_array();
                let cmp_op = match op {
                    CompareOp::Eq => CompareOperator::Eq,
                    CompareOp::NotEq => CompareOperator::NotEq,
                    CompareOp::Lt => CompareOperator::Lt,
                    CompareOp::Lte => CompareOperator::Lte,
                    CompareOp::Gt => CompareOperator::Gt,
                    CompareOp::Gte => CompareOperator::Gte,
                };
                let vx_mode = match mode {
                    CompareMode::Float => VxCompareMode::new(FloatOrder::Ieee754),
                    CompareMode::TotalOrder => VxCompareMode::TOTAL_ORDER,
                };
                arr.compare(rhs, cmp_op, vx_mode)
            }
            PredicateExpr::Column(col) => cols
                .iter()
                .find(|(id, _)| id == col)
                .map(|(_, a)| a.clone())
                .ok_or_else(|| vortex_error::vortex_err!("missing col {:?} for Column", col)),
            PredicateExpr::Fallible { op, .. } => {
                vortex_error::vortex_bail!("fallible predicate {op} not supported in residual eval")
            }
        }
    }

    fn eval_contains_array(
        arr: &ArrayRef,
        finder: &memchr::memmem::Finder<'_>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        if let Some(dict) = arr.as_opt::<vortex_array::arrays::Dict>() {
            let val_bools = Self::eval_contains_array(dict.values(), finder, ctx)?;
            return vortex_array::arrays::DictArray::try_new(dict.codes().clone(), val_bools)
                .map(IntoArray::into_array);
        }
        if let Some(chunked) = arr.as_opt::<vortex_array::arrays::Chunked>() {
            let mut out_chunks = Vec::with_capacity(chunked.nchunks());
            for i in 0..chunked.nchunks() {
                out_chunks.push(Self::eval_contains_array(chunked.chunk(i), finder, ctx)?);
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
            finder.find(slice).is_some()
        });
        Ok(BoolArray::new(vortex_buffer::BitBuffer::from_iter(flags), arr.validity()?).into_array())
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.span_guard.take();
        let _ = self.pending_io.take();
    }
}
