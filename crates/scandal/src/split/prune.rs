//! Miri-sound `PinnedNodeFuture` and sans-IO `ZoneSource` + `Blueprint` pruning driver for `Splitter`.

use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::NumericalAggregateOpts;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_error::VortexResult;

use crate::compile::{Blueprint, FalsifyExpr, ZoneStats};
use crate::io::{IoScheduler, IoScope, IoSession};
use crate::plan::{AggRequest, FieldId, IoCx, StatExpr, StatOp, ZoneBounds, ZoneMask, ZoneSource};

struct TaskStorage<T: ?Sized + 'static, Arg> {
    owner: Arc<T>,
    arg: Arg,
    scheduler: Arc<IoScheduler>,
    scope: IoScope,
    session: IoSession,
}

struct InitAbortGuard<T: ?Sized + 'static, Arg> {
    io_cx: *mut IoCx<'static>,
    storage: *mut TaskStorage<T, Arg>,
}

impl<T: ?Sized + 'static, Arg> Drop for InitAbortGuard<T, Arg> {
    fn drop(&mut self) {
        if !self.io_cx.is_null() {
            // SAFETY: `self.io_cx` was allocated via `Box::into_raw` and no `BoxFuture` holds it.
            unsafe {
                drop(Box::from_raw(self.io_cx));
            }
            self.io_cx = std::ptr::null_mut();
        }
        if !self.storage.is_null() {
            // SAFETY: `self.io_cx` was dropped above, so zero borrows into `self.storage` remain.
            unsafe {
                drop(Box::from_raw(self.storage));
            }
            self.storage = std::ptr::null_mut();
        }
    }
}

/// Self-contained heap-pinned async plug-in task (`LazyNode::expand`, `ZoneSource::*`, `DeleteSource::*`).
///
/// Each `PinnedNodeFuture` owns its own heap-allocated `TaskStorage` (including an independent
/// `IoScope` and `IoSession` so concurrent frontier slots never alias `&mut IoSession`) and a
/// heap-allocated `IoCx`, torn down strictly in reverse borrow order (`fut` -> `io_cx` -> `storage`).
pub(crate) struct PinnedNodeFuture<
    T: Send + Sync + ?Sized + 'static,
    Arg: Send + Sync + 'static,
    Out: Send + 'static,
> {
    fut: Option<BoxFuture<'static, Out>>,
    io_cx: *mut IoCx<'static>,
    storage: *mut TaskStorage<T, Arg>,
}

// SAFETY: `T: Send + Sync`, `Arg: Send + Sync`, `BoxFuture<'static, Out>: Send`, and each instance
// uniquely owns its heap `IoCx` and `TaskStorage` (including its dedicated `IoSession` + `IoScope`).
unsafe impl<T: Send + Sync + ?Sized + 'static, Arg: Send + Sync + 'static, Out: Send + 'static> Send
    for PinnedNodeFuture<T, Arg, Out>
{
}

impl<
    T: Send + Sync + std::fmt::Debug + ?Sized + 'static,
    Arg: Send + Sync + 'static,
    Out: Send + 'static,
> std::fmt::Debug for PinnedNodeFuture<T, Arg, Out>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedNodeFuture")
            .field("active", &self.fut.is_some())
            .finish_non_exhaustive()
    }
}

impl<T: Send + Sync + ?Sized + 'static, Arg: Send + Sync + 'static, Out: Send + 'static>
    PinnedNodeFuture<T, Arg, Out>
{
    pub(crate) fn new<F>(owner: Arc<T>, arg: Arg, scheduler: &Arc<IoScheduler>, make_fut: F) -> Self
    where
        F: FnOnce(&'static T, &'static Arg, &'static mut IoCx<'static>) -> BoxFuture<'static, Out>,
    {
        let scope = scheduler.scope();
        let session = scheduler.session(&scope);
        let storage_ptr = Box::into_raw(Box::new(TaskStorage {
            owner,
            arg,
            scheduler: Arc::clone(scheduler),
            scope,
            session,
        }));
        let mut guard = InitAbortGuard {
            io_cx: std::ptr::null_mut(),
            storage: storage_ptr,
        };

        // SAFETY: `storage_ptr` is a valid, uniquely-owned heap allocation; the 5 field projections
        // below are pairwise disjoint (`owner`, `arg`, `scheduler`, `session`, `scope`) and never
        // move or retag until `Drop` runs *after* `fut` and `io_cx` are destroyed.
        let (owner_ref, arg_ref, sched_ref, sess_mut, scope_ref) = unsafe {
            (
                (*storage_ptr).owner.as_ref(),
                &(*storage_ptr).arg,
                &(*storage_ptr).scheduler,
                &mut (*storage_ptr).session,
                &(*storage_ptr).scope,
            )
        };

        let io_cx_ptr = Box::into_raw(Box::new(IoCx::new(sched_ref, sess_mut, Some(scope_ref))));
        guard.io_cx = io_cx_ptr;

        // SAFETY: `io_cx_ptr` is uniquely owned on the heap and outlives `fut`.
        let io_cx_mut: &'static mut IoCx<'static> = unsafe { &mut *io_cx_ptr };
        let fut = make_fut(owner_ref, arg_ref, io_cx_mut);

        // Disarm panic guard now that `Self` takes ownership of all three allocations.
        guard.io_cx = std::ptr::null_mut();
        guard.storage = std::ptr::null_mut();

        Self {
            fut: Some(fut),
            io_cx: io_cx_ptr,
            storage: storage_ptr,
        }
    }

    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Out> {
        let Some(fut) = self.fut.as_mut() else {
            return Poll::Pending;
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(out) => {
                self.teardown();
                Poll::Ready(out)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn teardown(&mut self) {
        // 1. Drop `BoxFuture` first while `io_cx` and `storage` are still live.
        self.fut = None;
        // 2. Drop `IoCx` second while `storage` (`scheduler`, `session`, `scope`) is still live.
        if !self.io_cx.is_null() {
            // SAFETY: `self.fut` was dropped in step 1, so no reference to `*self.io_cx` remains.
            unsafe {
                drop(Box::from_raw(self.io_cx));
            }
            self.io_cx = std::ptr::null_mut();
        }
        // 3. Drop `TaskStorage` last (`session` -> `scope` -> `scheduler` -> `arg` -> `owner`).
        if !self.storage.is_null() {
            // SAFETY: Both `self.fut` and `self.io_cx` were dropped above; zero borrows remain.
            unsafe {
                drop(Box::from_raw(self.storage));
            }
            self.storage = std::ptr::null_mut();
        }
    }
}

impl<T: Send + Sync + ?Sized + 'static, Arg: Send + Sync + 'static, Out: Send + 'static> Drop
    for PinnedNodeFuture<T, Arg, Out>
{
    fn drop(&mut self) {
        self.teardown();
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum AggQueryStep {
    Min,
    Max,
    Count,
}

#[derive(Debug)]
enum PrunePhase {
    EvalStatExpr {
        col_idx: usize,
        task: PinnedNodeFuture<dyn ZoneSource, StatExpr, VortexResult<ZoneMask>>,
    },
    EvalAggStats {
        col_idx: usize,
        step: AggQueryStep,
        task: PinnedNodeFuture<
            dyn ZoneSource,
            (AggRequest, ZoneMask),
            VortexResult<Vec<Option<Scalar>>>,
        >,
    },
}

/// Sans-IO state machine evaluating `Blueprint::conjuncts` against a `ZoneSource`.
#[derive(Debug)]
pub(crate) struct ZonedPruneDriver {
    zones: Arc<dyn ZoneSource>,
    root_dtype: DType,
    bounds: ZoneBounds,
    blueprint: Arc<Blueprint>,
    stat_cols: Vec<FieldId>,
    agg_cols: Vec<(FieldId, Option<DType>)>,
    live: Vec<bool>,
    col_mins: FxHashMap<FieldId, Vec<Option<Scalar>>>,
    col_maxs: FxHashMap<FieldId, Vec<Option<Scalar>>>,
    col_non_nulls: FxHashMap<FieldId, Vec<Option<u64>>>,
    phase: Option<PrunePhase>,
}

impl ZonedPruneDriver {
    pub(crate) fn start(
        zones: Arc<dyn ZoneSource>,
        root_dtype: DType,
        blueprint: Arc<Blueprint>,
        scheduler: &Arc<IoScheduler>,
    ) -> Self {
        let bounds = zones.zone_bounds();
        let nzones = bounds.len();
        let mut stat_cols = Vec::new();
        let mut agg_cols: Vec<(FieldId, Option<DType>)> = Vec::new();

        for c in &blueprint.conjuncts {
            if let Some(ids) = c.filter_cols.indices() {
                for &id in ids {
                    if !stat_cols.contains(&id) {
                        stat_cols.push(id);
                    }
                }
            }
            collect_falsify_cols(&c.falsify, &mut agg_cols);
        }

        let mut driver = Self {
            zones,
            root_dtype,
            bounds,
            blueprint,
            stat_cols,
            agg_cols,
            live: vec![true; nzones],
            col_mins: FxHashMap::default(),
            col_maxs: FxHashMap::default(),
            col_non_nulls: FxHashMap::default(),
            phase: None,
        };
        if nzones > 0 {
            driver.start_stat_or_agg(0, scheduler);
        }
        driver
    }

    pub(crate) fn num_zones(&self) -> usize {
        self.bounds.len()
    }

    /// Polls active `ZoneSource` futures; returns `Poll::Ready(Ok(Some(surviving_runs)))` when
    /// partial zones survive, `Poll::Ready(Ok(None))` when all zones survive unpruned, or
    /// `Poll::Ready(Ok(Some(vec![])))` when 100% of zones are pruned.
    pub(crate) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        scheduler: &Arc<IoScheduler>,
    ) -> Poll<VortexResult<Option<Vec<Range<u64>>>>> {
        let nzones = self.bounds.len();
        if nzones == 0 {
            return Poll::Ready(Ok(Some(Vec::new())));
        }

        loop {
            let Some(mut phase) = self.phase.take() else {
                return Poll::Ready(Ok(self.finalize_runs()));
            };

            match &mut phase {
                PrunePhase::EvalStatExpr { col_idx, task } => match task.poll(cx) {
                    Poll::Ready(Ok(mask)) => {
                        for (z, &is_live) in mask.live.iter().enumerate().take(nzones) {
                            if !is_live {
                                self.live[z] = false;
                            }
                        }
                        if self.live.iter().all(|&b| !b) {
                            return Poll::Ready(Ok(Some(Vec::new())));
                        }
                        let next_idx = *col_idx + 1;
                        self.start_stat_or_agg(next_idx, scheduler);
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => {
                        self.phase = Some(phase);
                        return Poll::Pending;
                    }
                },
                PrunePhase::EvalAggStats {
                    col_idx,
                    step,
                    task,
                } => match task.poll(cx) {
                    Poll::Ready(Ok(summaries)) => {
                        let (col, target_dt) = self.agg_cols[*col_idx].clone();
                        match *step {
                            AggQueryStep::Min => {
                                let vals = extract_scalars(&summaries, nzones, target_dt.as_ref());
                                self.col_mins.insert(col, vals);
                                self.start_agg_step(*col_idx, AggQueryStep::Max, scheduler);
                            }
                            AggQueryStep::Max => {
                                let vals = extract_scalars(&summaries, nzones, target_dt.as_ref());
                                self.col_maxs.insert(col, vals);
                                self.start_agg_step(*col_idx, AggQueryStep::Count, scheduler);
                            }
                            AggQueryStep::Count => {
                                let counts = extract_counts(&summaries, nzones);
                                self.col_non_nulls.insert(col, counts);
                                self.start_agg_col(*col_idx + 1, scheduler);
                            }
                        }
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => {
                        self.phase = Some(phase);
                        return Poll::Pending;
                    }
                },
            }
        }
    }

    fn start_stat_or_agg(&mut self, stat_idx: usize, scheduler: &Arc<IoScheduler>) {
        if let Some(&col) = self.stat_cols.get(stat_idx) {
            let expr = StatExpr {
                column: col,
                op: StatOp::Min,
            };
            let zones = Arc::clone(&self.zones);
            let task = PinnedNodeFuture::new(zones, expr, scheduler, |z, ex, io_cx| {
                z.eval_stat_expr(ex, io_cx)
            });
            self.phase = Some(PrunePhase::EvalStatExpr {
                col_idx: stat_idx,
                task,
            });
        } else {
            self.start_agg_col(0, scheduler);
        }
    }

    fn start_agg_col(&mut self, agg_idx: usize, scheduler: &Arc<IoScheduler>) {
        if agg_idx < self.agg_cols.len() {
            self.start_agg_step(agg_idx, AggQueryStep::Min, scheduler);
        } else {
            self.phase = None;
        }
    }

    fn start_agg_step(&mut self, agg_idx: usize, step: AggQueryStep, scheduler: &Arc<IoScheduler>) {
        let (col, ref fallback_dt) = self.agg_cols[agg_idx];
        let func = match step {
            AggQueryStep::Min => Min.bind(NumericalAggregateOpts::default()),
            AggQueryStep::Max => Max.bind(NumericalAggregateOpts::default()),
            AggQueryStep::Count => Count.bind(NumericalAggregateOpts::default()),
        };
        let req_opt = AggRequest::top_field(&self.root_dtype, col, func.clone())
            .ok()
            .or_else(|| {
                fallback_dt
                    .clone()
                    .filter(|_| col.0 == 0)
                    .map(|dt| AggRequest::root(dt, func))
            });
        let Some(req) = req_opt else {
            self.start_agg_col(agg_idx + 1, scheduler);
            return;
        };
        let mask = ZoneMask {
            live: self.live.clone(),
        };
        let zones = Arc::clone(&self.zones);
        let task = PinnedNodeFuture::new(zones, (req, mask), scheduler, |z, (rq, mk), io_cx| {
            z.eval_aggregate(rq, mk, io_cx)
        });
        self.phase = Some(PrunePhase::EvalAggStats {
            col_idx: agg_idx,
            step,
            task,
        });
    }

    fn finalize_runs(&mut self) -> Option<Vec<Range<u64>>> {
        let nzones = self.bounds.len();
        if !self.agg_cols.is_empty() {
            for z in 0..nzones {
                if !self.live[z] {
                    continue;
                }
                let Some(z_range) = self.bounds.range(z) else {
                    continue;
                };
                let z_rows = z_range.end.saturating_sub(z_range.start);
                let mut per_col: FxHashMap<FieldId, ZoneStats> = FxHashMap::default();
                for (col, target_dt) in &self.agg_cols {
                    let min = self
                        .col_mins
                        .get(col)
                        .and_then(|v| v.get(z))
                        .cloned()
                        .flatten()
                        .map(|s| ZoneStats::widen_min_zero(&s));
                    let max = self
                        .col_maxs
                        .get(col)
                        .and_then(|v| v.get(z))
                        .cloned()
                        .flatten()
                        .map(|s| ZoneStats::widen_max_zero(&s));
                    let non_null = self
                        .col_non_nulls
                        .get(col)
                        .and_then(|v| v.get(z))
                        .copied()
                        .flatten();
                    let null_count = non_null.filter(|&nn| nn <= z_rows).map(|nn| z_rows - nn);
                    // `ZoneSource::eval_aggregate` does not report `NaNCount`: leave `nan_count`
                    // as `None` for float columns (`R6`: `CompareMode::Float` `<`/`<=`/`>`/`>=`/`==`
                    // remains 100% sound after `±0.0` widening, while `TotalOrder` & `!=` safely abstain).
                    let nan_count = if target_dt.as_ref().is_some_and(DType::is_float) {
                        None
                    } else {
                        Some(0)
                    };
                    if min.is_some() || max.is_some() || null_count.is_some() {
                        per_col.insert(
                            *col,
                            ZoneStats {
                                min,
                                max,
                                null_count,
                                nan_count,
                                is_exact: true,
                            },
                        );
                    }
                }
                for c in &self.blueprint.conjuncts {
                    let mut zone_map: FxHashMap<FieldId, std::borrow::Cow<'_, ZoneStats>> =
                        FxHashMap::default();
                    if let Some(ids) = c.filter_cols.indices() {
                        for &fid in ids {
                            if let Some(st) = self.zones.zone_stats(z, fid) {
                                zone_map.insert(fid, st);
                            }
                        }
                    }
                    if c.falsify.eval(&|fid| {
                        zone_map
                            .get(&fid)
                            .map(AsRef::as_ref)
                            .or_else(|| per_col.get(&fid))
                    }) {
                        self.live[z] = false;
                        break;
                    }
                }
            }
        } else if !self.blueprint.conjuncts.is_empty() {
            for z in 0..nzones {
                if !self.live[z] {
                    continue;
                }
                for c in &self.blueprint.conjuncts {
                    let mut zone_map: FxHashMap<FieldId, std::borrow::Cow<'_, ZoneStats>> =
                        FxHashMap::default();
                    if let Some(ids) = c.filter_cols.indices() {
                        for &fid in ids {
                            if let Some(st) = self.zones.zone_stats(z, fid) {
                                zone_map.insert(fid, st);
                            }
                        }
                    }
                    if c.falsify.eval(&|fid| zone_map.get(&fid).map(AsRef::as_ref)) {
                        self.live[z] = false;
                        break;
                    }
                }
            }
        }

        if self.live.iter().all(|&b| b) {
            return None;
        }
        let mut runs: Vec<Range<u64>> = Vec::new();
        for (z, &is_live) in self.live.iter().enumerate() {
            if !is_live {
                continue;
            }
            if let Some(r) = self.bounds.range(z)
                && r.start < r.end
            {
                if let Some(last) = runs.last_mut()
                    && last.end == r.start
                {
                    last.end = r.end;
                } else {
                    runs.push(r);
                }
            }
        }
        Some(runs)
    }
}

fn collect_falsify_cols(expr: &FalsifyExpr, out: &mut Vec<(FieldId, Option<DType>)>) {
    match expr {
        FalsifyExpr::Never | FalsifyExpr::Always => {}
        FalsifyExpr::IsNull(col)
        | FalsifyExpr::IsNotNull(col)
        | FalsifyExpr::StartsWith { col, .. }
        | FalsifyExpr::EndsWith { col, .. }
        | FalsifyExpr::CustomScalar { col, .. } => {
            if !out.iter().any(|(c, _)| c == col) {
                out.push((*col, None));
            }
        }
        FalsifyExpr::ColCmp { lhs, rhs, .. } => {
            if !out.iter().any(|(c, _)| c == lhs) {
                out.push((*lhs, None));
            }
            if !out.iter().any(|(c, _)| c == rhs) {
                out.push((*rhs, None));
            }
        }
        FalsifyExpr::Compare { col, lit, .. } => {
            if let Some(entry) = out.iter_mut().find(|(c, _)| c == col) {
                if entry.1.is_none() {
                    entry.1 = Some(lit.dtype().clone());
                }
            } else {
                out.push((*col, Some(lit.dtype().clone())));
            }
        }
        FalsifyExpr::And(a, b) | FalsifyExpr::Or(a, b) => {
            collect_falsify_cols(a, out);
            collect_falsify_cols(b, out);
        }
    }
}

fn extract_scalars(
    summaries: &[Option<Scalar>],
    nzones: usize,
    target_dtype: Option<&DType>,
) -> Vec<Option<Scalar>> {
    if summaries.len() != nzones {
        return vec![None; nzones];
    }
    summaries
        .iter()
        .map(|s| match s {
            Some(sc) if !sc.is_null() => match target_dtype {
                Some(dt) => coerce_exact_summary_scalar(sc, dt),
                None => Some(sc.clone()),
            },
            _ => None,
        })
        .collect()
}

fn extract_counts(summaries: &[Option<Scalar>], nzones: usize) -> Vec<Option<u64>> {
    if summaries.len() != nzones {
        return vec![None; nzones];
    }
    summaries
        .iter()
        .map(|s| {
            s.as_ref()
                .and_then(|sc| sc.as_primitive_opt())
                .and_then(|p| p.as_::<u64>())
        })
        .collect()
}

/// Losslessly aligns `Summary::Scalar` (which `VortexFileZoneSource` and `ParquetZoneSource`
/// emit as exact `f64` for `|int| <= 2^53`) to `target_dtype` so `FalsifyExpr` compares matching `DType`s.
fn coerce_exact_summary_scalar(sc: &Scalar, target_dtype: &DType) -> Option<Scalar> {
    if sc.dtype() == target_dtype {
        return Some(sc.clone());
    }
    if sc.dtype().eq_ignore_nullability(target_dtype) {
        return sc.cast(target_dtype).ok();
    }
    let DType::Primitive(target_pt, target_null) = target_dtype else {
        return None;
    };
    let prim = sc.as_primitive_opt()?;
    let pv = prim.pvalue()?;

    if let PValue::F64(f) = pv {
        if !f.is_finite() {
            return None;
        }
        return match target_pt {
            PType::F64 => Some(Scalar::primitive(f, *target_null)),
            PType::F32 => {
                #[allow(clippy::cast_possible_truncation)]
                let f32_v = f as f32;
                (f64::from(f32_v) == f).then(|| Scalar::primitive(f32_v, *target_null))
            }
            PType::I8 | PType::I16 | PType::I32 | PType::I64 => {
                if f.fract() != 0.0 || f.abs() > ((1_u64 << 53) as f64) {
                    return None;
                }
                #[allow(clippy::cast_possible_truncation)]
                let vi = f as i64;
                match target_pt {
                    PType::I8 => i8::try_from(vi)
                        .ok()
                        .map(|v| Scalar::primitive(v, *target_null)),
                    PType::I16 => i16::try_from(vi)
                        .ok()
                        .map(|v| Scalar::primitive(v, *target_null)),
                    PType::I32 => i32::try_from(vi)
                        .ok()
                        .map(|v| Scalar::primitive(v, *target_null)),
                    PType::I64 => Some(Scalar::primitive(vi, *target_null)),
                    _ => None,
                }
            }
            PType::U8 | PType::U16 | PType::U32 | PType::U64 => {
                if f < 0.0 || f.fract() != 0.0 || f > ((1_u64 << 53) as f64) {
                    return None;
                }
                #[allow(clippy::cast_possible_truncation)]
                let vu = f as u64;
                match target_pt {
                    PType::U8 => u8::try_from(vu)
                        .ok()
                        .map(|v| Scalar::primitive(v, *target_null)),
                    PType::U16 => u16::try_from(vu)
                        .ok()
                        .map(|v| Scalar::primitive(v, *target_null)),
                    PType::U32 => u32::try_from(vu)
                        .ok()
                        .map(|v| Scalar::primitive(v, *target_null)),
                    PType::U64 => Some(Scalar::primitive(vu, *target_null)),
                    _ => None,
                }
            }
            _ => None,
        };
    }
    None
}
