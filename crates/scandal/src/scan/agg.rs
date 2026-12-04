//! Zero-I/O pushdown aggregate execution (`COUNT(*)`, `MIN`/`MAX`, `SUM`, `FIRST`/`LAST`)
//! with automatic per-zone fallback to decoded-batch folding and cross-worker merge.

use std::task::{Context, Poll};

use vortex_array::ArrayRef;
use vortex_array::arrays::Struct;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::compile::{AggKind, AggregateFnProperties, CustomAggAccumulator, ZoneStats};
use crate::morsel::{FirstLastAccumulator, MinMaxAccumulator, SumAccumulator};
use crate::plan::{
    AggOp, AggSpec, FieldId, IoCx, RowSpace, Summary, ZoneBounds, ZoneMask, ZoneSource,
};

fn scalar_to_f64(s: &Scalar) -> Option<f64> {
    let p = s.as_primitive_opt()?;
    p.as_::<f64>()
        .or_else(|| p.as_::<f32>().map(f64::from))
        .or_else(|| p.as_::<i64>().map(|v| v as f64))
        .or_else(|| p.as_::<i32>().map(f64::from))
        .or_else(|| p.as_::<u64>().map(|v| v as f64))
        .or_else(|| p.as_::<u32>().map(f64::from))
}

/// Per-aggregate accumulator slot for a scan worker.
#[derive(Clone, Debug)]
pub enum ScanAggSlot {
    CountStar(u64),
    MinMax(MinMaxAccumulator),
    Sum { acc: SumAccumulator, is_i64: bool },
    FirstLast(FirstLastAccumulator),
    Custom(Box<dyn CustomAggAccumulator>),
}

/// Worker-local aggregate state across all `Blueprint::aggregates`.
#[derive(Clone, Debug, Default)]
pub struct ScanAggState {
    pub slots: Vec<ScanAggSlot>,
}

impl ScanAggState {
    /// Initializes empty accumulators for `specs`.
    #[must_use]
    pub fn new(specs: &[AggKind]) -> Self {
        let slots = specs
            .iter()
            .map(|spec| match spec {
                AggKind::CountStar => ScanAggSlot::CountStar(0),
                AggKind::Min { order, .. } => {
                    ScanAggSlot::MinMax(MinMaxAccumulator::new(true, *order))
                }
                AggKind::Max { order, .. } => {
                    ScanAggSlot::MinMax(MinMaxAccumulator::new(false, *order))
                }
                AggKind::Sum {
                    accum_type,
                    overflow,
                    empty,
                    nan_policy,
                    ..
                } => {
                    let is_i64 = accum_type.is_int();
                    ScanAggSlot::Sum {
                        acc: SumAccumulator::new(*overflow, *empty, *nan_policy, is_i64),
                        is_i64,
                    }
                }
                AggKind::First { .. } => ScanAggSlot::FirstLast(FirstLastAccumulator::new(true)),
                AggKind::Last { .. } => ScanAggSlot::FirstLast(FirstLastAccumulator::new(false)),
                AggKind::GroupBy { .. } => ScanAggSlot::CountStar(0),
                AggKind::Custom { func, .. } => ScanAggSlot::Custom(func.create_accumulator()),
            })
            .collect();
        Self { slots }
    }

    /// Returns `true` iff 0-I/O `ZoneSource::eval_aggregate` pushdown is sound (`R8`).
    ///
    /// `RowSpace::Sparse` MUST NEVER run 0-I/O `COUNT(*)` or unverified zone summaries.
    #[must_use]
    pub const fn can_pushdown(row_space: RowSpace, all_conjuncts_satisfied: bool) -> bool {
        matches!(row_space, RowSpace::Dense) && all_conjuncts_satisfied
    }

    /// Converts an `AggKind` into a plan-level `AggSpec` for `ZoneSource::eval_aggregate`.
    #[must_use]
    pub fn to_agg_spec(kind: &AggKind) -> Option<AggSpec> {
        match kind {
            AggKind::CountStar => Some(AggSpec {
                column: None,
                op: AggOp::Count,
            }),
            AggKind::Min { col, .. } => Some(AggSpec {
                column: Some(*col),
                op: AggOp::Min,
            }),
            AggKind::Max { col, .. } => Some(AggSpec {
                column: Some(*col),
                op: AggOp::Max,
            }),
            AggKind::Sum { col, .. } => Some(AggSpec {
                column: Some(*col),
                op: AggOp::Sum,
            }),
            AggKind::First { .. }
            | AggKind::Last { .. }
            | AggKind::GroupBy { .. }
            | AggKind::Custom { .. } => None,
        }
    }

    /// Queries `(Min, Max, Count)` zone summaries from `zones` and invokes
    /// [`AggregateFnProperties::can_answer_from_stats`] per live zone.
    pub fn eval_custom_zone_summaries(
        zones: &dyn ZoneSource,
        func: &dyn AggregateFnProperties,
        col: FieldId,
        bounds: &ZoneBounds,
        live_mask: &ZoneMask,
        io_cx: &mut IoCx<'_>,
        cx: &mut Context<'_>,
    ) -> Option<Vec<Summary>> {
        let nzones = bounds.len();
        let mut poll_op = |op: AggOp| -> Option<Vec<Summary>> {
            let spec = AggSpec {
                column: Some(col),
                op,
            };
            let mut fut = zones.eval_aggregate(&spec, live_mask, io_cx);
            match fut.as_mut().poll(cx) {
                Poll::Ready(Ok(s)) if s.len() == nzones => Some(s),
                _ => None,
            }
        };
        let mins = poll_op(AggOp::Min);
        let maxs = poll_op(AggOp::Max);
        let cnts = poll_op(AggOp::Count);

        let mut out = Vec::with_capacity(nzones);
        for z in 0..nzones {
            if !live_mask.live.get(z).copied().unwrap_or(false) {
                out.push(Summary::ExactCount(0));
                continue;
            }
            let z_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
            let min = mins.as_ref().and_then(|v| match v.get(z) {
                Some(Summary::Scalar(s)) => Some(s.clone()),
                _ => None,
            });
            let max = maxs.as_ref().and_then(|v| match v.get(z) {
                Some(Summary::Scalar(s)) => Some(s.clone()),
                _ => None,
            });
            let null_count = cnts.as_ref().and_then(|v| match v.get(z) {
                Some(Summary::ExactCount(nn)) => z_rows.checked_sub(*nn),
                _ => None,
            });
            let exact_nan_free = min.is_some() || max.is_some() || null_count == Some(z_rows);
            let z_stats = ZoneStats {
                min,
                max,
                null_count,
                nan_count: if exact_nan_free { Some(0) } else { None },
                is_exact: exact_nan_free,
            };
            out.push(func.can_answer_from_stats(&z_stats, z_rows));
        }
        Some(out)
    }

    /// Returns `true` if `fold_summary(idx, summary)` will succeed without fallback.
    #[must_use]
    pub fn can_fold_summary(&self, idx: usize, summary: &Summary) -> bool {
        let Some(slot) = self.slots.get(idx) else {
            return false;
        };
        match (slot, summary) {
            (ScanAggSlot::CountStar(_), Summary::ExactCount(_)) => true,
            (ScanAggSlot::MinMax(_), Summary::Scalar(s)) => {
                s.as_primitive_opt().and_then(|p| p.as_::<f64>()).is_some()
            }
            (ScanAggSlot::Sum { is_i64, .. }, Summary::Scalar(s)) => {
                if *is_i64 {
                    s.as_primitive_opt().and_then(|p| p.as_::<i64>()).is_some()
                } else {
                    s.as_primitive_opt().and_then(|p| p.as_::<f64>()).is_some()
                }
            }
            (ScanAggSlot::Custom(acc), s) => acc.can_fold_summary(s),
            _ => false,
        }
    }

    /// Attempts to fold a zone `Summary` directly with 0 leaf I/O.
    /// Returns `false` when `Summary::Fallback` is returned (caller must decode that zone).
    pub fn fold_summary(&mut self, idx: usize, summary: &Summary) -> bool {
        let Some(slot) = self.slots.get_mut(idx) else {
            return false;
        };
        match (slot, summary) {
            (ScanAggSlot::CountStar(total), Summary::ExactCount(n)) => {
                *total = total.saturating_add(*n);
                true
            }
            (ScanAggSlot::MinMax(acc), Summary::Scalar(s)) => {
                if let Some(v) = s.as_primitive_opt().and_then(|p| p.as_::<f64>()) {
                    acc.push_f64(v);
                    true
                } else {
                    false
                }
            }
            (ScanAggSlot::Sum { acc, is_i64 }, Summary::Scalar(s)) => {
                if *is_i64 {
                    if let Some(v) = s.as_primitive_opt().and_then(|p| p.as_::<i64>()) {
                        acc.push_i64(v);
                        return true;
                    }
                } else if let Some(v) = s.as_primitive_opt().and_then(|p| p.as_::<f64>()) {
                    acc.push_f64(v);
                    return true;
                }
                false
            }
            (ScanAggSlot::Custom(acc), s) => acc.fold_summary(s),
            _ => false,
        }
    }

    /// Folds a decoded `StructArray` (or single-column leaf) batch into all accumulators.
    pub fn fold_batch(
        &mut self,
        arr: &ArrayRef,
        specs: &[AggKind],
        project_cols: &crate::plan::ColMask,
        row_offset: u64,
    ) -> VortexResult<()> {
        let n = u64::try_from(arr.len()).unwrap_or(u64::MAX);
        let st = arr.as_opt::<Struct>();
        let mut ctx = vortex_array::ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let resolve_field = |col: crate::plan::FieldId| -> Option<&ArrayRef> {
            if let Some(ref st) = st {
                let slot = project_cols
                    .indices()
                    .and_then(|ids| ids.binary_search(&col).ok())
                    .unwrap_or(col.0);
                st.unmasked_field_opt(slot)
            } else if col.0 == 0 {
                Some(arr)
            } else {
                None
            }
        };
        for (slot, spec) in self.slots.iter_mut().zip(specs) {
            match (slot, spec) {
                (ScanAggSlot::CountStar(total), AggKind::CountStar) => {
                    *total = total.saturating_add(n);
                }
                (ScanAggSlot::MinMax(acc), AggKind::Min { col, .. } | AggKind::Max { col, .. }) => {
                    if let Some(field) = resolve_field(*col) {
                        for r in 0..field.len() {
                            if let Ok(s) = field.execute_scalar(r, &mut ctx)
                                && let Some(v) = scalar_to_f64(&s)
                            {
                                acc.push_f64(v);
                            }
                        }
                    }
                }
                (ScanAggSlot::Sum { acc, is_i64 }, AggKind::Sum { col, .. }) => {
                    if let Some(field) = resolve_field(*col) {
                        for r in 0..field.len() {
                            if let Ok(s) = field.execute_scalar(r, &mut ctx) {
                                if *is_i64 {
                                    if let Some(v) =
                                        s.as_primitive_opt().and_then(|p| p.as_::<i64>())
                                    {
                                        acc.push_i64(v);
                                    }
                                } else if let Some(v) =
                                    s.as_primitive_opt().and_then(|p| p.as_::<f64>())
                                {
                                    acc.push_f64(v);
                                }
                            }
                        }
                    }
                }
                (ScanAggSlot::FirstLast(acc), AggKind::First { col } | AggKind::Last { col }) => {
                    if let Some(field) = resolve_field(*col) {
                        for r in 0..field.len() {
                            if let Ok(s) = field.execute_scalar(r, &mut ctx) {
                                acc.push(
                                    row_offset.saturating_add(u64::try_from(r).unwrap_or(0)),
                                    s,
                                );
                            }
                        }
                    }
                }
                (ScanAggSlot::Custom(acc), AggKind::Custom { col, .. }) => {
                    if let Some(field) = resolve_field(*col) {
                        acc.update_batch(field)?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Commutatively merges `other` into `self` across workers.
    pub fn merge(&mut self, other: &Self) {
        for (dst, src) in self.slots.iter_mut().zip(&other.slots) {
            match (dst, src) {
                (ScanAggSlot::CountStar(a), ScanAggSlot::CountStar(b)) => {
                    *a = a.saturating_add(*b);
                }
                (ScanAggSlot::MinMax(a), ScanAggSlot::MinMax(b)) => a.merge(b),
                (ScanAggSlot::Sum { acc: a, .. }, ScanAggSlot::Sum { acc: b, .. }) => a.merge(b),
                (ScanAggSlot::FirstLast(a), ScanAggSlot::FirstLast(b)) => a.merge(b.clone()),
                (ScanAggSlot::Custom(a), ScanAggSlot::Custom(b)) => a.merge(b.as_ref()),
                _ => {}
            }
        }
    }

    /// Finalizes all accumulators into output `Scalar`s.
    #[must_use]
    pub fn finish(self) -> Vec<Scalar> {
        self.slots
            .into_iter()
            .map(|slot| match slot {
                ScanAggSlot::CountStar(n) => Scalar::from(n),
                ScanAggSlot::MinMax(acc) => acc.finish().into(),
                ScanAggSlot::Sum { acc, is_i64 } => {
                    if is_i64 {
                        match acc.finish_i64() {
                            crate::morsel::SumResult::Value(v) => i64::try_from(v)
                                .map(Scalar::from)
                                .unwrap_or_else(|_| Scalar::null(DType::Null)),
                            _ => Scalar::null(DType::Null),
                        }
                    } else {
                        acc.finish_f64().into()
                    }
                }
                ScanAggSlot::FirstLast(acc) => acc
                    .finish()
                    .map(|(_, s)| s)
                    .unwrap_or_else(|| Scalar::null(DType::Null)),
                ScanAggSlot::Custom(acc) => acc.evaluate(),
            })
            .collect()
    }
}
