//! ORC 10K-row `RowIndex` `ZoneSource` (`FloatOrder::Ieee754` pruning without `NanCount` + `±0.0` widening).

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_error::VortexResult;

use scandal::compile::ZoneStats;
use scandal::plan::{AggRequest, NodeIo, ZoneBounds, ZoneSelection, ZoneSource};

/// ORC `RowIndex` stride (default 10,000 rows).
pub const ORC_ROW_INDEX_STRIDE: u64 = 10_000;

fn is_float_scalar(s: &Scalar) -> bool {
    s.as_primitive_opt().is_some_and(|prim| {
        matches!(
            prim.pvalue(),
            Some(PValue::F16(_) | PValue::F32(_) | PValue::F64(_))
        )
    })
}

/// Evidence for one physical ORC column. Bind it to the column root.
/// Struct-level requests need a schema-aware source to identify their field.
#[derive(Debug)]
pub struct OrcRowIndexZoneSource {
    row_count: u64,
    stride: u64,
    zone_stats: Vec<ZoneStats>,
}

impl OrcRowIndexZoneSource {
    /// Creates a new `OrcRowIndexZoneSource`, widening `±0.0` and rejecting `NaN` bounds (`R6`).
    #[must_use]
    pub fn new(row_count: u64, stride: u64, zone_stats: Vec<ZoneStats>) -> Self {
        let sanitized = zone_stats
            .into_iter()
            .map(|mut st| {
                let has_nan_or_null_bound = st
                    .min
                    .as_ref()
                    .is_some_and(|s| s.is_null() || ZoneStats::is_nan_scalar(s))
                    || st
                        .max
                        .as_ref()
                        .is_some_and(|s| s.is_null() || ZoneStats::is_nan_scalar(s));
                if has_nan_or_null_bound {
                    st.min = None;
                    st.max = None;
                    st.is_exact = false;
                } else {
                    let widened_min = st.min.as_ref().map(ZoneStats::widen_min_zero);
                    let widened_max = st.max.as_ref().map(ZoneStats::widen_max_zero);
                    let is_flt = st.min.as_ref().is_some_and(is_float_scalar)
                        || st.max.as_ref().is_some_and(is_float_scalar);
                    if is_flt && (widened_min != st.min || widened_max != st.max) {
                        st.is_exact = false;
                    }
                    if !is_flt
                        && st.nan_count.is_none()
                        && (widened_min.is_some() || widened_max.is_some())
                    {
                        st.nan_count = Some(0);
                    }
                    st.min = widened_min;
                    st.max = widened_max;
                }
                st
            })
            .collect();
        Self {
            row_count,
            stride: stride.max(1),
            zone_stats: sanitized,
        }
    }

    /// Returns the `ZoneStats` for `zone_idx`.
    #[must_use]
    pub fn stats(&self, zone_idx: usize) -> Option<&ZoneStats> {
        self.zone_stats.get(zone_idx)
    }
}

impl ZoneSource for OrcRowIndexZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.stride,
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut NodeIo<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if !input.is_root() || input.dtype().is_struct() {
            return Box::pin(async { Ok(None) });
        }
        let bounds = self.zone_bounds();
        let n = bounds.len();
        let zones: Vec<Option<ZoneStats>> =
            (0..n).map(|z| self.zone_stats.get(z).cloned()).collect();
        let res = ZoneStats::bind_stat_array(&zones, &bounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneSelection,
        _io: &mut NodeIo<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let bounds = self.zone_bounds();
        if live_zones.zone_count() != bounds.len()
            || req
                .input
                .as_ref()
                .is_some_and(|input| !input.is_root() || input.dtype().is_struct())
        {
            let n = live_zones.selected_count();
            return Box::pin(async move { Ok(vec![None; n]) });
        }
        let mut out = Vec::with_capacity(live_zones.selected_count());
        for z in live_zones.ordinals() {
            let z_rows = bounds
                .zone_row_range(z)
                .map_or(0, |r| r.end.saturating_sub(r.start));
            out.push(req.try_satisfy_from_zone_stats(self.zone_stats.get(z), z_rows, None));
        }
        Box::pin(async move { Ok(out) })
    }
}
