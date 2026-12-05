//! ORC 10K-row `RowIndex` `EvidenceSource` (`FloatOrder::Ieee754` pruning without `NanCount` + `±0.0` widening).

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use scandal::compile::ZoneStats;
use scandal::plan::{AggRequest, EvidenceSource, FieldMaskOps, IoCx, ZoneBounds, ZoneMask};

/// ORC `RowIndex` stride (default 10,000 rows).
pub const ORC_ROW_INDEX_STRIDE: u64 = 10_000;

/// `EvidenceSource` over ORC 10K-row `RowIndex` entries.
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
                st.min = st.min.map(|s| ZoneStats::widen_min_zero(&s));
                st.max = st.max.map(|s| ZoneStats::widen_max_zero(&s));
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

impl EvidenceSource for OrcRowIndexZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.stride,
            row_count: self.row_count,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        if !FieldMaskOps::pure_field_path(input).is_some_and(|fp| fp.parts().len() <= 1) {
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
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let bounds = self.zone_bounds();
        let n = bounds.len();
        let req = req.clone();
        let col_dt = req.input.as_ref().map(BoundExpression::dtype).cloned();
        let live = live_zones.live.clone();
        let mut out = Vec::with_capacity(n);
        for z in 0..n {
            if !live.get(z).copied().unwrap_or(false) {
                out.push(None);
                continue;
            }
            let z_rows = bounds.range(z).map_or(0, |r| r.end.saturating_sub(r.start));
            out.push(req.try_satisfy_from_zone_stats(
                self.zone_stats.get(z),
                z_rows,
                col_dt.as_ref(),
            ));
        }
        Box::pin(async move { Ok(out) })
    }
}
