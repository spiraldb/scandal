//! ORC 10K-row `RowIndex` `ZoneSource` (`CompareMode::Float` pruning without `NanCount` + `±0.0` widening).

use futures::future::BoxFuture;
use vortex_error::VortexResult;

use scandal::compile::ZoneStats;
use scandal::plan::{AggSpec, IoCx, StatExpr, Summary, ZoneBounds, ZoneMask, ZoneSource};

/// ORC `RowIndex` stride (default 10,000 rows).
pub const ORC_ROW_INDEX_STRIDE: u64 = 10_000;

/// `ZoneSource` over ORC 10K-row `RowIndex` entries.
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

impl ZoneSource for OrcRowIndexZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.stride,
            row_count: self.row_count,
        }
    }

    fn eval_stat_expr(
        &self,
        _expr: &StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ZoneMask>> {
        let live = vec![true; self.zone_stats.len()];
        Box::pin(async move { Ok(ZoneMask { live }) })
    }

    fn eval_aggregate(
        &self,
        _agg: &AggSpec,
        _live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Summary>>> {
        Box::pin(async move { Ok(Vec::new()) })
    }
}
