//! A split may retain resident column facts but must discard whole-source
//! proofs and lookups. Acquire and clip only when a consumer asks for zones.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::compile::evidence::ZoneFacts;
use crate::plan::{BoundExpression, EvidenceCost, MetadataRequest, Plan, ZoneBounds, ZoneSource};

#[derive(Debug)]
pub(super) struct WindowedZones {
    source: Arc<dyn ZoneSource>,
    window: Range<u64>,
    rows: u64,
    bounds: OnceLock<ZoneBounds>,
}

impl WindowedZones {
    pub(super) fn attach(field: &Plan, sliced: Arc<Plan>, window: &Range<u64>) -> Arc<Plan> {
        let Some((data, source)) = field.zone_partition() else {
            return sliced;
        };
        let Some(rows) = data.row_domain().exact_rows() else {
            return sliced;
        };
        if sliced.row_domain() == field.row_domain() {
            return sliced;
        }
        match Self::clipped(Arc::clone(source), rows, window) {
            Some(zones) => Arc::new(Plan::zoned(sliced, zones)),
            None => sliced,
        }
    }

    pub(super) fn clipped(
        source: Arc<dyn ZoneSource>,
        rows: u64,
        window: &Range<u64>,
    ) -> Option<Arc<dyn ZoneSource>> {
        if window.end > rows || source.zone_stat_cost() != Some(EvidenceCost::InMemory) {
            return None;
        }
        Some(Arc::new(Self {
            source,
            window: window.clone(),
            rows,
            bounds: OnceLock::new(),
        }))
    }
}

impl ZoneSource for WindowedZones {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds
            .get_or_init(|| {
                let bounds = self.source.zone_bounds();
                if !bounds.covers(self.rows) {
                    return ZoneBounds::Ragged(Arc::from([]));
                }
                bounds.window(&self.window)
            })
            .clone()
    }

    fn zone_ranking_hints(
        &self,
        request: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        // Ask the source before touching bounds. A cold source must stay cold.
        self.source.zone_ranking_hints(request, &[0])?;
        let first = self
            .source
            .zone_bounds()
            .overlapping(self.window.clone())
            .next()?;
        let parent = zones
            .iter()
            .map(|z| first.checked_add(*z))
            .collect::<Option<Vec<_>>>()?;
        self.source.zone_ranking_hints(request, &parent)
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(facts) = self.source.resident_zone_facts(input)? else {
            return Ok(None);
        };
        if !facts.covers(&self.source.zone_bounds(), self.rows) {
            return Ok(None);
        }
        Ok(Some(Arc::new(facts.window(&self.window))))
    }
}
