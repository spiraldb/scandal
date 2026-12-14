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
        if sliced.zone_partition().is_some() || sliced.row_domain() == field.row_domain() {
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

    fn requires_fine_zones(&self) -> bool {
        self.source.requires_fine_zones()
    }

    fn zone_ranking_hints(
        &self,
        request: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        // Only ask a warm source for its cuts. Remember them so a stack
        // of windows checks readiness once per level.
        if self.bounds.get().is_none() {
            self.source.zone_ranking_hints(request, &[0])?;
        }
        let local = self.zone_bounds();
        let bounds = self.source.zone_bounds();
        let first = bounds.overlapping(self.window.clone()).next()?;
        let parent: Vec<_> = zones.iter().map(|z| first.saturating_add(*z)).collect();
        let mut scores = self.source.zone_ranking_hints(request, &parent)?;
        if scores.len() != zones.len() {
            return None;
        }
        for ((score, &z), index) in scores.iter_mut().zip(zones).zip(parent) {
            // A bound still holds over a subrange. A count need not.
            if z >= local.len()
                || (matches!(request, MetadataRequest::Exact(_))
                    && bounds.zone_row_range(index).is_none_or(|span| {
                        span.start < self.window.start || span.end > self.window.end
                    }))
            {
                *score = None;
            }
        }
        Some(scores)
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
