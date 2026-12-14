//! A split may retain resident column facts but must discard whole-source
//! proofs and lookups. Acquire and clip only when a consumer asks for zones.

use std::ops::Range;
use std::sync::{Arc, OnceLock};

use vortex_error::VortexResult;

use crate::compile::evidence::ZoneFacts;
use crate::plan::{BoundExpression, EvidenceCost, Plan, ZoneBounds, ZoneSource};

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
        if window.end > rows
            || source.zone_stat_cost() != Some(EvidenceCost::InMemory)
            || sliced.row_domain() == field.row_domain()
        {
            return sliced;
        }
        Arc::new(Plan::zoned(
            sliced,
            Arc::new(Self {
                source: Arc::clone(source),
                window: window.clone(),
                rows,
                bounds: OnceLock::new(),
            }),
        ))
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
