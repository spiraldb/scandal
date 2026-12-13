//! Physical work owns its coordinates. A zone is only a hint over those
//! coordinates. One zone may cover multiple children and vice versa.

use std::ops::Range;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_err};

use super::RegionContext;
use crate::plan::{EvidenceSource, Plan, RowSequence, RowSet, RowSpan, ZoneBounds};
use crate::scan::PriorityOrder;
use crate::scan::driver::Rank;

#[derive(Clone, Debug)]
pub(super) enum Visits {
    Children(RowSequence),
    /// Only a terminal plan can be revisited by span. Never duplicate
    /// discovery, deletion, or index evaluation at each zone boundary.
    Spans {
        owner: Arc<Plan>,
        bounds: ZoneBounds,
    },
}

impl Visits {
    pub(super) fn partition_span(&self, i: usize) -> VortexResult<RowSpan> {
        match self {
            Self::Children(seq) => seq.partition_span(i),
            Self::Spans { bounds, .. } => bounds
                .range(i)
                .map(RowSpan::new)
                .ok_or_else(|| vortex_err!("No row span for visit {i}")),
        }
    }

    pub(super) fn locate(&self, row: u64) -> VortexResult<(usize, RowSpan)> {
        match self {
            Self::Children(seq) => seq.locate(row),
            Self::Spans { bounds, .. } => {
                let index = bounds
                    .overlapping(row..row.saturating_add(1))
                    .next()
                    .ok_or_else(|| vortex_err!("no window covers physical row {row}"))?;
                Ok((index, self.partition_span(index)?))
            }
        }
    }

    pub(super) fn scheduling_range(&self, i: usize) -> Range<u64> {
        match self {
            Self::Children(seq) => seq.scheduling_range(i),
            Self::Spans { bounds, .. } => bounds.range(i).unwrap_or_default(),
        }
    }

    pub(super) fn children(&self) -> Option<&RowSequence> {
        match self {
            Self::Children(seq) => Some(seq),
            Self::Spans { .. } => None,
        }
    }
}

/// Advisory only. All claims still use the owner's validated positions.
#[derive(Debug)]
pub(super) struct ZoneHints {
    pub(super) source: Arc<dyn EvidenceSource>,
    pub(super) bounds: ZoneBounds,
    pub(super) outer: Option<Arc<ZoneHints>>,
}

impl RegionContext {
    /// Hints flow through transparent wrappers in the same domain. A
    /// physical cursor consumes them once, before rebasing its children.
    pub(crate) fn offer_order(
        &mut self,
        order: &PriorityOrder,
        source: &Arc<dyn EvidenceSource>,
        bounds: &ZoneBounds,
        rows: u64,
    ) {
        if bounds.len() >= 2 && rows / (bounds.len() as u64) >= order.min_zone_rows {
            self.hints = Some(Arc::new(ZoneHints {
                source: source.clone(),
                bounds: bounds.clone(),
                outer: self.hints.take(),
            }));
        }
    }
}

impl ZoneHints {
    pub(super) fn describes(&self, rows: u64) -> bool {
        self.bounds
            .range(self.bounds.len() - 1)
            .is_some_and(|r| r.end == rows)
    }

    pub(super) fn order(
        &self,
        order: &PriorityOrder,
        visits: &Visits,
        selected: Option<&RowSet>,
        indices: &[usize],
    ) -> Option<Vec<usize>> {
        // Bound both axes. A single visit can cover millions of zones.
        // Count a shared boundary zone once even across sparse children.
        let mut zones = Vec::with_capacity(indices.len());
        let mut spans = Vec::with_capacity(indices.len());
        for &i in indices {
            let rows = visits.scheduling_range(i);
            let overlap = self.bounds.overlapping(rows.clone());
            let mut start = zones.len();
            if overlap.len() <= (2 * PriorityOrder::WINDOW - start) {
                for z in overlap {
                    if let Some(live) = selected {
                        let zone = self.bounds.range(z)?;
                        if !live.overlaps_range(rows.start.max(zone.start)..rows.end.min(zone.end))
                        {
                            continue;
                        }
                    }
                    if zones.last() == Some(&z) {
                        start -= 1;
                    } else {
                        zones.push(z);
                    }
                }
            }
            spans.push(start..zones.len());
        }
        if zones.is_empty() {
            return None;
        }
        let ask = |req: &_| {
            self.source
                .visit_bounds(req, &zones)
                .filter(|v| v.len() == zones.len())
        };
        let bounds = ask(&order.bound_request());
        let nulls = order.null_request().as_ref().and_then(ask);
        if bounds.is_none() && nulls.is_none() {
            return None;
        }
        let mut bounds = bounds.unwrap_or_default().into_iter();
        let scores: Vec<_> = (0..zones.len())
            .map(|i| {
                order.key(
                    bounds.next().flatten(),
                    nulls.as_ref().and_then(|v| v[i].as_ref()),
                )
            })
            .collect();
        order.ordered(indices.iter().copied().zip(spans).map(|(i, span)| {
            let best = scores[span].iter().min_by(|a, b| order.compare(a, b));
            (i, best.cloned().unwrap_or(Rank::Unknown))
        }))
    }
}
