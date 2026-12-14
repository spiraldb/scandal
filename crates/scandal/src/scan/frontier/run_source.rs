//! Physical work owns its coordinates. A zone is only a hint over those
//! coordinates. One zone may cover multiple children and vice versa.

use std::ops::Range;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_err};

use super::SubtreeContext;
use crate::compile::evidence::ZoneFacts;
use crate::plan::{PartitionSequence, Plan, RowSet, RowSpan, ZoneBounds, ZoneSource};
use crate::scan::SubtreeRanking;
use crate::scan::driver::SubtreeRank;

#[derive(Clone, Debug)]
pub(super) enum RunSource {
    Partitions(PartitionSequence),
    /// Only a terminal plan can be revisited by span. Never duplicate
    /// discovery, deletion, or index evaluation at each zone boundary.
    ZoneSpans {
        owner: Arc<Plan>,
        bounds: ZoneBounds,
    },
}

impl RunSource {
    pub(super) fn partition_span(&self, i: usize) -> VortexResult<RowSpan> {
        match self {
            Self::Partitions(seq) => seq.partition_span(i),
            Self::ZoneSpans { bounds, .. } => bounds
                .zone_row_range(i)
                .map(RowSpan::new)
                .ok_or_else(|| vortex_err!("No row span for ordinal {i}")),
        }
    }

    pub(super) fn locate(&self, row: u64) -> VortexResult<(usize, RowSpan)> {
        match self {
            Self::Partitions(seq) => seq.locate(row),
            Self::ZoneSpans { bounds, .. } => {
                let index = bounds
                    .overlapping(row..row.saturating_add(1))
                    .next()
                    .ok_or_else(|| vortex_err!("no window covers physical row {row}"))?;
                Ok((index, self.partition_span(index)?))
            }
        }
    }

    pub(super) fn estimated_parent_row_range(&self, i: usize) -> Range<u64> {
        match self {
            Self::Partitions(seq) => seq.estimated_parent_row_range(i),
            Self::ZoneSpans { bounds, .. } => bounds.zone_row_range(i).unwrap_or_default(),
        }
    }

    pub(super) fn children(&self) -> Option<&PartitionSequence> {
        match self {
            Self::Partitions(seq) => Some(seq),
            Self::ZoneSpans { .. } => None,
        }
    }
}

/// Advisory only. All claims still use the owner's validated positions.
#[derive(Debug)]
pub(super) struct ZoneRankingSource {
    source: RankingProvider,
    pub(super) bounds: ZoneBounds,
    pub(super) outer: Option<Arc<ZoneRankingSource>>,
}

#[derive(Debug)]
enum RankingProvider {
    Partition(Arc<dyn ZoneSource>),
    Column(Arc<dyn ZoneSource>),
    Cached(Arc<ZoneFacts>),
}

impl SubtreeContext {
    /// Hints flow through transparent wrappers in the same domain. A
    /// physical cursor consumes them once, before rebasing its children.
    pub(crate) fn offer_zone_ranking(
        &mut self,
        order: &SubtreeRanking,
        source: &Arc<dyn ZoneSource>,
        bounds: &ZoneBounds,
        rows: u64,
    ) {
        if bounds.len() >= 2 && rows / (bounds.len() as u64) >= order.min_zone_rows {
            self.zone_ranking = Some(Arc::new(ZoneRankingSource {
                source: RankingProvider::Partition(source.clone()),
                bounds: bounds.clone(),
                outer: self.zone_ranking.take(),
            }));
        }
    }
}

impl ZoneRankingSource {
    /// Prefer a warmed physical sort column. A ranked claim revisits its
    /// owner with a selection confined to one zone and must not rank again.
    pub(super) fn for_field(
        plan: &Plan,
        live: &RowSet,
        order: &SubtreeRanking,
    ) -> Option<Arc<Self>> {
        let request = order.bound_request();
        let Plan::Struct {
            fields,
            row_count: rows,
        } = plan
        else {
            return None;
        };
        let rows = *rows;
        let (source, bounds) = if let Some(facts) = fields.cached_field_facts(request.input()?) {
            facts.zone_ranking_hints(&request, facts.bounds(), &[0])?;
            let bounds = facts.bounds().clone();
            (RankingProvider::Cached(facts), bounds)
        } else {
            let column = plan.resident_column(request.input()?)?;
            let (_, source) = column.zone_partition()?;
            source.zone_ranking_hints(&request.on_field()?, &[0])?;
            (
                RankingProvider::Column(source.clone()),
                source.zone_bounds(),
            )
        };
        if bounds.len() < 2
            || rows / (bounds.len() as u64) < order.min_zone_rows
            || !bounds.covers(rows)
            || bounds.overlapping(live.bounds()?).len() < 2
        {
            return None;
        }
        Some(Arc::new(Self {
            source,
            bounds,
            outer: None,
        }))
    }

    pub(super) fn describes(&self, rows: u64) -> bool {
        self.bounds
            .zone_row_range(self.bounds.len() - 1)
            .is_some_and(|r| r.end == rows)
    }

    pub(super) fn order(
        &self,
        order: &SubtreeRanking,
        source: &RunSource,
        selected: Option<&RowSet>,
        indices: &[usize],
    ) -> Option<Vec<usize>> {
        // Bound both axes. A single subtree can cover millions of zones.
        // Count a shared boundary zone once even across sparse children.
        let mut zones = Vec::with_capacity(indices.len());
        let mut spans = Vec::with_capacity(indices.len());
        for &i in indices {
            let rows = source.estimated_parent_row_range(i);
            let overlap = self.bounds.overlapping(rows.clone());
            let mut start = zones.len();
            if overlap.len() <= (2 * SubtreeRanking::WINDOW - start) {
                for z in overlap {
                    if let Some(live) = selected {
                        let zone = self.bounds.zone_row_range(z)?;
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
        let ask = |req: &crate::plan::MetadataRequest| {
            match &self.source {
                RankingProvider::Partition(source) => source.zone_ranking_hints(req, &zones),
                RankingProvider::Column(source) => {
                    source.zone_ranking_hints(&req.on_field()?, &zones)
                }
                RankingProvider::Cached(facts) => {
                    facts.zone_ranking_hints(req, &self.bounds, &zones)
                }
            }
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
            (i, best.cloned().unwrap_or(SubtreeRank::Unknown))
        }))
    }
}
