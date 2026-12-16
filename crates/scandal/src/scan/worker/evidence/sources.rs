//! Collect adjacent capabilities before choosing work. Each zone mask
//! belongs to one partition. Additional partitions remain on the child.
use super::*;
use crate::plan::SecondaryIndex;
use std::convert::Infallible;
use vortex_array::expr::BoundExpression;

#[derive(Debug, Default)]
pub(in crate::scan::worker) struct Sources {
    pub(in crate::scan::worker) zones: Option<(Arc<dyn ZoneSource>, ZoneBounds)>,
    indexes: Vec<Arc<dyn SecondaryIndex>>,
}

impl Sources {
    pub(super) fn gather(plan: &Arc<Plan>, rows: u64) -> (Self, Arc<Plan>) {
        let Ok(sources) = Self::gather_with(plan, rows, |z| Ok::<_, Infallible>(z.zone_bounds()));
        sources
    }

    /// Only fixed partitions can be checked against the child in constant
    /// time. Keep ragged validation and any metadata decoding on compute.
    pub(in crate::scan::worker) fn known(plan: &Arc<Plan>, rows: u64) -> Option<(Self, Arc<Plan>)> {
        Self::gather_with(plan, rows, |z| match z.known_zone_bounds() {
            Some(bounds @ ZoneBounds::Fixed { .. }) => Ok(bounds),
            _ => Err(()),
        })
        .ok()
    }

    fn gather_with<E>(
        plan: &Arc<Plan>,
        rows: u64,
        bounds: impl Fn(&dyn ZoneSource) -> Result<ZoneBounds, E>,
    ) -> Result<(Self, Arc<Plan>), E> {
        let (indexes, data) = plan.detach_indexes();
        let mut child = &data;
        let mut sources = Self {
            zones: None,
            indexes,
        };
        while let Plan::Zoned { data, zones } = child.as_ref() {
            child = data;
            let Some(zones) = zones.partition(data) else {
                continue;
            };
            let bounds = bounds(zones.as_ref())?;
            if !bounds.is_empty() && bounds.covers(rows) {
                sources.zones = Some((zones.clone(), bounds));
                break;
            }
        }
        Ok((sources, child.clone()))
    }

    pub(in crate::scan::worker) fn available(&self) -> bool {
        self.zones.is_some() || !self.indexes.is_empty()
    }

    pub(super) fn has_indexes(&self) -> bool {
        !self.indexes.is_empty()
    }

    pub(super) fn bounds(&self) -> Option<&ZoneBounds> {
        self.zones.as_ref().map(|(_, bounds)| bounds)
    }

    pub(super) fn cost(&self, columns: &crate::plan::ColumnSelection) -> Option<EvidenceCost> {
        self.zones.as_ref()?.0.zone_stat_cost_for(columns)
    }

    pub(super) fn batch(&self, share: bool) -> Option<ProofBatch<'_>> {
        let (source, bounds) = self.zones.as_ref()?;
        Some(ProofBatch::new(source.as_ref(), bounds, share))
    }

    pub(super) fn lookup(
        &self,
        predicate: &BoundExpression,
        mut prepare: impl FnMut(&Arc<dyn SecondaryIndex>) -> Option<(EvidenceCost, IndexProbe)>,
    ) -> Option<(EvidenceCost, IndexProbe)> {
        self.indexes
            .iter()
            .filter_map(|source| {
                prepare(source).or_else(|| {
                    let cost = source.index_cost(predicate)?;
                    Some((cost, IndexProbe::Direct(source.clone(), predicate.clone())))
                })
            })
            .min_by_key(|(cost, _)| match cost {
                EvidenceCost::InMemory => None,
                EvidenceCost::RequiresIo { estimated_bytes } => Some(*estimated_bytes),
            })
    }
}
