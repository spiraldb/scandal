//! Collect adjacent capabilities before choosing work. Each zone mask
//! belongs to one partition. Additional partitions remain on the child.
use super::*;
use crate::plan::SecondaryIndex;
use vortex_array::expr::BoundExpression;

#[derive(Debug, Default)]
pub(in crate::scan::worker) struct Sources {
    pub(in crate::scan::worker) zones: Option<(Arc<dyn ZoneSource>, ZoneBounds)>,
    indexes: Vec<Arc<dyn SecondaryIndex>>,
}

impl Sources {
    pub(in crate::scan::worker) fn gather(
        plan: &Arc<Plan>,
        rows: Option<u64>,
    ) -> (Self, Arc<Plan>) {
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
            let bounds = zones.zone_bounds();
            if !bounds.is_empty() && rows.is_some_and(|count| bounds.covers(count)) {
                sources.zones = Some((zones.clone(), bounds));
                break;
            }
        }
        (sources, child.clone())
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

    pub(super) fn cost(&self) -> Option<EvidenceCost> {
        self.zones.as_ref()?.0.zone_stat_cost()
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
