//! `Plan::Zoned` sub-plan splitting helpers (Stage 2 pruning, projection, and aggregate views).

use std::sync::Arc;

use super::Plan;
use super::traits::ZoneSource;

/// Helper for splitting `Plan::Zoned` into pruning, projection, and aggregate views.
#[derive(Debug, Default)]
pub struct ZonedSplit;

impl ZonedSplit {
    /// Pruning view: collects all `ZoneSource`s attached to `Plan::Zoned` nodes in `plan`.
    #[must_use]
    pub fn pruning_zones(plan: &Arc<Plan>) -> Vec<Arc<dyn ZoneSource>> {
        let mut out = Vec::new();
        let mut current = plan;
        while let Plan::Zoned { data, zones } = current.as_ref() {
            out.push(Arc::clone(zones));
            current = data;
        }
        out
    }

    /// Projection view: strips outer `Plan::Zoned` wrappers to expose the underlying `data` plan.
    #[must_use]
    pub fn strip_zones(plan: &Arc<Plan>) -> Arc<Plan> {
        let mut current = Arc::clone(plan);
        while let Plan::Zoned { data, .. } = current.as_ref() {
            current = Arc::clone(data);
        }
        current
    }

    /// Aggregate view: returns both the extracted `ZoneSource`s and the underlying `data` plan.
    #[must_use]
    pub fn split_for_aggregate(plan: &Arc<Plan>) -> (Vec<Arc<dyn ZoneSource>>, Arc<Plan>) {
        (Self::pruning_zones(plan), Self::strip_zones(plan))
    }
}
