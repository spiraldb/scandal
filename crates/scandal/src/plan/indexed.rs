//! `Plan::Indexed` sub-plan splitting helpers (Stage 2 pruning, projection, and aggregate views).

use std::sync::Arc;

use super::Plan;
use super::traits::EvidenceSource;

/// Helper for splitting `Plan::Indexed` into pruning, projection, and aggregate views.
#[derive(Debug, Default)]
pub struct IndexedSplit;

impl IndexedSplit {
    /// Pruning view: collects all `EvidenceSource`s attached to `Plan::Indexed` nodes in `plan`.
    #[must_use]
    pub fn pruning_evidence(plan: &Arc<Plan>) -> Vec<Arc<dyn EvidenceSource>> {
        let mut out = Vec::new();
        let mut current = plan;
        while let Plan::Indexed { data, evidence } = current.as_ref() {
            out.push(Arc::clone(evidence));
            current = data;
        }
        out
    }

    /// Projection view: strips outer `Plan::Indexed` wrappers to expose the underlying `data` plan.
    #[must_use]
    pub fn strip_evidence(plan: &Arc<Plan>) -> Arc<Plan> {
        let mut current = Arc::clone(plan);
        while let Plan::Indexed { data, .. } = current.as_ref() {
            current = Arc::clone(data);
        }
        current
    }

    /// Aggregate view: returns both the extracted `EvidenceSource`s and the underlying `data` plan.
    #[must_use]
    pub fn split_for_aggregate(plan: &Arc<Plan>) -> (Vec<Arc<dyn EvidenceSource>>, Arc<Plan>) {
        (Self::pruning_evidence(plan), Self::strip_evidence(plan))
    }
}
