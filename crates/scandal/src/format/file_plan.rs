//! [`ExpandedFile`]: what a format's file node learns expanding itself, turned into the plan the
//! scan sees.

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};

use super::{ExpansionRequest, ZonePruningCounters};
use crate::plan::{IoContext, LazyNode, Plan};

/// A file's expanded plan and what expanding it learned.
#[derive(Clone, Debug)]
pub struct ExpandedFile {
    /// The plan to scan.
    pub plan: Arc<Plan>,
    /// Zones the request's static conjuncts pruned, for scan telemetry.
    pub static_zones_pruned: u64,
    /// Zones the request's dynamic conjuncts pruned beyond what the static ones pruned.
    pub dynamic_zones_pruned: u64,
}

impl ExpandedFile {
    /// A plan that pruned nothing.
    #[must_use]
    pub const fn new(plan: Arc<Plan>) -> Self {
        Self {
            plan,
            static_zones_pruned: 0,
            dynamic_zones_pruned: 0,
        }
    }

    /// Collect this expansion's local pruning counts. Only [Self::into_plan]
    /// credits them to the requesting execution.
    pub async fn expand(
        node: &dyn LazyNode,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        request.validate_delete_support(node)?;
        let expected = if request.requires_positions() {
            let Some(rows) = node.row_domain().exact_rows() else {
                vortex_bail!("positional expansion requires exact physical rows");
            };
            Some(rows)
        } else {
            None
        };
        let pruned = Arc::new(ZonePruningCounters::default());
        let counted = request.clone().with_pruned(Arc::clone(&pruned));
        let plan = counted.expand_checked(node, io).await?;
        if let Some(rows) = expected {
            plan.row_domain().check_extent(rows)?;
        }
        let (static_zones_pruned, dynamic_zones_pruned) =
            (pruned.static_zones(), pruned.dynamic_zones());
        Ok(Self {
            plan,
            static_zones_pruned,
            dynamic_zones_pruned,
        })
    }

    /// Credit pruning to the request once, when handing the plan to the scan.
    #[must_use]
    pub fn into_plan(self, request: &ExpansionRequest) -> Arc<Plan> {
        request.record_pruned(self.static_zones_pruned, self.dynamic_zones_pruned);
        self.plan
    }
}
