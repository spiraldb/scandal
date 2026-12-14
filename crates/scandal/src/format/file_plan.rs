//! [`ExpandedFile`]: what a format's file node learns expanding itself, turned into the plan the
//! scan sees.

use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};

use super::{ExpansionRequest, ZonePruningCounters};
use crate::plan::{IoCx, LazyNode, Plan, ZoneBinding};

#[cfg(test)]
mod tests;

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
        io: &mut IoCx<'_>,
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
        let plan = node.expand(&counted, io).await?;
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

    /// Attach the format's file metadata only when lowering retained every physical
    /// row in file order. The format must establish that mapping from its own
    /// selection, never infer it from the row count. The extent check also guards
    /// against finer pruning during lowering, e.g. pages inside kept row groups.
    /// The provider must account for visibility rules stored in the file,
    /// declining exact answers where those rules invalidate them.
    #[must_use]
    pub fn with_file_zones(
        self,
        request: &ExpansionRequest,
        file: impl FnOnce() -> Arc<dyn LazyNode>,
    ) -> Self {
        if request.requirements().finest_zones.is_empty()
            || request.deletes().is_some()
            || self.static_zones_pruned != 0
            || self.dynamic_zones_pruned != 0
        {
            return self;
        }
        let provider = file();
        let Some(rows) = provider.row_domain().exact_rows() else {
            return self;
        };
        if self.plan.row_domain().exact_rows() != Some(rows)
            || provider.dtype() != self.plan.dtype()
        {
            return self;
        }
        Self {
            plan: ZoneBinding::resident(self.plan, provider),
            ..self
        }
    }

    /// Credit pruning to the request once, when handing the plan to the scan.
    #[must_use]
    pub fn into_plan(self, request: &ExpansionRequest) -> Arc<Plan> {
        request.record_pruned(self.static_zones_pruned, self.dynamic_zones_pruned);
        self.plan
    }
}
