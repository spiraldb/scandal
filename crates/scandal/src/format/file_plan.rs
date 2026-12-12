//! [`FilePlan`]: what a format's file node learns expanding itself, turned into the plan the
//! scan sees.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{PrunedZones, ScanRequest, ZoneAnswers, ZoneGrain};
use crate::plan::{AggRequest, FieldId, IoCx, LazyNode, Plan};

/// A file's expanded plan and what expanding it learned.
#[derive(Clone, Debug)]
pub struct FilePlan {
    /// The plan to scan.
    pub plan: Arc<Plan>,
    /// Zones the request's static conjuncts pruned, for scan telemetry.
    pub static_zones_pruned: u64,
    /// Zones the request's dynamic conjuncts pruned beyond what the static ones pruned.
    pub dynamic_zones_pruned: u64,
}

impl FilePlan {
    /// A plan that pruned nothing.
    #[must_use]
    pub const fn new(plan: Arc<Plan>) -> Self {
        Self {
            plan,
            static_zones_pruned: 0,
            dynamic_zones_pruned: 0,
        }
    }

    /// Expands `node` for `request`, collecting what it pruned (and crediting it to the
    /// request's own counter too): for a caller that wants the counts of one expansion.
    pub async fn expand(
        node: &dyn LazyNode,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let pruned = Arc::new(PrunedZones::default());
        let counted = request.clone().with_pruned(Arc::clone(&pruned));
        let plan = node.expand(&counted, io).await?;
        let (static_zones_pruned, dynamic_zones_pruned) =
            (pruned.static_zones(), pruned.dynamic_zones());
        request.record_pruned(static_zones_pruned, dynamic_zones_pruned);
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
    #[must_use]
    pub fn with_file_zones(
        mut self,
        request: &ScanRequest,
        file: impl FnOnce() -> Arc<dyn LazyNode>,
    ) -> Self {
        if request.needs.finest_zones.is_empty()
            || request.deletes.is_some()
            || !self.plan.has_exact_row_count()
        {
            return self;
        }
        let zones = file();
        if zones.has_exact_row_count()
            && zones.row_count() == self.plan.row_count()
            && zones.dtype() == self.plan.dtype()
        {
            self.plan = Arc::new(Plan::Lazy(Arc::new(ZonedPlan {
                plan: self.plan,
                zones,
            })));
        }
        self
    }

    /// Credit pruning to the request once, when handing the plan to the scan.
    #[must_use]
    pub fn into_plan(self, request: &ScanRequest) -> Arc<Plan> {
        request.record_pruned(self.static_zones_pruned, self.dynamic_zones_pruned);
        self.plan
    }
}

/// An expanded plan with the node that answers its zone questions.
#[derive(Debug)]
struct ZonedPlan {
    plan: Arc<Plan>,
    zones: Arc<dyn LazyNode>,
}

impl LazyNode for ZonedPlan {
    fn has_exact_row_count(&self) -> bool {
        self.plan.has_exact_row_count()
    }

    fn row_count(&self) -> u64 {
        self.plan.row_count()
    }

    fn dtype(&self) -> &DType {
        self.plan.dtype()
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        self.zones.has_membership_index(column)
    }

    fn zone_aggregates(&self, requests: &[AggRequest], grain: ZoneGrain) -> Option<ZoneAnswers> {
        let answers = self.zones.zone_aggregates(requests, grain)?;
        let rows = answers
            .rows
            .iter()
            .copied()
            .try_fold(0_u64, u64::checked_add)?;
        (rows == self.row_count()).then_some(answers)
    }

    fn expand<'a>(
        &'a self,
        _request: &'a ScanRequest,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let plan = Arc::clone(&self.plan);
        async move { Ok(plan) }.boxed()
    }
}
