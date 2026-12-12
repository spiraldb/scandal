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
    /// The file as expanding saw it, when expanding read zone metadata the file's node does not
    /// keep ([`super::ScanNeeds::finest_zones`] of a file opened without them): it answers zone
    /// questions over the planned rows with that metadata too.
    pub zones: Option<Arc<dyn LazyNode>>,
}

impl FilePlan {
    /// A plan that pruned nothing.
    #[must_use]
    pub const fn new(plan: Arc<Plan>) -> Self {
        Self {
            plan,
            static_zones_pruned: 0,
            dynamic_zones_pruned: 0,
            zones: None,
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
            zones: None,
        })
    }

    /// The plan the scan sees, crediting the pruned zones to `request`: the plan itself, or,
    /// when expanding read zone metadata, a node over it that answers zone questions with that
    /// metadata and expands to the plan without reading.
    #[must_use]
    pub fn into_plan(self, request: &ScanRequest) -> Arc<Plan> {
        request.record_pruned(self.static_zones_pruned, self.dynamic_zones_pruned);
        match self.zones {
            Some(zones) => Arc::new(Plan::Lazy(Arc::new(ZonedPlan {
                plan: self.plan,
                zones,
            }))),
            None => self.plan,
        }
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
        self.zones.zone_aggregates(requests, grain)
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
