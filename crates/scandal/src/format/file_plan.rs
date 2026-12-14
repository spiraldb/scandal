//! [`ExpandedFile`]: what a format's file node learns expanding itself, turned into the plan the
//! scan sees.

use std::sync::{Arc, Weak};

use vortex_error::{VortexResult, vortex_bail};

use super::{ExpansionRequest, ZoneAnswers, ZoneGrain, ZonePruningCounters};
use crate::plan::{FieldId, IoCx, LazyNode, MetadataRequest, Plan, SchemaProjection};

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
        if request.deletes().is_some() {
            if !node.accepts_root_deletes() {
                vortex_bail!("file-relative deletes require an unexpanded file root");
            }
        }
        let expected = if request.requires_positions() {
            if !node.has_exact_physical_rows() {
                vortex_bail!("positional expansion requires exact physical rows");
            }
            Some(node.estimated_physical_rows())
        } else {
            None
        };
        let pruned = Arc::new(ZonePruningCounters::default());
        let counted = request.clone().with_pruned(Arc::clone(&pruned));
        let plan = node.expand(&counted, io).await?;
        if let Some(rows) = expected {
            plan.check_extent(rows)?;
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
        if !provider.has_exact_physical_rows()
            || self.plan.row_domain().exact_rows() != Some(provider.estimated_physical_rows())
            || provider.dtype() != self.plan.dtype()
        {
            return self;
        }
        self.with_retained_zones(Arc::new(FooterZones(provider)))
    }

    /// Attach answers constructed from exactly the retained children in output order.
    /// The provider must use those children's schema, visibility and coordinates.
    /// For a provider over the original file, use [Self::with_file_zones] instead.
    #[must_use]
    pub fn with_retained_zones(mut self, provider: Arc<dyn FileZoneSource>) -> Self {
        self.plan = FileZoneMetadata::attach(self.plan, provider);
        self
    }

    /// Credit pruning to the request once, when handing the plan to the scan.
    #[must_use]
    pub fn into_plan(self, request: &ExpansionRequest) -> Arc<Plan> {
        request.record_pruned(self.static_zones_pruned, self.dynamic_zones_pruned);
        self.plan
    }
}

/// Resident questions about one physical sequence. There is no open operation.
pub trait FileZoneSource: std::fmt::Debug + Send + Sync {
    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers>;
    fn has_membership_index(&self, _column: FieldId) -> bool {
        false
    }
}

#[derive(Debug)]
struct FooterZones(Arc<dyn LazyNode>);

impl FileZoneSource for FooterZones {
    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        self.0.zone_aggregates(requests, grain)
    }
    fn has_membership_index(&self, column: FieldId) -> bool {
        self.0.has_membership_index(column)
    }
}

#[derive(Debug)]
struct ProjectedZones {
    source: Arc<dyn FileZoneSource>,
    projection: Arc<SchemaProjection>,
}

impl FileZoneSource for ProjectedZones {
    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        self.source
            .zone_aggregates(&self.projection.rebind_zones(requests)?, grain)
    }
    fn has_membership_index(&self, column: FieldId) -> bool {
        self.projection
            .unchanged_column(column)
            .is_some_and(|physical| self.source.has_membership_index(physical))
    }
}

/// Retained zone answers are valid only for the plan they accompanied.
#[derive(Clone, Debug)]
pub struct FileZoneMetadata {
    provider: Arc<dyn FileZoneSource>,
    // A public enum can be mutably destructured even with a non-exhaustive
    // variant. Do not expose evidence if its data has been replaced.
    owner: Weak<Plan>,
}

impl FileZoneMetadata {
    fn attach(data: Arc<Plan>, provider: Arc<dyn FileZoneSource>) -> Arc<Plan> {
        if !data.has_exact_physical_rows() {
            return data;
        }
        Arc::new(Plan::WithFileMetadata {
            metadata: Self {
                provider,
                owner: Arc::downgrade(&data),
            },
            data,
        })
    }

    pub(crate) fn describes(&self, data: &Arc<Plan>) -> bool {
        std::ptr::eq(self.owner.as_ptr(), Arc::as_ptr(data))
    }

    /// Answers must have the requested column types and cover every file row.
    #[must_use]
    pub(crate) fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        self.provider.zone_aggregates(requests, grain)
    }

    #[must_use]
    pub(crate) fn has_membership_index(&self, column: FieldId) -> bool {
        self.provider.has_membership_index(column)
    }
}

impl Plan {
    /// The first executable node. Only skip resident file metadata here.
    /// Evidence, visibility and real opens still require their own admission.
    pub(crate) fn execution_data(self: &Arc<Self>) -> &Arc<Self> {
        let mut plan = self;
        while let Self::WithFileMetadata { data, .. } = plan.as_ref() {
            plan = data;
        }
        plan
    }
}

impl SchemaProjection {
    /// Only a position-preserving file projection may translate resident
    /// questions. A genuinely deferred child remains deferred.
    pub(super) fn apply_file(
        self: &Arc<Self>,
        plan: &Arc<Plan>,
        request: &ExpansionRequest,
    ) -> VortexResult<Arc<Plan>> {
        let Plan::WithFileMetadata { data, metadata } = plan.as_ref() else {
            return self.apply(plan);
        };
        let projected = self.apply(data)?;
        if request.requirements().finest_zones.is_empty()
            || request.allows_open_pruning()
            || request.deletes().is_some()
            || !metadata.describes(data)
        {
            return Ok(projected);
        }
        Ok(FileZoneMetadata::attach(
            projected,
            Arc::new(ProjectedZones {
                source: Arc::clone(&metadata.provider),
                projection: Arc::clone(self),
            }),
        ))
    }
}
