//! A projection rewrites a lazy child's request as it expands. Reuse the same
//! binding for metadata queries that can be answered before expansion.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::SchemaProjection;
use crate::format::{ScanRequest, ZoneAnswers, ZoneGrain};
use crate::plan::{AggRequest, FieldId, IoCx, LazyLayout, LazyNode, Plan};

/// A changed schema preserves positions. Only unchanged columns can also
/// retain physical facts, and only after translating the table ordinal.
#[derive(Debug)]
struct ProjectedNode {
    input: Arc<dyn LazyNode>,
    projection: Arc<SchemaProjection>,
}

impl SchemaProjection {
    pub(crate) fn project_node(self: &Arc<Self>, input: Arc<dyn LazyNode>) -> Arc<dyn LazyNode> {
        Arc::new(ProjectedNode {
            input,
            projection: Arc::clone(self),
        })
    }

    fn unchanged_column(&self, column: FieldId) -> Option<FieldId> {
        let physical = &self.physical;
        if self.table.is_nullable() || physical.is_nullable() {
            return None;
        }
        let source = self.physical_column(column)?;
        let from = physical.as_struct_fields_opt()?.field_by_index(source.0)?;
        let to = self
            .table
            .as_struct_fields_opt()?
            .field_by_index(column.0)?;
        (from == to).then_some(source)
    }

    pub(super) fn rebind(&self, request: &AggRequest) -> Option<AggRequest> {
        if request.is_row_count() {
            return Some(request.clone());
        }
        let source = self.unchanged_column(request.physical_field(&self.table)?)?;
        AggRequest::top_field(&self.physical, source, request.func.clone()).ok()
    }
}

impl LazyNode for ProjectedNode {
    fn layout(&self) -> LazyLayout<'_> {
        self.input.layout().wrapped()
    }

    fn summarize(&self, request: &AggRequest) -> Option<Scalar> {
        self.input.summarize(&self.projection.rebind(request)?)
    }

    fn bounded_summary(&self, request: &AggRequest, max_regions: usize) -> Option<Scalar> {
        self.input
            .bounded_summary(&self.projection.rebind(request)?, max_regions)
    }

    fn visit_summary(&self, request: &AggRequest, max_regions: usize) -> Option<Scalar> {
        self.input
            .visit_summary(&self.projection.rebind(request)?, max_regions)
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        self.projection
            .unchanged_column(column)
            .is_some_and(|source| self.input.has_membership_index(source))
    }

    fn zone_aggregates(&self, requests: &[AggRequest], grain: ZoneGrain) -> Option<ZoneAnswers> {
        let column = AggRequest::shared_physical_field(requests, &self.projection.table)?;
        let source = self.projection.unchanged_column(column)?;
        let rebound = requests
            .iter()
            .map(|r| AggRequest::top_field(self.input.dtype(), source, r.func.clone()).ok())
            .collect::<Option<Vec<_>>>()?;
        self.input.zone_aggregates(&rebound, grain)
    }

    fn is_reusable_metadata(&self) -> bool {
        self.input.is_reusable_metadata()
    }

    fn row_count(&self) -> u64 {
        self.input.row_count()
    }

    fn has_exact_row_count(&self) -> bool {
        self.input.has_exact_row_count()
    }

    fn dtype(&self) -> &DType {
        &self.projection.table
    }

    fn expand<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        request
            .expand_projected_file(&self.input, &self.projection, io)
            .boxed()
    }
}
