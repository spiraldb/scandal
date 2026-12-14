//! A projection rewrites a lazy child's request as it expands. Reuse the same
//! binding for metadata queries that can be answered before expansion.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::SchemaProjection;
use crate::format::{ExpansionRequest, ZoneAnswers, ZoneGrain};
use crate::plan::{
    AggRequest, ExpansionScope, FieldId, FieldMaskOps, IoCx, LazyNode, MetadataRequest, Plan,
    ValueBound,
};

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

    pub(crate) fn rebind_zones(
        &self,
        requests: &[MetadataRequest],
    ) -> Option<Vec<MetadataRequest>> {
        MetadataRequest::shared_physical_field(requests, &self.table)?;
        requests.iter().map(|r| self.rebind(r)).collect()
    }

    pub(crate) fn unchanged_column(&self, column: FieldId) -> Option<FieldId> {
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

    pub(super) fn rebind(&self, request: &MetadataRequest) -> Option<MetadataRequest> {
        Some(match request {
            MetadataRequest::Exact(req) => MetadataRequest::Exact(self.rebind_exact(req)?),
            MetadataRequest::Bound(req) => MetadataRequest::Bound(self.rebind_bound(req)?),
        })
    }

    fn rebind_bound(&self, request: &ValueBound) -> Option<ValueBound> {
        let column = FieldMaskOps::physical_field(&request.input, &self.table)?;
        ValueBound::top_field(
            &self.physical,
            self.unchanged_column(column)?,
            request.upper,
        )
        .ok()
    }

    fn rebind_exact(&self, request: &AggRequest) -> Option<AggRequest> {
        if request.is_row_count() {
            return Some(request.clone());
        }
        let source = self.unchanged_column(request.physical_field(&self.table)?)?;
        AggRequest::top_field(&self.physical, source, request.func.clone()).ok()
    }
}

impl LazyNode for ProjectedNode {
    fn expansion_scope(&self) -> ExpansionScope {
        self.input.expansion_scope()
    }
    fn accepts_root_deletes(&self) -> bool {
        self.input.accepts_root_deletes()
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        self.input
            .exact_summary(&self.projection.rebind_exact(request)?)
    }

    fn exact_summary_with_budget(
        &self,
        request: &AggRequest,
        max_summaries: usize,
    ) -> Option<Scalar> {
        self.input
            .exact_summary_with_budget(&self.projection.rebind_exact(request)?, max_summaries)
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.input
            .value_bound(&self.projection.rebind_bound(request)?)
    }

    fn value_bound_with_budget(
        &self,
        request: &ValueBound,
        max_summaries: usize,
    ) -> Option<Scalar> {
        self.input
            .value_bound_with_budget(&self.projection.rebind_bound(request)?, max_summaries)
    }

    fn ranking_hint(&self, request: &MetadataRequest, max_summaries: usize) -> Option<Scalar> {
        self.input
            .ranking_hint(&self.projection.rebind(request)?, max_summaries)
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        self.projection
            .unchanged_column(column)
            .is_some_and(|source| self.input.has_membership_index(source))
    }

    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        self.input
            .zone_aggregates(&self.projection.rebind_zones(requests)?, grain)
    }

    fn is_reusable_metadata(&self) -> bool {
        self.input.is_reusable_metadata()
    }

    fn estimated_physical_rows(&self) -> u64 {
        self.input.estimated_physical_rows()
    }

    fn has_exact_physical_rows(&self) -> bool {
        self.input.has_exact_physical_rows()
    }

    fn dtype(&self) -> &DType {
        &self.projection.table
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        request
            .expand_projected_file(&self.input, &self.projection, io)
            .boxed()
    }
}
