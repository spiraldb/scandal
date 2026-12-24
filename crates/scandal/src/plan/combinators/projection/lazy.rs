//! A projection rewrites a lazy child's request as it expands. Reuse the same
//! binding for metadata queries that can be answered before expansion.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::SchemaProjection;
use crate::format::{ExpansionRequest, PlanPart};
use crate::plan::combinators::scalar_to_exact_zone_stats;
use crate::plan::{
    AggRequest, BoundFieldExt, ColumnOrdering, ExpansionScope, FieldOrdinal, IoContext, LazyNode,
    MetadataRequest, Plan, ReadPreview, RowSet, ValueBound,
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

    pub(crate) fn unchanged_column(&self, column: FieldOrdinal) -> Option<FieldOrdinal> {
        self.field_mapping(column)?.unchanged_physical()
    }

    pub(crate) fn rebind(&self, request: &MetadataRequest) -> Option<MetadataRequest> {
        Some(match request {
            MetadataRequest::Exact(req) => MetadataRequest::Exact(self.rebind_agg_request(req)?),
            MetadataRequest::Bound(req) => MetadataRequest::Bound(self.rebind_bound(req)?),
        })
    }

    fn rebind_bound(&self, request: &ValueBound) -> Option<ValueBound> {
        let column = request.input.physical_field(&self.table)?;
        ValueBound::top_field(
            &self.physical,
            self.unchanged_column(column)?,
            request.upper,
        )
        .ok()
    }

    pub(crate) fn rebind_agg_request(&self, request: &AggRequest) -> Option<AggRequest> {
        if request.is_row_count() {
            return Some(request.clone());
        }
        let input = request.input()?;
        if let Some(column) = input.physical_field(&self.table) {
            let source = self.unchanged_column(column)?;
            return AggRequest::top_field(&self.physical, source, request.func().clone()).ok();
        }
        let phys_input = self.rebind_expr_to_physical(input)?;
        Some(AggRequest::expr(phys_input, request.func().clone()))
    }
}

impl LazyNode for ProjectedNode {
    fn expansion_scope(&self) -> ExpansionScope {
        self.input.expansion_scope()
    }

    fn accepts_root_deletes(&self) -> bool {
        self.input.accepts_root_deletes()
    }

    fn proves_all_rows_visible(&self) -> bool {
        self.input.proves_all_rows_visible()
    }

    fn physical_ordering(&self) -> Option<Vec<ColumnOrdering>> {
        self.projection
            .translate_physical_ordering(self.input.physical_ordering()?)
    }

    fn field_ids(&self) -> Option<Vec<Option<i32>>> {
        self.projection
            .translate_field_ids(&self.input.field_ids()?)
    }

    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        rows: &RowSet,
    ) -> Option<ReadPreview> {
        let resolved = self.projection.field_mapping(field)?;
        match resolved.physical_input() {
            Some(phys_id) => self.input.preview_reads(phys_id, row_count, rows),
            None => (self.input.row_domain().exact_rows() == Some(row_count))
                .then(|| ReadPreview::Exact(Vec::new())),
        }
    }

    fn locate_rows(&self, rows: &[u64]) -> Option<Vec<PlanPart>> {
        let parts = self.input.locate_rows(rows)?;
        parts
            .into_iter()
            .map(|part| {
                let plan = self.projection.apply(&part.plan).ok()?;
                Some(PlanPart {
                    parent_row_range: part.parent_row_range,
                    plan,
                })
            })
            .collect()
    }

    fn metadata_query(
        &self,
        request: &MetadataRequest,
        max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        if let Some((val, input_dtype)) = self.projection.constant_column_for_request(request) {
            if max_summaries == Some(0) {
                return None;
            }
            let live_rows = if self.input.proves_all_rows_visible() {
                self.input.row_domain().exact_rows()
            } else {
                None
            }
            .or_else(|| {
                self.input
                    .metadata_query(
                        &MetadataRequest::Exact(AggRequest::row_count()),
                        max_summaries,
                    )?
                    .as_primitive_opt()?
                    .typed_value::<u64>()
            })?;
            let stats = scalar_to_exact_zone_stats(&val, live_rows);
            return request.metadata_partial(Some(&stats), live_rows, Some(&input_dtype));
        }
        self.input
            .metadata_query(&self.projection.rebind(request)?, max_summaries)
    }

    fn has_membership_index(&self, column: FieldOrdinal) -> bool {
        self.projection
            .unchanged_column(column)
            .is_some_and(|source| self.input.has_membership_index(source))
    }

    fn is_reusable_metadata(&self) -> bool {
        self.input.is_reusable_metadata()
    }

    fn row_domain(&self) -> crate::RowDomain {
        self.input.row_domain()
    }

    fn dtype(&self) -> &DType {
        &self.projection.table
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        request
            .expand_projected_file(&self.input, &self.projection, io)
            .boxed()
    }
}
