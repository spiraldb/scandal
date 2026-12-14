//! Preserve parent coordinates when a field or sequence yields a deferred child.

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use super::WindowedPlan;
use crate::format::ExpansionRequest;
use crate::plan::{ExpansionScope, FieldMask, IoCx, LazyNode, NestedNode, Plan, RowSet};

#[derive(Debug)]
pub(super) struct Window<T: ?Sized> {
    pub(super) inner: Arc<T>,
    pub(super) rows: Range<u64>,
}

impl NestedNode for Window<dyn NestedNode> {
    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn row_count(&self) -> u64 {
        self.rows.end - self.rows.start
    }

    // Keep the default residual filter until a predicate can also rebase its result.
    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        masks: &'a [FieldMask],
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        Box::pin(async move {
            let physical = rows
                .intersect(&RowSet::from_range(0..self.row_count()))
                .shifted_forward(self.rows.start);
            self.inner.execute(&physical, masks, io).await
        })
    }
}

impl LazyNode for Window<dyn LazyNode> {
    fn expansion_scope(&self) -> ExpansionScope {
        self.inner.expansion_scope()
    }
    fn accepts_root_deletes(&self) -> bool {
        // The window consumes the local mask after slicing the parent.
        self.has_exact_physical_rows()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn estimated_physical_rows(&self) -> u64 {
        self.rows.end - self.rows.start
    }

    fn has_exact_physical_rows(&self) -> bool {
        self.inner.has_exact_physical_rows()
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            if !self.has_exact_physical_rows() {
                vortex_bail!("cannot address a lazy window with an estimated extent");
            }
            let parent = request.for_window(self.dtype());
            let expanded = self.inner.expand(&parent, io).await?;
            if expanded.estimated_physical_rows() == 0 && expanded.has_exact_physical_rows() {
                return Ok(expanded);
            }
            if !expanded.has_exact_physical_rows()
                || expanded.estimated_physical_rows() != self.inner.estimated_physical_rows()
            {
                vortex_bail!("lazy window lost its physical row coordinates");
            }
            let data = WindowedPlan::slice(&expanded, self.rows.clone())?;
            // A request-level mask belongs to the slice, not to the parent file.
            Ok(match request.deletes() {
                Some(deletes) => Arc::new(Plan::Deleted {
                    data,
                    deletes: Arc::clone(deletes),
                }),
                None => data,
            })
        })
    }
}
