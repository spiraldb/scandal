//! Preserve parent coordinates when a field or sequence yields a deferred child.

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use super::WindowedPlan;
use crate::format::ScanRequest;
use crate::plan::{FieldMask, IoCx, LazyNode, NestedNode, Plan, RowSet};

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
    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn row_count(&self) -> u64 {
        self.rows.end - self.rows.start
    }

    fn has_exact_row_count(&self) -> bool {
        self.inner.has_exact_row_count()
    }

    fn expand<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            if !self.has_exact_row_count() {
                vortex_bail!("cannot address a lazy window with an estimated extent");
            }
            let query = request
                .query_for(self.dtype())
                .as_ref()
                .clone()
                .with_has_opaque_filters(true)
                .with_compaction_allowed(false);
            let mut parent = request.below(Arc::new(query));
            parent.needs.row_address = true;
            let expanded = self.inner.expand(&parent, io).await?;
            if expanded.row_count() == 0 && expanded.has_exact_row_count() {
                return Ok(expanded);
            }
            if !expanded.has_exact_row_count() || expanded.row_count() != self.inner.row_count() {
                vortex_bail!("lazy window lost its physical row coordinates");
            }
            let data = WindowedPlan::slice(&expanded, self.rows.clone());
            // A request-level mask belongs to the slice, not to the parent file.
            Ok(match &request.deletes {
                Some(deletes) => Arc::new(Plan::Deleted {
                    data,
                    deletes: Arc::clone(deletes),
                }),
                None => data,
            })
        })
    }
}
