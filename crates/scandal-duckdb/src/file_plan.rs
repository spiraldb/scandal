// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`OpenedFile`]: one opened file of a scan, planned through its format's [`FileMetadata`].

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::format::FileMetadata;
use scandal::format::FileScanRequest;
use scandal::io::ObjectId;
use scandal::plan::AggRequest;
use scandal::plan::IoCx;
use scandal::plan::LazyNode;
use scandal::plan::Plan;
use scandal::plan::ScanQuery;
use vortex::dtype::DType;
use vortex::error::VortexResult;
use vortex::scalar::Scalar;

/// A file whose metadata is open, planned for `request` when the scan expands it.
///
/// The format plans the file through [`FileMetadata::plan`]; until then the scan sees the file's
/// row count and, for a request that keeps every row, the whole-file aggregates its metadata
/// answers, so an unfiltered aggregate folds the file without reading it.
#[derive(Debug)]
pub(crate) struct OpenedFile {
    metadata: Arc<dyn FileMetadata>,
    object: ObjectId,
    request: Arc<FileScanRequest>,
}

impl OpenedFile {
    /// `metadata`'s file, registered as `object` on the query's scheduler, scanned for `request`.
    pub(crate) const fn new(
        metadata: Arc<dyn FileMetadata>,
        object: ObjectId,
        request: Arc<FileScanRequest>,
    ) -> Self {
        Self {
            metadata,
            object,
            request,
        }
    }

    /// Whether the scan answers the request from the file's metadata alone: an aggregate over
    /// every row, each of whose aggregates the metadata knows exactly.
    pub(crate) fn folds_from_metadata(&self) -> bool {
        let blueprint = &self.request.blueprint;
        blueprint.is_aggregate()
            && blueprint.conjuncts.is_empty()
            && self.request.deletes.is_none()
            && blueprint
                .aggregates()
                .iter()
                .all(|request| self.metadata.summarize(request).is_some())
    }

    /// Plans the file for the request, resolving its projection with the scan's `query`.
    pub(crate) async fn plan(
        &self,
        query: Option<Arc<ScanQuery>>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let planned = match query {
            Some(query) => {
                let request = (*self.request).clone().with_scan_query(query);
                self.metadata.plan(self.object, &request, io).await?
            }
            None => self.metadata.plan(self.object, &self.request, io).await?,
        };
        Ok(planned.plan)
    }

    /// The file as the scan should first see it: left lazy when the scan folds it from metadata,
    /// otherwise planned now.
    pub(crate) async fn into_plan(
        self,
        query: Option<Arc<ScanQuery>>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<Plan>> {
        if self.folds_from_metadata() {
            return Ok(Arc::new(Plan::Lazy(Arc::new(self))));
        }
        self.plan(query, io).await
    }
}

impl LazyNode for OpenedFile {
    fn row_count(&self) -> u64 {
        self.metadata.row_count()
    }

    fn dtype(&self) -> &DType {
        self.metadata.dtype()
    }

    fn summarize(&self, request: &AggRequest) -> Option<Scalar> {
        // Deletes outside the file change which rows the summary covers.
        if self.request.deletes.is_some() {
            return None;
        }
        self.metadata.summarize(request)
    }

    fn expand<'a>(
        &'a self,
        query: &'a ScanQuery,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.plan(Some(Arc::new(query.clone())), io).boxed()
    }
}
