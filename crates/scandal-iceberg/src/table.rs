//! [`IcebergTable`]: an Iceberg table's data files as one plan node.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::format::{ExpansionRequest, PlanPart, ZoneAnswers, ZoneGrain};
use scandal::plan::{
    AggRequest, FieldId, LazyLayout, LazyNode, MetadataRequest, NodeIo, Plan, ValueBound,
};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::IcebergDataFile;

/// Concurrency for callers explicitly collecting all parts. Streaming scans
/// use the scan frontier and its shared per-file admission window.
const EXPAND_CONCURRENCY: usize = 16;

/// An Iceberg table of the data files its manifests list, all of type `dtype`.
///
/// It answers from the manifests alone: whole-table aggregates combine the files', and its
/// zones at [`ZoneGrain::Reorderable`] are its files, each answered from its manifest bounds.
/// Its rows are one domain, each file at the prefix sum of the manifests' record counts, and a
/// host addresses them through [`LazyNode::expand_parts`] or [`LazyNode::locate_rows`]: its files stay its own.
/// Expanding it drops the files the manifests prove the request's conjuncts false for, at no
/// reads (neither their footers nor their deletes), and expands the rest through their own
/// formats with their own deletes.
#[derive(Debug)]
pub struct IcebergTable {
    dtype: DType,
    files: Arc<Plan>,
    data_files: Vec<Arc<IcebergDataFile>>,
    live_rows: Option<u64>,
}

impl IcebergTable {
    /// The table of type `dtype` holding `files`, in scan order.
    #[must_use]
    pub fn new(dtype: DType, files: Vec<Arc<IcebergDataFile>>) -> Self {
        let mut live_rows = Some(0_u64);
        let children: Vec<Arc<Plan>> = files
            .iter()
            .map(|file| {
                live_rows = live_rows
                    .filter(|_| !file.has_deletes())
                    .and_then(|rows| rows.checked_add(file.estimated_physical_rows()));
                Arc::new(Plan::Lazy(Arc::clone(file) as Arc<dyn LazyNode>))
            })
            .collect();
        let plan = Plan::from_partitions(dtype.clone(), children);
        Self {
            dtype,
            files: plan,
            data_files: files,
            live_rows,
        }
    }

    /// The table's data files expanded for `request` in parts, one per file at the prefix sums
    /// of the manifests' record counts: a file the manifest prunes is an empty part, never
    /// opened, and the rest expand through their own formats with their own deletes.
    async fn parts(
        &self,
        request: &ExpansionRequest,
        io: &mut NodeIo<'_>,
    ) -> VortexResult<Vec<PlanPart>> {
        self.files
            .expand_parts(request, io, EXPAND_CONCURRENCY)
            .await
    }

    async fn plan(
        &self,
        request: &ExpansionRequest,
        io: &mut NodeIo<'_>,
    ) -> VortexResult<Arc<Plan>> {
        PlanPart::into_plan(self.parts(request, io).await?, &self.dtype)
    }
}

impl LazyNode for IcebergTable {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::ResidentDirectory(&self.files)
    }

    fn has_exact_physical_rows(&self) -> bool {
        true
    }

    fn estimated_physical_rows(&self) -> u64 {
        self.files.estimated_physical_rows()
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        // Even a LIMIT 1 scan checks for an empty root. Never reduce all
        // manifest entries to decide whether to start discovering files.
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(None, self.live_rows?, None);
        }
        self.files.exact_summary(request)
    }

    fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.files.value_bound(request)
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        self.files.has_membership_index(column)
    }

    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        MetadataRequest::shared_physical_field(requests, self.dtype())?;
        match grain {
            ZoneGrain::Reorderable => ZoneAnswers::concat(
                self.data_files
                    .iter()
                    .filter(|file| file.estimated_physical_rows() != 0)
                    .map(|file| file.manifest_zone(requests))
                    .collect::<Option<Vec<_>>>()?,
            )
            .ok()
            .flatten(),
            ZoneGrain::Finest => self.files.zone_aggregates(requests, grain),
        }
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.plan(request, io).boxed()
    }

    fn locate_rows(&self, rows: &[u64]) -> Option<Vec<PlanPart>> {
        let Plan::RowSequence(children) = self.files.as_ref() else {
            return None;
        };
        children.locate_rows(rows).ok()
    }

    fn expand_parts<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut NodeIo<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<PlanPart>>> {
        self.parts(request, io).boxed()
    }
}
