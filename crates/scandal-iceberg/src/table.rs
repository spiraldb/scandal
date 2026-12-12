//! [`IcebergTable`]: an Iceberg table's data files as one plan node.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::format::{PlanPart, ScanRequest, ZoneAnswers, ZoneGrain};
use scandal::plan::{AggRequest, FieldId, IoCx, LazyNode, Plan};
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
    /// Exclusive physical end of each file, including empty files and deleted rows.
    file_ends: Vec<u64>,
}

impl IcebergTable {
    /// The table of type `dtype` holding `files`, in scan order.
    #[must_use]
    pub fn new(dtype: DType, files: Vec<Arc<IcebergDataFile>>) -> Self {
        let children: Vec<Arc<Plan>> = files
            .iter()
            .map(|file| Arc::new(Plan::Lazy(Arc::clone(file) as Arc<dyn LazyNode>)))
            .collect();
        let mut row_count = 0_u64;
        let file_ends = children
            .iter()
            .map(|child| {
                row_count += child.row_count();
                row_count
            })
            .collect();
        let plan = Arc::new(Plan::Concat {
            row_count,
            dtype: dtype.clone(),
            children,
        });
        Self {
            dtype,
            files: plan,
            data_files: files,
            file_ends,
        }
    }

    /// The table's data files expanded for `request` in parts, one per file at the prefix sums
    /// of the manifests' record counts: a file the manifest prunes is an empty part, never
    /// opened, and the rest expand through their own formats with their own deletes.
    async fn parts(&self, request: &ScanRequest, io: &mut IoCx<'_>) -> VortexResult<Vec<PlanPart>> {
        self.files
            .expand_parts(request, io, EXPAND_CONCURRENCY)
            .await
    }

    async fn plan(&self, request: &ScanRequest, io: &mut IoCx<'_>) -> VortexResult<Arc<Plan>> {
        Ok(PlanPart::into_plan(
            self.parts(request, io).await?,
            &self.dtype,
        ))
    }
}

impl LazyNode for IcebergTable {
    fn file_layout(&self) -> Option<&Arc<Plan>> {
        Some(&self.files)
    }

    fn has_exact_row_count(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.files.row_count()
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn summarize(&self, request: &AggRequest) -> Option<Scalar> {
        self.files.summarize(request)
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        self.files.has_membership_index(column)
    }

    fn zone_aggregates(&self, requests: &[AggRequest], grain: ZoneGrain) -> Option<ZoneAnswers> {
        match grain {
            ZoneGrain::Reorderable => ZoneAnswers::concat(
                self.data_files
                    .iter()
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
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.plan(request, io).boxed()
    }

    fn locate_rows(&self, rows: &[u64]) -> Option<Vec<PlanPart>> {
        let Plan::Concat { children, .. } = self.files.as_ref() else {
            return None;
        };
        let mut indices = Vec::with_capacity(rows.len());
        for &row in rows {
            // Equal ends belong to empty files or to the preceding file at a boundary.
            let index = self.file_ends.partition_point(|&end| end <= row);
            if index == self.file_ends.len() {
                return None;
            }
            indices.push(index);
        }
        indices.sort_unstable();
        indices.dedup();
        Some(
            indices
                .into_iter()
                .map(|index| {
                    let end = self.file_ends[index];
                    let plan = Arc::clone(&children[index]);
                    PlanPart {
                        rows: end - plan.row_count()..end,
                        plan,
                    }
                })
                .collect(),
        )
    }

    fn expand_parts<'a>(
        &'a self,
        request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<PlanPart>>> {
        self.parts(request, io).boxed()
    }
}
