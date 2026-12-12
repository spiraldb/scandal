//! [`IcebergTable`]: an Iceberg table's data files as one plan node.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::format::{ScanRequest, ZoneAnswers, ZoneGrain};
use scandal::plan::{AggRequest, FieldId, IoCx, LazyNode, Plan};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::IcebergDataFile;

/// The concurrency of a table's file expansions.
const EXPAND_CONCURRENCY: usize = 16;

/// An Iceberg table of the data files its manifests list, all of type `dtype`.
///
/// It answers from the manifests alone: whole-table aggregates combine the files', and its
/// zones at [`ZoneGrain::Reorderable`] are its files, each answered from its manifest bounds.
/// Expanding it drops the files the manifests prove the request's conjuncts false for, at no
/// reads (neither their footers nor their deletes), and expands the rest through their own
/// formats with their own deletes.
#[derive(Debug)]
pub struct IcebergTable {
    dtype: DType,
    files: Arc<Plan>,
    data_files: Vec<Arc<IcebergDataFile>>,
}

impl IcebergTable {
    /// The table of type `dtype` holding `files`, in scan order.
    #[must_use]
    pub fn new(dtype: DType, files: Vec<Arc<IcebergDataFile>>) -> Self {
        let children: Vec<Arc<Plan>> = files
            .iter()
            .map(|file| Arc::new(Plan::Lazy(Arc::clone(file) as Arc<dyn LazyNode>)))
            .collect();
        let plan = Arc::new(Plan::Concat {
            row_count: children.iter().map(|child| child.row_count()).sum(),
            dtype: dtype.clone(),
            children,
        });
        Self {
            dtype,
            files: plan,
            data_files: files,
        }
    }

    async fn expand_files(
        &self,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<Plan>> {
        // Manifest pruning first, so pruned files are never opened.
        let kept: Vec<Arc<Plan>> = self
            .data_files
            .iter()
            .filter(|file| !file.pruned_by_manifest(request, io))
            .map(|file| Arc::new(Plan::Lazy(Arc::clone(file) as Arc<dyn LazyNode>)))
            .collect();
        let plan = Arc::new(Plan::Concat {
            row_count: kept.iter().map(|child| child.row_count()).sum(),
            dtype: self.dtype.clone(),
            children: kept,
        });
        plan.expand_files(request, io, EXPAND_CONCURRENCY).await
    }
}

impl LazyNode for IcebergTable {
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
        self.expand_files(request, io).boxed()
    }
}
