//! `IcebergSnapshotNode` (`LazyNode` impl) with two-phase `expand()` and equality-delete rejection (`R7`).

use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail};

use scandal::plan::{ColMask, DeleteSource, IoCx, LazyNode, Plan, RowSpace};

/// Iceberg manifest content kind.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum ManifestContent {
    Data,
    Deletes,
    EqualityDeletes,
}

/// A single Iceberg data file entry in a snapshot.
#[derive(Clone, Debug)]
pub struct DataFileEntry {
    pub row_count: u64,
    pub min_key: Option<i64>,
    pub max_key: Option<i64>,
    pub data_plan: Arc<Plan>,
    pub delete_source: Option<Arc<dyn DeleteSource>>,
}

/// `IcebergSnapshotNode` (`LazyNode` impl) with two-phase `expand()` (`DELETES` metadata first -> prune -> `Plan::Deleted`).
#[derive(Debug)]
pub struct IcebergSnapshotNode {
    row_count: u64,
    dtype: DType,
    manifests: Vec<ManifestContent>,
    files: Vec<DataFileEntry>,
    prune_pred_eq: Option<i64>,
}

impl IcebergSnapshotNode {
    /// Creates a new `IcebergSnapshotNode`.
    #[must_use]
    pub fn new(
        dtype: DType,
        manifests: Vec<ManifestContent>,
        files: Vec<DataFileEntry>,
        prune_pred_eq: Option<i64>,
    ) -> Self {
        let row_count = files.iter().map(|f| f.row_count).sum();
        Self {
            row_count,
            dtype,
            manifests,
            files,
            prune_pred_eq,
        }
    }
}

impl LazyNode for IcebergSnapshotNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand(
        &self,
        _cols: &ColMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            // Phase 1: Inspect DELETES / EqualityDeletes manifests first (`R7`).
            if self.manifests.contains(&ManifestContent::EqualityDeletes) {
                vortex_bail!("Iceberg v2 equality-delete manifests are unsupported");
            }

            // Phase 2: Prune data files via file-level min/max stats before attaching DeleteSource.
            let mut surviving = Vec::new();
            for f in &self.files {
                if let (Some(target), Some(min), Some(max)) =
                    (self.prune_pred_eq, f.min_key, f.max_key)
                    && (target < min || target > max)
                {
                    // Pruned data file -> 0 delete I/O!
                    continue;
                }
                let node = match &f.delete_source {
                    Some(del) => Arc::new(Plan::Deleted {
                        data: Arc::clone(&f.data_plan),
                        deletes: Arc::clone(del),
                    }),
                    None => Arc::clone(&f.data_plan),
                };
                surviving.push(node);
            }

            let total_rows = surviving.iter().map(|p| p.row_count()).sum();
            Ok(Arc::new(Plan::Concat {
                row_count: total_rows,
                row_space: RowSpace::Dense,
                dtype: self.dtype.clone(),
                children: surviving,
            }))
        })
    }
}
