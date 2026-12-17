//! A catalog supplies descriptors by ordinal. Opening a file and binding its
//! object to a host happen only when the scan admits that file.

use std::fmt;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{DirectorySnapshot, FileFormat, FileSchemaPolicy, FileSource, UnopenedFile};
use crate::format::SubtreeDemand;
use crate::io::ObjectSpec;
use crate::plan::{LazyNode, PartitionSource, Plan};

/// Immutable physical descriptors from a known snapshot. Both operations
/// must be synchronous metadata lookups. A descriptor may point at another
/// lazy layout whose expansion will need I/O.
pub trait FileCatalog: fmt::Debug + Send + Sync + 'static {
    /// Number of files, independent of how many rows each contains.
    fn file_count(&self) -> usize;
    /// The object and its format. Never open the object in this method.
    fn file(&self, ordinal: usize) -> VortexResult<(ObjectSpec, Arc<dyn FileFormat>)>;
}

#[derive(Debug)]
struct CatalogPartitions {
    catalog: Arc<dyn FileCatalog>,
    dtype: DType,
    schema: FileSchemaPolicy,
}

impl DirectorySnapshot {
    /// A snapshot whose files and extents have not yet been discovered.
    /// Construction does not visit any file, even for a single-file catalog.
    #[must_use]
    pub fn from_catalog(
        dtype: DType,
        catalog: Arc<dyn FileCatalog>,
        schema: FileSchemaPolicy,
    ) -> Self {
        let count = catalog.file_count();
        let partitions = CatalogPartitions {
            catalog,
            dtype,
            schema,
        };
        let plan = match count {
            0 => Arc::new(Plan::Empty {
                dtype: partitions.dtype,
            }),
            // File-relative deletes belong directly to this node.
            1 => Arc::new(Plan::Lazy(partitions.unopened(0))),
            _ => Plan::from_partition_source(Arc::new(partitions)),
        };
        Self::from_directory(plan, count)
    }
}

impl PartitionSource for CatalogPartitions {
    fn is_reusable_metadata(&self) -> bool {
        true
    }

    fn partition_count(&self) -> usize {
        self.catalog.file_count()
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn partition_descriptor(&self, ordinal: usize) -> Option<Arc<dyn LazyNode>> {
        Some(self.unopened(ordinal))
    }

    fn partition_plan(
        &self,
        ordinal: usize,
        _demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        Ok(Arc::new(Plan::Lazy(self.unopened(ordinal))))
    }
}

impl CatalogPartitions {
    fn unopened(&self, ordinal: usize) -> Arc<dyn LazyNode> {
        Arc::new(UnopenedFile {
            source: FileSource::Catalog(Arc::clone(&self.catalog), ordinal),
            dtype: self.dtype.clone(),
            rows: 0,
            schema: self.schema.clone(),
        })
    }
}
