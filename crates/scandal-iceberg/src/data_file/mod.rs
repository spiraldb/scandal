//! [`IcebergDataFile`]: one Iceberg data file as a [`ScanSource`].
//!
//! Iceberg is a table of data files, not a file format. Each data file is stored in some
//! [`FileFormat`] (Parquet, Vortex) that the host passes in, and its manifest entry carries the
//! record count, column bounds and deletes. Answering from the manifest first means a file the
//! manifest prunes costs no reads at all: not its footer, and not its deletes.

mod bounds;
mod deletes;
#[cfg(test)]
mod tests;

use std::sync::{Arc, OnceLock};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::format::{FileFormat, FileScanRequest, ZoneAnswers, ZoneGrain};
use scandal::io::ObjectId;
use scandal::plan::{AggRequest, FieldId, IoCx, Plan, RowSet};
use scandal::source::{FilePlan, ScanSource};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use self::bounds::ManifestBounds;
pub use self::deletes::{IcebergDeletes, PuffinDvLocation};

/// What a manifest says about one data file: its record count, column bounds and deletes.
#[derive(Clone, Debug)]
pub struct IcebergManifestEntry {
    row_count: u64,
    columns: FxHashMap<FieldId, ZoneStats>,
    deletes: Option<IcebergDeletes>,
}

impl IcebergManifestEntry {
    /// A data file of `row_count` records (before deletes), with no bounds or deletes.
    #[must_use]
    pub fn new(row_count: u64) -> Self {
        Self {
            row_count,
            columns: FxHashMap::default(),
            deletes: None,
        }
    }

    /// Adds the manifest's bounds on top-level table column `column`.
    #[must_use]
    pub fn with_column_bounds(mut self, column: FieldId, stats: ZoneStats) -> Self {
        self.columns.insert(column, stats);
        self
    }

    /// Sets the file's deletes.
    #[must_use]
    pub fn with_deletes(mut self, deletes: IcebergDeletes) -> Self {
        self.deletes = Some(deletes);
        self
    }
}

/// One Iceberg data file: answers from its manifest entry, and plans through its inner format.
#[derive(Debug)]
pub struct IcebergDataFile {
    bounds: ManifestBounds,
    deletes: Option<IcebergDeletes>,
    format: Arc<dyn FileFormat>,
    /// The inner file's metadata, opened by the first plan that survives manifest pruning.
    inner: OnceLock<Arc<dyn ScanSource>>,
    /// The parsed Puffin deletion vector, read by the first scan that needs it.
    deletion_vector: Arc<OnceLock<RowSet>>,
}

impl IcebergDataFile {
    /// The data file `entry` describes, stored in `format`, of table type `table_dtype`.
    #[must_use]
    pub fn new(
        entry: IcebergManifestEntry,
        table_dtype: DType,
        format: Arc<dyn FileFormat>,
    ) -> Self {
        Self {
            bounds: ManifestBounds {
                row_count: entry.row_count,
                dtype: table_dtype,
                columns: entry.columns,
            },
            deletes: entry.deletes,
            format,
            inner: OnceLock::new(),
            deletion_vector: Arc::default(),
        }
    }

    /// The inner file's metadata, opening it through `io` on first use.
    async fn inner(
        &self,
        object: ObjectId,
        io: &mut IoCx<'_>,
    ) -> VortexResult<&Arc<dyn ScanSource>> {
        if let Some(inner) = self.inner.get() {
            return Ok(inner);
        }
        let opened = self.format.open(object, io).await?;
        if opened.row_count() != self.bounds.row_count {
            vortex_bail!(
                "Iceberg manifest lists {} rows but the {} data file holds {}",
                self.bounds.row_count,
                self.format.name(),
                opened.row_count()
            );
        }
        Ok(self.inner.get_or_init(|| opened))
    }

    /// Plans the surviving file through its inner format, which applies the file's deletes to
    /// each chunk it keeps, so the inner format's pruning still applies.
    async fn plan_with_deletes(
        &self,
        deletes: &IcebergDeletes,
        object: ObjectId,
        request: &FileScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<FilePlan> {
        let inner = Arc::clone(self.inner(object, io).await?);
        let request = request
            .clone()
            .with_deletes(deletes.source(&self.deletion_vector));
        inner.plan(object, &request, io).await
    }
}

impl ScanSource for IcebergDataFile {
    fn dtype(&self) -> &DType {
        &self.bounds.dtype
    }

    fn row_count(&self) -> u64 {
        self.bounds.row_count
    }

    fn summarize(&self, request: &AggRequest) -> Option<Scalar> {
        self.bounds.summarize(request, self.deletes.is_some())
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        self.inner
            .get()
            .is_some_and(|inner| inner.has_membership_index(column))
    }

    /// Zones come from the inner file once a plan has opened it, and only without deletes: its
    /// statistics describe rows the deletes may remove.
    fn zone_aggregates(&self, requests: &[AggRequest], grain: ZoneGrain) -> Option<ZoneAnswers> {
        if self.deletes.is_some() {
            return None;
        }
        self.inner.get()?.zone_aggregates(requests, grain)
    }

    fn plan<'a>(
        &'a self,
        object: ObjectId,
        request: &'a FileScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<FilePlan>> {
        async move {
            if !request.hints.row_address && self.bounds.prunes(&request.open_conjuncts, io) {
                let dynamic = request.has_open_dynamic_conjuncts
                    && !self.bounds.prunes(&request.static_conjuncts, io);
                return Ok(FilePlan {
                    plan: Arc::new(Plan::Empty {
                        dtype: self.bounds.dtype.clone(),
                    }),
                    static_zones_pruned: u64::from(!dynamic),
                    dynamic_zones_pruned: u64::from(dynamic),
                });
            }
            match &self.deletes {
                Some(deletes) => self.plan_with_deletes(deletes, object, request, io).await,
                None => {
                    let inner = Arc::clone(self.inner(object, io).await?);
                    inner.plan(object, request, io).await
                }
            }
        }
        .boxed()
    }
}
