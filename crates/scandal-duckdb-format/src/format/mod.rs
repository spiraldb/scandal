//! `.duckdb` tables as a [`FileFormat`]: opens one named table's catalog entry and plans scans of
//! it, exposing `RowGroup` statistics for pruning.
//!
//! One `.duckdb` file holds many tables, so a [`DuckDbFormat`] is configured with the table it
//! reads ([`DuckDbFormat::table`]); every file it opens must define that table.

mod summary;
#[cfg(test)]
mod tests;
mod zones;

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use scandal::cache::PlanCacheIdentity;
use scandal::format::{ExpansionRequest, FileFormat, OpenedFile};
use scandal::io::ObjectSpec;
use scandal::plan::LazyNode;
use scandal::plan::{IoContext, MetadataRequest};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail};

use crate::catalog::DuckDbTableMeta;
use crate::deser::MetadataBlockStore;
use crate::lazy::DuckDbOpenOptions;
use crate::plan::{DuckDbDatabase, DuckDbPlanBuilder};

/// One named table of `.duckdb` database files.
#[derive(Clone, Debug)]
pub struct DuckDbFormat {
    table: Arc<str>,
}

impl DuckDbFormat {
    /// Reads table `name` (`"table"` or `"schema.table"`) from its catalog. Scandal can overlap bounded directory reads with the pointer walk.
    #[must_use]
    pub fn table(name: impl Into<Arc<str>>) -> Self {
        Self { table: name.into() }
    }

    /// The table this format reads.
    #[must_use]
    pub fn table_name(&self) -> &str {
        &self.table
    }
}

impl FileFormat for DuckDbFormat {
    fn name(&self) -> &'static str {
        "duckdb"
    }

    fn extension(&self) -> &'static str {
        "duckdb"
    }

    fn open<'a>(
        &'a self,
        object: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<OpenedFile>> {
        async move {
            let metadata = DuckDbFile::open(object, &self.table, io).await?;
            if metadata.is_reusable_metadata() {
                OpenedFile::reusable(Arc::new(metadata))
            } else {
                OpenedFile::scoped(Arc::new(metadata))
            }
        }
        .boxed()
    }
}

/// One table of an opened `.duckdb` file: its catalog entry and the metadata blocks read so far.
#[derive(Clone, Debug)]
pub struct DuckDbFile {
    /// The file, registered on each plan's scheduler.
    object: ObjectSpec,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    live_rows: u64,
    /// Rows across every `RowGroup`, deleted tuples included.
    physical_rows: u64,
}

impl DuckDbFile {
    /// Reads the catalog of the file `object`, registering it on `io`'s scheduler, and table
    /// `table`'s metadata.
    pub async fn open(
        object: &ObjectSpec,
        table: &str,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Self> {
        let spec = object.clone();
        let object = io.bind_object(&spec)?;
        let db = DuckDbDatabase::open_catalog(
            object,
            DuckDbOpenOptions::lazy_row_groups(),
            Some(table.to_owned()),
            io,
        )
        .await?;
        io.compute(move |_| {
            let (meta, store) = db.into_table()?;
            Ok(Self::new(spec, meta, store))
        })
        .await
    }

    /// Metadata for `table` of the file `object`, whose blocks are in `meta_store`.
    #[must_use]
    pub fn new(
        object: ObjectSpec,
        table: Arc<DuckDbTableMeta>,
        meta_store: Arc<MetadataBlockStore>,
    ) -> Self {
        let live_rows = table.live_row_count();
        let physical_rows = table.row_groups.iter().map(|rg| rg.tuple_count).sum();
        Self {
            object,
            table,
            meta_store,
            live_rows,
            physical_rows,
        }
    }

    /// The table's catalog entry.
    #[must_use]
    pub const fn table(&self) -> &Arc<DuckDbTableMeta> {
        &self.table
    }

    /// The file's metadata blocks.
    #[must_use]
    pub const fn metadata_store(&self) -> &Arc<MetadataBlockStore> {
        &self.meta_store
    }

    /// Whether any `RowGroup` carries committed deletes.
    #[must_use]
    pub fn has_deletes(&self) -> bool {
        self.table.has_deletes()
    }
}

impl LazyNode for DuckDbFile {
    fn is_reusable_metadata(&self) -> bool {
        self.meta_store.reusable()
    }

    fn dtype(&self) -> &DType {
        &self.table.struct_dtype
    }

    /// The table's physical rows, deleted tuples included, as its plans and zones address them.
    /// The rows that survive its committed deletes are what `exact_summary` answers for `count`.
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.physical_rows)
    }

    fn proves_all_rows_visible(&self) -> bool {
        !self.has_deletes()
    }

    fn metadata_query(
        &self,
        request: &MetadataRequest,
        max_summaries: Option<usize>,
    ) -> Option<Scalar> {
        self.metadata_partial(request, max_summaries.unwrap_or(usize::MAX))
    }

    /// Plans the table's physical `RowGroup`s, each one zone of evidence with its deletes
    /// applied. The scan can reject groups before resolving their remaining fields.
    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<scandal::plan::Plan>>> {
        Box::pin(async move {
            if request.deletes().is_some() {
                vortex_bail!("DuckDB tables cannot apply deletes from outside the file");
            }
            let builder = DuckDbPlanBuilder::new(
                io.bind_object(&self.object)?,
                Arc::clone(&self.table),
                Arc::clone(&self.meta_store),
            )
            .with_lazy_row_groups(true);
            builder.expand(request, io).await
        })
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        if !self.object.identity.revision.is_pinned() {
            return None;
        }
        let mut extra =
            Vec::with_capacity(12 + self.table.schema_name.len() + self.table.table_name.len());
        extra.extend_from_slice(b"duckdb.table:");
        extra.extend_from_slice(self.table.schema_name.as_bytes());
        extra.push(0);
        extra.extend_from_slice(self.table.table_name.as_bytes());
        Some(
            PlanCacheIdentity::new(
                "duckdb",
                self.object.identity.clone(),
                0..self.physical_rows,
            )
            .with_extra(extra),
        )
    }
}
