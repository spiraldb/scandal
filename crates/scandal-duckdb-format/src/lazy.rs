//! Lazy table & per-RowGroup `Plan::Lazy` nodes (`DuckDbOpenOptions`, `DuckDbLazyRowGroup`, `DuckDbLazyTable`).

use std::sync::Arc;

use futures::future::BoxFuture;
use scandal::format::ExpansionRequest;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure};

use scandal::io::ObjectId;
use scandal::plan::{AggRequest, ExpansionScope, FieldMaskOps, IoContext, LazyNode, Plan};

use crate::catalog::DuckDbTableMeta;
use crate::deser::MetadataBlockStore;
use crate::plan::build_row_group_fields;
use crate::plan::{DuckDbDatabase, DuckDbPlanBuilder};

/// Options controlling how [`crate::plan::DuckDbDatabase::open_with_options`] and [`crate::plan::DuckDbPlanBuilder`]
/// fetch metadata blocks and lower `RowGroup`s on NVMe vs high-TTFB cloud object storage (`S3` / `GCS`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct DuckDbOpenOptions {
    /// Open the catalog and resolve column descriptors only when the
    /// scan needs fields. Synchronous plans load all registered blocks.
    pub lazy_row_groups: bool,
    /// Number of trailing `256 KiB` blocks at EOF to pipeline concurrently alongside the `12 KiB`
    /// header read in Round-Trip 1 when `IoScheduler::object_len(object_id)` is known (`1` on S3).
    pub speculative_tail_blocks: usize,
    /// Maximum file byte length eligible for a single-`GET` whole-file metadata open (`0` disables).
    pub small_file_single_get_limit: u64,
}

impl Default for DuckDbOpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl DuckDbOpenOptions {
    /// Standard eager 1-batch coalesced metadata open (`512 KiB` small-file 1-GET threshold).
    #[must_use]
    pub const fn new() -> Self {
        Self {
            lazy_row_groups: false,
            speculative_tail_blocks: 0,
            small_file_single_get_limit: 512 * 1024,
        }
    }

    /// Cloud object-storage preset (`S3` / `GCS`): pipelines the `12 KiB` header and trailing
    /// `256 KiB` checkpoint metadata block concurrently in Round-Trip 1 (`1` RTT for single-block metadata).
    #[must_use]
    pub const fn s3() -> Self {
        Self {
            lazy_row_groups: false,
            speculative_tail_blocks: 1,
            small_file_single_get_limit: 1024 * 1024,
        }
    }

    /// Deferred per-RowGroup metadata preset: opens only catalog + `RowGroup` directory upfront and
    /// expands surviving `RowGroup`s & projected `FieldMask` columns lazily via `DuckDbLazyRowGroup`.
    #[must_use]
    pub const fn lazy_row_groups() -> Self {
        Self {
            lazy_row_groups: true,
            speculative_tail_blocks: 0,
            small_file_single_get_limit: 0,
        }
    }

    /// Combines cloud S3 1-RTT tail pipelining with lazy per-RowGroup `PersistentColumnData` expansion.
    #[must_use]
    pub const fn s3_lazy_row_groups() -> Self {
        Self {
            lazy_row_groups: true,
            speculative_tail_blocks: 1,
            small_file_single_get_limit: 512 * 1024,
        }
    }

    /// Sets `speculative_tail_blocks`.
    #[must_use]
    pub const fn with_speculative_tail_blocks(mut self, blocks: usize) -> Self {
        self.speculative_tail_blocks = blocks;
        self
    }

    /// Sets `small_file_single_get_limit`.
    #[must_use]
    pub const fn with_small_file_single_get_limit(mut self, bytes: u64) -> Self {
        self.small_file_single_get_limit = bytes;
        self
    }
}

/// Sans-IO `LazyNode` for a single DuckDB `RowGroup` that defers `PersistentColumnData` metadata
/// block fetches until `Scan` expands the `RowGroup` with projected `FieldMask`s.
pub(crate) struct DuckDbLazyRowGroup {
    object_id: ObjectId,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    row_group_idx: usize,
    rg_rows: u64,
}

impl std::fmt::Debug for DuckDbLazyRowGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbLazyRowGroup")
            .field("table", &self.table.table_name)
            .field("row_group_idx", &self.row_group_idx)
            .field("rg_rows", &self.rg_rows)
            .finish_non_exhaustive()
    }
}

impl DuckDbLazyRowGroup {
    /// Creates a new `DuckDbLazyRowGroup` for `row_group_idx`.
    #[must_use]
    pub(crate) fn new(
        object_id: ObjectId,
        table: Arc<DuckDbTableMeta>,
        meta_store: Arc<MetadataBlockStore>,
        row_group_idx: usize,
    ) -> Self {
        let rg = &table.row_groups[row_group_idx];
        let rg_rows = rg.tuple_count;
        Self {
            object_id,
            table,
            meta_store,
            row_group_idx,
            rg_rows,
        }
    }
}

impl LazyNode for DuckDbLazyRowGroup {
    // Expansion only attaches fields. The builder places committed
    // deletions outside this node, where the scan still applies them.
    fn proves_all_rows_visible(&self) -> bool {
        true
    }

    fn expansion_scope(&self) -> ExpansionScope {
        ExpansionScope::Inherited
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.rg_rows)
    }

    fn dtype(&self) -> &DType {
        &self.table.struct_dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        if request.deletes().is_some() {
            return Box::pin(async {
                vortex_error::vortex_bail!(
                    "DuckDB lazy plans cannot apply an external file delete mask"
                )
            });
        }
        Box::pin(async move {
            let snapshot = request.clone();
            let table = Arc::clone(&self.table);
            let columns = io
                .compute(move |_| {
                    let demand = snapshot.demand_for(&table.struct_dtype);
                    Ok(FieldMaskOps::resolve_struct_indices(
                        &table.struct_dtype,
                        demand.field_masks(),
                    ))
                })
                .await?;
            self.table
                .resolve_columns(
                    &self.meta_store,
                    self.object_id,
                    self.row_group_idx,
                    columns.into(),
                    io,
                )
                .await?;
            // Only attach descriptors here. Segment parsing is complete.
            Ok(build_row_group_fields(
                self.object_id,
                &self.table,
                &self.meta_store,
                self.row_group_idx,
            ))
        })
    }
}

/// Unopened sans-IO `LazyNode` for an entire `.duckdb` table (`0` S3 GETs at plan construction time;
/// opens metadata lazily via `IoScheduler` on first `Scan` expansion).
pub struct DuckDbLazyTable {
    object_id: ObjectId,
    table_name: String,
    dtype: DType,
    row_count: u64,
    has_no_deletes: bool,
    options: DuckDbOpenOptions,
}

impl std::fmt::Debug for DuckDbLazyTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbLazyTable")
            .field("object_id", &self.object_id)
            .field("table_name", &self.table_name)
            .field("row_count", &self.row_count)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl DuckDbLazyTable {
    /// Creates an unopened `DuckDbLazyTable` for `table_name` with known logical `dtype` and `row_count`.
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        table_name: impl Into<String>,
        dtype: DType,
        row_count: u64,
        options: DuckDbOpenOptions,
    ) -> Self {
        Self {
            object_id,
            table_name: table_name.into(),
            dtype,
            row_count,
            has_no_deletes: false,
            options,
        }
    }

    /// Marks this table as provably free of `DELETE` vectors so unfiltered `COUNT(*)` summarizes in `0` S3 GETs.
    #[must_use]
    pub const fn with_guaranteed_no_deletes(mut self, no_deletes: bool) -> Self {
        self.has_no_deletes = no_deletes;
        self
    }

    /// Wraps this node directly into `Arc<Plan>` (`Plan::Lazy`).
    #[must_use]
    pub fn into_plan(self) -> Arc<Plan> {
        Arc::new(Plan::Lazy(Arc::new(self)))
    }
}

impl LazyNode for DuckDbLazyTable {
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.row_count)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn exact_summary(&self, req: &AggRequest) -> Option<Scalar> {
        if self.has_no_deletes && req.is_row_count() {
            return req.try_satisfy_from_zone_stats(None, self.row_count, None);
        }
        None
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        if request.deletes().is_some() {
            return Box::pin(async {
                vortex_error::vortex_bail!(
                    "DuckDB lazy plans cannot apply an external file delete mask"
                )
            });
        }
        Box::pin(async move {
            let db = DuckDbDatabase::open_catalog(
                self.object_id,
                self.options,
                Some(self.table_name.clone()),
                io,
            )
            .await?;
            let object = self.object_id;
            let lazy = self.options.lazy_row_groups;
            let dtype = self.dtype.clone();
            let builder = io
                .compute(move |_| {
                    let (table, store) = db.into_table()?;
                    vortex_ensure!(
                        table.struct_dtype == dtype,
                        "DuckDbLazyTable dtype mismatch for {:?}: expected {}, found {}",
                        table.table_name,
                        dtype,
                        table.struct_dtype
                    );
                    Ok(DuckDbPlanBuilder::new(object, table, store).with_lazy_row_groups(lazy))
                })
                .await?;
            builder.expand(request, io).await
        })
    }
}
