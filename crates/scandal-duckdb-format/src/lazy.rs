//! Lazy table & per-RowGroup `Plan::Lazy` nodes (`DuckDbOpenOptions`, `DuckDbLazyRowGroup`, `DuckDbLazyTable`).

use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_ensure};

use scandal::io::ObjectId;
use scandal::plan::{AggRequest, FieldMaskOps, IoCx, LazyNode, Plan};

use crate::catalog::DuckDbTableMeta;
use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::plan::{
    build_single_row_group_plan, complete_meta_blocks_batch, fetch_and_insert_meta_blocks,
    finish_open_after_round1, stage_open_round1_sync, submit_meta_blocks_sync,
};

/// Options controlling how [`crate::plan::DuckDbDatabase::open_with_options`] and [`crate::plan::DuckDbPlanBuilder`]
/// fetch metadata blocks and lower `RowGroup`s on NVMe vs high-TTFB cloud object storage (`S3` / `GCS`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct DuckDbOpenOptions {
    /// When `true`, `open_with_options` skips eager `free_list` prefetch of `PersistentColumnData`
    /// metadata blocks and fetches only the blocks needed to parse `Catalog` + `RowGroup` pointers.
    pub defer_column_metadata: bool,
    /// When `true`, [`crate::plan::DuckDbPlanBuilder::build`] wraps each non-empty `RowGroup` in
    /// `Plan::Lazy(DuckDbLazyRowGroup)` so unprojected columns' metadata blocks are never fetched.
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
            defer_column_metadata: false,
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
            defer_column_metadata: false,
            lazy_row_groups: false,
            speculative_tail_blocks: 1,
            small_file_single_get_limit: 1024 * 1024,
        }
    }

    /// Deferred per-RowGroup metadata preset: opens only catalog + `RowGroup` directory upfront and
    /// expands surviving `RowGroup`s & projected `FieldMask` columns lazily via [`DuckDbLazyRowGroup`].
    #[must_use]
    pub const fn lazy_row_groups() -> Self {
        Self {
            defer_column_metadata: true,
            lazy_row_groups: true,
            speculative_tail_blocks: 0,
            small_file_single_get_limit: 0,
        }
    }

    /// Combines cloud S3 1-RTT tail pipelining with lazy per-RowGroup `PersistentColumnData` expansion.
    #[must_use]
    pub const fn s3_lazy_row_groups() -> Self {
        Self {
            defer_column_metadata: true,
            lazy_row_groups: true,
            speculative_tail_blocks: 1,
            small_file_single_get_limit: 512 * 1024,
        }
    }

    /// Sets `defer_column_metadata`.
    #[must_use]
    pub const fn with_defer_column_metadata(mut self, defer: bool) -> Self {
        self.defer_column_metadata = defer;
        self
    }

    /// Sets `lazy_row_groups`.
    #[must_use]
    pub const fn with_lazy_row_groups(mut self, lazy: bool) -> Self {
        self.lazy_row_groups = lazy;
        self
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
pub struct DuckDbLazyRowGroup {
    object_id: ObjectId,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    row_group_idx: usize,
    rg_rows: u64,
    has_deletes: bool,
    cached_plan: RwLock<Option<Arc<Plan>>>,
}

impl std::fmt::Debug for DuckDbLazyRowGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbLazyRowGroup")
            .field("table", &self.table.table_name)
            .field("row_group_idx", &self.row_group_idx)
            .field("rg_rows", &self.rg_rows)
            .field("has_deletes", &self.has_deletes)
            .finish_non_exhaustive()
    }
}

impl DuckDbLazyRowGroup {
    /// Creates a new `DuckDbLazyRowGroup` for `row_group_idx`.
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        table: Arc<DuckDbTableMeta>,
        meta_store: Arc<MetadataBlockStore>,
        row_group_idx: usize,
    ) -> Self {
        let rg = &table.row_groups[row_group_idx];
        let rg_rows = rg.tuple_count;
        let has_deletes = rg.deleted_rows.is_some();
        Self {
            object_id,
            table,
            meta_store,
            row_group_idx,
            rg_rows,
            has_deletes,
            cached_plan: RwLock::new(None),
        }
    }

    fn get_or_build_concrete(&self) -> Arc<Plan> {
        if let Some(existing) = self.cached_plan.read().as_ref() {
            return Arc::clone(existing);
        }
        let built = build_single_row_group_plan(
            self.object_id,
            &self.table,
            &self.meta_store,
            self.row_group_idx,
        );
        let mut guard = self.cached_plan.write();
        let entry = guard.get_or_insert_with(|| Arc::clone(&built));
        Arc::clone(entry)
    }

    fn collect_missing_for_columns(&self, col_indices: &[usize]) -> VortexResult<Vec<i64>> {
        let mut missing = Vec::new();
        for &col_idx in col_indices {
            match self
                .table
                .load_column_segments(&self.meta_store, self.row_group_idx, col_idx)
            {
                Ok(_) => {}
                Err(MetaReadError::NeedBlock(bid)) => {
                    if bid >= 0 && !missing.contains(&bid) {
                        missing.push(bid);
                    }
                }
                Err(MetaReadError::Corrupt(err)) => return Err(err),
            }
        }
        Ok(missing)
    }
}

impl LazyNode for DuckDbLazyRowGroup {
    fn has_exact_row_count(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.rg_rows
    }

    fn dtype(&self) -> &DType {
        &self.table.struct_dtype
    }

    fn summarize(&self, req: &AggRequest) -> Option<Scalar> {
        if !self.has_deletes && req.is_row_count() {
            return req.try_satisfy_from_zone_stats(None, self.rg_rows, None);
        }
        None
    }

    fn expand<'a>(
        &'a self,
        request: &'a scandal::format::ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        if request.deletes.is_some() {
            return Box::pin(async {
                vortex_error::vortex_bail!(
                    "DuckDB lazy plans cannot apply an external file delete mask"
                )
            });
        }
        let query = &*request.query_for(self.dtype());
        let col_indices =
            FieldMaskOps::resolve_struct_indices(&self.table.struct_dtype, &query.field_masks);
        let header = match self.table.header_copy(&self.meta_store) {
            Ok(h) => h,
            Err(err) => return Box::pin(async move { Err(err) }),
        };

        // Loop synchronously in case a concurrent worker inserted `missing` into `meta_store`
        // between `collect_missing_for_columns` and `submit_meta_blocks_sync`.
        let first_pending = loop {
            let missing = match self.collect_missing_for_columns(&col_indices) {
                Ok(m) => m,
                Err(err) => return Box::pin(async move { Err(err) }),
            };
            if missing.is_empty() {
                let plan = self.get_or_build_concrete();
                return Box::pin(async move { Ok(plan) });
            }
            match submit_meta_blocks_sync(self.object_id, &header, &missing, &self.meta_store, io) {
                Ok(Some(pending)) => break pending,
                Ok(None) => continue,
                Err(err) => return Box::pin(async move { Err(err) }),
            }
        };

        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            complete_meta_blocks_batch(first_pending, &self.meta_store).await?;

            let mut missing = self.collect_missing_for_columns(&col_indices)?;
            if !missing.is_empty() {
                let sub_scope = scheduler.scope();
                let mut sub_sess = scheduler.session(&sub_scope);
                let mut sub_io = IoCx::new(&scheduler, &mut sub_sess, Some(&sub_scope));
                while !missing.is_empty() {
                    fetch_and_insert_meta_blocks(
                        self.object_id,
                        &header,
                        &missing,
                        &self.meta_store,
                        &mut sub_io,
                    )
                    .await?;
                    missing = self.collect_missing_for_columns(&col_indices)?;
                }
            }
            Ok(self.get_or_build_concrete())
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
    cached_plan: RwLock<Option<Arc<Plan>>>,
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
            cached_plan: RwLock::new(None),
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
    fn has_exact_row_count(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn summarize(&self, req: &AggRequest) -> Option<Scalar> {
        if self.has_no_deletes && req.is_row_count() {
            return req.try_satisfy_from_zone_stats(None, self.row_count, None);
        }
        None
    }

    fn expand<'a>(
        &'a self,
        request: &'a scandal::format::ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        if request.deletes.is_some() {
            return Box::pin(async {
                vortex_error::vortex_bail!(
                    "DuckDB lazy plans cannot apply an external file delete mask"
                )
            });
        }
        if let Some(existing) = self.cached_plan.read().as_ref() {
            let plan = Arc::clone(existing);
            return Box::pin(async move { Ok(plan) });
        }

        // Synchronously stage Round-Trip 1 (whole-file 1-GET OR `12 KiB` header + speculative tail)
        // directly on `io` so `PinnedNodeFuture::flushed_fetches()` > 0 with zero duplicate GETs!
        let staged = stage_open_round1_sync(self.object_id, self.options, io);
        let scheduler = Arc::clone(io.scheduler());
        Box::pin(async move {
            let sub_scope = scheduler.scope();
            let mut sub_sess = scheduler.session(&sub_scope);
            let mut sub_io = IoCx::new(&scheduler, &mut sub_sess, Some(&sub_scope));

            let db =
                finish_open_after_round1(self.object_id, self.options, staged, &mut sub_io).await?;
            if let Some(existing) = self.cached_plan.read().as_ref() {
                return Ok(Arc::clone(existing));
            }
            let plan = db.table_plan(&self.table_name)?;
            vortex_ensure!(
                plan.dtype() == &self.dtype,
                "DuckDbLazyTable dtype mismatch for {:?}: expected {}, found {}",
                self.table_name,
                self.dtype,
                plan.dtype()
            );
            let mut guard = self.cached_plan.write();
            let entry = guard.get_or_insert_with(|| Arc::clone(&plan));
            Ok(Arc::clone(entry))
        })
    }
}
