//! Sans-IO DuckDB `.duckdb` format lowering into `scandal::Plan` (`DuckDbDatabase`, `DuckDbPlanBuilder`,
//! `DuckDbFieldSource`, `DuckDbColumnLeaf`, and `DuckDbDeleteSource`).

use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use scandal::io::{ByteRead, FetchPriority, IoIntent, IoRequest, ObjectId, ReadTarget};
use scandal::plan::{
    DecodeCx, DeleteSource, FieldMask, FieldMaskOps, FieldSource, IoCx, KeySlice, LeafNode, Plan,
    ReadBuffers, RowSet, SeekGranularity, SortOrder,
};

use crate::catalog::{
    DuckDbCatalog, DuckDbColumnDef, DuckDbColumnSegments, DuckDbSegmentDesc, DuckDbTableMeta,
};
use crate::codec::{BlockPayloadMap, DuckDbColumnDecoder};
use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::header::{DEFAULT_BLOCK_HEADER_SIZE, DuckDbChecksum, DuckDbFileHeader};
use crate::lazy::{DuckDbLazyRowGroup, DuckDbLazyTable, DuckDbOpenOptions};
use crate::stats::DuckDbRowGroupEvidence;
use crate::types::DuckDbCompression;

/// Zero-I/O `DeleteSource` backed by pre-parsed DuckDB `RowVersionManager` delete vectors.
#[derive(Clone, Debug)]
pub struct DuckDbDeleteSource {
    deleted_rows: RowSet,
}

impl DuckDbDeleteSource {
    /// Wraps committed RowGroup-local `deleted_rows` into a `DuckDbDeleteSource`.
    #[must_use]
    pub const fn new(deleted_rows: RowSet) -> Self {
        Self { deleted_rows }
    }
}

impl DeleteSource for DuckDbDeleteSource {
    fn preloaded(&self) -> scandal::plan::PreloadedDeletes<'_> {
        scandal::plan::PreloadedDeletes::Excluded(&self.deleted_rows)
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let deleted = self.deleted_rows.clone();
        let surviving = surviving.clone();
        Box::pin(io.compute(move |_| Ok(deleted.intersect(&surviving))))
    }
}

/// Sans-IO `LeafNode` for a single column inside a single DuckDB `RowGroup`.
pub struct DuckDbColumnLeaf {
    object_id: ObjectId,
    header: DuckDbFileHeader,
    col: DuckDbColumnDef,
    rg_rows: u64,
    segments: Arc<DuckDbColumnSegments>,
    verified_blocks: RwLock<FxHashSet<i64>>,
}

impl std::fmt::Debug for DuckDbColumnLeaf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbColumnLeaf")
            .field("col", &self.col.name)
            .field("rg_rows", &self.rg_rows)
            .field("data_segments", &self.segments.data.len())
            .finish_non_exhaustive()
    }
}

impl DuckDbColumnLeaf {
    /// Creates a new `DuckDbColumnLeaf`.
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        header: DuckDbFileHeader,
        col: DuckDbColumnDef,
        rg_rows: u64,
        segments: Arc<DuckDbColumnSegments>,
    ) -> Self {
        Self {
            object_id,
            header,
            col,
            rg_rows,
            segments,
            verified_blocks: RwLock::new(FxHashSet::default()),
        }
    }

    fn collect_required_blocks(&self, rows: &RowSet) -> Vec<i64> {
        if rows.is_empty() || self.rg_rows == 0 {
            return Vec::new();
        }
        let mut needed: Vec<i64> = Vec::new();
        let mut push_unique = |bid: i64| {
            if bid >= 0 && !needed.contains(&bid) {
                needed.push(bid);
            }
        };

        for seg in &self.segments.data {
            if !segment_overlaps(seg, rows) {
                continue;
            }
            if !matches!(
                seg.compression,
                DuckDbCompression::Constant | DuckDbCompression::Empty
            ) {
                push_unique(seg.block.block_id);
                for &ov in &seg.overflow_blocks {
                    push_unique(ov);
                }
            }
        }

        if self.col.nullable && !self.segments.validity.is_empty() {
            let mut any_encoded_null = false;
            let mut any_valid = false;
            for vseg in &self.segments.validity {
                if !segment_overlaps(vseg, rows) {
                    continue;
                }
                if vseg.compression == DuckDbCompression::Empty {
                    any_valid = true;
                } else {
                    any_encoded_null |= vseg.stats.has_null;
                    any_valid |= vseg.stats.has_no_null;
                }
            }
            if any_encoded_null && any_valid {
                for vseg in &self.segments.validity {
                    if !segment_overlaps(vseg, rows) {
                        continue;
                    }
                    if !matches!(
                        vseg.compression,
                        DuckDbCompression::Constant | DuckDbCompression::Empty
                    ) {
                        push_unique(vseg.block.block_id);
                    }
                }
            }
        }

        needed.sort_unstable();
        needed
    }

    fn block_target(&self, block_id: i64) -> VortexResult<(u64, ReadTarget)> {
        let file_off = self.header.active_db.block_file_offset(block_id)?;
        let alloc_u32 = u32::try_from(self.header.active_db.block_alloc_size)
            .map_err(|e| vortex_err!("block_alloc_size exceeds u32: {e}"))?;
        Ok((
            file_off,
            ReadTarget::new(self.object_id, ByteRead::range(file_off, alloc_u32)),
        ))
    }

    pub(crate) const fn col_def(&self) -> &DuckDbColumnDef {
        &self.col
    }

    pub(crate) const fn rg_rows(&self) -> u64 {
        self.rg_rows
    }

    pub(crate) fn segments(&self) -> &DuckDbColumnSegments {
        &self.segments
    }

    pub(crate) fn build_block_payload_map(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<BlockPayloadMap> {
        let needed = self.collect_required_blocks(rows);
        let mut block_map = BlockPayloadMap::with_capacity(needed.len());
        let alloc_len = usize::try_from(self.header.active_db.block_alloc_size)
            .map_err(|_| vortex_err!("block_alloc_size overflow"))?;

        for block_id in needed {
            let (file_off, target) = self.block_target(block_id)?;
            let handle = bufs.get(&target).ok_or_else(|| {
                vortex_err!("Missing ReadBuffer for DuckDB block {block_id} ({target:?})")
            })?;
            let host = handle
                .as_host_opt()
                .ok_or_else(|| vortex_err!("Expected host BufferHandle for DuckDB decode"))?;
            let slice = host.as_slice();
            vortex_ensure!(
                slice.len() >= alloc_len,
                "Short DuckDB block {block_id}: need {alloc_len}, got {}",
                slice.len()
            );
            let block_raw = &slice[..alloc_len];
            let already_verified = self.verified_blocks.read().contains(&block_id);
            if !already_verified {
                DuckDbChecksum::verify_block(block_raw, file_off)?;
                self.verified_blocks.write().insert(block_id);
            }
            let payload = host.slice(DEFAULT_BLOCK_HEADER_SIZE..alloc_len);
            block_map.insert(block_id, payload);
        }
        Ok(block_map)
    }
}

impl LeafNode for DuckDbColumnLeaf {
    fn row_count(&self) -> u64 {
        self.rg_rows
    }

    fn dtype(&self) -> &DType {
        &self.col.vortex_dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        let blocks = self.collect_required_blocks(rows);
        for block_id in blocks {
            if let Ok((_, target)) = self.block_target(block_id) {
                out.push(IoRequest::new(
                    target,
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let block_map = self.build_block_payload_map(rows, bufs)?;
        DuckDbColumnDecoder::decode_column(&self.col, &self.segments, &block_map, rows)
    }

    fn probe_sorted(
        &self,
        keys: &KeySlice<'_>,
        order: &SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        crate::probe::DuckDbSortedProber::probe_leaf(self, keys, *order, bufs)
    }
}

#[inline]
fn segment_overlaps(seg: &DuckDbSegmentDesc, rows: &RowSet) -> bool {
    let end = seg.row_start.saturating_add(seg.tuple_count);
    !rows
        .intersect(&RowSet::from_range(seg.row_start..end))
        .is_empty()
}

/// $O(K)$ lazy `FieldSource` for a single DuckDB `RowGroup`.
pub struct DuckDbFieldSource {
    object_id: ObjectId,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    row_group_idx: usize,
    rg_rows: u64,
    leaf_cache: RwLock<FxHashMap<usize, Arc<Plan>>>,
}

impl std::fmt::Debug for DuckDbFieldSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbFieldSource")
            .field("table", &self.table.table_name)
            .field("row_group_idx", &self.row_group_idx)
            .field("rg_rows", &self.rg_rows)
            .finish_non_exhaustive()
    }
}

impl DuckDbFieldSource {
    /// Creates a new `DuckDbFieldSource` for `row_group_idx`.
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        table: Arc<DuckDbTableMeta>,
        meta_store: Arc<MetadataBlockStore>,
        row_group_idx: usize,
    ) -> Self {
        let rg_rows = table.row_groups[row_group_idx].tuple_count;
        Self {
            object_id,
            table,
            meta_store,
            row_group_idx,
            rg_rows,
            leaf_cache: RwLock::new(FxHashMap::default()),
        }
    }

    fn get_or_build_leaf(&self, col_idx: usize) -> VortexResult<Arc<Plan>> {
        if let Some(existing) = self.leaf_cache.read().get(&col_idx) {
            return Ok(Arc::clone(existing));
        }
        let col_def = self
            .table
            .columns
            .get(col_idx)
            .ok_or_else(|| vortex_err!("DuckDB column index {col_idx} out of bounds"))?
            .clone();
        let segs = self
            .table
            .load_column_segments(&self.meta_store, self.row_group_idx, col_idx)
            .map_err(|e| match e {
                MetaReadError::NeedBlock(b) => {
                    vortex_err!("Missing prefetched DuckDB metadata block {b} for column {col_idx}. Open with eager column discovery for synchronous access")
                }
                MetaReadError::Corrupt(err) => err,
            })?;
        let leaf = DuckDbColumnLeaf::new(
            self.object_id,
            self.table.header_copy(&self.meta_store)?,
            col_def,
            self.rg_rows,
            segs,
        );
        let plan = Arc::new(Plan::Leaf(Arc::new(leaf)));
        let mut guard = self.leaf_cache.write();
        let entry = guard.entry(col_idx).or_insert_with(|| Arc::clone(&plan));
        Ok(Arc::clone(entry))
    }
}

impl FieldSource for DuckDbFieldSource {
    fn dtype(&self) -> &DType {
        &self.table.struct_dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = FieldMaskOps::resolve_struct_indices(&self.table.struct_dtype, masks);
        let mut out = Vec::with_capacity(indices.len());
        for idx in indices {
            out.push((idx, self.get_or_build_leaf(idx)?));
        }
        Ok(out)
    }
}

/// Opened sans-IO handle to a `.duckdb` database file (`Catalog` + `MetadataBlockStore`).
#[derive(Clone, Debug)]
pub struct DuckDbDatabase {
    pub(crate) registry: Option<std::sync::Weak<scandal::io::IoScheduler>>,
    object_id: ObjectId,
    catalog: Arc<DuckDbCatalog>,
    meta_store: Arc<MetadataBlockStore>,
    options: DuckDbOpenOptions,
}

impl DuckDbDatabase {
    /// Open with eager column discovery and the default read policy.
    pub async fn open(object_id: ObjectId, io: &mut IoCx<'_>) -> VortexResult<Self> {
        Self::open_with_options(object_id, DuckDbOpenOptions::new(), io).await
    }

    /// Opens a `.duckdb` database synchronously from an in-memory [`Bytes`] image (zero I/O, zero syscalls).
    pub fn from_bytes(object_id: ObjectId, file_bytes: &Bytes) -> VortexResult<Self> {
        crate::discovery::from_image(object_id, file_bytes, DuckDbOpenOptions::new())
    }

    pub(crate) fn from_raw_parts(
        object_id: ObjectId,
        catalog: Arc<DuckDbCatalog>,
        meta_store: Arc<MetadataBlockStore>,
        options: DuckDbOpenOptions,
    ) -> Self {
        Self {
            object_id,
            registry: None,
            catalog,
            meta_store,
            options,
        }
    }

    // In-memory images have a caller-supplied object id. An I/O open
    // already knows the unique registry in which that id was allocated.
    pub(crate) fn table_on(
        &self,
        table_name: &str,
        scheduler: &Arc<scandal::io::IoScheduler>,
    ) -> VortexResult<&DuckDbTableMeta> {
        vortex_ensure!(
            self.registry
                .as_ref()
                .is_none_or(|id| id.ptr_eq(&Arc::downgrade(scheduler))),
            "DuckDB object belongs to another I/O scheduler"
        );
        self.catalog()
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))
    }

    /// Returns the parsed [`DuckDbCatalog`].
    #[inline]
    #[must_use]
    pub fn catalog(&self) -> &DuckDbCatalog {
        &self.catalog
    }

    /// Returns the `ObjectId` registered for this database file.
    #[inline]
    #[must_use]
    pub const fn object_id(&self) -> ObjectId {
        self.object_id
    }

    /// Returns a reference to the [`MetadataBlockStore`].
    #[inline]
    #[must_use]
    pub fn metadata_store(&self) -> &Arc<MetadataBlockStore> {
        &self.meta_store
    }

    /// Builds a [`DuckDbPlanBuilder`] for `table_name` (`"table"` or `"schema.table"`).
    pub fn table_builder(&self, table_name: &str) -> VortexResult<DuckDbPlanBuilder> {
        let tbl = self
            .catalog
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))?;
        Ok(DuckDbPlanBuilder::new(
            self.object_id,
            Arc::new(tbl.clone()),
            Arc::clone(&self.meta_store),
        )
        .with_lazy_row_groups(self.options.lazy_row_groups))
    }

    /// Lowers `table_name` directly into a `scandal::Plan`.
    pub fn table_plan(&self, table_name: &str) -> VortexResult<Arc<Plan>> {
        self.table_builder(table_name)?.build()
    }
}

/// Builder lowering a [`DuckDbTableMeta`] into `Plan::Concat` -> (`Plan::Lazy` | `Plan::Deleted` -> `Plan::Zoned` -> `Plan::Struct`).
#[derive(Clone, Debug)]
pub struct DuckDbPlanBuilder {
    object_id: ObjectId,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    lazy_row_groups: bool,
    surviving_row_groups: Option<Vec<usize>>,
}

impl DuckDbPlanBuilder {
    /// Creates a new `DuckDbPlanBuilder`.
    #[must_use]
    pub const fn new(
        object_id: ObjectId,
        table: Arc<DuckDbTableMeta>,
        meta_store: Arc<MetadataBlockStore>,
    ) -> Self {
        Self {
            object_id,
            table,
            meta_store,
            lazy_row_groups: false,
            surviving_row_groups: None,
        }
    }

    /// Wraps each non-empty `RowGroup` in `Plan::Lazy(DuckDbLazyRowGroup)` when `lazy == true`.
    #[must_use]
    pub const fn with_lazy_row_groups(mut self, lazy: bool) -> Self {
        self.lazy_row_groups = lazy;
        self
    }

    /// Restricts plan lowering to an explicit ordered subset of surviving `RowGroup` indices.
    #[must_use]
    pub fn with_surviving_row_groups(mut self, row_groups: Vec<usize>) -> Self {
        self.surviving_row_groups = Some(row_groups);
        self
    }

    /// Constructs an unopened `Plan::Lazy(DuckDbLazyTable)` (`0` S3 GETs until `Scan` expands it).
    #[must_use]
    pub fn lazy_table(
        object_id: ObjectId,
        table_name: impl Into<String>,
        dtype: DType,
        row_count: u64,
        options: DuckDbOpenOptions,
    ) -> Arc<Plan> {
        DuckDbLazyTable::new(object_id, table_name, dtype, row_count, options).into_plan()
    }

    /// Returns the table metadata.
    #[inline]
    #[must_use]
    pub fn table_meta(&self) -> &DuckDbTableMeta {
        &self.table
    }

    /// Lowers the DuckDB table into a concrete [`scandal::Plan`].
    pub fn build(&self) -> VortexResult<Arc<Plan>> {
        let non_empty_rgs: Vec<usize> = match &self.surviving_row_groups {
            Some(subset) => subset
                .iter()
                .copied()
                .filter(|&i| {
                    self.table
                        .row_groups
                        .get(i)
                        .is_some_and(|rg| rg.tuple_count > 0)
                })
                .collect(),
            None => self
                .table
                .row_groups
                .iter()
                .enumerate()
                .filter_map(|(i, rg)| (rg.tuple_count > 0).then_some(i))
                .collect(),
        };

        if non_empty_rgs.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: self.table.struct_dtype.clone(),
            }));
        }

        let mut children = Vec::with_capacity(non_empty_rgs.len());

        for rg_idx in non_empty_rgs {
            let rg_plan = if self.lazy_row_groups {
                Arc::new(Plan::Lazy(Arc::new(DuckDbLazyRowGroup::new(
                    self.object_id,
                    Arc::clone(&self.table),
                    Arc::clone(&self.meta_store),
                    rg_idx,
                ))))
            } else {
                build_single_row_group_plan(self.object_id, &self.table, &self.meta_store, rg_idx)
            };
            children.push(rg_plan);
        }

        if children.len() == 1 {
            return Ok(children.remove(0));
        }

        Plan::try_from_partitions(self.table.struct_dtype.clone(), children)
    }
}

pub(crate) fn build_single_row_group_plan(
    object_id: ObjectId,
    table: &Arc<DuckDbTableMeta>,
    meta_store: &Arc<MetadataBlockStore>,
    rg_idx: usize,
) -> Arc<Plan> {
    let rg = &table.row_groups[rg_idx];
    let rg_rows = rg.tuple_count;

    let field_source =
        DuckDbFieldSource::new(object_id, Arc::clone(table), Arc::clone(meta_store), rg_idx);
    let struct_plan = Arc::new(Plan::Struct {
        row_count: rg_rows,
        fields: Arc::new(field_source),
    });

    let evidence = DuckDbRowGroupEvidence::new(Arc::clone(table), Arc::clone(meta_store), rg_idx)
        .with_object_id(object_id);
    let zoned_plan = Arc::new(Plan::zoned(struct_plan, Arc::new(evidence)));

    if let Some(ref deleted) = rg.deleted_rows {
        Arc::new(Plan::Deleted {
            data: zoned_plan,
            deletes: Arc::new(DuckDbDeleteSource::new(deleted.clone())),
        })
    } else {
        zoned_plan
    }
}
