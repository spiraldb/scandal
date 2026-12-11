//! Sans-IO DuckDB `.duckdb` format lowering into `scandal::Plan` (`DuckDbDatabase`, `DuckDbPlanBuilder`,
//! `DuckDbFieldTable`, `DuckDbColumnLeaf`, and `DuckDbDeleteSource`).

use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use scandal::io::{
    ByteRead, IoIntent, IoRequest, IoRequestId, ObjectId, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use scandal::plan::{
    DeleteSource, EvalCx, FieldMask, FieldMaskOps, FieldTable, IoCx, KeySlice, LeafNode, Plan,
    ReadBuffers, RowSet, SeekGranularity, SortOrder,
};

use crate::catalog::{
    DuckDbCatalog, DuckDbColumnDef, DuckDbColumnSegments, DuckDbSegmentDesc, DuckDbTableMeta,
};
use crate::codec::{BlockPayloadMap, DuckDbColumnDecoder};
use crate::deser::{MetaBlockPointer, MetaReadError, MetadataBlockStore};
use crate::header::{
    BLOCK_START, DEFAULT_BLOCK_ALLOC_SIZE, DEFAULT_BLOCK_HEADER_SIZE, DuckDbChecksum,
    DuckDbFileHeader,
};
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
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let out = self.deleted_rows.intersect(surviving);
        Box::pin(async move { Ok(out) })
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
        for (idx, block_id) in blocks.into_iter().enumerate() {
            if let Ok((_, target)) = self.block_target(block_id) {
                out.push(IoRequest::new(
                    IoRequestId(idx as u64),
                    target,
                    IoIntent::Fetch(Priority::Demand),
                ));
            }
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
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

/// $O(K)$ lazy `FieldTable` for a single DuckDB `RowGroup`.
pub struct DuckDbFieldTable {
    object_id: ObjectId,
    table: Arc<DuckDbTableMeta>,
    meta_store: Arc<MetadataBlockStore>,
    row_group_idx: usize,
    rg_rows: u64,
    leaf_cache: RwLock<FxHashMap<usize, Arc<Plan>>>,
}

impl std::fmt::Debug for DuckDbFieldTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckDbFieldTable")
            .field("table", &self.table.table_name)
            .field("row_group_idx", &self.row_group_idx)
            .field("rg_rows", &self.rg_rows)
            .finish_non_exhaustive()
    }
}

impl DuckDbFieldTable {
    /// Creates a new `DuckDbFieldTable` for `row_group_idx`.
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
                    vortex_err!("Missing prefetched DuckDB metadata block {b}")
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

impl FieldTable for DuckDbFieldTable {
    fn dtype(&self) -> &DType {
        &self.table.struct_dtype
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = FieldMaskOps::resolve_struct_indices(&self.table.struct_dtype, masks);
        let mut out = Vec::with_capacity(indices.len());
        for idx in indices {
            out.push((idx, self.get_or_build_leaf(idx)?));
        }
        Ok(out)
    }
}

#[derive(Debug)]
struct EmptyDuckDbFieldTable {
    dtype: DType,
}

impl FieldTable for EmptyDuckDbFieldTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let DType::Struct(sf, _) = &self.dtype else {
            return Ok(Vec::new());
        };
        let ids = FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
        let mut out = Vec::with_capacity(ids.len());
        for idx in ids {
            let dt = sf
                .field_by_index(idx)
                .ok_or_else(|| vortex_err!("Missing field {idx} on empty DuckDB table"))?;
            out.push((
                idx,
                Arc::new(Plan::Leaf(Arc::new(EmptyDuckDbLeaf { dtype: dt }))),
            ));
        }
        Ok(out)
    }
}

#[derive(Debug)]
struct EmptyDuckDbLeaf {
    dtype: DType,
}

impl LeafNode for EmptyDuckDbLeaf {
    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        if let DType::Struct(_, _) = &self.dtype {
            return Ok(StructArray::try_new(
                FieldNames::default(),
                Vec::new(),
                0,
                Validity::NonNullable,
            )?
            .into_array());
        }
        let mut builder =
            builder_with_capacity_in(&self.dtype, 0, BufferAllocatorRef::static_ref());
        Ok(builder.finish())
    }
}

/// Opened sans-IO handle to a `.duckdb` database file (`Catalog` + `MetadataBlockStore`).
#[derive(Clone, Debug)]
pub struct DuckDbDatabase {
    object_id: ObjectId,
    catalog: Arc<DuckDbCatalog>,
    meta_store: Arc<MetadataBlockStore>,
    options: DuckDbOpenOptions,
}

impl DuckDbDatabase {
    /// Opens and parses a `.duckdb` database file asynchronously through `IoScheduler` (`0` syscalls in core!):
    /// 1. Small files (`<= 512 KiB`) with known object length open in **1 single S3 GET**.
    /// 2. Otherwise reads the `12,288`-byte header prefix (`MainHeader` + dual `DatabaseHeader`s).
    /// 3. Reads `free_list` + `meta_block` and fetches all remaining metadata blocks in **1 coalesced batch**.
    pub async fn open(object_id: ObjectId, io: &mut IoCx<'_>) -> VortexResult<Self> {
        Self::open_with_options(object_id, DuckDbOpenOptions::new(), io).await
    }

    /// Opens a `.duckdb` database file with explicit [`DuckDbOpenOptions`] (supporting S3 1-RTT
    /// pipelined tail metadata open and deferred per-RowGroup `Plan::Lazy` expansion).
    pub async fn open_with_options(
        object_id: ObjectId,
        options: DuckDbOpenOptions,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let staged = stage_open_round1_sync(object_id, options, io);
        finish_open_after_round1(object_id, options, staged, io).await
    }

    /// Opens a `.duckdb` database synchronously from an in-memory [`Bytes`] image (zero I/O, zero syscalls).
    pub fn from_bytes(object_id: ObjectId, file_bytes: &Bytes) -> VortexResult<Self> {
        Self::from_bytes_with_options(object_id, file_bytes, DuckDbOpenOptions::new())
    }

    pub(crate) fn from_raw_parts(
        object_id: ObjectId,
        catalog: Arc<DuckDbCatalog>,
        meta_store: Arc<MetadataBlockStore>,
        options: DuckDbOpenOptions,
    ) -> Self {
        Self {
            object_id,
            catalog,
            meta_store,
            options,
        }
    }

    pub(crate) fn from_bytes_with_options(
        object_id: ObjectId,
        file_bytes: &Bytes,
        options: DuckDbOpenOptions,
    ) -> VortexResult<Self> {
        let header = DuckDbFileHeader::parse_prefix(file_bytes.as_ref())?;
        let meta_store = MetadataBlockStore::with_header(header.clone());
        if let Ok(hdr_end) = usize::try_from(BLOCK_START)
            && file_bytes.len() >= hdr_end
        {
            meta_store.set_raw_header(file_bytes.slice(..hdr_end));
        }
        let alloc_sz = usize::try_from(header.active_db.block_alloc_size)
            .map_err(|_| vortex_err!("block_alloc_size overflow"))?;

        let load_from_mem = |bid: i64, store: &MetadataBlockStore| -> VortexResult<()> {
            if store.contains(bid) {
                return Ok(());
            }
            let off = header.active_db.block_file_offset(bid)?;
            let off_usize =
                usize::try_from(off).map_err(|_| vortex_err!("block offset overflow"))?;
            vortex_ensure!(
                off_usize + alloc_sz <= file_bytes.len(),
                "In-memory .duckdb image truncated at block {bid}"
            );
            let raw = &file_bytes.as_ref()[off_usize..off_usize + alloc_sz];
            DuckDbChecksum::verify_block(raw, off)?;
            store.insert_raw(bid, file_bytes.slice(off_usize..off_usize + alloc_sz));
            Ok(())
        };

        // `file_bytes` is already resident in memory (e.g. 1-GET small-file fast path), so load
        // all registered `free_list` metadata blocks unconditionally in 0 I/O even when
        // `options.defer_column_metadata == true`!
        if header.active_db.has_meta_block() {
            let free_ptr = MetaBlockPointer::new(header.active_db.free_list, 0);
            if free_ptr.is_valid() {
                load_from_mem(free_ptr.block_id(), &meta_store)?;
                loop {
                    match DuckDbCatalog::read_registered_metadata_blocks(&header, &meta_store) {
                        Ok(ids) => {
                            for id in ids {
                                load_from_mem(id, &meta_store)?;
                            }
                            break;
                        }
                        Err(MetaReadError::NeedBlock(bid)) => load_from_mem(bid, &meta_store)?,
                        Err(MetaReadError::Corrupt(e)) => return Err(e),
                    }
                }
            }
        }

        let catalog = loop {
            match DuckDbCatalog::parse(header.clone(), &meta_store) {
                Ok(cat) => break cat,
                Err(MetaReadError::NeedBlock(bid)) => load_from_mem(bid, &meta_store)?,
                Err(MetaReadError::Corrupt(e)) => return Err(e),
            }
        };

        Ok(Self {
            object_id,
            catalog: Arc::new(catalog),
            meta_store: Arc::new(meta_store),
            options,
        })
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

/// Builder lowering a [`DuckDbTableMeta`] into `Plan::Concat` -> (`Plan::Lazy` | `Plan::Deleted` -> `Plan::Indexed` -> `Plan::Struct`).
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
            return Ok(Arc::new(Plan::Struct {
                row_count: 0,
                fields: Arc::new(EmptyDuckDbFieldTable {
                    dtype: self.table.struct_dtype.clone(),
                }),
            }));
        }

        let mut children = Vec::with_capacity(non_empty_rgs.len());
        let mut concat_rows = 0u64;

        for rg_idx in non_empty_rgs {
            let rg_rows = self.table.row_groups[rg_idx].tuple_count;
            concat_rows = concat_rows.saturating_add(rg_rows);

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

        Ok(Arc::new(Plan::Concat {
            row_count: concat_rows,
            dtype: self.table.struct_dtype.clone(),
            children,
        }))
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

    let field_table =
        DuckDbFieldTable::new(object_id, Arc::clone(table), Arc::clone(meta_store), rg_idx);
    let struct_plan = Arc::new(Plan::Struct {
        row_count: rg_rows,
        fields: Arc::new(field_table),
    });

    let evidence = DuckDbRowGroupEvidence::new(Arc::clone(table), Arc::clone(meta_store), rg_idx)
        .with_object_id(object_id);
    let indexed_plan = Arc::new(Plan::Indexed {
        data: struct_plan,
        evidence: Arc::new(evidence),
    });

    if let Some(ref deleted) = rg.deleted_rows {
        Arc::new(Plan::Deleted {
            data: indexed_plan,
            deletes: Arc::new(DuckDbDeleteSource::new(deleted.clone())),
        })
    } else {
        indexed_plan
    }
}

pub(crate) enum StagedOpenRound1 {
    SmallWholeFile {
        len_usize: usize,
        batch: ReadBatch,
    },
    HeaderAndTail {
        spec_tail_info: Option<(i64, usize)>,
        batch: ReadBatch,
    },
}

/// Synchronously stages Round-Trip 1 of [`DuckDbDatabase::open_with_options`] onto `io` (so
/// `PinnedNodeFuture::flushed_fetches()` increments immediately with zero duplicate GETs).
pub(crate) fn stage_open_round1_sync(
    object_id: ObjectId,
    options: DuckDbOpenOptions,
    io: &mut IoCx<'_>,
) -> StagedOpenRound1 {
    let known_len = io.scheduler().object_len(object_id);

    if let Some(file_len) = known_len
        && file_len >= BLOCK_START
        && file_len <= options.small_file_single_get_limit
        && let Ok(len_u32) = u32::try_from(file_len)
        && let Ok(len_usize) = usize::try_from(file_len)
    {
        let batch = submit_targets_sync(
            &[ReadTarget::new(object_id, ByteRead::range(0, len_u32))],
            Priority::Pioneer,
            io,
        );
        return StagedOpenRound1::SmallWholeFile { len_usize, batch };
    }

    let hdr_len = u32::try_from(BLOCK_START).unwrap_or(12_288);
    let mut r1_targets = vec![ReadTarget::new(object_id, ByteRead::range(0, hdr_len))];
    let mut spec_tail_info: Option<(i64, usize)> = None;

    if options.speculative_tail_blocks > 0
        && let Some(file_len) = known_len
        && file_len > BLOCK_START
        && (file_len - BLOCK_START).is_multiple_of(DEFAULT_BLOCK_ALLOC_SIZE)
    {
        let total_blocks = (file_len - BLOCK_START) / DEFAULT_BLOCK_ALLOC_SIZE;
        let tail_cnt = (options.speculative_tail_blocks as u64).min(total_blocks);
        if tail_cnt > 0
            && let Ok(tail_len_u32) = u32::try_from(tail_cnt * DEFAULT_BLOCK_ALLOC_SIZE)
            && let Ok(first_bid) = i64::try_from(total_blocks - tail_cnt)
            && let Ok(cnt_usize) = usize::try_from(tail_cnt)
        {
            let tail_off = BLOCK_START + (total_blocks - tail_cnt) * DEFAULT_BLOCK_ALLOC_SIZE;
            r1_targets.push(ReadTarget::new(
                object_id,
                ByteRead::range(tail_off, tail_len_u32),
            ));
            spec_tail_info = Some((first_bid, cnt_usize));
        }
    }

    let batch = submit_targets_sync(&r1_targets, Priority::Pioneer, io);
    StagedOpenRound1::HeaderAndTail {
        spec_tail_info,
        batch,
    }
}

pub(crate) async fn finish_open_after_round1(
    object_id: ObjectId,
    options: DuckDbOpenOptions,
    staged: StagedOpenRound1,
    io: &mut IoCx<'_>,
) -> VortexResult<DuckDbDatabase> {
    match staged {
        StagedOpenRound1::SmallWholeFile { len_usize, batch } => {
            let handles = await_read_batch(batch).await?;
            let slice = host_slice(&handles[0])?;
            vortex_ensure!(
                slice.len() >= len_usize,
                "Short whole-file DuckDB read: expected {len_usize}, got {}",
                slice.len()
            );
            let bytes = Bytes::copy_from_slice(&slice[..len_usize]);
            DuckDbDatabase::from_bytes_with_options(object_id, &bytes, options)
        }
        StagedOpenRound1::HeaderAndTail {
            spec_tail_info,
            batch,
        } => {
            let r1_handles = await_read_batch(batch).await?;
            let hdr_slice = host_slice(&r1_handles[0])?;
            let header = DuckDbFileHeader::parse_prefix(hdr_slice)?;
            let meta_store = MetadataBlockStore::with_header(header.clone());
            if let Ok(hdr_end) = usize::try_from(BLOCK_START)
                && hdr_slice.len() >= hdr_end
            {
                meta_store.set_raw_header(Bytes::copy_from_slice(&hdr_slice[..hdr_end]));
            }

            let mut speculative_raw: FxHashMap<i64, Bytes> = FxHashMap::default();
            if let Some((first_bid, cnt)) = spec_tail_info
                && r1_handles.len() >= 2
                && header.active_db.block_alloc_size == DEFAULT_BLOCK_ALLOC_SIZE
                && let Ok(alloc_usize) = usize::try_from(DEFAULT_BLOCK_ALLOC_SIZE)
            {
                let tail_slice = host_slice(&r1_handles[1])?;
                if tail_slice.len() >= cnt * alloc_usize {
                    for i in 0..cnt {
                        let bid = first_bid + (i as i64);
                        let s = i * alloc_usize;
                        speculative_raw
                            .insert(bid, Bytes::copy_from_slice(&tail_slice[s..s + alloc_usize]));
                    }
                }
            }

            if !header.active_db.has_meta_block() {
                let catalog = DuckDbCatalog::parse(header, &meta_store)
                    .map_err(|e| vortex_err!("Catalog parse error: {e:?}"))?;
                return Ok(DuckDbDatabase {
                    object_id,
                    catalog: Arc::new(catalog),
                    meta_store: Arc::new(meta_store),
                    options,
                });
            }

            if !options.defer_column_metadata {
                let mut initial_blocks = Vec::new();
                let free_ptr = MetaBlockPointer::new(header.active_db.free_list, 0);
                if free_ptr.is_valid() {
                    initial_blocks.push(free_ptr.block_id());
                }
                let root_ptr = MetaBlockPointer::new(header.active_db.meta_block, 0);
                if root_ptr.is_valid() && !initial_blocks.contains(&root_ptr.block_id()) {
                    initial_blocks.push(root_ptr.block_id());
                }
                satisfy_from_speculative_or_fetch(
                    object_id,
                    &header,
                    &initial_blocks,
                    &mut speculative_raw,
                    &meta_store,
                    io,
                )
                .await?;

                loop {
                    match DuckDbCatalog::read_registered_metadata_blocks(&header, &meta_store) {
                        Ok(all_meta_ids) => {
                            let missing: Vec<i64> = all_meta_ids
                                .into_iter()
                                .filter(|&bid| !meta_store.contains(bid))
                                .collect();
                            if !missing.is_empty() {
                                satisfy_from_speculative_or_fetch(
                                    object_id,
                                    &header,
                                    &missing,
                                    &mut speculative_raw,
                                    &meta_store,
                                    io,
                                )
                                .await?;
                            }
                            break;
                        }
                        Err(MetaReadError::NeedBlock(bid)) => {
                            satisfy_from_speculative_or_fetch(
                                object_id,
                                &header,
                                &[bid],
                                &mut speculative_raw,
                                &meta_store,
                                io,
                            )
                            .await?;
                        }
                        Err(MetaReadError::Corrupt(err)) => return Err(err),
                    }
                }
            } else {
                let root_ptr = MetaBlockPointer::new(header.active_db.meta_block, 0);
                if root_ptr.is_valid() {
                    satisfy_from_speculative_or_fetch(
                        object_id,
                        &header,
                        &[root_ptr.block_id()],
                        &mut speculative_raw,
                        &meta_store,
                        io,
                    )
                    .await?;
                }
            }

            let catalog = loop {
                match DuckDbCatalog::parse(header.clone(), &meta_store) {
                    Ok(cat) => break cat,
                    Err(MetaReadError::NeedBlock(bid)) => {
                        satisfy_from_speculative_or_fetch(
                            object_id,
                            &header,
                            &[bid],
                            &mut speculative_raw,
                            &meta_store,
                            io,
                        )
                        .await?;
                    }
                    Err(MetaReadError::Corrupt(err)) => return Err(err),
                }
            };

            Ok(DuckDbDatabase {
                object_id,
                catalog: Arc::new(catalog),
                meta_store: Arc::new(meta_store),
                options,
            })
        }
    }
}

async fn satisfy_from_speculative_or_fetch(
    object_id: ObjectId,
    header: &DuckDbFileHeader,
    block_ids: &[i64],
    speculative_raw: &mut FxHashMap<i64, Bytes>,
    store: &MetadataBlockStore,
    io: &mut IoCx<'_>,
) -> VortexResult<()> {
    let mut still_missing = Vec::new();
    for &bid in block_ids {
        if bid < 0 || store.contains(bid) {
            continue;
        }
        if let Some(raw) = speculative_raw.remove(&bid) {
            let off = header.active_db.block_file_offset(bid)?;
            if DuckDbChecksum::verify_block(raw.as_ref(), off).is_ok() {
                store.insert_raw(bid, raw);
                continue;
            }
        }
        if !still_missing.contains(&bid) {
            still_missing.push(bid);
        }
    }
    if !still_missing.is_empty() {
        fetch_and_insert_meta_blocks(object_id, header, &still_missing, store, io).await?;
    }
    Ok(())
}

pub(crate) struct PendingMetaBatch {
    unique_ids: Vec<i64>,
    offsets: Vec<u64>,
    alloc_usize: usize,
    batch: ReadBatch,
}

pub(crate) fn submit_meta_blocks_sync(
    object_id: ObjectId,
    header: &DuckDbFileHeader,
    block_ids: &[i64],
    store: &MetadataBlockStore,
    io: &mut IoCx<'_>,
) -> VortexResult<Option<PendingMetaBatch>> {
    let mut unique_ids = Vec::with_capacity(block_ids.len());
    for &bid in block_ids {
        if bid >= 0 && !store.contains(bid) && !unique_ids.contains(&bid) {
            unique_ids.push(bid);
        }
    }
    if unique_ids.is_empty() {
        return Ok(None);
    }
    unique_ids.sort_unstable();

    let alloc_u32 = u32::try_from(header.active_db.block_alloc_size)
        .map_err(|e| vortex_err!("block_alloc_size exceeds u32: {e}"))?;
    let alloc_usize = alloc_u32 as usize;

    let mut targets = Vec::with_capacity(unique_ids.len());
    let mut offsets = Vec::with_capacity(unique_ids.len());
    for &bid in &unique_ids {
        let off = header.active_db.block_file_offset(bid)?;
        offsets.push(off);
        targets.push(ReadTarget::new(object_id, ByteRead::range(off, alloc_u32)));
    }

    let batch = submit_targets_sync(&targets, Priority::Pioneer, io);
    Ok(Some(PendingMetaBatch {
        unique_ids,
        offsets,
        alloc_usize,
        batch,
    }))
}

pub(crate) async fn complete_meta_blocks_batch(
    pending: PendingMetaBatch,
    store: &MetadataBlockStore,
) -> VortexResult<()> {
    let handles = await_read_batch(pending.batch).await?;
    for ((&bid, &off), handle) in pending
        .unique_ids
        .iter()
        .zip(pending.offsets.iter())
        .zip(handles.iter())
    {
        let slice = host_slice(handle)?;
        vortex_ensure!(
            slice.len() >= pending.alloc_usize,
            "Short DuckDB metadata block {bid}: need {}, got {}",
            pending.alloc_usize,
            slice.len()
        );
        let raw = &slice[..pending.alloc_usize];
        DuckDbChecksum::verify_block(raw, off)?;
        store.insert_raw(bid, Bytes::copy_from_slice(raw));
    }
    Ok(())
}

pub(crate) async fn fetch_and_insert_meta_blocks(
    object_id: ObjectId,
    header: &DuckDbFileHeader,
    block_ids: &[i64],
    store: &MetadataBlockStore,
    io: &mut IoCx<'_>,
) -> VortexResult<()> {
    if let Some(pending) = submit_meta_blocks_sync(object_id, header, block_ids, store, io)? {
        complete_meta_blocks_batch(pending, store).await?;
    }
    Ok(())
}

pub(crate) fn submit_targets_sync(
    targets: &[ReadTarget],
    priority: Priority,
    io: &mut IoCx<'_>,
) -> ReadBatch {
    let mut builder = ReadBatchBuilder::with_capacity(targets.len());
    for &target in targets {
        let _ = builder.add_fetch(target);
    }
    let batch = io.session_mut().submit_batch(builder, priority);
    io.flush();
    batch
}

pub(crate) async fn await_read_batch(batch: ReadBatch) -> VortexResult<Vec<BufferHandle>> {
    std::future::poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                match batch.poll() {
                    ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                    ReadBatchStep::Blocked(_) => std::task::Poll::Pending,
                }
            } else {
                std::task::Poll::Pending
            }
        }
    })
    .await
    .map_err(|e| vortex_err!("{e}"))
}

fn host_slice(handle: &BufferHandle) -> VortexResult<&[u8]> {
    let host = handle
        .as_host_opt()
        .ok_or_else(|| vortex_err!("Expected host BufferHandle"))?;
    Ok(host.as_slice())
}
