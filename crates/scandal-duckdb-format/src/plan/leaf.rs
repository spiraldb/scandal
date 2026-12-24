//! Per-RowGroup `LeafNode` (`DuckDbColumnLeaf`) and lazy $O(K)$ `FieldSource` (`DuckDbFieldSource`).

use std::sync::Arc;

use parking_lot::RwLock;
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::io::{ByteRead, FetchPriority, IoIntent, IoRequest, ObjectId, ReadTarget};
use scandal::plan::{
    DecodeContext, FieldMask, FieldMaskExt, FieldOrdinal, FieldSource, KeySlice, LeafNode, Plan,
    ReadBuffers, ReadDiscovery, RowSet, SeekGranularity, SortOrder,
};
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::catalog::{DuckDbColumnDef, DuckDbColumnSegments, DuckDbSegmentDesc, DuckDbTableMeta};
use crate::codec::string::SegmentDictCache;
use crate::codec::{BlockPayloadMap, DuckDbColumnDecoder};
use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::header::{DEFAULT_BLOCK_HEADER_SIZE, DuckDbChecksum, DuckDbFileHeader};
use crate::types::{DuckDbCompression, DuckDbType};

/// Sans-IO `LeafNode` for a single column inside a single DuckDB `RowGroup`.
pub struct DuckDbColumnLeaf {
    object_id: ObjectId,
    header: DuckDbFileHeader,
    col: DuckDbColumnDef,
    rg_rows: u64,
    segments: Arc<DuckDbColumnSegments>,
    verified_blocks: RwLock<FxHashSet<i64>>,
    dict_values_cache: SegmentDictCache,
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
        let has_dict_segments = matches!(col.duckdb_type, DuckDbType::Varchar | DuckDbType::Blob)
            && segments.data.iter().any(|s| {
                matches!(
                    s.compression,
                    DuckDbCompression::Dictionary | DuckDbCompression::DictFsst
                )
            });
        let dict_values_cache = if has_dict_segments {
            SegmentDictCache::new(segments.data.len())
        } else {
            SegmentDictCache::empty()
        };
        Self {
            object_id,
            header,
            col,
            rg_rows,
            segments,
            verified_blocks: RwLock::new(FxHashSet::default()),
            dict_values_cache,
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

    pub(crate) fn block_target(&self, block_id: i64) -> VortexResult<(u64, ReadTarget)> {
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

    fn reads(
        &self,
        rows: &RowSet,
        _buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery> {
        let blocks = self.collect_required_blocks(rows);
        for block_id in blocks {
            let (_, target) = self.block_target(block_id)?;
            out.push(IoRequest::new(
                target,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
        Ok(ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let block_map = self.build_block_payload_map(rows, bufs)?;
        DuckDbColumnDecoder::decode_column_with_dict_cache(
            &self.col,
            &self.segments,
            &block_map,
            rows,
            Some(&self.dict_values_cache),
        )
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
    rows.overlaps_range(seg.row_start..end)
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
        let indices = masks.resolve_struct_indices(&self.table.struct_dtype);
        let mut out = Vec::with_capacity(indices.len());
        for idx in indices {
            out.push((idx, self.get_or_build_leaf(idx)?));
        }
        Ok(out)
    }

    fn resident_field_plan(&self, field: FieldOrdinal) -> Option<Arc<Plan>> {
        self.leaf_cache.read().get(&field.0).cloned()
    }

    fn may_have_field_index(&self, _field: FieldOrdinal) -> bool {
        false
    }

    fn object_ids(&self) -> Option<Vec<ObjectId>> {
        Some(vec![self.object_id])
    }

    fn seek_granularity(&self) -> Option<SeekGranularity> {
        Some(SeekGranularity::Row)
    }
}
