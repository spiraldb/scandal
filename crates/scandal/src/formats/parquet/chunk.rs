//! Sans-IO Parquet column-chunk `LeafNode`, 100%-dict `Plan::Dict` lowering (`R18`), and $O(K)$ `FieldTable`.
//!
//! - **Zero-Arrow flat & dictionary decoding (`#152`)**: `ParquetColumnChunk`, `ParquetDictValuesLeaf`,
//!   and `ParquetDictCodesLeaf` decode Parquet v1/v2 pages **directly** into Vortex buffers and arrays
//!   (`PrimitiveArray`, `VarBinViewArray`, `DictArray`, `BoolArray`, `DecimalArray`, `ExtensionArray`)
//!   via [`ParquetPageDecoder`] with `RowSet`-driven skipped decoding and zero `parquet::arrow` intermediates!
//! - **`is_all_dictionary_encoded` (`R18`)**: Lowers to `Plan::Dict` **only** when `dictionary_page_offset`
//!   is present AND `page_encoding_stats_mask` / `page_encoding_stats` proves 100% of data pages
//!   use `RLE_DICTIONARY` or `PLAIN_DICTIONARY`.
//! - **`SeekGranularity` (`R15`)**: Returns `SeekGranularity::Row` when a sound non-empty `OffsetIndex`
//!   exists and `SeekGranularity::RowGroup` when `OffsetIndex` is absent.

use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use arrow_array::{RecordBatch, new_null_array};
use arrow_schema::Field;
use bytes::Bytes;
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, RowSelection, RowSelector};
use parquet::basic::{Encoding, PageType, Type as PhysicalType};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use rustc_hash::FxHashMap;
use vortex_array::arrays::ChunkedArray;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::io::{IoIntent, IoRequest, IoRequestId, ObjectId, Priority, ReadBatchBuilder};
use crate::plan::{
    ColMask, EvalCx, FieldId, FieldTable, LeafNode, Plan, ReadBuffers, RowSet, SeekGranularity,
    ShareId,
};

use super::metadata::{ParquetRangeSlicer, ParquetSchemaMap, pq_err};
use super::pages::{DecodedDictValues, PageRangePlanner, ParquetPageDecoder};
use super::shredded_pack::ShreddedPack;

/// Checks `R18`: returns `true` iff `col_meta` has a dictionary page AND `page_encoding_stats_mask`
/// or `page_encoding_stats` proves **100%** of data pages are dictionary-encoded.
#[must_use]
#[allow(deprecated)]
pub fn is_all_dictionary_encoded(col_meta: &ColumnChunkMetaData) -> bool {
    if col_meta.column_type() == PhysicalType::INT96 {
        return false;
    }
    let Some(dict_off) = col_meta.dictionary_page_offset() else {
        return false;
    };
    let data_off = col_meta.data_page_offset();
    if dict_off < 0 || data_off <= dict_off {
        return false;
    }

    if let Some(mask) = col_meta.page_encoding_stats_mask() {
        let mut saw_dict = false;
        for enc in [
            Encoding::PLAIN,
            Encoding::PLAIN_DICTIONARY,
            Encoding::RLE,
            Encoding::BIT_PACKED,
            Encoding::DELTA_BINARY_PACKED,
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            Encoding::DELTA_BYTE_ARRAY,
            Encoding::RLE_DICTIONARY,
            Encoding::BYTE_STREAM_SPLIT,
        ] {
            if mask.is_set(enc) {
                match enc {
                    Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => saw_dict = true,
                    _ => return false,
                }
            }
        }
        return saw_dict;
    }

    if let Some(stats) = col_meta.page_encoding_stats() {
        let mut saw_data_page = false;
        for entry in stats {
            if matches!(entry.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2)
                && entry.count > 0
            {
                saw_data_page = true;
                if !matches!(
                    entry.encoding,
                    Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
                ) {
                    return false;
                }
            }
        }
        return saw_data_page;
    }

    false
}

///Slices fetched `ReadBuffers` into `(Range<u64>, Bytes)` pairs for `ParquetPageDecoder`.
pub(crate) fn slice_range_pairs_from_read_buffers(
    object_id: ObjectId,
    needed_ranges: &[Range<u64>],
    bufs: &ReadBuffers,
) -> VortexResult<Vec<(Range<u64>, Bytes)>> {
    let targets = ParquetRangeSlicer::build_targets(object_id, needed_ranges)?;
    let mut entries = Vec::with_capacity(targets.len());
    for target in targets {
        let handle = bufs.get(&target).ok_or_else(|| {
            vortex_err!("Missing ReadBuffer for Parquet ReadTarget {target:?}")
        })?;
        entries.push((target, handle.clone()));
    }
    let mut out = Vec::with_capacity(needed_ranges.len());
    for r in needed_ranges {
        let bytes = ParquetRangeSlicer::slice_exact(r, &entries)?;
        out.push((r.clone(), bytes));
    }
    Ok(out)
}

/// Extracts exact `Bytes` slices from `ReadBuffers` for nested Dremel `ShreddedPack` readers.
pub(crate) fn slice_ranges_from_read_buffers(
    object_id: ObjectId,
    needed_ranges: &[Range<u64>],
    bufs: &ReadBuffers,
) -> VortexResult<Vec<Bytes>> {
    let targets = ParquetRangeSlicer::build_targets(object_id, needed_ranges)?;
    let mut entries = Vec::with_capacity(targets.len());
    for target in targets {
        let handle = bufs.get(&target).ok_or_else(|| {
            vortex_err!("Missing ReadBuffer for Parquet ReadTarget {target:?}")
        })?;
        entries.push((target, handle.clone()));
    }
    needed_ranges
        .iter()
        .map(|r| ParquetRangeSlicer::slice_exact(r, &entries))
        .collect()
}

/// Converts a morsel-local `RowSet` (`0..window_rows`) into an optional `RowSelection` for nested `ShreddedPack`.
pub(crate) fn row_set_to_rg_selection(
    rows: &RowSet,
    window_range: &Range<u64>,
    rg_rows: u64,
) -> VortexResult<Option<RowSelection>> {
    let window_len = window_range.end.saturating_sub(window_range.start);
    if let RowSet::Range(r) = rows
        && r.start == 0
        && r.end >= window_len
        && window_range.start == 0
        && window_range.end >= rg_rows
    {
        return Ok(None);
    }

    let runs = rows.to_runs_vec();
    let mut selectors = Vec::with_capacity(runs.len() * 2 + 2);
    let mut cursor = 0u64;

    for local_run in runs {
        let clamped_start = local_run.start.min(window_len);
        let clamped_end = local_run.end.min(window_len);
        if clamped_start >= clamped_end {
            continue;
        }
        let abs_start = window_range.start.saturating_add(clamped_start);
        let abs_end = window_range.start.saturating_add(clamped_end).min(rg_rows);
        if abs_start > cursor {
            let skip = usize::try_from(abs_start - cursor)
                .map_err(|e| vortex_err!("RowSelector skip overflow: {e}"))?;
            selectors.push(RowSelector::skip(skip));
        }
        let sel = usize::try_from(abs_end.saturating_sub(abs_start))
            .map_err(|e| vortex_err!("RowSelector select overflow: {e}"))?;
        if sel > 0 {
            selectors.push(RowSelector::select(sel));
        }
        cursor = abs_end;
    }

    if cursor < rg_rows {
        let tail_skip = usize::try_from(rg_rows - cursor)
            .map_err(|e| vortex_err!("RowSelector tail skip overflow: {e}"))?;
        selectors.push(RowSelector::skip(tail_skip));
    }

    Ok(Some(RowSelection::from(selectors)))
}

/// Concatenates decoded nested Arrow batches (for `ShreddedPack` Dremel / `Variant` columns) into a Vortex `ArrayRef`.
pub(crate) fn batches_col_to_vortex(
    batches: &[RecordBatch],
    col_idx: usize,
    arrow_field: &Field,
    target_dtype: &DType,
    session: &VortexSession,
) -> VortexResult<ArrayRef> {
    if batches.is_empty() {
        let empty_arrow = new_null_array(arrow_field.data_type(), 0);
        return session.arrow().from_arrow_array(empty_arrow, arrow_field);
    }
    if batches.len() == 1 {
        let col = Arc::clone(batches[0].column(col_idx));
        return session.arrow().from_arrow_array(col, arrow_field);
    }
    let mut chunks = Vec::with_capacity(batches.len());
    for batch in batches {
        if batch.num_rows() > 0 {
            let col = Arc::clone(batch.column(col_idx));
            chunks.push(session.arrow().from_arrow_array(col, arrow_field)?);
        }
    }
    if chunks.is_empty() {
        let empty_arrow = new_null_array(arrow_field.data_type(), 0);
        return session.arrow().from_arrow_array(empty_arrow, arrow_field);
    }
    if chunks.len() == 1
        && let Some(only) = chunks.pop()
    {
        return Ok(only);
    }
    Ok(ChunkedArray::try_new(chunks, target_dtype.clone())?.into_array())
}

/// Sans-IO zero-Arrow `LeafNode` for a single flat Parquet column chunk (or `OffsetIndex`-backed window).
#[derive(Debug)]
pub struct ParquetColumnChunk {
    object_id: ObjectId,
    file_len: u64,
    rg_rows: u64,
    window_range: Range<u64>,
    col_meta: ColumnChunkMetaData,
    col_descr: ColumnDescPtr,
    page_locations: Option<Arc<[PageLocation]>>,
    dtype: DType,
    shared_dict: Arc<OnceLock<Arc<DecodedDictValues>>>,
}

impl ParquetColumnChunk {
    /// Default decode batch size for nested `ShreddedPack` readers.
    pub const DEFAULT_BATCH_SIZE: usize = 65_536;

    /// Constructs a native zero-Arrow `ParquetColumnChunk` for `(window_range, col_meta)`.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        file_len: u64,
        rg_rows: u64,
        window_range: Range<u64>,
        col_meta: ColumnChunkMetaData,
        col_descr: ColumnDescPtr,
        page_locations: Option<Arc<[PageLocation]>>,
        dtype: DType,
        shared_dict: Arc<OnceLock<Arc<DecodedDictValues>>>,
    ) -> Self {
        Self {
            object_id,
            file_len,
            rg_rows,
            window_range,
            col_meta,
            col_descr,
            page_locations,
            dtype,
            shared_dict,
        }
    }

    /// Computes exact `Alignment::none()` byte ranges required to decode `rows` (zero I/O, zero Arrow!).
    pub fn planned_ranges(&self, rows: &RowSet) -> VortexResult<Vec<Range<u64>>> {
        if rows.is_empty() || self.window_range.is_empty() {
            return Ok(Vec::new());
        }
        ParquetPageDecoder::plan_ranges(
            &self.col_meta,
            self.page_locations.as_deref(),
            self.file_len,
            self.rg_rows,
            &self.window_range,
            rows,
            true,
        )
    }

    /// Stages opportunistic `IoIntent::Announce` hints for this column chunk into `builder`
    /// so sibling filter reads coalesce adjacent column chunks on high-TTFB S3 (`DESIGN.md` §4.1).
    pub fn announce_into(&self, rows: &RowSet, builder: &mut ReadBatchBuilder) -> VortexResult<()> {
        let ranges = self.planned_ranges(rows)?;
        for target in ParquetRangeSlicer::build_targets(self.object_id, &ranges)? {
            builder.add_announce(target);
        }
        Ok(())
    }
}

impl LeafNode for ParquetColumnChunk {
    fn row_count(&self) -> u64 {
        self.window_range.end.saturating_sub(self.window_range.start)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        if self.page_locations.is_some() {
            SeekGranularity::Row
        } else {
            SeekGranularity::RowGroup
        }
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if let Ok(ranges) = self.planned_ranges(rows)
            && let Ok(targets) = ParquetRangeSlicer::build_targets(self.object_id, &ranges)
        {
            for target in targets {
                out.push(IoRequest::new(
                    IoRequestId(0),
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
        let needed = self.planned_ranges(rows)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;
        ParquetPageDecoder::decode_column(
            &self.col_meta,
            &self.col_descr,
            &self.dtype,
            self.file_len,
            self.rg_rows,
            self.page_locations.as_deref(),
            &self.window_range,
            rows,
            &slices,
            Some(&self.shared_dict),
        )
    }
}

/// `LeafNode` for `Plan::Dict::values`: reads **only** `[dictionary_page_offset .. data_page_offset)`
/// and decodes the Parquet dictionary page directly into a Vortex `ArrayRef` (zero data-page I/O, zero Arrow!).
#[derive(Debug)]
pub struct ParquetDictValuesLeaf {
    object_id: ObjectId,
    share_id: ShareId,
    dict_range: Range<u64>,
    col_meta: ColumnChunkMetaData,
    col_descr: ColumnDescPtr,
    value_dtype: DType,
    cached_values: OnceLock<ArrayRef>,
}

impl ParquetDictValuesLeaf {
    /// Constructs a `ParquetDictValuesLeaf` if `[dict_off .. data_off)` is valid within `file_len`.
    pub fn try_new(
        object_id: ObjectId,
        file_len: u64,
        share_id: ShareId,
        col_meta: ColumnChunkMetaData,
        col_descr: ColumnDescPtr,
        value_dtype: DType,
    ) -> Option<Self> {
        let _ = PageRangePlanner::validate_chunk_bounds(&col_meta, file_len).ok()?;
        let dict_off = u64::try_from(col_meta.dictionary_page_offset()?).ok()?;
        let data_off = u64::try_from(col_meta.data_page_offset()).ok()?;
        if data_off <= dict_off || data_off > file_len {
            return None;
        }
        Some(Self {
            object_id,
            share_id,
            dict_range: dict_off..data_off,
            col_meta,
            col_descr,
            value_dtype,
            cached_values: OnceLock::new(),
        })
    }
}

impl LeafNode for ParquetDictValuesLeaf {
    fn row_count(&self) -> u64 {
        self.cached_values
            .get()
            .map_or(1, |arr| u64::try_from(arr.len()).unwrap_or(1))
    }

    fn dtype(&self) -> &DType {
        &self.value_dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::RowGroup
    }

    fn reads(&self, _rows: &RowSet, out: &mut Vec<IoRequest>) {
        if self.cached_values.get().is_some() {
            return;
        }
        if let Ok(targets) =
            ParquetRangeSlicer::build_targets(self.object_id, std::slice::from_ref(&self.dict_range))
        {
            for target in targets {
                out.push(IoRequest::new(
                    IoRequestId(0),
                    target,
                    IoIntent::Fetch(Priority::Demand),
                ));
            }
        }
    }

    fn decode(
        &self,
        _rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        if let Some(cached) = self.cached_values.get() {
            let _ = cx
                .canonical_slots()
                .get_or_insert_with(self.share_id, cached, |v| {
                    Ok::<_, vortex_error::VortexError>(v.clone())
                });
            return Ok(cached.clone());
        }
        let dict_bytes = slice_ranges_from_read_buffers(
            self.object_id,
            std::slice::from_ref(&self.dict_range),
            bufs,
        )?
        .pop()
        .ok_or_else(|| vortex_err!("Empty dictionary slice"))?;
        let decoded = ParquetPageDecoder::decode_dictionary_slice(
            &self.col_meta,
            &self.col_descr,
            &self.dict_range,
            dict_bytes,
            &self.value_dtype,
        )?;
        let _ = self.cached_values.set(decoded.clone());
        let _ = cx
            .canonical_slots()
            .get_or_insert_with(self.share_id, &decoded, |v| {
                Ok::<_, vortex_error::VortexError>(v.clone())
            });
        Ok(decoded)
    }
}

/// `LeafNode` for `Plan::Dict::codes`: decodes raw Parquet `RLE_DICTIONARY` keys (`u32`) directly
/// into Vortex `PrimitiveArray` with NEON/32-block unpacking, `RowSet` skipped decoding, and
/// **zero** dictionary I/O or `ArrowReaderMetadata`!
#[derive(Debug)]
pub struct ParquetDictCodesLeaf {
    object_id: ObjectId,
    file_len: u64,
    rg_rows: u64,
    window_range: Range<u64>,
    col_meta: ColumnChunkMetaData,
    col_descr: ColumnDescPtr,
    page_locations: Option<Arc<[PageLocation]>>,
    nullable_codes: bool,
    codes_dtype: DType,
}

impl ParquetDictCodesLeaf {
    /// Constructs a native zero-Arrow `ParquetDictCodesLeaf`.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        file_len: u64,
        rg_rows: u64,
        window_range: Range<u64>,
        col_meta: ColumnChunkMetaData,
        col_descr: ColumnDescPtr,
        page_locations: Option<Arc<[PageLocation]>>,
        nullable_codes: bool,
    ) -> Self {
        let codes_dtype = DType::Primitive(
            PType::U32,
            if nullable_codes {
                Nullability::Nullable
            } else {
                Nullability::NonNullable
            },
        );
        Self {
            object_id,
            file_len,
            rg_rows,
            window_range,
            col_meta,
            col_descr,
            page_locations,
            nullable_codes,
            codes_dtype,
        }
    }

    fn planned_ranges(&self, rows: &RowSet) -> VortexResult<Vec<Range<u64>>> {
        if rows.is_empty() || self.window_range.is_empty() {
            return Ok(Vec::new());
        }
        ParquetPageDecoder::plan_ranges(
            &self.col_meta,
            self.page_locations.as_deref(),
            self.file_len,
            self.rg_rows,
            &self.window_range,
            rows,
            false,
        )
    }
}

impl LeafNode for ParquetDictCodesLeaf {
    fn row_count(&self) -> u64 {
        self.window_range.end.saturating_sub(self.window_range.start)
    }

    fn dtype(&self) -> &DType {
        &self.codes_dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        if self.page_locations.is_some() {
            SeekGranularity::Row
        } else {
            SeekGranularity::RowGroup
        }
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if let Ok(ranges) = self.planned_ranges(rows)
            && let Ok(targets) = ParquetRangeSlicer::build_targets(self.object_id, &ranges)
        {
            for target in targets {
                out.push(IoRequest::new(
                    IoRequestId(0),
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
        let needed = self.planned_ranges(rows)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;
        ParquetPageDecoder::decode_dict_codes(
            &self.col_meta,
            &self.col_descr,
            None,
            self.nullable_codes,
            self.file_len,
            self.rg_rows,
            self.page_locations.as_deref(),
            &self.window_range,
            rows,
            &slices,
        )
    }
}

#[derive(Clone, Debug)]
struct CachedRootDict {
    share_id: ShareId,
    values_plan: Arc<Plan>,
}

/// Sparse $O(K)$ per-RowGroup cache sharing `(ShareId, ParquetDictValuesLeaf)` and fallback
/// `DecodedDictValues` across intra-RowGroup morsel windows without allocating $O(N_{\text{cols}})$ arrays!
#[derive(Debug, Default)]
pub struct SharedRowGroupDictCache {
    dict_plans: RwLock<FxHashMap<usize, Option<CachedRootDict>>>,
    fallback_dicts: RwLock<FxHashMap<usize, Arc<OnceLock<Arc<DecodedDictValues>>>>>,
}

impl SharedRowGroupDictCache {
    /// Creates an empty sparse `SharedRowGroupDictCache`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn fallback_slot(&self, root_idx: usize) -> Arc<OnceLock<Arc<DecodedDictValues>>> {
        if let Some(existing) = self.fallback_dicts.read().get(&root_idx) {
            return Arc::clone(existing);
        }
        let mut guard = self.fallback_dicts.write();
        Arc::clone(
            guard
                .entry(root_idx)
                .or_insert_with(|| Arc::new(OnceLock::new())),
        )
    }
}

/// Lazy $O(K)$ `FieldTable` over a Parquet RowGroup (or page-aligned window `[start..end)`).
///
/// Unprojected columns are **never** allocated or lowered (`S2` 10,000-column guarantee!).
pub struct ParquetRowGroupFieldTable {
    object_id: ObjectId,
    file_len: u64,
    row_group_idx: usize,
    rg_rows: u64,
    window_range: Range<u64>,
    metadata: Arc<ParquetMetaData>,
    arrow_meta: ArrowReaderMetadata,
    schema_map: ParquetSchemaMap,
    session: VortexSession,
    next_share_id: Arc<AtomicU64>,
    shared_dicts: Arc<SharedRowGroupDictCache>,
    cached_fields: RwLock<FxHashMap<usize, Arc<Plan>>>,
}

impl std::fmt::Debug for ParquetRowGroupFieldTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetRowGroupFieldTable")
            .field("row_group_idx", &self.row_group_idx)
            .field("window_range", &self.window_range)
            .field("num_roots", &self.schema_map.num_roots())
            .finish_non_exhaustive()
    }
}

impl ParquetRowGroupFieldTable {
    /// Creates a new lazy $O(K)$ `ParquetRowGroupFieldTable`.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        file_len: u64,
        row_group_idx: usize,
        rg_rows: u64,
        window_range: Range<u64>,
        metadata: Arc<ParquetMetaData>,
        arrow_meta: ArrowReaderMetadata,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        next_share_id: Arc<AtomicU64>,
        shared_dicts: Arc<SharedRowGroupDictCache>,
    ) -> Self {
        Self {
            object_id,
            file_len,
            row_group_idx,
            rg_rows,
            window_range,
            metadata,
            arrow_meta,
            schema_map,
            session,
            next_share_id,
            shared_dicts,
            cached_fields: RwLock::new(FxHashMap::default()),
        }
    }

    fn get_or_lower_field(&self, field_id: FieldId) -> VortexResult<Arc<Plan>> {
        if let Some(existing) = self.cached_fields.read().get(&field_id.0) {
            return Ok(Arc::clone(existing));
        }
        let lowered = self.lower_single_field(field_id)?;
        let mut guard = self.cached_fields.write();
        let entry = guard
            .entry(field_id.0)
            .or_insert_with(|| Arc::clone(&lowered));
        Ok(Arc::clone(entry))
    }

    fn lower_single_field(&self, field_id: FieldId) -> VortexResult<Arc<Plan>> {
        let root_idx = field_id.0;
        let leaf_range = self.schema_map.leaf_range(field_id).ok_or_else(|| {
            vortex_err!(
                "Parquet FieldId({root_idx}) out of bounds (num_roots = {})",
                self.schema_map.num_roots()
            )
        })?;
        let arrow_field = self
            .schema_map
            .arrow_schema()
            .fields()
            .get(root_idx)
            .cloned()
            .ok_or_else(|| vortex_err!("Missing Arrow field at {root_idx}"))?;

        let field_dtype = match self.schema_map.vortex_dtype() {
            DType::Struct(sf, _) => sf
                .field_by_index(root_idx)
                .ok_or_else(|| vortex_err!("Missing Vortex struct field {root_idx}"))?,
            _ => self.session.arrow().from_arrow_field(arrow_field.as_ref())?,
        };

        let parquet_schema = self.metadata.file_metadata().schema_descr();
        if leaf_range.len() == 1 {
            let leaf_idx = leaf_range.start;
            let col_descr = parquet_schema.column(leaf_idx);
            if ParquetPageDecoder::supports_flat_column(&col_descr, &field_dtype) {
                let col_meta = self
                    .metadata
                    .column_chunk(self.row_group_idx, leaf_idx)
                    .map_err(pq_err)?;
                let chunk_bounds =
                    PageRangePlanner::validate_chunk_bounds(col_meta, self.file_len)?;
                let page_locations = self.sound_page_locations(leaf_idx, &chunk_bounds);

                // Gate `Plan::Dict` strictly on `R18`: 100% dictionary-encoded data pages!
                if !matches!(field_dtype, DType::Extension(_))
                    && is_all_dictionary_encoded(col_meta)
                    && self.rg_rows > 0
                    && col_meta.statistics().and_then(|s| s.null_count_opt()) != Some(self.rg_rows)
                    && let Some(cached) =
                        self.get_or_init_root_dict(root_idx, col_meta, &col_descr, &field_dtype)
                {
                    let codes_leaf = ParquetDictCodesLeaf::new(
                        self.object_id,
                        self.file_len,
                        self.rg_rows,
                        self.window_range.clone(),
                        col_meta.clone(),
                        col_descr,
                        page_locations,
                        field_dtype.is_nullable(),
                    );
                    return Ok(Arc::new(Plan::Dict {
                        codes: Arc::new(Plan::Leaf(Arc::new(codes_leaf))),
                        values: cached.values_plan,
                        all_values_referenced: false,
                        share_id: cached.share_id,
                    }));
                }

                let chunk = ParquetColumnChunk::new(
                    self.object_id,
                    self.file_len,
                    self.rg_rows,
                    self.window_range.clone(),
                    col_meta.clone(),
                    col_descr,
                    page_locations,
                    field_dtype,
                    self.shared_dicts.fallback_slot(root_idx),
                );
                return Ok(Arc::new(Plan::Leaf(Arc::new(chunk))));
            }
        }

        // Genuinely nested / repeated / `Variant` columns (`List`, `Struct`, `FixedSizeList`, `Variant`) -> `ShreddedPack`.
        let has_all_offset_indexes = self.leaves_have_offset_index(&leaf_range);
        let pack = ShreddedPack::new(
            self.object_id,
            self.row_group_idx,
            self.rg_rows,
            self.window_range.clone(),
            field_id,
            leaf_range,
            self.arrow_meta.clone(),
            arrow_field,
            field_dtype,
            has_all_offset_indexes,
            self.session.clone(),
        );
        Ok(Arc::new(Plan::Leaf(Arc::new(pack))))
    }

    fn get_or_init_root_dict(
        &self,
        root_idx: usize,
        col_meta: &ColumnChunkMetaData,
        col_descr: &ColumnDescPtr,
        field_dtype: &DType,
    ) -> Option<CachedRootDict> {
        if let Some(cached) = self.shared_dicts.dict_plans.read().get(&root_idx) {
            return cached.clone();
        }
        let built = (|| {
            let share_id = ShareId(self.next_share_id.fetch_add(1, Ordering::Relaxed));
            // Dictionary values themselves are non-null entries; nullability lives on `codes`!
            let non_null_value_dtype = field_dtype.as_nonnullable();
            let leaf = ParquetDictValuesLeaf::try_new(
                self.object_id,
                self.file_len,
                share_id,
                col_meta.clone(),
                Arc::clone(col_descr),
                non_null_value_dtype,
            )?;
            // Note: keep `field_dtype` nullability consistent with `DictArray::try_new(codes, values)`:
            // in Vortex, `DictArray` output nullability is `codes.nullability() | values.nullability()`,
            // so `values` non-nullable + `codes` matching `field_dtype.is_nullable()` yields exact `field_dtype`!
            Some(CachedRootDict {
                share_id,
                values_plan: Arc::new(Plan::Leaf(Arc::new(leaf))),
            })
        })();
        let mut guard = self.shared_dicts.dict_plans.write();
        guard.entry(root_idx).or_insert(built).clone()
    }

    fn sound_page_locations(
        &self,
        leaf_idx: usize,
        chunk_bounds: &Range<u64>,
    ) -> Option<Arc<[PageLocation]>> {
        let pi = self.metadata.page_index()?;
        let oi = pi.offset_index(self.row_group_idx, leaf_idx)?;
        let locs = oi.page_locations();
        if PageRangePlanner::offset_index_is_sound(locs, chunk_bounds, self.rg_rows) {
            Some(Arc::from(locs.as_slice()))
        } else {
            None
        }
    }

    fn leaves_have_offset_index(&self, leaf_range: &Range<usize>) -> bool {
        let Some(pi) = self.metadata.page_index() else {
            return false;
        };
        leaf_range.clone().all(|leaf_idx| {
            pi.offset_index(self.row_group_idx, leaf_idx)
                .is_some_and(|oi| !oi.page_locations().is_empty())
        })
    }

    /// Helper constructs projected `StructFields` when needed.
    #[must_use]
    pub fn projected_dtype(&self, cols: &ColMask) -> VortexResult<DType> {
        let DType::Struct(sf, nullability) = self.schema_map.vortex_dtype() else {
            return Ok(self.schema_map.vortex_dtype().clone());
        };
        let Some(ids) = cols.indices() else {
            return Ok(self.schema_map.vortex_dtype().clone());
        };
        let mut names = Vec::with_capacity(ids.len());
        let mut types = Vec::with_capacity(ids.len());
        for &id in ids {
            let name = sf
                .field_name(id.0)
                .cloned()
                .ok_or_else(|| vortex_err!("FieldId({}) out of bounds", id.0))?;
            let dt = sf
                .field_by_index(id.0)
                .ok_or_else(|| vortex_err!("FieldId({}) out of bounds", id.0))?;
            names.push(name);
            types.push(dt);
        }
        let field_names: FieldNames = names.into_iter().collect();
        Ok(DType::Struct(
            StructFields::new(field_names, types),
            *nullability,
        ))
    }
}

impl FieldTable for ParquetRowGroupFieldTable {
    fn dtype(&self) -> &DType {
        self.schema_map.vortex_dtype()
    }

    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
        match cols.indices() {
            Some(ids) => {
                let mut out = Vec::with_capacity(ids.len());
                for &id in ids {
                    out.push((id, self.get_or_lower_field(id)?));
                }
                Ok(out)
            }
            None => {
                let n = self.schema_map.num_roots();
                let mut out = Vec::with_capacity(n);
                for i in 0..n {
                    let id = FieldId(i);
                    out.push((id, self.get_or_lower_field(id)?));
                }
                Ok(out)
            }
        }
    }
}
