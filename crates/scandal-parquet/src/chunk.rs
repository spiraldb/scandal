//! Sans-IO Parquet column-chunk `LeafNode`, 100%-dict `Plan::Dict` lowering (`R18`), and $O(K)$ `FieldSource`.
//!
//! - Flat materialization shares the ArrayReader dispatcher with direct
//!   page consumers. Dictionary codes and values can be read independently.
//! - **`is_all_dictionary_encoded` (`R18`)**: Lowers to `Plan::Dict` **only** when `dictionary_page_offset`
//!   is present AND `page_encoding_stats_mask` / `page_encoding_stats` proves 100% of data pages
//!   use `RLE_DICTIONARY` or `PLAIN_DICTIONARY`.
//! - **`SeekGranularity` (`R15`)**: Returns `SeekGranularity::Row` when a sound non-empty `OffsetIndex`
//!   exists and `SeekGranularity::RowGroup` when `OffsetIndex` is absent.

mod probe;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::basic::{Compression, Encoding, PageType, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::memory::MemorySessionExt;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use scandal::cache::PlanCacheIdentity;
use scandal::io::{FetchPriority, IoIntent, IoRequest, ObjectId, ObjectIdentity, ReadBatchBuilder};
use scandal::kernel::SortOrder;
use scandal::plan::{
    ColumnSelection, DecodeContext, FieldMask, FieldMaskExt, FieldOrdinal, FieldSource, KeySlice,
    LeafNode, Plan, ProjectionReads, ReadBuffers, ReadPreview, RowSet, SeekGranularity, ShareId,
    SplitAdvice, SplitCost,
};

use super::metadata::{ParquetRangeSlicer, ParquetSchemaMap, arrow_field_to_vortex_dtype, pq_err};
use super::pages::decompress::{FastPageDecompressor, SharedBoundaryPageCache};
use super::pages::{DecodedDictValues, PageRangePlanner, ParquetPageDecoder};
use super::shredded_pack::ShreddedPack;

/// Checks `R18`: returns `true` iff `col_meta` has a dictionary page AND `page_encoding_stats_mask`
/// or `page_encoding_stats` proves **100%** of data pages are dictionary-encoded.
#[must_use]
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

    let mut encodings = data_page_encodings(col_meta).peekable();
    encodings.peek().is_some() && encodings.all(uses_dictionary)
}

/// Only data pages count. A PLAIN dictionary page says nothing about fallback.
fn data_page_encodings(meta: &ColumnChunkMetaData) -> impl Iterator<Item = Encoding> + '_ {
    let mask = meta
        .page_encoding_stats_mask()
        .into_iter()
        .flat_map(|mask| mask.encodings());
    let stats = meta
        .page_encoding_stats()
        .into_iter()
        .flatten()
        .filter(|entry| {
            entry.count > 0
                && matches!(
                    entry.page_type,
                    PageType::DATA_PAGE | PageType::DATA_PAGE_V2
                )
        })
        .map(|entry| entry.encoding);
    mask.chain(stats)
}

fn uses_dictionary(encoding: Encoding) -> bool {
    matches!(
        encoding,
        Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    )
}

/// Slices fetched `ReadBuffers` into `(Range<u64>, Bytes)` pairs for `ParquetPageDecoder` and `ShreddedPack`
/// in **$O(P)$** (zero $O(P^2)$ `slice_exact` inner rescans!), supporting both exact 1:1 `ReadTarget`
/// hits and sub-range hits inside a wider coalesced `ReadBuffers` entry (e.g. Wave-1 late-mat fusion).
pub(crate) fn slice_range_pairs_from_read_buffers(
    object_id: ObjectId,
    needed_ranges: &[Range<u64>],
    bufs: &ReadBuffers,
) -> VortexResult<Vec<(Range<u64>, Bytes)>> {
    let mut out = Vec::with_capacity(needed_ranges.len());
    for r in needed_ranges {
        vortex_ensure!(
            r.start <= r.end,
            "Invalid inverted Parquet byte range {r:?}"
        );
        let bytes = bufs.slice_range(object_id, r.clone()).ok_or_else(|| {
            vortex_err!("Missing ReadBuffer covering Parquet range {r:?} for {object_id:?}")
        })?;
        out.push((r.clone(), bytes));
    }
    Ok(out)
}

/// Sans-IO `LeafNode` for a single flat Parquet column chunk (or `OffsetIndex`-backed window).
#[derive(Debug)]
pub struct ParquetColumnChunk {
    allocator: BufferAllocatorRef,
    object_id: ObjectId,
    file_len: u64,
    rg_rows: u64,
    window_range: Range<u64>,
    col_meta: ColumnChunkMetaData,
    col_descr: ColumnDescPtr,
    page_locations: Option<Arc<[PageLocation]>>,
    dtype: DType,
    state: Arc<ColumnState>,
    boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
    eager_dict: bool,
}

impl ParquetColumnChunk {
    /// Constructs a `ParquetColumnChunk` for `(window_range, col_meta)`.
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
        let page_locations = page_locations.filter(|locs| {
            PageRangePlanner::validate_chunk_bounds(&col_meta, file_len)
                .is_ok_and(|range| PageRangePlanner::offset_index_is_sound(locs, &range, rg_rows))
        });
        Self::from_validated(
            BufferAllocatorRef::statically_allocated(),
            object_id,
            file_len,
            rg_rows,
            window_range,
            col_meta,
            col_descr,
            page_locations,
            dtype,
            Arc::new(ColumnState {
                values: shared_dict,
                ..Default::default()
            }),
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn from_validated(
        allocator: BufferAllocatorRef,
        object_id: ObjectId,
        file_len: u64,
        rg_rows: u64,
        window_range: Range<u64>,
        col_meta: ColumnChunkMetaData,
        col_descr: ColumnDescPtr,
        page_locations: Option<Arc<[PageLocation]>>,
        dtype: DType,
        state: Arc<ColumnState>,
    ) -> Self {
        Self {
            allocator,
            object_id,
            file_len,
            rg_rows,
            window_range,
            col_meta,
            col_descr,
            page_locations,
            dtype,
            state,
            boundary_page_cache: None,
            eager_dict: false,
        }
    }

    #[must_use]
    pub(crate) fn with_boundary_page_cache(
        mut self,
        boundary_page_cache: Arc<SharedBoundaryPageCache>,
    ) -> Self {
        self.boundary_page_cache = Some(boundary_page_cache);
        self
    }

    /// Configures eager dictionary materialization directly into flat `PrimitiveArray` /
    /// `VarBinViewArray` (`true` for non-filtered projected columns when exporting to flat Arrow!).
    #[must_use]
    pub const fn with_eager_dict(mut self, eager_dict: bool) -> Self {
        self.eager_dict = eager_dict;
        self
    }

    /// Computes exact `Alignment::none()` byte ranges required to decode `rows` (zero I/O, zero Arrow!).
    pub fn planned_ranges(&self, rows: &RowSet) -> VortexResult<Vec<Range<u64>>> {
        if rows.is_empty() || self.window_range.is_empty() {
            return Ok(Vec::new());
        }
        // Both the fast parser and parquet-rs publish a verified page.
        let include_dictionary = self.state.page.get().is_none();
        PageRangePlanner::plan_validated(
            PageRangePlanner::validate_chunk_bounds(&self.col_meta, self.file_len)?,
            self.page_locations.as_deref(),
            self.rg_rows,
            &self.window_range,
            rows,
            include_dictionary,
        )
    }

    fn scan_ranges(&self, rows: &RowSet, buffers: &ReadBuffers) -> VortexResult<Vec<Range<u64>>> {
        let mut ranges = self.planned_ranges(rows)?;
        // A sparse row selection can still need every page. Describe that
        // input exactly as the full-column prefetch so pending demand joins
        // the same transfer. Preserve independent keys for partial hits and
        // for random probes, which use reads() directly.
        if let [prefix, data] = ranges.as_slice()
            && prefix.end == data.start
            && data.end - prefix.start <= crate::metadata::MAX_SINGLE_READ_BYTES
            && data.end - prefix.start == self.col_meta.compressed_size().cast_unsigned()
            && buffers
                .slice_range(self.object_id, prefix.clone())
                .is_none()
            && buffers.slice_range(self.object_id, data.clone()).is_none()
        {
            let end = data.end;
            ranges[0].end = end;
            ranges.truncate(1);
        }
        Ok(ranges)
    }

    /// Keep adjacent bytes together. Only defer a separate dictionary prefix.
    fn split_dictionary<'a>(
        &self,
        ranges: &'a [Range<u64>],
    ) -> Option<(&'a Range<u64>, &'a [Range<u64>])> {
        let (prefix, data) = ranges.split_first()?;
        let first = self.page_locations.as_deref()?.first()?;
        (prefix.end == first.offset.cast_unsigned() && data.first()?.start > prefix.end)
            .then_some((prefix, data))
    }

    fn append_reads(&self, ranges: &[Range<u64>], out: &mut Vec<IoRequest>) {
        if let Ok(targets) = ParquetRangeSlicer::build_targets(self.object_id, ranges) {
            out.extend(
                targets
                    .into_iter()
                    .map(|target| IoRequest::new(target, IoIntent::Fetch(FetchPriority::Normal))),
            );
        }
    }

    /// Stages opportunistic `IoIntent::Hint(ReadHint::Announce)` hints for this column chunk into `builder`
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
        self.window_range
            .end
            .saturating_sub(self.window_range.start)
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

    fn split_advice(&self) -> SplitAdvice {
        parquet_column_split_advice(
            &self.col_meta,
            &self.col_descr,
            self.page_locations.as_deref(),
            self.rg_rows,
            &self.window_range,
        )
    }

    fn slice_window(&self, rows: Range<u64>) -> Option<Arc<dyn LeafNode>> {
        let local_len = self.row_count();
        let start = self
            .window_range
            .start
            .saturating_add(rows.start.min(local_len));
        let end = self
            .window_range
            .start
            .saturating_add(rows.end.min(local_len))
            .max(start);
        Some(Arc::new(Self {
            allocator: self.allocator.clone(),
            object_id: self.object_id,
            file_len: self.file_len,
            rg_rows: self.rg_rows,
            window_range: start..end,
            col_meta: self.col_meta.clone(),
            col_descr: Arc::clone(&self.col_descr),
            page_locations: self.page_locations.as_ref().map(Arc::clone),
            dtype: self.dtype.clone(),
            state: Arc::clone(&self.state),
            boundary_page_cache: self.boundary_page_cache.as_ref().map(Arc::clone),
            eager_dict: self.eager_dict,
        }))
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if let Ok(ranges) = self.planned_ranges(rows) {
            self.append_reads(&ranges, out);
        }
    }

    fn scan_reads(&self, rows: &RowSet, buffers: &ReadBuffers, out: &mut Vec<IoRequest>) {
        if let Ok(ranges) = self.scan_ranges(rows, buffers) {
            self.append_reads(&ranges, out);
        }
    }

    fn projection_reads(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> ProjectionReads {
        let Ok(ranges) = self.scan_ranges(rows, buffers) else {
            return ProjectionReads::Complete;
        };
        if let Some((prefix, data)) = self.split_dictionary(&ranges)
            && data_page_encodings(&self.col_meta).any(|encoding| !uses_dictionary(encoding))
            && let Some(locations) = self.page_locations.as_deref()
            && buffers
                .slice_range(self.object_id, prefix.clone())
                .is_none()
        {
            // Offset indexes locate pages, but only their headers tell us
            // whether this selection actually references the dictionary.
            for range in data {
                let Some(bytes) = buffers.slice_range(self.object_id, range.clone()) else {
                    self.append_reads(data, out);
                    return ProjectionReads::Revisit;
                };
                let start =
                    locations.partition_point(|loc| loc.offset.cast_unsigned() < range.start);
                if !FastPageDecompressor::pages_without_dictionary(&bytes, &locations[start..]) {
                    self.append_reads(&ranges, out);
                    return ProjectionReads::Complete;
                }
            }
            self.append_reads(data, out);
        } else {
            self.append_reads(&ranges, out);
        }
        ProjectionReads::Complete
    }

    fn eval_filter(
        &self,
        rows: &RowSet,
        predicate: &scandal::plan::BoundExpression,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> Option<VortexResult<RowSet>> {
        if rows.is_empty() {
            return Some(Ok(RowSet::empty()));
        }
        let needed = match self.planned_ranges(rows) {
            Ok(r) => r,
            Err(e) => return Some(Err(e)),
        };
        let slices = match slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs) {
            Ok(s) => s,
            Err(e) => return Some(Err(e)),
        };
        crate::pages::selective_filter::try_eval_filter_on_chunk(
            &self.col_meta,
            &self.col_descr,
            self.file_len,
            self.rg_rows,
            self.window_range.clone(),
            self.page_locations.as_deref(),
            &self.dtype,
            rows,
            predicate,
            &slices,
        )
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let needed = self.planned_ranges(rows)?;
        let ranges = match self.split_dictionary(&needed) {
            Some((prefix, data)) if bufs.slice_range(self.object_id, prefix.clone()).is_none() => {
                data
            }
            _ => &needed,
        };
        let slices = slice_range_pairs_from_read_buffers(self.object_id, ranges, bufs)?;
        ParquetPageDecoder::decode_column_with_cache(
            &self.allocator,
            &self.col_meta,
            &self.col_descr,
            &self.dtype,
            self.file_len,
            self.rg_rows,
            self.page_locations.as_ref(),
            &self.window_range,
            rows,
            &slices,
            Some(&self.state.values),
            self.eager_dict,
            Some(Arc::clone(&self.state.page)),
            Some(&self.state.metadata),
            self.boundary_page_cache.as_ref(),
        )
    }

    fn probe_sorted(
        &self,
        keys: &KeySlice<'_>,
        order: &SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        self.probe_window(keys, order, bufs)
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
        if let Ok(targets) = ParquetRangeSlicer::build_targets(
            self.object_id,
            std::slice::from_ref(&self.dict_range),
        ) {
            for target in targets {
                out.push(IoRequest::new(
                    target,
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }
    }

    fn decode(
        &self,
        _rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        if let Some(cached) = self.cached_values.get() {
            let _ = cx
                .canonical_slots()
                .get_or_insert_with(self.share_id, cached, |v| {
                    Ok::<_, vortex_error::VortexError>(v.clone())
                });
            return Ok(cached.clone());
        }
        let (_, dict_bytes) = slice_range_pairs_from_read_buffers(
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
    boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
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
        let page_locations = page_locations.filter(|locs| {
            PageRangePlanner::validate_chunk_bounds(&col_meta, file_len)
                .is_ok_and(|range| PageRangePlanner::offset_index_is_sound(locs, &range, rg_rows))
        });
        Self::from_validated(
            object_id,
            file_len,
            rg_rows,
            window_range,
            col_meta,
            col_descr,
            page_locations,
            nullable_codes,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn from_validated(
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
            boundary_page_cache: None,
        }
    }

    pub(crate) fn with_boundary_page_cache(
        mut self,
        boundary_page_cache: Arc<SharedBoundaryPageCache>,
    ) -> Self {
        self.boundary_page_cache = Some(boundary_page_cache);
        self
    }

    fn planned_ranges(&self, rows: &RowSet) -> VortexResult<Vec<Range<u64>>> {
        if rows.is_empty() || self.window_range.is_empty() {
            return Ok(Vec::new());
        }
        PageRangePlanner::plan_validated(
            PageRangePlanner::validate_chunk_bounds(&self.col_meta, self.file_len)?,
            self.page_locations.as_deref(),
            self.rg_rows,
            &self.window_range,
            rows,
            false,
        )
    }
}

impl LeafNode for ParquetDictCodesLeaf {
    fn row_count(&self) -> u64 {
        self.window_range
            .end
            .saturating_sub(self.window_range.start)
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

    fn split_advice(&self) -> SplitAdvice {
        parquet_column_split_advice(
            &self.col_meta,
            &self.col_descr,
            self.page_locations.as_deref(),
            self.rg_rows,
            &self.window_range,
        )
    }

    fn slice_window(&self, rows: Range<u64>) -> Option<Arc<dyn LeafNode>> {
        let local_len = self.row_count();
        let start = self
            .window_range
            .start
            .saturating_add(rows.start.min(local_len));
        let end = self
            .window_range
            .start
            .saturating_add(rows.end.min(local_len))
            .max(start);
        Some(Arc::new(Self {
            object_id: self.object_id,
            file_len: self.file_len,
            rg_rows: self.rg_rows,
            window_range: start..end,
            col_meta: self.col_meta.clone(),
            col_descr: Arc::clone(&self.col_descr),
            page_locations: self.page_locations.as_ref().map(Arc::clone),
            nullable_codes: self.nullable_codes,
            codes_dtype: self.codes_dtype.clone(),
            boundary_page_cache: self.boundary_page_cache.as_ref().map(Arc::clone),
        }))
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if let Ok(ranges) = self.planned_ranges(rows)
            && let Ok(targets) = ParquetRangeSlicer::build_targets(self.object_id, &ranges)
        {
            for target in targets {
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
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let needed = self.planned_ranges(rows)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;
        ParquetPageDecoder::decode_dict_codes_column_with_cache_id(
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
            self.boundary_page_cache.as_deref(),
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
#[derive(Debug)]
pub struct SharedRowGroupDictCache {
    boundary_pages: Arc<SharedBoundaryPageCache>,
    columns: RwLock<FxHashMap<usize, Arc<ColumnState>>>,
}

#[derive(Debug, Default)]
struct ColumnState {
    values: Arc<OnceLock<Arc<DecodedDictValues>>>,
    page: Arc<OnceLock<Page>>,
    metadata: OnceLock<Arc<ParquetMetaData>>,
    dictionary: OnceLock<Option<CachedRootDict>>,
    locations: OnceLock<Option<Arc<[PageLocation]>>>,
}

impl Default for SharedRowGroupDictCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedRowGroupDictCache {
    /// Creates an empty sparse `SharedRowGroupDictCache`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            boundary_pages: Arc::new(SharedBoundaryPageCache::new()),
            columns: RwLock::new(FxHashMap::default()),
        }
    }

    /// Returns the RowGroup-shared boundary page cache.
    #[must_use]
    pub(crate) fn boundary_page_cache(&self) -> Arc<SharedBoundaryPageCache> {
        Arc::clone(&self.boundary_pages)
    }

    fn column(&self, leaf: usize) -> Arc<ColumnState> {
        if let Some(state) = self.columns.read().get(&leaf) {
            return Arc::clone(state);
        }
        Arc::clone(self.columns.write().entry(leaf).or_default())
    }
}

/// Immutable + shared per-RowGroup state shared across all intra-RowGroup morsel windows.
#[derive(Debug)]
pub struct ParquetRowGroupShared {
    /// Logical object identifier for I/O scheduling.
    pub object_id: ObjectId,
    /// Optional physical storage identity for KV caching.
    pub object_identity: Option<ObjectIdentity>,
    /// Validated byte length of the backing Parquet object.
    pub file_len: u64,
    /// RowGroup index within the Parquet file.
    pub row_group_idx: usize,
    /// Total rows in this RowGroup.
    pub rg_rows: u64,
    /// Parsed Parquet file metadata.
    pub metadata: Arc<ParquetMetaData>,
    /// Optional layered page index provider (avoids cloning `ParquetMetaData` per RowGroup).
    pub(crate) page_index: Option<Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
    /// Arrow reader metadata.
    pub arrow_meta: ArrowReaderMetadata,
    /// Shared schema mapping for the file.
    pub schema_map: Arc<ParquetSchemaMap>,
    /// Vortex session.
    pub session: VortexSession,
    /// Monotonic share ID generator for `Plan::Share`.
    pub next_share_id: Arc<AtomicU64>,
    /// Shared per-RowGroup dictionary cache.
    pub shared_dicts: Arc<SharedRowGroupDictCache>,
}

impl ParquetRowGroupShared {
    pub(crate) fn page_index(
        &self,
    ) -> Option<&Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>> {
        self.page_index
            .as_ref()
            .or_else(|| self.metadata.page_index())
    }

    /// The file binding includes predicate and dynamic dependencies. Keep
    /// that upper bound even after individual conjuncts have been proven.
    pub(crate) fn seek_hint(&self, projected: Option<&[usize]>) -> SeekGranularity {
        let Some(index) = self.page_index() else {
            return SeekGranularity::RowGroup;
        };
        let group = self.metadata.row_group(self.row_group_idx);
        let indexed = |leaf| {
            let state = self.shared_dicts.column(leaf);
            if let Some(cached) = state.locations.get() {
                return cached.is_some();
            }
            let Some(offset) = index.offset_index(self.row_group_idx, leaf) else {
                let _ = state.locations.set(None);
                return false;
            };
            let sound = group.columns().get(leaf).is_some_and(|column| {
                PageRangePlanner::validate_chunk_bounds(column, self.file_len).is_ok_and(|range| {
                    PageRangePlanner::offset_index_is_sound(
                        offset.page_locations(),
                        &range,
                        self.rg_rows,
                    )
                })
            });
            let _ = state
                .locations
                .set(sound.then(|| Arc::from(offset.page_locations().as_slice())));
            sound
        };
        let all_indexed = match projected {
            Some(leaves) => !leaves.is_empty() && leaves.iter().copied().all(indexed),
            None => (0..group.num_columns()).all(indexed),
        };
        if all_indexed {
            SeekGranularity::Row
        } else {
            SeekGranularity::RowGroup
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum DictionaryPolicy {
    Only(ColumnSelection),
    Projection {
        hints: ColumnSelection,
        random_access: bool,
    },
}

/// Lazy $O(K)$ `FieldSource` over a Parquet RowGroup (or page-aligned window `[start..end)`).
///
/// Unprojected columns are **never** allocated or lowered (`S2` 10,000-column guarantee!).
pub struct ParquetRowGroupFieldSource {
    shared: Arc<ParquetRowGroupShared>,
    window_range: Range<u64>,
    seek: Option<SeekGranularity>,
    sorted_key_col: Option<FieldOrdinal>,
    dictionary_policy: DictionaryPolicy,
    zone_source: Option<Arc<crate::stats::ParquetZoneSource>>,
    cached_fields: RwLock<FxHashMap<usize, Arc<Plan>>>,
}

impl std::fmt::Debug for ParquetRowGroupFieldSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetRowGroupFieldSource")
            .field("row_group_idx", &self.shared.row_group_idx)
            .field("window_range", &self.window_range)
            .field("num_roots", &self.shared.schema_map.num_roots())
            .finish_non_exhaustive()
    }
}

impl ParquetRowGroupFieldSource {
    /// Creates a new lazy $O(K)$ `ParquetRowGroupFieldSource` from shared RowGroup state.
    #[must_use]
    pub fn from_shared(shared: Arc<ParquetRowGroupShared>, window_range: Range<u64>) -> Self {
        Self {
            shared,
            window_range,
            seek: None,
            sorted_key_col: None,
            dictionary_policy: DictionaryPolicy::Only(ColumnSelection::all()),
            zone_source: None,
            cached_fields: RwLock::new(FxHashMap::default()),
        }
    }

    pub(crate) fn with_seek_hint(mut self, seek: SeekGranularity) -> Self {
        self.seek = Some(seek);
        self
    }

    /// Marks `key_col` as a sorted `SortedProbe` probe key so it lowers directly to
    /// [`ParquetColumnChunk`] (`LeafNode::probe_sorted`) even when 100% dictionary-encoded.
    #[must_use]
    pub const fn with_sorted_key_col(mut self, key_col: Option<FieldOrdinal>) -> Self {
        self.sorted_key_col = key_col;
        self
    }

    /// Restrict dictionary lowering to the given columns. Without a mask,
    /// standalone plans retain all eligible dictionaries.
    #[must_use]
    pub fn with_dict_pushdown_cols(mut self, cols: Option<ColumnSelection>) -> Self {
        self.dictionary_policy = DictionaryPolicy::Only(cols.unwrap_or_else(ColumnSelection::all));
        self
    }

    pub(crate) fn with_dictionary_policy(mut self, policy: DictionaryPolicy) -> Self {
        self.dictionary_policy = policy;
        self
    }

    pub(crate) fn with_zone_source(
        mut self,
        source: Option<Arc<crate::ParquetZoneSource>>,
    ) -> Self {
        self.zone_source = source;
        self
    }

    fn get_or_lower_field(&self, field_ordinal: FieldOrdinal) -> VortexResult<Arc<Plan>> {
        if let Some(existing) = self.cached_fields.read().get(&field_ordinal.0) {
            return Ok(Arc::clone(existing));
        }
        let mut lowered = self.lower_single_field(field_ordinal, true)?;
        if let Some(ref zones) = self.zone_source
            && let Some(column) =
                crate::stats::ParquetColumnZoneSource::new(Arc::clone(zones), field_ordinal)
        {
            lowered = Arc::new(Plan::zoned(lowered, Arc::new(column)));
        }
        let mut guard = self.cached_fields.write();
        let entry = guard
            .entry(field_ordinal.0)
            .or_insert_with(|| Arc::clone(&lowered));
        Ok(Arc::clone(entry))
    }

    // For fixed-width projections compare the encoded chunk with the flat
    // output, including the storage width of dates and other extensions.
    // For strings we only know the width of the codes.
    fn prefer_dictionary(
        &self,
        chunk: &ColumnChunkMetaData,
        dtype: &DType,
        random_access: bool,
    ) -> bool {
        let width = if dtype.is_utf8() {
            size_of::<u32>()
        } else {
            dtype.element_size().unwrap_or(0)
        };
        // Sparse primitive lookups share one values array across indexed pages.
        // Rebuilding a full dictionary in each page reader can dwarf the output.
        let share_values = random_access && matches!(dtype, DType::Primitive(..));
        width >= size_of::<u32>()
            && u64::try_from(chunk.uncompressed_size()).is_ok_and(|size| {
                size > 0
                    && (share_values || size <= self.shared.rg_rows.saturating_mul(width as u64))
            })
            && (chunk.column_descr().max_def_level() == 0
                || chunk.statistics().and_then(|s| s.null_count_opt()) == Some(0))
    }

    fn lower_single_field(
        &self,
        field_ordinal: FieldOrdinal,
        allow_dictionary: bool,
    ) -> VortexResult<Arc<Plan>> {
        let root_idx = field_ordinal.0;
        let leaf_range = self
            .shared
            .schema_map
            .leaf_range(field_ordinal)
            .ok_or_else(|| {
                vortex_err!(
                    "Parquet FieldOrdinal({root_idx}) out of bounds (num_roots = {})",
                    self.shared.schema_map.num_roots()
                )
            })?;
        let arrow_field = self
            .shared
            .schema_map
            .arrow_schema()
            .fields()
            .get(root_idx)
            .cloned()
            .ok_or_else(|| vortex_err!("Missing Arrow field at {root_idx}"))?;

        let field_dtype = match self.shared.schema_map.vortex_dtype() {
            DType::Struct(sf, _) => sf
                .field_by_index(root_idx)
                .ok_or_else(|| vortex_err!("Missing Vortex struct field {root_idx}"))?,
            _ => arrow_field_to_vortex_dtype(arrow_field.as_ref(), &self.shared.session)?,
        };

        let parquet_schema = self.shared.metadata.file_metadata().schema_descr();
        if leaf_range.len() == 1 {
            let leaf_idx = leaf_range.start;
            let col_descr = parquet_schema.column(leaf_idx);
            if ParquetPageDecoder::supports_flat_column(&col_descr, &field_dtype) {
                let col_meta = self
                    .shared
                    .metadata
                    .column_chunk(self.shared.row_group_idx, leaf_idx)
                    .map_err(pq_err)?;
                let chunk_bounds =
                    PageRangePlanner::validate_chunk_bounds(col_meta, self.shared.file_len)?;
                let state = self.shared.shared_dicts.column(leaf_idx);
                let page_locations = state
                    .locations
                    .get_or_init(|| self.sound_page_locations(leaf_idx, &chunk_bounds))
                    .clone();

                // Gate `Plan::Dict` strictly on `R18` (bypassing `Plan::Dict` for `sorted_key_col`
                // so `ParquetColumnChunk::probe_sorted` probes `RLE_DICTIONARY` pages via
                // `CompressedProbe`, and for plain `FIXED_LEN_BYTE_ARRAY` `DType::Binary` so Arrow
                // export consistently emits `VarBinArray` -> `DataType::Binary`!).
                let is_plain_fixed_binary = col_descr.physical_type()
                    == PhysicalType::FIXED_LEN_BYTE_ARRAY
                    && matches!(field_dtype, DType::Binary(_));
                let allow_plan_dict = match &self.dictionary_policy {
                    DictionaryPolicy::Only(mask) => mask.may_contain(field_ordinal),
                    DictionaryPolicy::Projection {
                        hints,
                        random_access,
                    } => {
                        // With no usable offset index, codes require the entire chunk,
                        // duplicating the values read. Only explicit hints justify that.
                        hints.may_contain(field_ordinal)
                            || (page_locations
                                .as_ref()
                                .and_then(|pages| pages.first())
                                .is_some_and(|page| page.offset == col_meta.data_page_offset())
                                && self.prefer_dictionary(col_meta, &field_dtype, *random_access))
                    }
                };
                if self.sorted_key_col != Some(field_ordinal)
                    && !is_plain_fixed_binary
                    && is_all_dictionary_encoded(col_meta)
                    && self.shared.rg_rows > 0
                    && col_meta.statistics().and_then(|s| s.null_count_opt())
                        != Some(self.shared.rg_rows)
                    && allow_dictionary
                    && allow_plan_dict
                    && let Some(cached) = state
                        .dictionary
                        .get_or_init(|| self.root_dictionary(col_meta, &col_descr, &field_dtype))
                        .as_ref()
                {
                    let codes_leaf = ParquetDictCodesLeaf::from_validated(
                        self.shared.object_id,
                        self.shared.file_len,
                        self.shared.rg_rows,
                        self.window_range.clone(),
                        col_meta.clone(),
                        col_descr,
                        page_locations,
                        field_dtype.is_nullable(),
                    )
                    .with_boundary_page_cache(self.shared.shared_dicts.boundary_page_cache());
                    return Ok(Arc::new(Plan::dict(
                        Arc::new(Plan::Leaf(Arc::new(codes_leaf))),
                        Arc::clone(&cached.values_plan),
                        cached.share_id,
                    )));
                }

                let chunk = ParquetColumnChunk::from_validated(
                    self.shared.session.allocator(),
                    self.shared.object_id,
                    self.shared.file_len,
                    self.shared.rg_rows,
                    self.window_range.clone(),
                    col_meta.clone(),
                    col_descr,
                    page_locations,
                    field_dtype,
                    state,
                )
                .with_boundary_page_cache(self.shared.shared_dicts.boundary_page_cache())
                .with_eager_dict(true);
                return Ok(Arc::new(Plan::Leaf(Arc::new(chunk))));
            }
        }

        // Genuinely nested / repeated / `Variant` columns (`List`, `Struct`, `FixedSizeList`, `Variant`) -> `ShreddedPack`.
        let pack = self.build_shredded_pack(field_ordinal, leaf_range, arrow_field, field_dtype);
        Ok(Arc::new(Plan::Leaf(Arc::new(pack))))
    }

    fn lower_projected_subfield(
        &self,
        field_ordinal: FieldOrdinal,
        sub_masks: &[scandal::plan::FieldMask],
    ) -> VortexResult<Arc<Plan>> {
        if sub_masks.iter().any(scandal::plan::FieldMask::matches_all) {
            return self.get_or_lower_field(field_ordinal);
        }
        let root_idx = field_ordinal.0;
        let Some(leaf_range) = self.shared.schema_map.leaf_range(field_ordinal) else {
            return self.get_or_lower_field(field_ordinal);
        };
        let Some(arrow_field) = self
            .shared
            .schema_map
            .arrow_schema()
            .fields()
            .get(root_idx)
            .cloned()
        else {
            return self.get_or_lower_field(field_ordinal);
        };
        let field_dtype = match self.shared.schema_map.vortex_dtype() {
            DType::Struct(sf, _) => sf
                .field_by_index(root_idx)
                .ok_or_else(|| vortex_err!("Missing Vortex struct field {root_idx}"))?,
            _ => arrow_field_to_vortex_dtype(arrow_field.as_ref(), &self.shared.session)?,
        };
        if leaf_range.len() == 1 {
            let parquet_schema = self.shared.metadata.file_metadata().schema_descr();
            let col_descr = parquet_schema.column(leaf_range.start);
            if ParquetPageDecoder::supports_flat_column(&col_descr, &field_dtype) {
                return self.get_or_lower_field(field_ordinal);
            }
        }
        let pack = self.build_shredded_pack(field_ordinal, leaf_range, arrow_field, field_dtype);
        pack.into_projected_leaf(sub_masks)
    }

    fn build_shredded_pack(
        &self,
        field_ordinal: FieldOrdinal,
        leaf_range: Range<usize>,
        arrow_field: Arc<arrow_schema::Field>,
        field_dtype: DType,
    ) -> ShreddedPack {
        let has_all_offset_indexes = self.leaves_have_offset_index(&leaf_range);
        let metadata = match &self.shared.page_index {
            Some(pi) => Arc::new(
                ParquetMetaData::clone(&self.shared.metadata)
                    .into_builder()
                    .set_page_index(Some(Arc::clone(pi)))
                    .build(),
            ),
            None => Arc::clone(&self.shared.metadata),
        };
        ShreddedPack::new(
            self.shared.object_id,
            self.shared.row_group_idx,
            self.shared.rg_rows,
            self.window_range.clone(),
            field_ordinal,
            leaf_range,
            self.shared.arrow_meta.clone(),
            arrow_field,
            field_dtype,
            has_all_offset_indexes,
            self.shared.session.clone(),
        )
        .with_metadata(metadata)
        .with_file_len(self.shared.file_len)
    }

    fn root_dictionary(
        &self,
        col_meta: &ColumnChunkMetaData,
        col_descr: &ColumnDescPtr,
        field_dtype: &DType,
    ) -> Option<CachedRootDict> {
        let share_id = ShareId(self.shared.next_share_id.fetch_add(1, Ordering::Relaxed));
        // Only codes carry the logical column's nullability.
        let leaf = ParquetDictValuesLeaf::try_new(
            self.shared.object_id,
            self.shared.file_len,
            share_id,
            col_meta.clone(),
            Arc::clone(col_descr),
            field_dtype.as_nonnullable(),
        )?;
        Some(CachedRootDict {
            share_id,
            values_plan: Arc::new(Plan::Leaf(Arc::new(leaf))),
        })
    }

    fn sound_page_locations(
        &self,
        leaf_idx: usize,
        chunk_bounds: &Range<u64>,
    ) -> Option<Arc<[PageLocation]>> {
        let pi = self.shared.page_index()?;
        let oi = pi.offset_index(self.shared.row_group_idx, leaf_idx)?;
        let locs = oi.page_locations();
        if PageRangePlanner::offset_index_is_sound(locs, chunk_bounds, self.shared.rg_rows) {
            Some(Arc::from(locs.as_slice()))
        } else {
            None
        }
    }

    fn leaves_have_offset_index(&self, leaf_range: &Range<usize>) -> bool {
        let Some(pi) = self.shared.page_index() else {
            return false;
        };
        leaf_range.clone().all(|leaf_idx| {
            pi.offset_index(self.shared.row_group_idx, leaf_idx)
                .is_some_and(|oi| !oi.page_locations().is_empty())
        })
    }

    /// Helper constructs projected `StructFields` when needed.
    pub fn projected_dtype(&self, cols: &ColumnSelection) -> VortexResult<DType> {
        let DType::Struct(sf, nullability) = self.shared.schema_map.vortex_dtype() else {
            return Ok(self.shared.schema_map.vortex_dtype().clone());
        };
        let Some(ids) = cols.indices() else {
            return Ok(self.shared.schema_map.vortex_dtype().clone());
        };
        let mut names = Vec::with_capacity(ids.len());
        let mut types = Vec::with_capacity(ids.len());
        for &id in ids {
            let name = sf
                .field_name(id.0)
                .cloned()
                .ok_or_else(|| vortex_err!("FieldOrdinal({}) out of bounds", id.0))?;
            let dt = sf
                .field_by_index(id.0)
                .ok_or_else(|| vortex_err!("FieldOrdinal({}) out of bounds", id.0))?;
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

impl FieldSource for ParquetRowGroupFieldSource {
    fn file_row_offset(&self) -> Option<u64> {
        self.shared
            .schema_map
            .file_row_offset(self.shared.row_group_idx)?
            .checked_add(self.window_range.start)
    }

    fn flat_field_leaf(&self, field: FieldOrdinal) -> VortexResult<Option<Arc<dyn LeafNode>>> {
        let plan = self.lower_single_field(field, false)?;
        Ok(match plan.as_ref() {
            Plan::Leaf(leaf) => Some(Arc::clone(leaf)),
            _ => None,
        })
    }

    fn field_zones(
        &self,
        input: &vortex_array::expr::BoundExpression,
        rows: u64,
    ) -> Option<Arc<dyn scandal::plan::ZoneSource>> {
        let column = crate::stats::ParquetColumnZoneSource::for_input(
            self.zone_source.as_ref()?,
            input,
            rows,
        )?;
        Some(Arc::new(column))
    }

    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        rows: &RowSet,
    ) -> Option<ReadPreview> {
        let shared = &self.shared;
        let leaves = shared.schema_map.leaf_range(field)?;
        if leaves.len() != 1
            || self.window_range.end.checked_sub(self.window_range.start)? != row_count
        {
            return None;
        }
        let leaf = leaves.start;
        let dtype = self
            .dtype()
            .as_struct_fields_opt()?
            .field_by_index(field.0)?;
        let meta = shared
            .metadata
            .column_chunk(shared.row_group_idx, leaf)
            .ok()?;
        let descr = shared.metadata.file_metadata().schema_descr().column(leaf);
        if !ParquetPageDecoder::supports_flat_column(&descr, &dtype) {
            return None;
        }

        let bounds = PageRangePlanner::validate_chunk_bounds(meta, shared.file_len).ok()?;
        let state = shared.shared_dicts.column(leaf);
        let locations = state
            .locations
            .get_or_init(|| self.sound_page_locations(leaf, &bounds));
        let ranges = PageRangePlanner::plan_validated(
            bounds,
            locations.as_deref(),
            shared.rg_rows,
            &self.window_range,
            rows,
            true,
        )
        .ok()?;
        let reads = ParquetRangeSlicer::build_targets(shared.object_id, &ranges)
            .ok()?
            .into_iter()
            .map(|target| IoRequest::new(target, IoIntent::Fetch(FetchPriority::Normal)))
            .collect();
        // Dictionary values may be shared, already decoded or read separately.
        // Never speculate on a combined dictionary and data range.
        Some(if meta.dictionary_page_offset().is_some() {
            ReadPreview::Estimate(reads)
        } else {
            ReadPreview::Exact(reads)
        })
    }

    fn resident_field_plan(&self, field: scandal::plan::FieldOrdinal) -> Option<Arc<Plan>> {
        self.cached_fields.try_read()?.get(&field.0).cloned()
    }

    fn dtype(&self) -> &DType {
        self.shared.schema_map.vortex_dtype()
    }

    fn field_plans(
        &self,
        masks: &[scandal::plan::FieldMask],
    ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let is_all = masks.iter().any(scandal::plan::FieldMask::matches_all);
        if is_all {
            let n = self.shared.schema_map.num_roots();
            let mut out = Vec::with_capacity(n);
            for idx in 0..n {
                out.push((idx, self.get_or_lower_field(FieldOrdinal(idx))?));
            }
            return Ok(out);
        }

        let dt = self.shared.schema_map.vortex_dtype();
        let sf_opt = dt.as_struct_fields_opt();
        let indices = masks.resolve_struct_indices(dt);
        let mut out = Vec::with_capacity(indices.len());
        for idx in indices {
            if idx >= self.shared.schema_map.num_roots() {
                continue;
            }
            let fid = FieldOrdinal(idx);
            let plan = if let Some(sf) = sf_opt
                && let Some(fname) = sf.field_name(idx)
            {
                let sub_masks = masks.step(&scandal::plan::Field::Name(fname.clone()));
                if sub_masks.iter().any(scandal::plan::FieldMask::matches_all) {
                    self.get_or_lower_field(fid)?
                } else {
                    self.lower_projected_subfield(fid, &sub_masks)?
                }
            } else {
                self.get_or_lower_field(fid)?
            };
            out.push((idx, plan));
        }
        Ok(out)
    }

    fn seek_granularity(&self) -> Option<SeekGranularity> {
        Some(self.seek.unwrap_or_else(|| self.shared.seek_hint(None)))
    }

    fn split_advice(&self, masks: &[FieldMask]) -> Option<SplitAdvice> {
        let dt = self.shared.schema_map.vortex_dtype();
        let indices = masks.resolve_struct_indices(dt);
        let page_index = self.shared.page_index();
        let schema_descr = self.shared.metadata.file_metadata().schema_descr();
        let mut candidates = Vec::new();
        for idx in indices {
            let Some(leaves) = self.shared.schema_map.leaf_range(FieldOrdinal(idx)) else {
                continue;
            };
            for leaf_idx in leaves {
                let Ok(col_meta) = self
                    .shared
                    .metadata
                    .column_chunk(self.shared.row_group_idx, leaf_idx)
                else {
                    continue;
                };
                let col_descr = schema_descr.column(leaf_idx);
                let page_locations = page_index
                    .and_then(|pi| pi.offset_index(self.shared.row_group_idx, leaf_idx))
                    .map(|oi| oi.page_locations().as_slice());
                candidates.push(parquet_column_split_advice(
                    col_meta,
                    &col_descr,
                    page_locations,
                    self.shared.rg_rows,
                    &self.window_range,
                ));
            }
        }
        SplitAdvice::choose_anchor(candidates)
    }

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        let object = self.shared.object_identity.clone()?;
        Some(
            PlanCacheIdentity::new("parquet", object, self.window_range.clone())
                .with_extra(self.shared.row_group_idx.to_le_bytes().to_vec()),
        )
    }
}

fn parquet_column_split_advice(
    col_meta: &ColumnChunkMetaData,
    col_descr: &ColumnDescPtr,
    page_locations: Option<&[PageLocation]>,
    rg_rows: u64,
    window_range: &Range<u64>,
) -> SplitAdvice {
    let locs = page_locations.filter(|p| !p.is_empty());
    let interior_cost = if locs.is_none() {
        SplitCost::Expensive
    } else {
        match col_meta.compression() {
            Compression::ZSTD(_) | Compression::GZIP(_) | Compression::BROTLI(_) => {
                SplitCost::Expensive
            }
            Compression::SNAPPY | Compression::LZ4 | Compression::LZ4_RAW => SplitCost::Moderate,
            Compression::UNCOMPRESSED => match col_descr.physical_type() {
                PhysicalType::BYTE_ARRAY => SplitCost::Moderate,
                _ => SplitCost::Cheap,
            },
            _ => SplitCost::Moderate,
        }
    };
    let preferred_cuts: Arc<[u64]> = match locs {
        Some(locs) => locs
            .iter()
            .filter_map(|loc| u64::try_from(loc.first_row_index).ok())
            .filter(|&r| r > window_range.start && r < window_range.end)
            .map(|r| r - window_range.start)
            .collect::<Vec<_>>()
            .into(),
        None => Arc::from([]),
    };
    let total_bytes = u64::try_from(col_meta.compressed_size().max(0)).unwrap_or(0);
    let win_rows = window_range.end.saturating_sub(window_range.start);
    let estimated_bytes = if rg_rows > 0 && win_rows < rg_rows {
        total_bytes.saturating_mul(win_rows) / rg_rows
    } else {
        total_bytes
    };
    SplitAdvice {
        interior_cost,
        alignment_rows: 0,
        preferred_cuts,
        estimated_bytes,
    }
}
