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

use std::cmp::Ordering as CmpOrdering;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::basic::{Encoding, PageType, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_array::arrays::{Primitive, VarBinView};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_buffer::{Alignment, Buffer, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use scandal::cache::PlanCacheIdentity;
use scandal::io::{
    ByteRead, IoIntent, IoRequest, IoRequestId, ObjectId, ObjectIdentity, Priority,
    ReadBatchBuilder, ReadTarget,
};
use scandal::kernel::{CompressedProbe, NullsOrder, SortOrder, SortedNullSpan, ZoneGallop};
use scandal::plan::{
    ColMask, EvalCx, FieldId, FieldTable, KeySlice, LeafNode, Plan, ReadBuffers, RowSet,
    SeekGranularity, ShareId,
};

use super::metadata::{ParquetRangeSlicer, ParquetSchemaMap, arrow_field_to_vortex_dtype, pq_err};
use super::pages::decompress::{DecompressedPageCache, FastPageDecompressor};
use super::pages::{
    DecodedDictValues, DefLevelSplitter, HybridRleDecoder, PageRangePlanner, PageStream,
    PageValidity, ParquetDictDecoder, ParquetPageDecoder, PlainDecoder, SparseChunkReader,
};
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
            if matches!(
                entry.page_type,
                PageType::DATA_PAGE | PageType::DATA_PAGE_V2
            ) && entry.count > 0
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

/// Slices fetched `ReadBuffers` into `(Range<u64>, Bytes)` pairs for `ParquetPageDecoder` and `ShreddedPack`
/// in **$O(P)$** (zero $O(P^2)$ `slice_exact` inner rescans!), supporting both exact 1:1 `ReadTarget`
/// hits and sub-range hits inside a wider coalesced `ReadBuffers` entry (e.g. Wave-1 late-mat fusion).
pub(crate) fn slice_range_pairs_from_read_buffers(
    object_id: ObjectId,
    needed_ranges: &[Range<u64>],
    bufs: &ReadBuffers,
) -> VortexResult<Vec<(Range<u64>, Bytes)>> {
    const MAX_SINGLE_READ_BYTES: u64 = 1 << 30;
    if needed_ranges.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::with_capacity(needed_ranges.len());
    let mut cached_enclosing: Option<Vec<(u64, u64, Bytes)>> = None;

    for r in needed_ranges {
        vortex_ensure!(
            r.start <= r.end,
            "Invalid inverted Parquet byte range {r:?}"
        );
        let len = r.end - r.start;
        if len == 0 {
            out.push((r.clone(), Bytes::new()));
            continue;
        }
        let needed_len =
            usize::try_from(len).map_err(|e| vortex_err!("Range too large for usize: {e}"))?;

        // Fast path 1: 1:1 `ReadTarget` lookup (`len <= 1 GiB`).
        if len <= MAX_SINGLE_READ_BYTES
            && let Ok(len_u32) = u32::try_from(len)
        {
            let target = ReadTarget::new(object_id, ByteRead::range(r.start, len_u32));
            if let Some(handle) = bufs.get(&target) {
                let host = handle
                    .as_host_opt()
                    .ok_or_else(|| vortex_err!("Expected host BufferHandle for Parquet decode"))?;
                vortex_ensure!(
                    host.len() >= needed_len,
                    "Fetched buffer shorter ({}) than required {needed_len} bytes for {r:?}",
                    host.len()
                );
                let bytes = if host.len() == needed_len {
                    host.clone().into_bytes()
                } else {
                    host.slice(0..needed_len).into_bytes()
                };
                out.push((r.clone(), bytes));
                continue;
            }
        }

        // Fast path 2: multi-GB chunk split at `MAX_SINGLE_READ_BYTES` with exact sub-targets.
        if len > MAX_SINGLE_READ_BYTES {
            let sub_targets =
                ParquetRangeSlicer::build_targets(object_id, std::slice::from_ref(r))?;
            if sub_targets.iter().all(|t| bufs.get(t).is_some()) {
                let mut assembled = Vec::with_capacity(needed_len);
                for t in &sub_targets {
                    let handle = bufs
                        .get(t)
                        .ok_or_else(|| vortex_err!("Missing sub-target {t:?}"))?;
                    let host = handle.as_host_opt().ok_or_else(|| {
                        vortex_err!("Expected host BufferHandle for Parquet decode")
                    })?;
                    let sub_len = t.read.len();
                    vortex_ensure!(
                        host.len() >= sub_len,
                        "Fetched sub-buffer shorter ({}) than {sub_len}",
                        host.len()
                    );
                    assembled.extend_from_slice(&host.as_slice()[..sub_len]);
                }
                out.push((r.clone(), Bytes::from(assembled)));
                continue;
            }
        }

        // Fallback ($O(\log B)$ binary search over sorted enclosing buffers built at most once per call):
        // handles narrowed `RowSet` sub-ranges satisfied from a previously fetched wider contiguous buffer!
        let enclosing = match &cached_enclosing {
            Some(v) => v,
            None => {
                let mut spans = Vec::with_capacity(bufs.len());
                for (target, handle) in bufs.clone().into_entries() {
                    if target.object == object_id
                        && let ByteRead::Range { offset, len, .. } = target.read
                        && let Some(host) = handle.as_host_opt()
                    {
                        let actual_end =
                            offset.saturating_add((u64::from(len)).min(host.len() as u64));
                        if offset < actual_end {
                            spans.push((offset, actual_end, host.clone().into_bytes()));
                        }
                    }
                }
                spans.sort_unstable_by_key(|&(s, e, _)| (s, std::cmp::Reverse(e)));
                cached_enclosing.insert(spans)
            }
        };

        // Binary-search the last span with `span_start <= r.start`.
        let pos = enclosing.partition_point(|&(s, _, _)| s <= r.start);
        let mut found_single: Option<Bytes> = None;
        for &(s, e, ref b) in enclosing[..pos].iter().rev() {
            if e >= r.end {
                let rel_start = usize::try_from(r.start - s)
                    .map_err(|err| vortex_err!("Slice offset overflow: {err}"))?;
                found_single = Some(b.slice(rel_start..(rel_start + needed_len)));
                break;
            }
        }
        if let Some(bytes) = found_single {
            out.push((r.clone(), bytes));
            continue;
        }

        // Multi-span stitch across contiguous buffers covering `[r.start .. r.end)`.
        let mut assembled = Vec::with_capacity(needed_len);
        let mut cursor = r.start;
        while cursor < r.end {
            let c_pos = enclosing.partition_point(|&(s, _, _)| s <= cursor);
            let Some(&(s, e, ref b)) = enclosing[..c_pos]
                .iter()
                .rev()
                .find(|&&(_, e, _)| e > cursor)
            else {
                vortex_bail!(
                    "Missing ReadBuffer covering Parquet range {r:?} at offset {cursor} for {object_id:?}"
                );
            };
            let rel_start = usize::try_from(cursor - s)
                .map_err(|err| vortex_err!("Slice offset overflow: {err}"))?;
            let take_end = e.min(r.end);
            let take_len = usize::try_from(take_end - cursor)
                .map_err(|err| vortex_err!("Take len overflow: {err}"))?;
            assembled.extend_from_slice(&b[rel_start..(rel_start + take_len)]);
            cursor = take_end;
        }
        out.push((r.clone(), Bytes::from(assembled)));
    }
    Ok(out)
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
    shared_dict_page: Arc<OnceLock<Page>>,
    fast_dict_ok: Arc<AtomicBool>,
    single_col_meta: Arc<OnceLock<Arc<ParquetMetaData>>>,
    page_cache_id: u64,
    eager_dict: bool,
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
            shared_dict_page: Arc::new(OnceLock::new()),
            fast_dict_ok: Arc::new(AtomicBool::new(false)),
            single_col_meta: Arc::new(OnceLock::new()),
            page_cache_id: NEXT_RG_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            eager_dict: false,
        }
    }

    #[must_use]
    pub(crate) fn with_page_cache_id(mut self, page_cache_id: u64) -> Self {
        self.page_cache_id = page_cache_id;
        self
    }

    /// Attaches a RowGroup-shared `fast_dict_ok` flag so once the dictionary page has been decoded
    /// via `FastPageDecompressor`, subsequent page windows omit redundant dictionary page GETs.
    #[must_use]
    pub(crate) fn with_fast_dict_flag(mut self, fast_dict_ok: Arc<AtomicBool>) -> Self {
        self.fast_dict_ok = fast_dict_ok;
        self
    }

    /// Attaches a RowGroup-shared raw decompressed dictionary `Page` slot so `ArrayReader` reuses
    /// the decompressed dictionary across intra-RowGroup page windows with zero redundant GETs.
    #[must_use]
    pub(crate) fn with_shared_dict_page(mut self, shared_dict_page: Arc<OnceLock<Page>>) -> Self {
        self.shared_dict_page = shared_dict_page;
        self
    }

    pub(crate) fn with_single_col_meta(
        mut self,
        single_col_meta: Arc<OnceLock<Arc<ParquetMetaData>>>,
    ) -> Self {
        self.single_col_meta = single_col_meta;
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
        let has_cached_dict =
            self.shared_dict.get().is_some() || self.shared_dict_page.get().is_some();
        let include_dictionary = !(has_cached_dict && self.fast_dict_ok.load(Ordering::Acquire));
        ParquetPageDecoder::plan_ranges(
            &self.col_meta,
            self.page_locations.as_deref(),
            self.file_len,
            self.rg_rows,
            &self.window_range,
            rows,
            include_dictionary,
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
        if let Some(arr) = crate::pages::array_reader::try_decode_flat_column_via_array_reader(
            &self.col_meta,
            &self.col_descr,
            &self.dtype,
            self.file_len,
            self.rg_rows,
            self.page_locations.as_deref(),
            &self.window_range,
            rows,
            &slices,
            self.eager_dict,
            Some(Arc::clone(&self.shared_dict_page)),
            Some(Arc::clone(&self.fast_dict_ok)),
            Some(&self.single_col_meta),
            self.page_cache_id,
        )? {
            return Ok(arr);
        }
        crate::pages::SkippedPageDecoder::decode_column_with_cache_id(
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
            self.eager_dict,
            self.page_cache_id,
        )
    }

    fn probe_sorted(
        &self,
        keys: &KeySlice<'_>,
        order: &SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        if self.col_descr.physical_type() == PhysicalType::INT96 {
            return None;
        }
        let storage_dtype = probe_storage_dtype(&self.dtype)?;
        let win_len = self
            .window_range
            .end
            .saturating_sub(self.window_range.start);
        if keys.len == 0 || win_len == 0 {
            return Some(Ok(RowSet::empty()));
        }
        Some(self.probe_sorted_inner(storage_dtype, keys, *order, win_len, bufs))
    }
}

impl ParquetColumnChunk {
    fn probe_sorted_inner(
        &self,
        storage_dtype: &DType,
        keys: &KeySlice<'_>,
        order: SortOrder,
        win_len: u64,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        let parsed_keys = ParsedProbeKeys::parse(storage_dtype, keys)?;
        let full_window = RowSet::from_range(0..win_len);
        let needed = self.planned_ranges(&full_window)?;
        let slices = slice_range_pairs_from_read_buffers(self.object_id, &needed, bufs)?;

        let chunk_range = PageRangePlanner::validate_chunk_bounds(&self.col_meta, self.file_len)?;
        let reader = Arc::new(SparseChunkReader::from_slices(self.file_len, &slices)?);
        let sound_locs = self
            .page_locations
            .as_deref()
            .filter(|l| PageRangePlanner::offset_index_is_sound(l, &chunk_range, self.rg_rows));

        let mut window_runs: Vec<Range<u64>> = Vec::new();
        let mut local_dict: Option<Arc<DecodedDictValues>> = self.shared_dict.get().cloned();

        if let Some(locs) = sound_locs {
            let first_p = locs
                .partition_point(|l| {
                    u64::try_from(l.first_row_index).unwrap_or(0) <= self.window_range.start
                })
                .saturating_sub(1);

            for (off_i, loc) in locs[first_p..].iter().enumerate() {
                let p_idx = first_p + off_i;
                let p_start = u64::try_from(loc.first_row_index).unwrap_or(0);
                if p_start >= self.window_range.end {
                    break;
                }
                let p_end = locs
                    .get(p_idx + 1)
                    .and_then(|n| u64::try_from(n.first_row_index).ok())
                    .unwrap_or(self.rg_rows);
                if p_end <= self.window_range.start {
                    continue;
                }

                let page = self.load_single_indexed_page(&reader, loc)?;
                let page_matched = self.probe_single_data_page(
                    &page,
                    storage_dtype,
                    &parsed_keys,
                    order,
                    &reader,
                    &mut local_dict,
                )?;
                append_clipped_page_runs(
                    &page_matched,
                    p_start,
                    &self.window_range,
                    &mut window_runs,
                );
            }
        } else {
            let mut stream =
                PageStream::try_new(Arc::clone(&reader), &self.col_meta, self.rg_rows, None)?;
            let mut page_row_cursor = 0u64;

            while let Some(peek) = stream.peek_next()? {
                if peek.is_dictionary {
                    let Some(dict_page) = stream.next_page()? else {
                        break;
                    };
                    let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                        &dict_page,
                        &self.col_descr,
                        &self.dtype,
                    )?);
                    let _ = self.shared_dict.set(Arc::clone(&decoded));
                    local_dict = Some(decoded);
                    continue;
                }
                if page_row_cursor >= self.window_range.end {
                    break;
                }
                let p_start = page_row_cursor;
                let p_end = p_start.saturating_add(peek.num_rows);
                page_row_cursor = p_end;

                if p_end <= self.window_range.start {
                    stream.skip_next()?;
                    continue;
                }
                let Some(page) = stream.next_page()? else {
                    break;
                };
                let page_matched = self.probe_single_data_page(
                    &page,
                    storage_dtype,
                    &parsed_keys,
                    order,
                    &reader,
                    &mut local_dict,
                )?;
                append_clipped_page_runs(
                    &page_matched,
                    p_start,
                    &self.window_range,
                    &mut window_runs,
                );
            }
        }

        Ok(RowSet::from_ranges(window_runs))
    }

    fn load_single_indexed_page(
        &self,
        reader: &Arc<SparseChunkReader>,
        loc: &PageLocation,
    ) -> VortexResult<Page> {
        let off = u64::try_from(loc.offset).map_err(|e| vortex_err!("Invalid page offset: {e}"))?;
        let len = usize::try_from(loc.compressed_page_size)
            .map_err(|e| vortex_err!("Invalid compressed_page_size: {e}"))?;
        let compression = self.col_meta.compression();
        let phys = self.col_meta.column_type();
        let raw = reader.slice_range(off, len)?;

        let cache_id = self.page_cache_id;
        if let Some(cached) =
            DecompressedPageCache::get(cache_id, self.file_len, off, compression, phys, len)
        {
            return Ok(cached);
        }
        if let Some(page) = FastPageDecompressor::try_decode_page(&raw, &self.col_meta)? {
            // Cache the decompressed page in thread-local LRU so if this key page matched AND is
            // projected in Stage 2, `SkippedPageDecoder` reuses `page` with 0 re-decompression!
            DecompressedPageCache::insert(
                cache_id,
                self.file_len,
                off,
                compression,
                phys,
                len,
                &page,
            );
            return Ok(page);
        }

        let mut stream = PageStream::try_new(
            Arc::clone(reader),
            &self.col_meta,
            self.rg_rows,
            Some(vec![loc.clone()]),
        )?;
        if let Some(peek) = stream.peek_next()?
            && peek.is_dictionary
        {
            stream.skip_next()?;
        }
        let page = stream.next_page()?.ok_or_else(|| {
            vortex_err!("Unexpected EOF reading indexed Parquet page at offset {off}")
        })?;
        DecompressedPageCache::insert(cache_id, self.file_len, off, compression, phys, len, &page);
        Ok(page)
    }

    fn ensure_probe_dict(
        &self,
        reader: &Arc<SparseChunkReader>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<Arc<DecodedDictValues>> {
        if let Some(d) = local_dict {
            return Ok(Arc::clone(d));
        }
        if let Some(d) = self.shared_dict.get() {
            *local_dict = Some(Arc::clone(d));
            return Ok(Arc::clone(d));
        }

        if self.shared_dict.get().is_none()
            && let Some(cached_page) = self.shared_dict_page.get()
        {
            let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
                cached_page,
                &self.col_descr,
                &self.dtype,
            )?);
            let _ = self.shared_dict.set(Arc::clone(&decoded));
            *local_dict = Some(Arc::clone(&decoded));
            return Ok(decoded);
        }

        let dict_i64 = self.col_meta.dictionary_page_offset().ok_or_else(|| {
            vortex_err!("Dictionary-encoded Parquet data page missing dictionary_page_offset")
        })?;
        let dict_off =
            u64::try_from(dict_i64).map_err(|e| vortex_err!("Invalid dict offset: {e}"))?;
        let data_off = u64::try_from(self.col_meta.data_page_offset())
            .map_err(|e| vortex_err!("Invalid data_page_offset: {e}"))?;
        let dict_len = usize::try_from(data_off.saturating_sub(dict_off))
            .map_err(|e| vortex_err!("Invalid dictionary byte length: {e}"))?;
        let raw_dict = reader.slice_range(dict_off, dict_len)?;

        let (dict_page, used_fast) =
            if let Some(p) = FastPageDecompressor::try_decode_page(&raw_dict, &self.col_meta)? {
                (p, true)
            } else {
                let mut stream =
                    PageStream::try_new(Arc::clone(reader), &self.col_meta, self.rg_rows, None)?;
                let p = stream.next_page()?.ok_or_else(|| {
                    vortex_err!("Missing Parquet dictionary page at offset {dict_off}")
                })?;
                (p, false)
            };

        let decoded = Arc::new(ParquetDictDecoder::decode_dictionary_page(
            &dict_page,
            &self.col_descr,
            &self.dtype,
        )?);
        let _ = self.shared_dict.set(Arc::clone(&decoded));
        let _ = self.shared_dict_page.set(dict_page);
        if used_fast {
            self.fast_dict_ok.store(true, Ordering::Release);
        }
        *local_dict = Some(Arc::clone(&decoded));
        Ok(decoded)
    }

    #[allow(deprecated)]
    fn probe_single_data_page(
        &self,
        page: &Page,
        storage_dtype: &DType,
        keys: &ParsedProbeKeys<'_>,
        order: SortOrder,
        reader: &Arc<SparseChunkReader>,
        local_dict: &mut Option<Arc<DecodedDictValues>>,
    ) -> VortexResult<RowSet> {
        let (val_bytes, page_valid) =
            DefLevelSplitter::split_flat_page(page, self.col_descr.max_def_level())?;
        let present = page_valid.present_count();
        if present == 0 {
            return Ok(RowSet::empty());
        }

        let enc = page.encoding();
        let present_matched = match enc {
            Encoding::PLAIN => probe_plain_present_values(
                self.col_descr.physical_type(),
                self.col_descr.type_length(),
                storage_dtype,
                &val_bytes,
                present,
                keys,
                order,
            )?,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                let dict = self.ensure_probe_dict(reader, local_dict)?;
                probe_dict_present_values(&val_bytes, present, &dict, keys, order)?
            }
            _ => {
                let non_null_dt = storage_dtype.as_nonnullable();
                let decoded_present = PlainDecoder::decode_values_with_validity(
                    enc,
                    self.col_descr.physical_type(),
                    self.col_descr.type_length(),
                    &val_bytes,
                    &PageValidity::NonNullable(present),
                    &non_null_dt,
                )?;
                probe_decoded_present_array(&decoded_present, keys, order)?
            }
        };

        Ok(map_present_runs_to_page_runs(
            present_matched,
            &page_valid,
            order,
        ))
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
    page_cache_id: u64,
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
            page_cache_id: NEXT_RG_CACHE_ID.fetch_add(1, Ordering::Relaxed),
        }
    }

    pub(crate) fn with_page_cache_id(mut self, page_cache_id: u64) -> Self {
        self.page_cache_id = page_cache_id;
        self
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
        crate::pages::SkippedPageDecoder::decode_dict_codes_column_with_cache_id(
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
            self.page_cache_id,
        )
    }
}

#[derive(Clone, Debug)]
struct CachedRootDict {
    share_id: ShareId,
    values_plan: Arc<Plan>,
}

static NEXT_RG_CACHE_ID: AtomicU64 = AtomicU64::new(1);

/// Sparse $O(K)$ per-RowGroup cache sharing `(ShareId, ParquetDictValuesLeaf)` and fallback
/// `DecodedDictValues` across intra-RowGroup morsel windows without allocating $O(N_{\text{cols}})$ arrays!
#[derive(Debug)]
pub struct SharedRowGroupDictCache {
    cache_id: u64,
    dict_plans: RwLock<FxHashMap<usize, Option<CachedRootDict>>>,
    fallback_dicts: RwLock<FxHashMap<usize, Arc<OnceLock<Arc<DecodedDictValues>>>>>,
    dict_pages: RwLock<FxHashMap<usize, Arc<OnceLock<Page>>>>,
    fast_dict_flags: RwLock<FxHashMap<usize, Arc<AtomicBool>>>,
    single_col_metas: RwLock<FxHashMap<usize, Arc<OnceLock<Arc<ParquetMetaData>>>>>,
}

impl Default for SharedRowGroupDictCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedRowGroupDictCache {
    /// Creates an empty sparse `SharedRowGroupDictCache` with a process-unique `cache_id`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            cache_id: NEXT_RG_CACHE_ID.fetch_add(1, Ordering::Relaxed),
            dict_plans: RwLock::new(FxHashMap::default()),
            fallback_dicts: RwLock::new(FxHashMap::default()),
            dict_pages: RwLock::new(FxHashMap::default()),
            fast_dict_flags: RwLock::new(FxHashMap::default()),
            single_col_metas: RwLock::new(FxHashMap::default()),
        }
    }

    /// Returns the process-unique monotonic cache identifier for this RowGroup.
    #[must_use]
    pub(crate) fn cache_id(&self) -> u64 {
        self.cache_id
    }

    pub(crate) fn fallback_slot(
        &self,
        leaf_or_root_idx: usize,
    ) -> Arc<OnceLock<Arc<DecodedDictValues>>> {
        if let Some(existing) = self.fallback_dicts.read().get(&leaf_or_root_idx) {
            return Arc::clone(existing);
        }
        let mut guard = self.fallback_dicts.write();
        Arc::clone(
            guard
                .entry(leaf_or_root_idx)
                .or_insert_with(|| Arc::new(OnceLock::new())),
        )
    }

    pub(crate) fn dict_page_slot(&self, leaf_idx: usize) -> Arc<OnceLock<Page>> {
        if let Some(existing) = self.dict_pages.read().get(&leaf_idx) {
            return Arc::clone(existing);
        }
        let mut guard = self.dict_pages.write();
        Arc::clone(
            guard
                .entry(leaf_idx)
                .or_insert_with(|| Arc::new(OnceLock::new())),
        )
    }

    pub(crate) fn single_col_meta_slot(
        &self,
        leaf_idx: usize,
    ) -> Arc<OnceLock<Arc<ParquetMetaData>>> {
        if let Some(existing) = self.single_col_metas.read().get(&leaf_idx) {
            return Arc::clone(existing);
        }
        let mut guard = self.single_col_metas.write();
        Arc::clone(
            guard
                .entry(leaf_idx)
                .or_insert_with(|| Arc::new(OnceLock::new())),
        )
    }

    pub(crate) fn fast_dict_flag(&self, leaf_idx: usize) -> Arc<AtomicBool> {
        if let Some(existing) = self.fast_dict_flags.read().get(&leaf_idx) {
            return Arc::clone(existing);
        }
        let mut guard = self.fast_dict_flags.write();
        Arc::clone(
            guard
                .entry(leaf_idx)
                .or_insert_with(|| Arc::new(AtomicBool::new(false))),
        )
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

/// Lazy $O(K)$ `FieldTable` over a Parquet RowGroup (or page-aligned window `[start..end)`).
///
/// Unprojected columns are **never** allocated or lowered (`S2` 10,000-column guarantee!).
pub struct ParquetRowGroupFieldTable {
    shared: Arc<ParquetRowGroupShared>,
    window_range: Range<u64>,
    sorted_key_col: Option<FieldId>,
    dict_pushdown_cols: Option<ColMask>,
    dynamic_zone_cols: Vec<FieldId>,
    zone_source: Option<Arc<crate::stats::ParquetZoneSource>>,
    cached_fields: RwLock<FxHashMap<usize, Arc<Plan>>>,
}

impl std::fmt::Debug for ParquetRowGroupFieldTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetRowGroupFieldTable")
            .field("row_group_idx", &self.shared.row_group_idx)
            .field("window_range", &self.window_range)
            .field("num_roots", &self.shared.schema_map.num_roots())
            .finish_non_exhaustive()
    }
}

impl ParquetRowGroupFieldTable {
    /// Creates a new lazy $O(K)$ `ParquetRowGroupFieldTable` from shared RowGroup state.
    #[must_use]
    pub fn from_shared(shared: Arc<ParquetRowGroupShared>, window_range: Range<u64>) -> Self {
        Self {
            shared,
            window_range,
            sorted_key_col: None,
            dict_pushdown_cols: None,
            dynamic_zone_cols: Vec::new(),
            zone_source: None,
            cached_fields: RwLock::new(FxHashMap::default()),
        }
    }

    /// Marks `key_col` as a sorted `SemiJoin` probe key so it lowers directly to
    /// [`ParquetColumnChunk`] (`LeafNode::probe_sorted`) even when 100% dictionary-encoded.
    #[must_use]
    pub const fn with_sorted_key_col(mut self, key_col: Option<FieldId>) -> Self {
        self.sorted_key_col = key_col;
        self
    }

    /// Restricts `Plan::Dict` lowering to `cols` (e.g. filter columns), eagerly materializing
    /// non-filtered dictionary columns directly into flat `PrimitiveArray` / `VarBinViewArray`.
    #[must_use]
    pub fn with_dict_pushdown_cols(mut self, cols: Option<ColMask>) -> Self {
        self.dict_pushdown_cols = cols;
        self
    }

    /// Attaches a shared RowGroup [`crate::stats::ParquetZoneSource`] and per-column dynamic zone columns so
    /// mid-scan dynamic filters prune single-column leaves in 0 I/O even after lookahead scouting.
    #[must_use]
    pub fn with_dynamic_zone_source(
        mut self,
        zone_source: Option<Arc<crate::stats::ParquetZoneSource>>,
        dynamic_zone_cols: Vec<FieldId>,
    ) -> Self {
        self.zone_source = zone_source;
        self.dynamic_zone_cols = dynamic_zone_cols;
        self
    }

    fn get_or_lower_field(&self, field_id: FieldId) -> VortexResult<Arc<Plan>> {
        if let Some(existing) = self.cached_fields.read().get(&field_id.0) {
            return Ok(Arc::clone(existing));
        }
        let mut lowered = self.lower_single_field(field_id)?;
        if let Some(ref zones) = self.zone_source
            && self.dynamic_zone_cols.contains(&field_id)
            && self
                .shared
                .schema_map
                .leaf_range(field_id)
                .is_some_and(|r| r.len() == 1)
        {
            lowered = Arc::new(Plan::Indexed {
                data: lowered,
                evidence: Arc::new(crate::stats::ParquetColumnZoneSource::new(
                    Arc::clone(zones),
                    field_id,
                )),
            });
        }
        let mut guard = self.cached_fields.write();
        let entry = guard
            .entry(field_id.0)
            .or_insert_with(|| Arc::clone(&lowered));
        Ok(Arc::clone(entry))
    }

    fn lower_single_field(&self, field_id: FieldId) -> VortexResult<Arc<Plan>> {
        let root_idx = field_id.0;
        let leaf_range = self.shared.schema_map.leaf_range(field_id).ok_or_else(|| {
            vortex_err!(
                "Parquet FieldId({root_idx}) out of bounds (num_roots = {})",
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
                    .row_groups()
                    .get(self.shared.row_group_idx)
                    .and_then(|rg| rg.columns().get(leaf_idx))
                    .ok_or_else(|| {
                        pq_err(parquet::errors::ParquetError::IndexOutOfBound(
                            leaf_idx,
                            self.shared.metadata.num_row_groups(),
                        ))
                    })?;
                let chunk_bounds =
                    PageRangePlanner::validate_chunk_bounds(col_meta, self.shared.file_len)?;
                let page_locations = self.sound_page_locations(leaf_idx, &chunk_bounds);

                // Gate `Plan::Dict` strictly on `R18` (bypassing `Plan::Dict` for `sorted_key_col`
                // so `ParquetColumnChunk::probe_sorted` probes `RLE_DICTIONARY` pages via
                // `CompressedProbe`, and for plain `FIXED_LEN_BYTE_ARRAY` `DType::Binary` so Arrow
                // export consistently emits `VarBinArray` -> `DataType::Binary`!).
                let is_plain_fixed_binary = col_descr.physical_type()
                    == PhysicalType::FIXED_LEN_BYTE_ARRAY
                    && matches!(field_dtype, DType::Binary(_));
                let allow_plan_dict = self
                    .dict_pushdown_cols
                    .as_ref()
                    .is_none_or(|mask| mask.contains(field_id));
                if allow_plan_dict
                    && self.sorted_key_col != Some(field_id)
                    && !is_plain_fixed_binary
                    && is_all_dictionary_encoded(col_meta)
                    && self.shared.rg_rows > 0
                    && col_meta.statistics().and_then(|s| s.null_count_opt())
                        != Some(self.shared.rg_rows)
                    && let Some(cached) =
                        self.get_or_init_root_dict(root_idx, col_meta, &col_descr, &field_dtype)
                {
                    let codes_leaf = ParquetDictCodesLeaf::new(
                        self.shared.object_id,
                        self.shared.file_len,
                        self.shared.rg_rows,
                        self.window_range.clone(),
                        col_meta.clone(),
                        col_descr,
                        page_locations,
                        field_dtype.is_nullable(),
                    )
                    .with_page_cache_id(self.shared.shared_dicts.cache_id());
                    return Ok(Arc::new(Plan::dict(
                        Arc::new(Plan::Leaf(Arc::new(codes_leaf))),
                        cached.values_plan,
                        false,
                        cached.share_id,
                    )));
                }

                let chunk = ParquetColumnChunk::new(
                    self.shared.object_id,
                    self.shared.file_len,
                    self.shared.rg_rows,
                    self.window_range.clone(),
                    col_meta.clone(),
                    col_descr,
                    page_locations,
                    field_dtype,
                    self.shared.shared_dicts.fallback_slot(leaf_idx),
                )
                .with_shared_dict_page(self.shared.shared_dicts.dict_page_slot(leaf_idx))
                .with_single_col_meta(self.shared.shared_dicts.single_col_meta_slot(leaf_idx))
                .with_page_cache_id(self.shared.shared_dicts.cache_id())
                .with_fast_dict_flag(self.shared.shared_dicts.fast_dict_flag(leaf_idx))
                .with_eager_dict(true);
                return Ok(Arc::new(Plan::Leaf(Arc::new(chunk))));
            }
        }

        // Genuinely nested / repeated / `Variant` columns (`List`, `Struct`, `FixedSizeList`, `Variant`) -> `ShreddedPack`.
        let pack = self.build_shredded_pack(field_id, leaf_range, arrow_field, field_dtype);
        Ok(Arc::new(Plan::Leaf(Arc::new(pack))))
    }

    fn lower_projected_subfield(
        &self,
        field_id: FieldId,
        sub_masks: &[scandal::plan::FieldMask],
    ) -> VortexResult<Arc<Plan>> {
        if sub_masks.iter().any(scandal::plan::FieldMask::matches_all) {
            return self.get_or_lower_field(field_id);
        }
        let root_idx = field_id.0;
        let Some(leaf_range) = self.shared.schema_map.leaf_range(field_id) else {
            return self.get_or_lower_field(field_id);
        };
        let Some(arrow_field) = self
            .shared
            .schema_map
            .arrow_schema()
            .fields()
            .get(root_idx)
            .cloned()
        else {
            return self.get_or_lower_field(field_id);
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
                return self.get_or_lower_field(field_id);
            }
        }
        let pack = self.build_shredded_pack(field_id, leaf_range, arrow_field, field_dtype);
        pack.into_projected_leaf(sub_masks)
    }

    fn build_shredded_pack(
        &self,
        field_id: FieldId,
        leaf_range: Range<usize>,
        arrow_field: Arc<arrow_schema::Field>,
        field_dtype: DType,
    ) -> ShreddedPack {
        let has_all_offset_indexes = self.leaves_have_offset_index(&leaf_range);
        ShreddedPack::new(
            self.shared.object_id,
            self.shared.row_group_idx,
            self.shared.rg_rows,
            self.window_range.clone(),
            field_id,
            leaf_range,
            self.shared.arrow_meta.clone(),
            arrow_field,
            field_dtype,
            has_all_offset_indexes,
            self.shared.session.clone(),
        )
        .with_metadata(Arc::clone(&self.shared.metadata))
        .with_file_len(self.shared.file_len)
        .with_shared_dicts(Arc::clone(&self.shared.shared_dicts))
    }

    fn get_or_init_root_dict(
        &self,
        root_idx: usize,
        col_meta: &ColumnChunkMetaData,
        col_descr: &ColumnDescPtr,
        field_dtype: &DType,
    ) -> Option<CachedRootDict> {
        if let Some(cached) = self.shared.shared_dicts.dict_plans.read().get(&root_idx) {
            return cached.clone();
        }
        let built = (|| {
            let share_id = ShareId(self.shared.next_share_id.fetch_add(1, Ordering::Relaxed));
            // Dictionary values themselves are non-null entries; nullability lives on `codes`!
            let non_null_value_dtype = field_dtype.as_nonnullable();
            let leaf = ParquetDictValuesLeaf::try_new(
                self.shared.object_id,
                self.shared.file_len,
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
        let mut guard = self.shared.shared_dicts.dict_plans.write();
        guard.entry(root_idx).or_insert(built).clone()
    }

    fn sound_page_locations(
        &self,
        leaf_idx: usize,
        chunk_bounds: &Range<u64>,
    ) -> Option<Arc<[PageLocation]>> {
        let pi = self.shared.metadata.page_index()?;
        let oi = pi.offset_index(self.shared.row_group_idx, leaf_idx)?;
        let locs = oi.page_locations();
        if PageRangePlanner::offset_index_is_sound(locs, chunk_bounds, self.shared.rg_rows) {
            Some(Arc::from(locs.as_slice()))
        } else {
            None
        }
    }

    fn leaves_have_offset_index(&self, leaf_range: &Range<usize>) -> bool {
        let Some(pi) = self.shared.metadata.page_index() else {
            return false;
        };
        leaf_range.clone().all(|leaf_idx| {
            pi.offset_index(self.shared.row_group_idx, leaf_idx)
                .is_some_and(|oi| !oi.page_locations().is_empty())
        })
    }

    /// Helper constructs projected `StructFields` when needed.
    pub fn projected_dtype(&self, cols: &ColMask) -> VortexResult<DType> {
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
        self.shared.schema_map.vortex_dtype()
    }

    fn fields(&self, masks: &[scandal::plan::FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let is_all = masks.iter().any(scandal::plan::FieldMask::matches_all);
        if is_all {
            let n = self.shared.schema_map.num_roots();
            let mut out = Vec::with_capacity(n);
            for idx in 0..n {
                out.push((idx, self.get_or_lower_field(FieldId(idx))?));
            }
            return Ok(out);
        }

        let dt = self.shared.schema_map.vortex_dtype();
        let sf_opt = dt.as_struct_fields_opt();
        let indices = scandal::plan::FieldMaskOps::resolve_struct_indices(dt, masks);
        let mut out = Vec::with_capacity(indices.len());
        for idx in indices {
            if idx >= self.shared.schema_map.num_roots() {
                continue;
            }
            let fid = FieldId(idx);
            let plan = if let Some(sf) = sf_opt
                && let Some(fname) = sf.field_name(idx)
            {
                let sub_masks = scandal::plan::FieldMaskOps::step(
                    masks,
                    &scandal::plan::Field::Name(fname.clone()),
                );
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

    fn cache_identity(&self) -> Option<PlanCacheIdentity> {
        let object = self.shared.object_identity.clone()?;
        Some(
            PlanCacheIdentity::new("parquet", object, self.window_range.clone())
                .with_extra(self.shared.row_group_idx.to_le_bytes().to_vec()),
        )
    }
}

fn probe_storage_dtype(dtype: &DType) -> Option<&DType> {
    match dtype {
        DType::Primitive(
            PType::I8
            | PType::I16
            | PType::I32
            | PType::I64
            | PType::U8
            | PType::U16
            | PType::U32
            | PType::U64
            | PType::F32
            | PType::F64,
            _,
        )
        | DType::Utf8(_)
        | DType::Binary(_) => Some(dtype),
        DType::Extension(ext) => probe_storage_dtype(ext.storage_dtype()),
        _ => None,
    }
}

enum ParsedProbeKeys<'a> {
    Signed(Vec<i64>),
    Unsigned(Vec<u64>),
    Float(Vec<f64>),
    Bytes(Vec<&'a [u8]>),
}

impl<'a> ParsedProbeKeys<'a> {
    fn parse(storage_dtype: &DType, keys: &'a KeySlice<'a>) -> VortexResult<Self> {
        match storage_dtype {
            DType::Primitive(PType::I8 | PType::I16 | PType::I32 | PType::I64, _) => {
                vortex_ensure!(
                    keys.len > 0 && keys.data.len().is_multiple_of(keys.len),
                    "Invalid signed integer KeySlice len {} for {} keys",
                    keys.data.len(),
                    keys.len
                );
                let width = keys.data.len() / keys.len;
                let out: Vec<i64> = match width {
                    #[expect(clippy::cast_possible_wrap, reason = "i8 LE byte encoding")]
                    1 => keys.data.iter().map(|&b| i64::from(b as i8)).collect(),
                    2 => keys
                        .data
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|c| i64::from(i16::from_le_bytes(*c)))
                        .collect(),
                    4 => keys
                        .data
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| i64::from(i32::from_le_bytes(*c)))
                        .collect(),
                    8 => keys
                        .data
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| i64::from_le_bytes(*c))
                        .collect(),
                    _ => vortex_bail!("Unsupported signed integer KeySlice width {width}"),
                };
                Ok(Self::Signed(out))
            }
            DType::Primitive(PType::U8 | PType::U16 | PType::U32 | PType::U64, _) => {
                vortex_ensure!(
                    keys.len > 0 && keys.data.len().is_multiple_of(keys.len),
                    "Invalid unsigned integer KeySlice len {} for {} keys",
                    keys.data.len(),
                    keys.len
                );
                let width = keys.data.len() / keys.len;
                let out: Vec<u64> = match width {
                    1 => keys.data.iter().map(|&b| u64::from(b)).collect(),
                    2 => keys
                        .data
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|c| u64::from(u16::from_le_bytes(*c)))
                        .collect(),
                    4 => keys
                        .data
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| u64::from(u32::from_le_bytes(*c)))
                        .collect(),
                    8 => keys
                        .data
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| u64::from_le_bytes(*c))
                        .collect(),
                    _ => vortex_bail!("Unsupported unsigned integer KeySlice width {width}"),
                };
                Ok(Self::Unsigned(out))
            }
            DType::Primitive(PType::F32 | PType::F64, _) => {
                vortex_ensure!(
                    keys.len > 0 && keys.data.len().is_multiple_of(keys.len),
                    "Invalid float KeySlice len {} for {} keys",
                    keys.data.len(),
                    keys.len
                );
                let width = keys.data.len() / keys.len;
                let out: Vec<f64> = match width {
                    4 => keys
                        .data
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|c| f64::from(f32::from_le_bytes(*c)))
                        .collect(),
                    8 => keys
                        .data
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| f64::from_le_bytes(*c))
                        .collect(),
                    _ => vortex_bail!("Unsupported float KeySlice width {width}"),
                };
                Ok(Self::Float(out))
            }
            DType::Utf8(_) | DType::Binary(_) => {
                let mut out = Vec::with_capacity(keys.len);
                let mut pos = 0usize;
                for _ in 0..keys.len {
                    let Some(hdr) = keys.data.get(pos..pos + 4) else {
                        vortex_bail!("Truncated variable-width KeySlice length prefix at {pos}");
                    };
                    let item_len =
                        usize::try_from(u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]))
                            .map_err(|e| vortex_err!("KeySlice item length overflow: {e}"))?;
                    pos += 4;
                    let end = pos
                        .checked_add(item_len)
                        .ok_or_else(|| vortex_err!("KeySlice item end overflow"))?;
                    let Some(slice) = keys.data.get(pos..end) else {
                        vortex_bail!(
                            "Truncated variable-width KeySlice payload {pos}..{end} (len={})",
                            keys.data.len()
                        );
                    };
                    out.push(slice);
                    pos = end;
                }
                vortex_ensure!(
                    pos == keys.data.len(),
                    "Trailing {} bytes in variable-width KeySlice",
                    keys.data.len() - pos
                );
                Ok(Self::Bytes(out))
            }
            other => vortex_bail!("Unsupported DType {other} in ParquetColumnChunk::probe_sorted"),
        }
    }
}

#[inline]
fn gallop_ord_fn<T: Ord, F: Fn(usize) -> T>(
    len: usize,
    val_at: F,
    keys: &[T],
    order: SortOrder,
) -> RowSet {
    if len == 0 || keys.is_empty() {
        return RowSet::empty();
    }
    let mut runs = Vec::with_capacity(keys.len());
    let mut cursor = 0usize;
    for key in keys {
        if cursor >= len {
            break;
        }
        let lo = ZoneGallop::partition_point_from(cursor, len, |idx| {
            order.cmp_ord(&val_at(idx), key) == CmpOrdering::Less
        });
        cursor = lo;
        if lo < len && &val_at(lo) == key {
            let hi = ZoneGallop::partition_point_from(lo, len, |idx| &val_at(idx) == key);
            runs.push(lo as u64..hi as u64);
            cursor = hi;
        }
    }
    RowSet::from_ranges(runs)
}

#[inline]
fn gallop_float_fn<F: Fn(usize) -> f64>(
    len: usize,
    val_at: F,
    keys: &[f64],
    order: SortOrder,
) -> RowSet {
    if len == 0 || keys.is_empty() {
        return RowSet::empty();
    }
    let mut runs = Vec::with_capacity(keys.len());
    let mut cursor = 0usize;
    for &key in keys {
        if cursor >= len {
            break;
        }
        if key.is_nan() && !order.nan_eq {
            continue;
        }
        let lo = ZoneGallop::partition_point_from(cursor, len, |idx| {
            order.cmp_f64_order(val_at(idx), key) == CmpOrdering::Less
        });
        cursor = lo;
        if lo < len && order.float_eq(val_at(lo), key) {
            let hi =
                ZoneGallop::partition_point_from(lo, len, |idx| order.float_eq(val_at(idx), key));
            runs.push(lo as u64..hi as u64);
            cursor = hi;
        }
    }
    RowSet::from_ranges(runs)
}

fn probe_plain_present_values(
    phys: PhysicalType,
    fixed_type_len: i32,
    _storage_dtype: &DType,
    val_bytes: &Bytes,
    present: usize,
    keys: &ParsedProbeKeys<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    match (phys, keys) {
        (PhysicalType::INT32, ParsedProbeKeys::Signed(i_keys)) => {
            let need = present
                .checked_mul(4)
                .ok_or_else(|| vortex_err!("PLAIN INT32 byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN INT32 page");
            let raw = &val_bytes[..need];
            Ok(gallop_ord_fn(
                present,
                |idx| {
                    let o = idx * 4;
                    i64::from(i32::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                    ]))
                },
                i_keys,
                order,
            ))
        }
        (PhysicalType::INT32, ParsedProbeKeys::Unsigned(u_keys)) => {
            let need = present
                .checked_mul(4)
                .ok_or_else(|| vortex_err!("PLAIN INT32 byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN INT32 page");
            let raw = &val_bytes[..need];
            Ok(gallop_ord_fn(
                present,
                |idx| {
                    let o = idx * 4;
                    u64::from(u32::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                    ]))
                },
                u_keys,
                order,
            ))
        }
        (PhysicalType::INT64, ParsedProbeKeys::Signed(i_keys)) => {
            let need = present
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("PLAIN INT64 byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN INT64 page");
            if cfg!(target_endian = "little") {
                let bb = ByteBuffer::from(val_bytes.slice(..need));
                if bb.is_aligned(Alignment::of::<i64>()) {
                    let buf = Buffer::<i64>::from_byte_buffer(bb);
                    return Ok(CompressedProbe::probe_plain_ord(
                        buf.as_slice(),
                        SortedNullSpan::non_null(present),
                        i_keys,
                        false,
                        order,
                    ));
                }
            }
            let raw = &val_bytes[..need];
            Ok(gallop_ord_fn(
                present,
                |idx| {
                    let o = idx * 8;
                    i64::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                        raw[o + 4],
                        raw[o + 5],
                        raw[o + 6],
                        raw[o + 7],
                    ])
                },
                i_keys,
                order,
            ))
        }
        (PhysicalType::INT64, ParsedProbeKeys::Unsigned(u_keys)) => {
            let need = present
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("PLAIN INT64 byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN INT64 page");
            if cfg!(target_endian = "little") {
                let bb = ByteBuffer::from(val_bytes.slice(..need));
                if bb.is_aligned(Alignment::of::<u64>()) {
                    let buf = Buffer::<u64>::from_byte_buffer(bb);
                    return Ok(CompressedProbe::probe_plain_ord(
                        buf.as_slice(),
                        SortedNullSpan::non_null(present),
                        u_keys,
                        false,
                        order,
                    ));
                }
            }
            let raw = &val_bytes[..need];
            Ok(gallop_ord_fn(
                present,
                |idx| {
                    let o = idx * 8;
                    u64::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                        raw[o + 4],
                        raw[o + 5],
                        raw[o + 6],
                        raw[o + 7],
                    ])
                },
                u_keys,
                order,
            ))
        }
        (PhysicalType::FLOAT, ParsedProbeKeys::Float(f_keys)) => {
            let need = present
                .checked_mul(4)
                .ok_or_else(|| vortex_err!("PLAIN FLOAT byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN FLOAT page");
            let raw = &val_bytes[..need];
            Ok(gallop_float_fn(
                present,
                |idx| {
                    let o = idx * 4;
                    f64::from(f32::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                    ]))
                },
                f_keys,
                order,
            ))
        }
        (PhysicalType::DOUBLE, ParsedProbeKeys::Float(f_keys)) => {
            let need = present
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("PLAIN DOUBLE byte len overflow"))?;
            vortex_ensure!(val_bytes.len() >= need, "Truncated PLAIN DOUBLE page");
            let raw = &val_bytes[..need];
            Ok(gallop_float_fn(
                present,
                |idx| {
                    let o = idx * 8;
                    f64::from_le_bytes([
                        raw[o],
                        raw[o + 1],
                        raw[o + 2],
                        raw[o + 3],
                        raw[o + 4],
                        raw[o + 5],
                        raw[o + 6],
                        raw[o + 7],
                    ])
                },
                f_keys,
                order,
            ))
        }
        (PhysicalType::FIXED_LEN_BYTE_ARRAY, ParsedProbeKeys::Bytes(b_keys)) => {
            let width = usize::try_from(fixed_type_len).map_err(|e| {
                vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length {fixed_type_len}: {e}")
            })?;
            let need = present
                .checked_mul(width)
                .ok_or_else(|| vortex_err!("PLAIN FIXED_LEN_BYTE_ARRAY byte len overflow"))?;
            vortex_ensure!(
                val_bytes.len() >= need,
                "Truncated PLAIN FIXED_LEN_BYTE_ARRAY page"
            );
            let raw = &val_bytes[..need];
            Ok(gallop_ord_fn(
                present,
                |idx| &raw[idx * width..(idx + 1) * width],
                b_keys,
                order,
            ))
        }
        (PhysicalType::BYTE_ARRAY, ParsedProbeKeys::Bytes(b_keys)) => {
            let mut spans: Vec<Range<usize>> = Vec::with_capacity(present);
            let mut pos = 0usize;
            let raw = val_bytes.as_ref();
            for _ in 0..present {
                let Some(hdr) = raw.get(pos..pos + 4) else {
                    vortex_bail!("Truncated PLAIN BYTE_ARRAY length header at {pos}");
                };
                let len = usize::try_from(u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]))
                    .map_err(|e| vortex_err!("PLAIN BYTE_ARRAY len overflow: {e}"))?;
                pos += 4;
                let end = pos
                    .checked_add(len)
                    .ok_or_else(|| vortex_err!("PLAIN BYTE_ARRAY end overflow"))?;
                vortex_ensure!(end <= raw.len(), "Truncated PLAIN BYTE_ARRAY payload");
                spans.push(pos..end);
                pos = end;
            }
            Ok(gallop_ord_fn(
                present,
                |idx| &raw[spans[idx].clone()],
                b_keys,
                order,
            ))
        }
        _ => vortex_bail!(
            "Incompatible physical type {phys:?} and probe key domain in probe_plain_present_values"
        ),
    }
}

fn probe_dict_present_values(
    encoded_codes: &Bytes,
    present: usize,
    dict: &DecodedDictValues,
    keys: &ParsedProbeKeys<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    if present == 0 || dict.is_empty() {
        return Ok(RowSet::empty());
    }
    let (&bit_width, code_stream) = encoded_codes
        .split_first()
        .ok_or_else(|| vortex_err!("Empty Parquet dictionary code stream (missing bit_width)"))?;
    let codes_buf = HybridRleDecoder::decode_u32(code_stream, bit_width, present)?;
    let codes = codes_buf.as_slice();
    let dict_len = dict.len();
    vortex_ensure!(
        codes
            .iter()
            .copied()
            .max()
            .is_none_or(|max_c| (max_c as usize) < dict_len),
        "Parquet dictionary code exceeds dictionary length {dict_len}"
    );
    let non_null = SortedNullSpan::non_null(present);

    match (dict, keys) {
        (
            DecodedDictValues::DeferredUtf8 {
                raw_bytes, slices, ..
            },
            ParsedProbeKeys::Bytes(b_keys),
        ) => {
            let dict_slices: Vec<&[u8]> = slices.iter().map(|r| &raw_bytes[r.clone()]).collect();
            let sorted_asc = dict_slices.windows(2).all(|w| w[0] <= w[1]);
            Ok(CompressedProbe::probe_dict_ord(
                codes,
                non_null,
                &dict_slices,
                sorted_asc,
                b_keys,
                false,
                order,
            ))
        }
        (DecodedDictValues::Ready { array, .. }, ParsedProbeKeys::Bytes(b_keys)) => {
            let vbv = array
                .as_opt::<VarBinView>()
                .ok_or_else(|| vortex_err!("Expected VarBinView dictionary array"))?;
            let views = vbv.views();
            let mut dict_slices: Vec<&[u8]> = Vec::with_capacity(views.len());
            for v in views {
                if v.is_inlined() {
                    dict_slices.push(v.as_inlined().value());
                } else {
                    let view = v.as_view();
                    let off = view.offset as usize;
                    let len = view.size as usize;
                    dict_slices
                        .push(&vbv.buffer(view.buffer_index as usize).as_slice()[off..off + len]);
                }
            }
            let sorted_asc = dict_slices.windows(2).all(|w| w[0] <= w[1]);
            Ok(CompressedProbe::probe_dict_ord(
                codes,
                non_null,
                &dict_slices,
                sorted_asc,
                b_keys,
                false,
                order,
            ))
        }
        (DecodedDictValues::Ready { array, .. }, ParsedProbeKeys::Signed(i_keys)) => {
            let prim = array
                .as_opt::<Primitive>()
                .ok_or_else(|| vortex_err!("Expected Primitive dictionary array"))?;
            match prim.ptype() {
                PType::I64 => {
                    let s = prim.as_slice::<i64>();
                    let sorted_asc = s.windows(2).all(|w| w[0] <= w[1]);
                    Ok(CompressedProbe::probe_dict_ord(
                        codes, non_null, s, sorted_asc, i_keys, false, order,
                    ))
                }
                PType::I32 => {
                    let widened: Vec<i64> = prim
                        .as_slice::<i32>()
                        .iter()
                        .map(|&v| i64::from(v))
                        .collect();
                    let sorted_asc = widened.windows(2).all(|w| w[0] <= w[1]);
                    Ok(CompressedProbe::probe_dict_ord(
                        codes, non_null, &widened, sorted_asc, i_keys, false, order,
                    ))
                }
                PType::I16 => {
                    let widened: Vec<i64> = prim
                        .as_slice::<i16>()
                        .iter()
                        .map(|&v| i64::from(v))
                        .collect();
                    let sorted_asc = widened.windows(2).all(|w| w[0] <= w[1]);
                    Ok(CompressedProbe::probe_dict_ord(
                        codes, non_null, &widened, sorted_asc, i_keys, false, order,
                    ))
                }
                PType::I8 => {
                    let widened: Vec<i64> = prim
                        .as_slice::<i8>()
                        .iter()
                        .map(|&v| i64::from(v))
                        .collect();
                    let sorted_asc = widened.windows(2).all(|w| w[0] <= w[1]);
                    Ok(CompressedProbe::probe_dict_ord(
                        codes, non_null, &widened, sorted_asc, i_keys, false, order,
                    ))
                }
                other => vortex_bail!("Unexpected signed dict ptype {other}"),
            }
        }
        (DecodedDictValues::Ready { array, .. }, ParsedProbeKeys::Unsigned(u_keys)) => {
            let prim = array
                .as_opt::<Primitive>()
                .ok_or_else(|| vortex_err!("Expected Primitive dictionary array"))?;
            match prim.ptype() {
                PType::U64 => {
                    let s = prim.as_slice::<u64>();
                    let sorted_asc = s.windows(2).all(|w| w[0] <= w[1]);
                    Ok(CompressedProbe::probe_dict_ord(
                        codes, non_null, s, sorted_asc, u_keys, false, order,
                    ))
                }
                PType::U32 => {
                    let widened: Vec<u64> = prim
                        .as_slice::<u32>()
                        .iter()
                        .map(|&v| u64::from(v))
                        .collect();
                    let sorted_asc = widened.windows(2).all(|w| w[0] <= w[1]);
                    Ok(CompressedProbe::probe_dict_ord(
                        codes, non_null, &widened, sorted_asc, u_keys, false, order,
                    ))
                }
                PType::U16 => {
                    let widened: Vec<u64> = prim
                        .as_slice::<u16>()
                        .iter()
                        .map(|&v| u64::from(v))
                        .collect();
                    let sorted_asc = widened.windows(2).all(|w| w[0] <= w[1]);
                    Ok(CompressedProbe::probe_dict_ord(
                        codes, non_null, &widened, sorted_asc, u_keys, false, order,
                    ))
                }
                PType::U8 => {
                    let widened: Vec<u64> = prim
                        .as_slice::<u8>()
                        .iter()
                        .map(|&v| u64::from(v))
                        .collect();
                    let sorted_asc = widened.windows(2).all(|w| w[0] <= w[1]);
                    Ok(CompressedProbe::probe_dict_ord(
                        codes, non_null, &widened, sorted_asc, u_keys, false, order,
                    ))
                }
                other => vortex_bail!("Unexpected unsigned dict ptype {other}"),
            }
        }
        (DecodedDictValues::Ready { array, .. }, ParsedProbeKeys::Float(f_keys)) => {
            let prim = array
                .as_opt::<Primitive>()
                .ok_or_else(|| vortex_err!("Expected float Primitive dictionary array"))?;
            match prim.ptype() {
                PType::F64 => {
                    let s = prim.as_slice::<f64>();
                    Ok(gallop_float_fn(
                        present,
                        |idx| s[codes[idx] as usize],
                        f_keys,
                        order,
                    ))
                }
                PType::F32 => {
                    let s = prim.as_slice::<f32>();
                    Ok(gallop_float_fn(
                        present,
                        |idx| f64::from(s[codes[idx] as usize]),
                        f_keys,
                        order,
                    ))
                }
                other => vortex_bail!("Unexpected float dict ptype {other}"),
            }
        }
        _ => vortex_bail!(
            "Incompatible dictionary and probe key domain in probe_dict_present_values"
        ),
    }
}

fn probe_decoded_present_array(
    arr: &ArrayRef,
    keys: &ParsedProbeKeys<'_>,
    order: SortOrder,
) -> VortexResult<RowSet> {
    let n = arr.len();
    if n == 0 {
        return Ok(RowSet::empty());
    }
    let non_null = SortedNullSpan::non_null(n);
    if let Some(prim) = arr.as_opt::<Primitive>() {
        return match (prim.ptype(), keys) {
            (PType::I64, ParsedProbeKeys::Signed(i_keys)) => Ok(CompressedProbe::probe_plain_ord(
                prim.as_slice::<i64>(),
                non_null,
                i_keys,
                false,
                order,
            )),
            (PType::I32, ParsedProbeKeys::Signed(i_keys)) => {
                let s = prim.as_slice::<i32>();
                Ok(gallop_ord_fn(n, |i| i64::from(s[i]), i_keys, order))
            }
            (PType::I16, ParsedProbeKeys::Signed(i_keys)) => {
                let s = prim.as_slice::<i16>();
                Ok(gallop_ord_fn(n, |i| i64::from(s[i]), i_keys, order))
            }
            (PType::I8, ParsedProbeKeys::Signed(i_keys)) => {
                let s = prim.as_slice::<i8>();
                Ok(gallop_ord_fn(n, |i| i64::from(s[i]), i_keys, order))
            }
            (PType::U64, ParsedProbeKeys::Unsigned(u_keys)) => {
                Ok(CompressedProbe::probe_plain_ord(
                    prim.as_slice::<u64>(),
                    non_null,
                    u_keys,
                    false,
                    order,
                ))
            }
            (PType::U32, ParsedProbeKeys::Unsigned(u_keys)) => {
                let s = prim.as_slice::<u32>();
                Ok(gallop_ord_fn(n, |i| u64::from(s[i]), u_keys, order))
            }
            (PType::U16, ParsedProbeKeys::Unsigned(u_keys)) => {
                let s = prim.as_slice::<u16>();
                Ok(gallop_ord_fn(n, |i| u64::from(s[i]), u_keys, order))
            }
            (PType::U8, ParsedProbeKeys::Unsigned(u_keys)) => {
                let s = prim.as_slice::<u8>();
                Ok(gallop_ord_fn(n, |i| u64::from(s[i]), u_keys, order))
            }
            (PType::F64, ParsedProbeKeys::Float(f_keys)) => {
                let s = prim.as_slice::<f64>();
                Ok(gallop_float_fn(n, |i| s[i], f_keys, order))
            }
            (PType::F32, ParsedProbeKeys::Float(f_keys)) => {
                let s = prim.as_slice::<f32>();
                Ok(gallop_float_fn(n, |i| f64::from(s[i]), f_keys, order))
            }
            (pt, _) => vortex_bail!("Unexpected fallback Primitive ptype {pt} in probe_sorted"),
        };
    }

    if let (Some(vbv), ParsedProbeKeys::Bytes(b_keys)) = (arr.as_opt::<VarBinView>(), keys) {
        let views = vbv.views();
        let slice_at = |idx: usize| -> &[u8] {
            let v = &views[idx];
            if v.is_inlined() {
                v.as_inlined().value()
            } else {
                let view = v.as_view();
                let off = view.offset as usize;
                let len = view.size as usize;
                &vbv.buffer(view.buffer_index as usize).as_slice()[off..off + len]
            }
        };
        return Ok(gallop_ord_fn(n, slice_at, b_keys, order));
    }

    vortex_bail!(
        "Unsupported decoded fallback array {:?} in ParquetColumnChunk::probe_sorted",
        arr.dtype()
    )
}

fn map_present_runs_to_page_runs(
    present_matched: RowSet,
    page_valid: &PageValidity,
    order: SortOrder,
) -> RowSet {
    if present_matched.is_empty() {
        return RowSet::empty();
    }
    match page_valid {
        PageValidity::NonNullable(_) | PageValidity::AllValid(_) => present_matched,
        PageValidity::Nullable {
            valid,
            present_count,
        } => {
            let page_rows = valid.len();
            let null_count = page_rows.saturating_sub(*present_count);
            if null_count == 0 {
                return present_matched;
            }
            if matches!(order.nulls, NullsOrder::First)
                && valid[..null_count].iter().all(|&is_v| !is_v)
            {
                let shift = null_count as u64;
                let shifted: Vec<Range<u64>> = present_matched
                    .to_runs_vec()
                    .into_iter()
                    .map(|r| (r.start + shift)..(r.end + shift))
                    .collect();
                return RowSet::from_sorted_disjoint_runs(shifted);
            }
            if matches!(order.nulls, NullsOrder::Last)
                && valid[*present_count..].iter().all(|&is_v| !is_v)
            {
                return present_matched;
            }
            let mut phys_to_logical: Vec<u64> = Vec::with_capacity(*present_count);
            for (row_idx, &is_v) in valid.iter().enumerate() {
                if is_v {
                    phys_to_logical.push(row_idx as u64);
                }
            }
            let mut indices: Vec<u64> = Vec::new();
            for r in present_matched.to_runs_vec() {
                let lo = usize::try_from(r.start).unwrap_or(usize::MAX);
                let hi = usize::try_from(r.end)
                    .unwrap_or(usize::MAX)
                    .min(phys_to_logical.len());
                if lo < hi {
                    indices.extend_from_slice(&phys_to_logical[lo..hi]);
                }
            }
            RowSet::from_indices(indices)
        }
    }
}

fn append_clipped_page_runs(
    page_matched: &RowSet,
    page_rg_start: u64,
    window_range: &Range<u64>,
    out_window_runs: &mut Vec<Range<u64>>,
) {
    if page_matched.is_empty() {
        return;
    }
    for local in page_matched.to_runs_vec() {
        let rg_lo = page_rg_start.saturating_add(local.start);
        let rg_hi = page_rg_start.saturating_add(local.end);
        let clip_lo = rg_lo.max(window_range.start);
        let clip_hi = rg_hi.min(window_range.end);
        if clip_lo < clip_hi {
            out_window_runs.push((clip_lo - window_range.start)..(clip_hi - window_range.start));
        }
    }
}
