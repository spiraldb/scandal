//! Sans-IO Parquet page range planning, hostile-footer validation, sparse `ChunkReader`, and
//! on-demand `SerializedPageReader` stream with deferred dictionary & zero-decompress page skipping.

use std::borrow::Borrow;
use std::cell::RefCell;
use std::ops::Range;
use std::sync::Arc;

use bytes::{Buf, Bytes};
use parquet::basic::{Compression, Encoding, PageType};
use parquet::column::page::{Page, PageReader};
use parquet::compression::{Codec, CodecOptionsBuilder, create_codec};
use parquet::errors::ParquetError;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::serialized_reader::SerializedPageReader;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::BoundaryPageCache;
use scandal::plan::RowSet;

use super::buffer_pool::PageBufferPool;

/// Validates footer/offset-index byte ranges and plans minimal `Alignment::none()` byte ranges
/// for a Parquet column chunk given an optional `OffsetIndex` and morsel-local `RowSet`.
#[derive(Debug, Default)]
pub struct PageRangePlanner;

impl PageRangePlanner {
    /// Validates a `ColumnChunkMetaData` against hostile/corrupt footer fields (`vortex-parquet` guards):
    /// - Rejects external `file_path` chunks explicitly instead of silently reading local offsets.
    /// - Rejects negative `data_page_offset`, `dictionary_page_offset`, or `total_compressed_size`
    ///   before `parquet-rs`'s `byte_range()` can panic.
    /// - Verifies the chunk's byte range lies strictly within `0..=file_len`.
    pub fn validate_chunk_bounds(
        col_meta: &ColumnChunkMetaData,
        file_len: u64,
    ) -> VortexResult<Range<u64>> {
        if let Some(ext_path) = col_meta.file_path() {
            vortex_bail!("Parquet external column chunk file_path {ext_path:?} is unsupported");
        }
        let data_off_i64 = col_meta.data_page_offset();
        vortex_ensure!(
            data_off_i64 >= 0,
            "Parquet column chunk has negative data_page_offset {data_off_i64}"
        );
        let comp_size_i64 = col_meta.compressed_size();
        vortex_ensure!(
            comp_size_i64 >= 0,
            "Parquet column chunk has negative compressed_size {comp_size_i64}"
        );

        let data_off = u64::try_from(data_off_i64)
            .map_err(|e| vortex_err!("Invalid data_page_offset: {e}"))?;
        let comp_size = u64::try_from(comp_size_i64)
            .map_err(|e| vortex_err!("Invalid compressed_size: {e}"))?;

        let start = match col_meta.dictionary_page_offset() {
            Some(dict_i64) => {
                vortex_ensure!(
                    dict_i64 >= 0,
                    "Parquet column chunk has negative dictionary_page_offset {dict_i64}"
                );
                let dict_off = u64::try_from(dict_i64)
                    .map_err(|e| vortex_err!("Invalid dictionary_page_offset: {e}"))?;
                dict_off.min(data_off)
            }
            None => data_off,
        };

        let end = start
            .checked_add(comp_size)
            .ok_or_else(|| vortex_err!("Parquet column chunk byte range overflows u64"))?;
        vortex_ensure!(
            end <= file_len,
            "Parquet column chunk {}..{} extends past the end of {file_len}-byte file",
            start,
            end
        );
        Ok(start..end)
    }

    /// Returns `true` iff `locations` is non-empty, starts at row `0`, has positive page sizes,
    /// non-decreasing row/byte offsets, and stays strictly inside `chunk_range` (`vortex-parquet` soundness check).
    #[must_use]
    pub fn offset_index_is_sound(
        locations: &[PageLocation],
        chunk_range: &Range<u64>,
        rg_rows: u64,
    ) -> bool {
        let Some(first) = locations.first() else {
            return false;
        };
        if first.first_row_index != 0 {
            return false;
        }
        let mut prev_end = chunk_range.start;
        let mut prev_row = 0u64;
        for (idx, loc) in locations.iter().enumerate() {
            let Ok(off) = u64::try_from(loc.offset) else {
                return false;
            };
            let Ok(sz) = u64::try_from(loc.compressed_page_size) else {
                return false;
            };
            let Ok(row) = u64::try_from(loc.first_row_index) else {
                return false;
            };
            if sz == 0 || off < prev_end || row >= rg_rows.max(1) {
                return false;
            }
            if idx > 0 && row <= prev_row {
                return false;
            }
            let Some(end) = off.checked_add(sz) else {
                return false;
            };
            if end > chunk_range.end {
                return false;
            }
            prev_end = end;
            prev_row = row;
        }
        true
    }

    /// Maps morsel-local `rows` (`0..window_len`) inside `window_range` (`0..rg_rows`) to absolute
    /// RowGroup row intervals.
    #[must_use]
    pub fn to_rg_row_runs(
        rows: &RowSet,
        window_range: &Range<u64>,
        rg_rows: u64,
    ) -> Vec<Range<u64>> {
        let win_len = window_range.end.saturating_sub(window_range.start);
        if rows.is_empty() || win_len == 0 || window_range.start >= rg_rows {
            return Vec::new();
        }
        let local_runs = rows.to_runs_vec();
        let mut out = Vec::with_capacity(local_runs.len());
        for r in local_runs {
            let lo = r.start.min(win_len);
            let hi = r.end.min(win_len);
            if lo < hi {
                let abs_lo = window_range.start.saturating_add(lo);
                let abs_hi = window_range.start.saturating_add(hi).min(rg_rows);
                if abs_lo < abs_hi {
                    out.push(abs_lo..abs_hi);
                }
            }
        }
        out
    }

    /// Plans the minimal coalesced byte ranges needed to decode `rows` from `col_meta`.
    ///
    /// When a sound `OffsetIndex` is supplied, untouched data pages are omitted completely (and if
    /// zero data pages overlap `rows`, even the dictionary page is omitted!).
    pub fn plan_ranges(
        col_meta: &ColumnChunkMetaData,
        locations: Option<&[PageLocation]>,
        file_len: u64,
        rg_rows: u64,
        window_range: &Range<u64>,
        rows: &RowSet,
        include_dictionary: bool,
    ) -> VortexResult<Vec<Range<u64>>> {
        let chunk_range = Self::validate_chunk_bounds(col_meta, file_len)?;
        let data_page_offset =
            u64::try_from(col_meta.data_page_offset()).unwrap_or(chunk_range.start);
        let locations = locations.filter(|l| Self::offset_index_is_sound(l, &chunk_range, rg_rows));
        Self::plan_validated(
            chunk_range,
            data_page_offset,
            locations,
            rg_rows,
            window_range,
            rows,
            include_dictionary,
        )
    }

    /// Returns the validated byte range covering data pages only when a dictionary page precedes
    /// `data_page_offset` inside `chunk_range`; otherwise returns `chunk_range`.
    #[inline]
    pub(crate) fn data_only_range(chunk_range: Range<u64>, data_page_offset: u64) -> Range<u64> {
        if data_page_offset > chunk_range.start && data_page_offset < chunk_range.end {
            data_page_offset..chunk_range.end
        } else {
            chunk_range
        }
    }

    pub(crate) fn plan_validated(
        chunk_range: Range<u64>,
        data_page_offset: u64,
        locations: Option<&[PageLocation]>,
        rg_rows: u64,
        window_range: &Range<u64>,
        rows: &RowSet,
        include_dictionary: bool,
    ) -> VortexResult<Vec<Range<u64>>> {
        let win_len = window_range.end.saturating_sub(window_range.start);
        if rows.is_empty() || win_len == 0 || window_range.start >= rg_rows {
            return Ok(Vec::new());
        }
        let effective_win_len = win_len.min(rg_rows - window_range.start);
        let Some(bounds) = rows.bounds() else {
            return Ok(Vec::new());
        };
        let local_lo = bounds.start.min(effective_win_len);
        let local_hi = bounds.end.min(effective_win_len);
        if local_lo >= local_hi || !rows.overlaps_range(local_lo..local_hi) {
            return Ok(Vec::new());
        }

        let Some(locs) = locations else {
            if !include_dictionary {
                return Ok(vec![Self::data_only_range(chunk_range, data_page_offset)]);
            }
            return Ok(vec![chunk_range]);
        };

        let first = locs
            .partition_point(|l| l.first_row_index.cast_unsigned() <= window_range.start + local_lo)
            .saturating_sub(1);
        let end = locs
            .partition_point(|l| l.first_row_index.cast_unsigned() < window_range.start + local_hi);
        let mut raw_ranges: Vec<Range<u64>> = Vec::with_capacity(end - first + 1);
        let first_data_off = u64::try_from(locs[0].offset).unwrap_or(chunk_range.start);
        if include_dictionary && chunk_range.start < first_data_off {
            raw_ranges.push(chunk_range.start..first_data_off);
        }

        let win_end = window_range.start.saturating_add(effective_win_len);
        let full_window = bounds.end >= effective_win_len && rows.len() == bounds.end;
        let mut added_data_page = false;
        for p_idx in first..end {
            let loc = &locs[p_idx];
            let p_row_start = u64::try_from(loc.first_row_index).unwrap_or(0);
            if p_row_start >= win_end {
                break;
            }
            let p_row_end = locs
                .get(p_idx + 1)
                .and_then(|next| u64::try_from(next.first_row_index).ok())
                .unwrap_or(rg_rows);

            let abs_lo = p_row_start.max(window_range.start);
            let abs_hi = p_row_end.min(win_end);
            if abs_lo >= abs_hi {
                continue;
            }
            let page_local_span = (abs_lo - window_range.start)..(abs_hi - window_range.start);
            if page_local_span.end <= local_lo {
                continue;
            }
            if page_local_span.start >= local_hi {
                break;
            }
            if rows.overlaps_range(page_local_span) {
                let b_start = u64::try_from(loc.offset).unwrap_or(0);
                let b_len = u64::try_from(loc.compressed_page_size).unwrap_or(0);
                let b_end = b_start.saturating_add(b_len);
                if b_start < b_end {
                    // A sparse lookup may reuse the first page after the
                    // dictionary is decoded. Keep its cache key independent
                    // and let the scheduler combine adjacent physical reads.
                    if (added_data_page || full_window)
                        && let Some(last) = raw_ranges.last_mut()
                        && last.end == b_start
                    {
                        last.end = b_end;
                    } else {
                        raw_ranges.push(b_start..b_end);
                    }
                    added_data_page = true;
                }
            }
        }

        // If no data pages overlapped, drop any speculative dictionary range too!
        if !added_data_page {
            raw_ranges.clear();
        }
        Ok(raw_ranges)
    }
}

/// Sparse file-offset `ChunkReader` backed by sorted `(Range<u64>, Bytes)` segments fetched via
/// `IoScheduler` (`Alignment::none()`).
#[derive(Clone, Debug)]
pub struct SparseChunkReader {
    file_len: u64,
    segments: Arc<[(u64, Bytes)]>,
}

impl SparseChunkReader {
    /// Builds a `SparseChunkReader` from `(Range<u64>, Bytes)` slices, sorting by offset and
    /// verifying each buffer matches its declared range length.
    pub fn from_slices(file_len: u64, slices: &[(Range<u64>, Bytes)]) -> VortexResult<Self> {
        let mut segs: Vec<(u64, Bytes)> = Vec::with_capacity(slices.len());
        for (range, bytes) in slices {
            let expected = usize::try_from(range.end.saturating_sub(range.start))
                .map_err(|e| vortex_err!("Segment range overflow: {e}"))?;
            vortex_ensure!(
                bytes.len() == expected,
                "SparseChunkReader range {:?} expected {expected} bytes, got {}",
                range,
                bytes.len()
            );
            if expected > 0 {
                segs.push((range.start, bytes.clone()));
            }
        }
        segs.sort_unstable_by_key(|(off, _)| *off);
        Ok(Self {
            file_len,
            segments: Arc::from(segs),
        })
    }

    /// Convenience constructor over a single contiguous byte range `[base_offset .. base_offset + bytes.len())`.
    #[must_use]
    pub fn from_contiguous(file_len: u64, base_offset: u64, bytes: Bytes) -> Self {
        Self {
            file_len,
            segments: Arc::from([(base_offset, bytes)]),
        }
    }

    pub(crate) fn first_offset(&self) -> Option<u64> {
        self.segments.first().map(|(offset, _)| *offset)
    }

    /// Slices `[start .. start + length)` as zero-copy `Bytes` when backed by a single segment.
    pub(crate) fn slice_range(&self, start: u64, length: usize) -> VortexResult<Bytes> {
        self.slice_at(start, length)
            .map_err(|e| vortex_err!("SparseChunkReader::slice_range failed: {e}"))
    }

    fn slice_at(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if length == 0 {
            return Ok(Bytes::new());
        }
        let end = start
            .checked_add(u64::try_from(length).unwrap_or(u64::MAX))
            .ok_or_else(|| ParquetError::General("Read range overflow".into()))?;
        if end > self.file_len {
            return Err(ParquetError::EOF(format!(
                "Requested {start}..{end} past file_len {}",
                self.file_len
            )));
        }

        // Binary-search the last segment with `seg_start <= start`.
        let idx = self
            .segments
            .partition_point(|(seg_start, _)| *seg_start <= start);
        if idx == 0 {
            return Err(ParquetError::General(format!(
                "Missing sparse segment for offset {start}"
            )));
        }
        let (seg_off, ref seg_bytes) = self.segments[idx - 1];
        let rel_start = usize::try_from(start - seg_off)
            .map_err(|_| ParquetError::General("Relative offset overflow".into()))?;
        if rel_start >= seg_bytes.len() {
            return Err(ParquetError::General(format!(
                "Offset {start} falls in un-fetched gap after segment {seg_off}..{}",
                seg_off + (seg_bytes.len() as u64)
            )));
        }

        // Fast zero-copy path: entire requested range lies inside this single segment!
        if rel_start.saturating_add(length) <= seg_bytes.len() {
            return Ok(seg_bytes.slice(rel_start..rel_start + length));
        }

        // Multi-segment stitch fallback using contention-free `PageBufferPool`.
        let mut pooled = PageBufferPool::acquire(length);
        let out = pooled.as_mut_vec();
        let mut cur_off = start;
        let mut seg_i = idx - 1;
        let mut rem = length;
        while rem > 0 {
            let Some((s_off, s_bytes)) = self.segments.get(seg_i) else {
                return Err(ParquetError::EOF("Incomplete sparse segments".into()));
            };
            if *s_off > cur_off {
                return Err(ParquetError::General(format!(
                    "Un-fetched gap at {cur_off} before segment {s_off}"
                )));
            }
            let s_rel = usize::try_from(cur_off - *s_off)
                .map_err(|_| ParquetError::General("Stitch offset overflow".into()))?;
            if s_rel >= s_bytes.len() {
                seg_i += 1;
                continue;
            }
            let avail = (s_bytes.len() - s_rel).min(rem);
            out.extend_from_slice(&s_bytes[s_rel..s_rel + avail]);
            cur_off += avail as u64;
            rem -= avail;
            seg_i += 1;
        }
        Ok(pooled.into_bytes())
    }
}

impl Length for SparseChunkReader {
    fn len(&self) -> u64 {
        self.file_len
    }
}

impl ChunkReader for SparseChunkReader {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let idx = self
            .segments
            .partition_point(|(seg_start, _)| *seg_start <= start);
        if idx == 0 {
            return Err(ParquetError::General(format!(
                "Missing sparse segment for get_read({start})"
            )));
        }
        let (seg_off, ref seg_bytes) = self.segments[idx - 1];
        let rel = usize::try_from(start - seg_off)
            .map_err(|_| ParquetError::General("get_read relative overflow".into()))?;
        if rel > seg_bytes.len() {
            return Err(ParquetError::General(format!(
                "get_read({start}) falls past segment {seg_off}"
            )));
        }
        // If subsequent segments are immediately contiguous, stitch on demand only if header spans boundary;
        // Thrift compact PageHeaders are ~16–64 bytes and sit at the start of a segment.
        Ok(seg_bytes.slice(rel..).reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.slice_at(start, length)
    }
}

/// Metadata summary of the next unread Parquet page in [`PageStream`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct PagePeek {
    /// `true` if the next page is a `DICTIONARY_PAGE`.
    pub is_dictionary: bool,
    /// Number of flat rows (`max_rep_level == 0`) contained in this data page (`0` for dictionary pages).
    pub num_rows: u64,
}

/// Builds a fallback [`ColumnChunkMetaData`] scoped to `range` with `dictionary_page_offset = None`
/// so [`SerializedPageReader`] starts at `range.start` (e.g. `data_page_offset`) instead of seeking
/// to an unfetched dictionary page.
fn data_only_fallback_metadata(
    col_meta: &ColumnChunkMetaData,
    range: Range<u64>,
) -> Result<ColumnChunkMetaData, ParquetError> {
    let data_off = i64::try_from(range.start)
        .map_err(|_| ParquetError::General("data_page_offset overflow".into()))?;
    let comp_len = i64::try_from(range.end.saturating_sub(range.start))
        .map_err(|_| ParquetError::General("data range length overflow".into()))?;
    ColumnChunkMetaData::builder(col_meta.column_descr_ptr())
        .set_compression(col_meta.compression())
        .set_num_values(col_meta.num_values())
        .set_data_page_offset(data_off)
        .set_dictionary_page_offset(None)
        .set_total_compressed_size(comp_len)
        .set_total_uncompressed_size(col_meta.uncompressed_size())
        .build()
}

/// Streaming page iterator over a non-indexed flat Parquet column chunk (`max_rep_level == 0`),
/// preferring [`FastSequentialPageReader`] (`ThreadCodecPool` + [`PageBufferPool`] + zero-clone
/// `&ColumnChunkMetaData`) and falling back to [`SerializedPageReader`] only when needed.
pub(crate) enum SequentialPageStream<'a> {
    Fast(FastSequentialPageReader<&'a ColumnChunkMetaData>),
    Fallback(SerializedPageReader<SparseChunkReader>),
}

impl<'a> SequentialPageStream<'a> {
    pub(crate) fn try_new(
        reader: Arc<SparseChunkReader>,
        col_meta: &'a ColumnChunkMetaData,
        rg_rows: u64,
    ) -> VortexResult<Self> {
        if let Ok(fast) =
            FastSequentialPageReader::try_new(&reader, col_meta, reader.len(), rg_rows)
        {
            return Ok(Self::Fast(fast));
        }
        let total_rows = usize::try_from(rg_rows)
            .map_err(|e| vortex_err!("RowGroup row count overflow: {e}"))?;
        let inner = SerializedPageReader::new(reader, col_meta, total_rows, None)
            .map_err(|e| vortex_err!("Failed to construct Parquet SerializedPageReader: {e}"))?;
        Ok(Self::Fallback(inner))
    }

    pub(crate) fn try_new_data_only(
        reader: Arc<SparseChunkReader>,
        col_meta: &'a ColumnChunkMetaData,
        rg_rows: u64,
    ) -> VortexResult<Self> {
        if let Ok(fast) =
            FastSequentialPageReader::try_new_data_only(&reader, col_meta, reader.len(), rg_rows)
        {
            return Ok(Self::Fast(fast));
        }
        let chunk_range = PageRangePlanner::validate_chunk_bounds(col_meta, reader.len())?;
        let data_off = u64::try_from(col_meta.data_page_offset()).unwrap_or(chunk_range.start);
        let data_range = PageRangePlanner::data_only_range(chunk_range, data_off);
        let total_rows = usize::try_from(rg_rows)
            .map_err(|e| vortex_err!("RowGroup row count overflow: {e}"))?;
        let inner = if data_range.start != col_meta.byte_range().0
            || data_range.end.saturating_sub(data_range.start) != col_meta.byte_range().1
        {
            let scoped_meta = data_only_fallback_metadata(col_meta, data_range)
                .map_err(|e| vortex_err!("Failed to scope Parquet column chunk metadata: {e}"))?;
            SerializedPageReader::new(reader, &scoped_meta, total_rows, None)
        } else {
            SerializedPageReader::new(reader, col_meta, total_rows, None)
        }
        .map_err(|e| vortex_err!("Failed to construct Parquet SerializedPageReader: {e}"))?;
        Ok(Self::Fallback(inner))
    }

    pub(crate) fn peek_next(&mut self) -> VortexResult<Option<PagePeek>> {
        let meta_opt = match self {
            Self::Fast(fast) => fast.peek_next_page(),
            Self::Fallback(fb) => fb.peek_next_page(),
        }
        .map_err(|e| vortex_err!("Failed to peek Parquet page header: {e}"))?;
        let Some(meta) = meta_opt else {
            return Ok(None);
        };
        if meta.is_dict {
            return Ok(Some(PagePeek {
                is_dictionary: true,
                num_rows: 0,
            }));
        }
        let rows_usize = meta
            .num_rows
            .or(meta.num_levels)
            .ok_or_else(|| vortex_err!("Flat Parquet data page missing row/level count"))?;
        Ok(Some(PagePeek {
            is_dictionary: false,
            num_rows: rows_usize as u64,
        }))
    }

    pub(crate) fn skip_next(&mut self) -> VortexResult<()> {
        match self {
            Self::Fast(fast) => fast.skip_next_page(),
            Self::Fallback(fb) => fb.skip_next_page(),
        }
        .map_err(|e| vortex_err!("Failed to skip Parquet page: {e}"))
    }

    pub(crate) fn next_page(&mut self) -> VortexResult<Option<Page>> {
        match self {
            Self::Fast(fast) => fast.get_next_page(),
            Self::Fallback(fb) => fb.get_next_page().inspect(crate::pages::observe_fallback),
        }
        .map_err(|e| vortex_err!("Failed to read/decompress Parquet page: {e}"))
    }
}

/// Zero-clone handle to a `ColumnChunkMetaData` for `'static` `PageReader` implementations.
#[derive(Clone)]
pub(crate) enum ColMetaHandle {
    Shared(Arc<ColumnChunkMetaData>),
    File {
        metadata: Arc<ParquetMetaData>,
        row_group_idx: usize,
        col_idx: usize,
    },
}

impl ColMetaHandle {
    #[inline]
    pub(crate) fn as_meta(&self) -> &ColumnChunkMetaData {
        match self {
            Self::Shared(meta) => meta,
            Self::File {
                metadata,
                row_group_idx,
                col_idx,
            } => metadata.row_group(*row_group_idx).column(*col_idx),
        }
    }
}

impl Borrow<ColumnChunkMetaData> for ColMetaHandle {
    #[inline]
    fn borrow(&self) -> &ColumnChunkMetaData {
        self.as_meta()
    }
}

/// Streaming page iterator over [`SerializedPageReader<SparseChunkReader>`] supporting:
/// - $O(1)$ zero-decompress `skip_next()` over untouched pages (both with and without `OffsetIndex`!)
/// - Deferred dictionary decompression (`take_deferred_dictionary()`) when initial data pages are skipped!
pub struct PageStream {
    inner: SerializedPageReader<SparseChunkReader>,
}

impl PageStream {
    /// Opens a `PageStream` over `reader` for a flat column (`max_rep_level == 0`).
    pub fn try_new(
        reader: Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        rg_rows: u64,
        locations: Option<Vec<PageLocation>>,
    ) -> VortexResult<Self> {
        let total_rows = usize::try_from(rg_rows)
            .map_err(|e| vortex_err!("RowGroup row count overflow: {e}"))?;
        let inner = SerializedPageReader::new(reader, col_meta, total_rows, locations)
            .map_err(|e| vortex_err!("Failed to construct Parquet SerializedPageReader: {e}"))?;
        Ok(Self { inner })
    }

    /// Peeks header/location metadata of the next page without decompressing its payload.
    pub fn peek_next(&mut self) -> VortexResult<Option<PagePeek>> {
        let Some(meta) = self
            .inner
            .peek_next_page()
            .map_err(|e| vortex_err!("Failed to peek Parquet page header: {e}"))?
        else {
            return Ok(None);
        };
        if meta.is_dict {
            return Ok(Some(PagePeek {
                is_dictionary: true,
                num_rows: 0,
            }));
        }
        // For flat columns (`max_rep_level == 0`), `num_levels` equals `num_rows` on v1 `DATA_PAGE`s,
        // while `num_rows` is populated directly on `DATA_PAGE_V2` and `OffsetIndex`-backed readers.
        let rows_usize = meta
            .num_rows
            .or(meta.num_levels)
            .ok_or_else(|| vortex_err!("Flat Parquet data page missing row/level count"))?;
        Ok(Some(PagePeek {
            is_dictionary: false,
            num_rows: rows_usize as u64,
        }))
    }

    /// Skips the next page in $O(1)$ without decompressing its payload (retaining deferred dictionary if skipped).
    pub fn skip_next(&mut self) -> VortexResult<()> {
        self.inner
            .skip_next_page()
            .map_err(|e| vortex_err!("Failed to skip Parquet page: {e}"))
    }

    /// Reads and decompresses (`UNCOMPRESSED`, `SNAPPY`, `ZSTD`, `LZ4_RAW`, `GZIP`, `BROTLI`) the next page.
    pub fn next_page(&mut self) -> VortexResult<Option<Page>> {
        self.inner
            .get_next_page()
            .inspect(crate::pages::observe_fallback)
            .map_err(|e| vortex_err!("Failed to read/decompress Parquet page: {e}"))
    }

    /// Decompresses and returns a previously skipped `DICTIONARY_PAGE`, if one was deferred.
    pub fn take_deferred_dictionary(&mut self) -> VortexResult<Option<Page>> {
        self.inner
            .take_deferred_dictionary()
            .inspect(crate::pages::observe_fallback)
            .map_err(|e| vortex_err!("Failed to materialize deferred Parquet dictionary: {e}"))
    }

    /// One indexed data page at a time. All consumers use the same cache,
    /// fast parser, and fallback for headers the parser does not support.
    pub(crate) fn indexed_page(
        reader: &Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        rg_rows: u64,
        loc: &PageLocation,
        cache: Option<&SharedBoundaryPageCache>,
    ) -> VortexResult<Page> {
        let off = u64::try_from(loc.offset)?;
        let len = usize::try_from(loc.compressed_page_size)?;
        let cache = cache.filter(|_| {
            !matches!(
                col_meta.compression(),
                parquet::basic::Compression::UNCOMPRESSED
            )
        });
        if let Some(page) = cache.and_then(|cache| cache.get(off, len)) {
            return Ok(page);
        }
        let raw = reader.slice_range(off, len)?;
        let page = if let Some(page) = FastPageDecompressor::try_decode_page(&raw, off, col_meta)? {
            page
        } else {
            let mut stream = Self::try_new(
                Arc::clone(reader),
                col_meta,
                rg_rows,
                Some(vec![loc.clone()]),
            )?;
            if stream.peek_next()?.is_some_and(|p| p.is_dictionary) {
                stream.skip_next()?;
            }
            stream
                .next_page()?
                .ok_or_else(|| vortex_err!("Unexpected EOF at page offset {off}"))?
        };
        vortex_ensure!(page.is_data_page(), "Expected data page at offset {off}");
        if let Some(cache) = cache {
            cache.insert(off, len, &page);
        }
        Ok(page)
    }

    /// Decodes only the `DICTIONARY_PAGE` preceding `first_data_loc`, using [`FastPageDecompressor`]
    /// (`ThreadCodecPool` + `PageBufferPool`) first and falling back to `SerializedPageReader`.
    pub(crate) fn decode_dictionary_only(
        reader: Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        rg_rows: u64,
        first_data_loc: PageLocation,
    ) -> VortexResult<Option<Page>> {
        if let Some(dict_off_i64) = col_meta.dictionary_page_offset()
            && dict_off_i64 >= 0
            && first_data_loc.offset > dict_off_i64
            && let Ok(dict_off) = u64::try_from(dict_off_i64)
            && let Ok(dict_len) = usize::try_from(first_data_loc.offset - dict_off_i64)
            && let Ok(raw_dict) = reader.slice_range(dict_off, dict_len)
            && let Some(page) =
                FastPageDecompressor::try_decode_page(&raw_dict, dict_off, col_meta)?
            && page.is_dictionary_page()
        {
            return Ok(Some(page));
        }
        let mut stream = Self::try_new(reader, col_meta, rg_rows, Some(vec![first_data_loc]))?;
        let Some(peek) = stream.peek_next()? else {
            return Ok(None);
        };
        if !peek.is_dictionary {
            return Ok(None);
        }
        stream.next_page()
    }
}

thread_local! {
    static THREAD_CODECS: RefCell<Vec<(Compression, Box<dyn Codec>)>> = const { RefCell::new(Vec::new()) };
}

/// Per-worker-thread reusable Parquet codec cache (`ZSTD_DCtx`, Snappy, LZ4, Brotli, Gzip) so
/// morsel-granularity decoding creates at most **1 `ZSTD_DCtx` per thread** instead of reallocating
/// 160 KiB contexts on every morsel.
struct ThreadCodecPool;

impl ThreadCodecPool {
    fn decompress(
        compression: Compression,
        input: &[u8],
        output: &mut Vec<u8>,
        uncompressed_size: usize,
    ) -> VortexResult<()> {
        if matches!(compression, Compression::SNAPPY) {
            return super::snappy::decompress_into(input, output, uncompressed_size);
        }
        if matches!(compression, Compression::LZ4_RAW) {
            return super::lz4::decompress_raw_into(input, output, uncompressed_size);
        }
        if matches!(compression, Compression::LZ4)
            && super::lz4::try_decompress_hadoop_into(input, output, uncompressed_size)?
        {
            return Ok(());
        }
        let opts = CodecOptionsBuilder::default().build();
        let tls_result = THREAD_CODECS
            .try_with(|cell| -> Option<VortexResult<()>> {
                let Ok(mut codecs) = cell.try_borrow_mut() else {
                    return None;
                };
                if let Some((_, codec)) = codecs.iter_mut().find(|(c, _)| *c == compression) {
                    return Some(
                        codec
                            .decompress(input, output, Some(uncompressed_size))
                            .map(|_| ())
                            .map_err(|e| vortex_err!("Parquet page decompression failed: {e}")),
                    );
                }
                let created = match create_codec(compression, &opts) {
                    Ok(Some(c)) => c,
                    Ok(None) => return Some(Ok(())),
                    Err(e) => {
                        return Some(Err(vortex_err!("Failed to create Parquet codec: {e}")));
                    }
                };
                if codecs.len() < 8 {
                    codecs.push((compression, created));
                    let last_idx = codecs.len() - 1;
                    Some(
                        codecs[last_idx]
                            .1
                            .decompress(input, output, Some(uncompressed_size))
                            .map(|_| ())
                            .map_err(|e| vortex_err!("Parquet page decompression failed: {e}")),
                    )
                } else {
                    let mut one_shot = created;
                    Some(
                        one_shot
                            .decompress(input, output, Some(uncompressed_size))
                            .map(|_| ())
                            .map_err(|e| vortex_err!("Parquet page decompression failed: {e}")),
                    )
                }
            })
            .ok()
            .flatten();

        if let Some(res) = tls_result {
            return res;
        }
        let Some(mut fallback) = create_codec(compression, &opts)
            .map_err(|e| vortex_err!("Failed to create fallback Parquet codec: {e}"))?
        else {
            return Ok(());
        };
        fallback
            .decompress(input, output, Some(uncompressed_size))
            .map(|_| ())
            .map_err(|e| vortex_err!("Parquet page decompression failed: {e}"))
    }
}

struct FastThriftReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> FastThriftReader<'a> {
    #[inline]
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    fn read_byte(&mut self) -> Option<u8> {
        let &b = self.buf.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }

    #[inline]
    fn skip_bytes(&mut self, n: usize) -> Option<()> {
        let end = self.pos.checked_add(n)?;
        if end > self.buf.len() {
            return None;
        }
        self.pos = end;
        Some(())
    }

    #[inline]
    fn read_vlq(&mut self) -> Option<u64> {
        let b0 = self.read_byte()?;
        if (b0 & 0x80) == 0 {
            return Some(u64::from(b0));
        }
        let mut acc = u64::from(b0 & 0x7f);
        let mut shift = 7u32;
        while shift < 64 {
            let b = self.read_byte()?;
            if shift == 63 && b > 1 {
                return None;
            }
            acc |= u64::from(b & 0x7f) << shift;
            if (b & 0x80) == 0 {
                return Some(acc);
            }
            shift += 7;
        }
        None
    }

    #[inline]
    fn read_zigzag_i32(&mut self) -> Option<i32> {
        let u = self.read_vlq()?;
        let shifted = i64::from_ne_bytes((u >> 1).to_ne_bytes());
        let mask = -i64::from_ne_bytes((u & 1).to_ne_bytes());
        i32::try_from(shifted ^ mask).ok()
    }

    #[inline]
    fn read_zigzag_i16(&mut self) -> Option<i16> {
        i16::try_from(self.read_zigzag_i32()?).ok()
    }

    #[inline]
    fn read_field_begin(&mut self, last_id: i16) -> Option<(u8, i16)> {
        let hdr = self.read_byte()?;
        let ftype = hdr & 0x0f;
        if ftype == 0 {
            return Some((0, 0));
        }
        let delta = (hdr & 0xf0) >> 4;
        let id = if delta != 0 {
            last_id.checked_add(i16::from(delta))?
        } else {
            self.read_zigzag_i16()?
        };
        Some((ftype, id))
    }

    // Compact booleans live in field headers but take a byte in collections.
    fn skip_element(&mut self, kind: u8, depth: u8) -> Option<()> {
        if matches!(kind, 1 | 2) {
            return matches!(self.read_byte()?, 1 | 2).then_some(());
        }
        self.skip_field(kind, depth)
    }

    fn skip_field(&mut self, ftype: u8, depth: u8) -> Option<()> {
        if depth > 8 {
            return None;
        }
        match ftype {
            1 | 2 => Some(()),
            3 => {
                self.read_byte()?;
                Some(())
            }
            4..=6 => {
                self.read_vlq()?;
                Some(())
            }
            7 => self.skip_bytes(8),
            8 => {
                let len_i32 = i32::try_from(self.read_vlq()?).ok()?;
                let len = usize::try_from(len_i32).ok()?;
                self.skip_bytes(len)
            }
            9 | 10 => {
                let header = self.read_byte()?;
                let mut len = usize::from(header >> 4);
                if len == 15 {
                    len = usize::try_from(self.read_vlq()?).ok()?;
                }
                for _ in 0..len {
                    self.skip_element(header & 15, depth + 1)?;
                }
                Some(())
            }
            11 => {
                let len = usize::try_from(self.read_vlq()?).ok()?;
                if len != 0 {
                    let types = self.read_byte()?;
                    for _ in 0..len {
                        self.skip_element(types >> 4, depth + 1)?;
                        self.skip_element(types & 15, depth + 1)?;
                    }
                }
                Some(())
            }
            12 => {
                let mut last = 0i16;
                loop {
                    let (ft, id) = self.read_field_begin(last)?;
                    if ft == 0 {
                        return Some(());
                    }
                    self.skip_field(ft, depth + 1)?;
                    last = id;
                }
            }
            13 => self.skip_bytes(16),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
enum ParsedSubHeader {
    DataV1 {
        num_values: u32,
        encoding: Encoding,
        def_level_encoding: Encoding,
        rep_level_encoding: Encoding,
    },
    DataV2 {
        num_values: u32,
        num_nulls: u32,
        num_rows: u32,
        encoding: Encoding,
        def_levels_byte_len: u32,
        rep_levels_byte_len: u32,
        is_compressed: bool,
    },
    Dict {
        num_values: u32,
        encoding: Encoding,
        is_sorted: bool,
    },
}

#[derive(Clone, Copy)]
struct ParsedPageHeader {
    header_len: usize,
    uncomp_len: usize,
    comp_len: usize,
    sub: ParsedSubHeader,
    crc: Option<u32>,
}

impl ParsedPageHeader {
    #[inline]
    fn page_len(&self) -> Option<usize> {
        self.header_len.checked_add(self.comp_len)
    }

    #[inline]
    const fn encoding(&self) -> Encoding {
        match self.sub {
            ParsedSubHeader::DataV1 { encoding, .. }
            | ParsedSubHeader::DataV2 { encoding, .. }
            | ParsedSubHeader::Dict { encoding, .. } => encoding,
        }
    }
}

/// What a page header says before the page is decompressed.
pub struct PageHead {
    /// Header included.
    pub len: usize,
    /// Without the header.
    pub uncompressed_len: usize,
    /// None for a dictionary page.
    pub values: Option<u32>,
    pub encoding: Encoding,
}

/// Zero-page-fault Parquet page decompressor writing directly into [`PageBufferPool`] (`Bytes::from_owner`)
/// via [`ThreadCodecPool`], bypassing `SerializedPageReader`'s per-page `Vec::with_capacity` Darwin
/// `mach_vm_map` / `vm_map_lock` churn and per-morsel `ZSTD_DCtx` allocation!
pub struct FastPageDecompressor;

/// Sequential Parquet page reader for **flat** (`is_flat == true`) columns backed by
/// [`FastPageDecompressor`] (`ThreadCodecPool` + [`PageBufferPool`]), reusing one `ZSTD_DCtx`
/// per worker thread and parsing each page's Thrift header at most once.
pub(crate) struct FastSequentialPageReader<M: Borrow<ColumnChunkMetaData>> {
    col_meta: M,
    bytes: Bytes,
    base_offset: u64,
    cursor: usize,
    total_rows: u64,
    rows_read: u64,
    pages_consumed: usize,
    peeked: Option<ParsedPageHeader>,
    deferred_dict: Option<(usize, ParsedPageHeader)>,
    fallback: Option<SerializedPageReader<SparseChunkReader>>,
}

impl<M: Borrow<ColumnChunkMetaData>> FastSequentialPageReader<M> {
    pub(crate) fn try_new(
        reader: &SparseChunkReader,
        col_meta: M,
        file_len: u64,
        total_rows: u64,
    ) -> Result<Self, M> {
        let Ok(range) = PageRangePlanner::validate_chunk_bounds(col_meta.borrow(), file_len) else {
            return Err(col_meta);
        };
        Self::try_new_for_range(reader, col_meta, range, total_rows)
    }

    pub(crate) fn try_new_data_only(
        reader: &SparseChunkReader,
        col_meta: M,
        file_len: u64,
        total_rows: u64,
    ) -> Result<Self, M> {
        let Ok(chunk_range) = PageRangePlanner::validate_chunk_bounds(col_meta.borrow(), file_len)
        else {
            return Err(col_meta);
        };
        let data_off =
            u64::try_from(col_meta.borrow().data_page_offset()).unwrap_or(chunk_range.start);
        let range = PageRangePlanner::data_only_range(chunk_range, data_off);
        Self::try_new_for_range(reader, col_meta, range, total_rows)
    }

    fn try_new_for_range(
        reader: &SparseChunkReader,
        col_meta: M,
        range: Range<u64>,
        total_rows: u64,
    ) -> Result<Self, M> {
        let Some(len) = range
            .end
            .checked_sub(range.start)
            .and_then(|diff| usize::try_from(diff).ok())
        else {
            return Err(col_meta);
        };
        let Ok(bytes) = reader.slice_range(range.start, len) else {
            return Err(col_meta);
        };
        Ok(Self {
            col_meta,
            bytes,
            base_offset: range.start,
            cursor: 0,
            total_rows,
            rows_read: 0,
            pages_consumed: 0,
            peeked: None,
            deferred_dict: None,
            fallback: None,
        })
    }

    /// Walks resident Thrift page headers without decompressing any payload and returns `true`
    /// iff a dictionary page is present and every touched data page up to `last_needed_row` uses
    /// `RLE_DICTIONARY` or `PLAIN_DICTIONARY`.
    pub(crate) fn all_touched_data_pages_dictionary(
        &self,
        last_needed_row: u64,
        mut is_touched: impl FnMut(u64, u64) -> bool,
    ) -> bool {
        if self.fallback.is_some() {
            return false;
        }
        let mut pos = self.cursor;
        let mut row = self.rows_read;
        let mut saw_dict = self.deferred_dict.is_some();
        let mut saw_touched_data = false;

        while pos < self.bytes.len() && row < self.total_rows && row < last_needed_row {
            let rem = &self.bytes[pos..];
            let Some(hdr) = FastPageDecompressor::parse_header(rem) else {
                return false;
            };
            let Some(page_len) = hdr.page_len() else {
                return false;
            };
            if page_len > rem.len() {
                return false;
            }
            pos += page_len;
            match hdr.sub {
                ParsedSubHeader::Dict { .. } => {
                    saw_dict = true;
                }
                ParsedSubHeader::DataV1 {
                    num_values,
                    encoding,
                    ..
                } => {
                    let page_end = row.saturating_add(u64::from(num_values));
                    if is_touched(row, page_end) {
                        if !crate::chunk::uses_dictionary(encoding) {
                            return false;
                        }
                        saw_touched_data = true;
                    }
                    row = page_end;
                }
                ParsedSubHeader::DataV2 {
                    num_rows, encoding, ..
                } => {
                    let page_end = row.saturating_add(u64::from(num_rows));
                    if is_touched(row, page_end) {
                        if !crate::chunk::uses_dictionary(encoding) {
                            return false;
                        }
                        saw_touched_data = true;
                    }
                    row = page_end;
                }
            }
        }
        saw_dict && saw_touched_data
    }

    fn enter_fallback(
        &mut self,
    ) -> Result<&mut SerializedPageReader<SparseChunkReader>, ParquetError> {
        if let Some(ref mut fb) = self.fallback {
            return Ok(fb);
        }
        self.peeked = None;
        // Construct the fallback reader from `base_offset..file_len`, scoping `ColumnChunkMetaData`
        // when `try_new_data_only` excluded a preceding dictionary page so `SerializedPageReader`
        // never seeks to an unfetched dictionary offset.
        let file_len = self.base_offset.saturating_add(self.bytes.len() as u64);
        let reader = Arc::new(SparseChunkReader::from_contiguous(
            file_len,
            self.base_offset,
            self.bytes.clone(),
        ));
        let total = usize::try_from(self.total_rows)
            .map_err(|e| ParquetError::General(format!("RowGroup row count overflow: {e}")))?;
        let col_meta = self.col_meta.borrow();
        let (meta_start, meta_len) = col_meta.byte_range();
        let mut seq = if self.base_offset != meta_start || (self.bytes.len() as u64) != meta_len {
            let scoped_meta = data_only_fallback_metadata(col_meta, self.base_offset..file_len)?;
            SerializedPageReader::new(reader, &scoped_meta, total, None)?
        } else {
            SerializedPageReader::new(reader, col_meta, total, None)?
        };
        for _ in 0..self.pages_consumed {
            seq.skip_next_page()?;
        }
        Ok(self.fallback.insert(seq))
    }

    fn record_page(&mut self, sub: &ParsedSubHeader) {
        self.pages_consumed += 1;
        match sub {
            ParsedSubHeader::DataV1 { num_values, .. } => {
                self.rows_read = self.rows_read.saturating_add(u64::from(*num_values));
            }
            ParsedSubHeader::DataV2 { num_rows, .. } => {
                self.rows_read = self.rows_read.saturating_add(u64::from(*num_rows));
            }
            ParsedSubHeader::Dict { .. } => {}
        }
    }

    fn at_eof(&self) -> bool {
        self.cursor >= self.bytes.len() || self.rows_read >= self.total_rows
    }

    #[inline]
    fn peek_header(&mut self) -> Option<ParsedPageHeader> {
        if let Some(hdr) = self.peeked {
            return Some(hdr);
        }
        let rem = &self.bytes[self.cursor..];
        let hdr = FastPageDecompressor::parse_header(rem)?;
        let page_len = hdr.page_len()?;
        if page_len > rem.len() {
            return None;
        }
        self.peeked = Some(hdr);
        Some(hdr)
    }

    /// Returns the encoding of the next unread page from the cached Thrift header without
    /// decompressing its payload.
    #[inline]
    pub(crate) fn peek_next_encoding(&mut self) -> Option<Encoding> {
        if self.fallback.is_some() || self.at_eof() {
            return None;
        }
        self.peek_header().map(|h| h.encoding())
    }

    pub(crate) fn get_next_page(&mut self) -> Result<Option<Page>, ParquetError> {
        if let Some(fb) = &mut self.fallback {
            return fb.get_next_page();
        }
        if self.at_eof() {
            return Ok(None);
        }
        let Some(hdr) = self.peeked.take().or_else(|| self.peek_header()) else {
            return self.enter_fallback()?.get_next_page();
        };
        self.peeked = None;
        let Some(page_len) = hdr.page_len() else {
            return self.enter_fallback()?.get_next_page();
        };
        let page_bytes = self.bytes.slice(self.cursor..self.cursor + page_len);
        let page_off = self.base_offset.saturating_add(self.cursor as u64);
        match FastPageDecompressor::decode_parsed_page(
            &page_bytes,
            page_off,
            self.col_meta.borrow().compression(),
            hdr,
        ) {
            Ok(Some(page)) => {
                self.cursor += page_len;
                self.record_page(&hdr.sub);
                Ok(Some(page))
            }
            Ok(None) => self.enter_fallback()?.get_next_page(),
            Err(err) => Err(ParquetError::General(err.to_string())),
        }
    }

    pub(crate) fn peek_next_page(
        &mut self,
    ) -> Result<Option<parquet::column::page::PageMetadata>, ParquetError> {
        if let Some(fb) = &mut self.fallback {
            return fb.peek_next_page();
        }
        if self.at_eof() {
            return Ok(None);
        }
        let Some(hdr) = self.peek_header() else {
            return self.enter_fallback()?.peek_next_page();
        };
        let meta = match hdr.sub {
            ParsedSubHeader::Dict { .. } => parquet::column::page::PageMetadata {
                num_rows: None,
                num_levels: None,
                is_dict: true,
            },
            ParsedSubHeader::DataV1 { num_values, .. } => {
                let n = usize::try_from(num_values).ok();
                parquet::column::page::PageMetadata {
                    num_rows: n,
                    num_levels: n,
                    is_dict: false,
                }
            }
            ParsedSubHeader::DataV2 {
                num_rows,
                num_values,
                ..
            } => parquet::column::page::PageMetadata {
                num_rows: usize::try_from(num_rows).ok(),
                num_levels: usize::try_from(num_values).ok(),
                is_dict: false,
            },
        };
        Ok(Some(meta))
    }

    pub(crate) fn skip_next_page(&mut self) -> Result<(), ParquetError> {
        if let Some(fb) = &mut self.fallback {
            return fb.skip_next_page();
        }
        if self.at_eof() {
            return Ok(());
        }
        let Some(hdr) = self.peeked.take().or_else(|| self.peek_header()) else {
            return self.enter_fallback()?.skip_next_page();
        };
        self.peeked = None;
        let Some(page_len) = hdr.page_len() else {
            return self.enter_fallback()?.skip_next_page();
        };
        if matches!(hdr.sub, ParsedSubHeader::Dict { .. }) && self.deferred_dict.is_none() {
            self.deferred_dict = Some((self.cursor, hdr));
        }
        self.cursor += page_len;
        self.record_page(&hdr.sub);
        Ok(())
    }

    pub(crate) fn supports_deferred_dictionary(&self) -> bool {
        if self.deferred_dict.is_some() {
            return true;
        }
        if let Some(fb) = &self.fallback {
            return fb.supports_deferred_dictionary();
        }
        if self.at_eof() {
            return false;
        }
        if let Some(hdr) = self.peeked {
            return matches!(hdr.sub, ParsedSubHeader::Dict { .. });
        }
        let rem = &self.bytes[self.cursor..];
        let Some(hdr) = FastPageDecompressor::parse_header(rem) else {
            return false;
        };
        let Some(page_len) = hdr.page_len() else {
            return false;
        };
        page_len <= rem.len() && matches!(hdr.sub, ParsedSubHeader::Dict { .. })
    }

    pub(crate) fn take_deferred_dictionary(&mut self) -> Result<Option<Page>, ParquetError> {
        if let Some((start, hdr)) = self.deferred_dict.take() {
            let page_len = hdr.page_len().ok_or_else(|| {
                ParquetError::General("Deferred Parquet dictionary page length overflow".into())
            })?;
            let dict_bytes = self.bytes.slice(start..start + page_len);
            let dict_off = self.base_offset.saturating_add(start as u64);
            match FastPageDecompressor::decode_parsed_page(
                &dict_bytes,
                dict_off,
                self.col_meta.borrow().compression(),
                hdr,
            ) {
                Ok(Some(page)) => return Ok(Some(page)),
                Ok(None) => {
                    let file_len = self.base_offset.saturating_add(self.bytes.len() as u64);
                    let reader = Arc::new(SparseChunkReader::from_contiguous(
                        file_len,
                        self.base_offset,
                        self.bytes.clone(),
                    ));
                    let total = usize::try_from(self.total_rows).map_err(|e| {
                        ParquetError::General(format!("RowGroup row count overflow: {e}"))
                    })?;
                    let mut seq =
                        SerializedPageReader::new(reader, self.col_meta.borrow(), total, None)?;
                    return seq.get_next_page();
                }
                Err(err) => return Err(ParquetError::General(err.to_string())),
            }
        }
        if let Some(fb) = &mut self.fallback {
            return fb.take_deferred_dictionary();
        }
        Ok(None)
    }
}

impl FastPageDecompressor {
    /// Borrow just the uncompressed repetition and definition streams of a V2
    /// page. The returned page has no values. Check the CRC before using its
    /// levels, even when no surviving row needs the compressed suffix.
    pub fn v2_levels(raw: &Bytes) -> VortexResult<Option<Page>> {
        let Some(h) = Self::parse_header(raw) else {
            return Ok(None);
        };
        let ParsedSubHeader::DataV2 {
            num_values,
            num_nulls,
            num_rows,
            encoding,
            def_levels_byte_len,
            rep_levels_byte_len,
            is_compressed,
        } = h.sub
        else {
            return Ok(None);
        };
        let len = usize::try_from(u64::from(def_levels_byte_len) + u64::from(rep_levels_byte_len))?;
        vortex_ensure!(
            h.page_len() == Some(raw.len()) && len <= h.comp_len && len <= h.uncomp_len,
            "invalid V2 page extent"
        );
        if let Some(crc) = h.crc {
            vortex_ensure!(
                crc32fast::hash(&raw[h.header_len..]) == crc,
                "invalid V2 page checksum"
            );
        }
        Ok(Some(Page::DataPageV2 {
            buf: raw.slice(h.header_len..h.header_len + len),
            num_values,
            num_nulls,
            num_rows,
            encoding,
            def_levels_byte_len,
            rep_levels_byte_len,
            is_compressed,
            statistics: None,
        }))
    }

    /// Attempts fast Compact-Thrift header decode + pooled decompression of a single `OffsetIndex`
    /// page slice. Checks the CRC of the compressed payload before decoding.
    /// Unsupported headers return `Ok(None)` for the parquet-rs fallback.
    pub fn try_decode_page(
        raw: &Bytes,
        offset: u64,
        col_meta: &ColumnChunkMetaData,
    ) -> VortexResult<Option<Page>> {
        let Some(hdr) = Self::parse_header(raw.as_ref()) else {
            return Ok(None);
        };
        Self::decode_parsed_page(raw, offset, col_meta.compression(), hdr)
    }

    fn decode_parsed_page(
        raw: &Bytes,
        offset: u64,
        compression: Compression,
        hdr: ParsedPageHeader,
    ) -> VortexResult<Option<Page>> {
        let ParsedPageHeader {
            header_len,
            uncomp_len,
            comp_len,
            sub,
            crc,
        } = hdr;
        if header_len.checked_add(comp_len) != Some(raw.len()) {
            return Ok(None);
        }

        let body = raw.slice(header_len..header_len + comp_len);
        if let Some(expected) = crc {
            vortex_ensure!(
                crc32fast::hash(&body) == expected,
                "Parquet page CRC mismatch at offset {offset}"
            );
        }
        let (prefix_len, can_decompress) = match &sub {
            ParsedSubHeader::DataV2 {
                def_levels_byte_len,
                rep_levels_byte_len,
                is_compressed,
                ..
            } => {
                let def_u = usize::try_from(*def_levels_byte_len).unwrap_or(usize::MAX);
                let rep_u = usize::try_from(*rep_levels_byte_len).unwrap_or(usize::MAX);
                let Some(sum) = def_u.checked_add(rep_u) else {
                    return Ok(None);
                };
                if sum > uncomp_len {
                    vortex_bail!(
                        "Parquet DataPageV2 level byte lengths ({sum}) exceed uncompressed_page_size ({uncomp_len})"
                    );
                }
                (sum, *is_compressed)
            }
            ParsedSubHeader::DataV1 { .. } | ParsedSubHeader::Dict { .. } => (0usize, true),
        };

        let buf = if matches!(compression, Compression::UNCOMPRESSED) || !can_decompress {
            vortex_ensure!(
                body.len() == uncomp_len,
                "Uncompressed Parquet page length {} != declared {uncomp_len}",
                body.len()
            );
            body
        } else {
            vortex_ensure!(
                prefix_len <= body.len() && prefix_len <= uncomp_len,
                "Invalid Parquet DataPageV2 level prefix {prefix_len}"
            );
            let decomp_target = uncomp_len - prefix_len;
            // `read_to_end`-based codecs (GZIP/BROTLI) probe EOF with `reserve(32)`, which would
            // double-reallocate and memcpy an exact-sized pooled buffer.
            let extra_slack = match compression {
                Compression::GZIP(_) | Compression::BROTLI(_) => 32usize,
                _ => 0usize,
            };
            // For DataPageV2 with a non-8-byte-aligned level prefix (e.g. `def_levels_byte_len == 4`),
            // prepend up to 7 alignment bytes before `prefix_len` and slice them off afterward so
            // `buf.slice(prefix_len..)` starts 8-byte aligned for zero-copy `PLAIN` decode!
            let max_pad = if prefix_len > 0 { 7usize } else { 0usize };
            let mut pooled = PageBufferPool::acquire(
                uncomp_len
                    .saturating_add(max_pad)
                    .saturating_add(extra_slack),
            );
            let out = pooled.as_mut_vec();
            let pad = if prefix_len > 0 {
                (8 - ((out.as_ptr() as usize + prefix_len) & 7)) & 7
            } else {
                0
            };
            if pad > 0 {
                out.extend_from_slice(&[0u8; 7][..pad]);
            }
            if prefix_len > 0 {
                out.extend_from_slice(&body[..prefix_len]);
            }
            if decomp_target > 0 {
                ThreadCodecPool::decompress(compression, &body[prefix_len..], out, decomp_target)?;
            }
            vortex_ensure!(
                out.len() == pad + uncomp_len,
                "Decompressed Parquet page size mismatch: {} != {uncomp_len}",
                out.len().saturating_sub(pad)
            );
            let bytes = pooled.into_bytes();
            if pad > 0 { bytes.slice(pad..) } else { bytes }
        };

        let page = match sub {
            ParsedSubHeader::DataV1 {
                num_values,
                encoding,
                def_level_encoding,
                rep_level_encoding,
            } => Page::DataPage {
                buf,
                num_values,
                encoding,
                def_level_encoding,
                rep_level_encoding,
                statistics: None,
            },
            ParsedSubHeader::DataV2 {
                num_values,
                num_nulls,
                num_rows,
                encoding,
                def_levels_byte_len,
                rep_levels_byte_len,
                is_compressed,
            } => Page::DataPageV2 {
                buf,
                num_values,
                encoding,
                num_nulls,
                num_rows,
                def_levels_byte_len,
                rep_levels_byte_len,
                is_compressed,
                statistics: None,
            },
            ParsedSubHeader::Dict {
                num_values,
                encoding,
                is_sorted,
            } => Page::DictionaryPage {
                buf,
                num_values,
                encoding,
                is_sorted,
            },
        };

        #[cfg(feature = "page-trace")]
        crate::page_trace::record(crate::page_trace::PageDecode::Indexed {
            offset,
            dictionary: page.is_dictionary_page(),
            stored_bytes: raw.len(),
            body_bytes: uncomp_len,
            codec_bytes: (can_decompress
                && uncomp_len > prefix_len
                && !matches!(compression, Compression::UNCOMPRESSED))
            .then_some(uncomp_len - prefix_len),
        });
        #[cfg(not(feature = "page-trace"))]
        let _ = offset;
        Ok(Some(page))
    }

    #[inline]
    const fn page_type_from_i32(v: i32) -> Option<PageType> {
        match v {
            0 => Some(PageType::DATA_PAGE),
            1 => Some(PageType::INDEX_PAGE),
            2 => Some(PageType::DICTIONARY_PAGE),
            3 => Some(PageType::DATA_PAGE_V2),
            _ => None,
        }
    }

    #[inline]
    #[allow(deprecated)]
    const fn encoding_from_i32(v: i32) -> Option<Encoding> {
        match v {
            0 => Some(Encoding::PLAIN),
            2 => Some(Encoding::PLAIN_DICTIONARY),
            3 => Some(Encoding::RLE),
            4 => Some(Encoding::BIT_PACKED),
            5 => Some(Encoding::DELTA_BINARY_PACKED),
            6 => Some(Encoding::DELTA_LENGTH_BYTE_ARRAY),
            7 => Some(Encoding::DELTA_BYTE_ARRAY),
            8 => Some(Encoding::RLE_DICTIONARY),
            9 => Some(Encoding::BYTE_STREAM_SPLIT),
            10 => Some(Encoding::ALP),
            _ => None,
        }
    }

    /// Reads the header of the page at the start of `bytes`.
    pub fn page_head(bytes: &[u8]) -> Option<PageHead> {
        let header = Self::parse_header(bytes)?;
        let values = match header.sub {
            ParsedSubHeader::DataV1 { num_values, .. }
            | ParsedSubHeader::DataV2 { num_values, .. } => Some(num_values),
            ParsedSubHeader::Dict { .. } => None,
        };
        Some(PageHead {
            len: header.page_len()?,
            uncompressed_len: header.uncomp_len,
            values,
            encoding: header.encoding(),
        })
    }

    /// Parses only the Thrift header of a single compressed page slice and returns its data-page
    /// encoding without decompressing the payload.
    pub fn parse_data_page_encoding(bytes: &[u8]) -> Option<Encoding> {
        let hdr = Self::parse_header(bytes)?;
        match hdr.sub {
            ParsedSubHeader::DataV1 { encoding, .. } | ParsedSubHeader::DataV2 { encoding, .. }
                if hdr.page_len() == Some(bytes.len()) =>
            {
                Some(encoding)
            }
            _ => None,
        }
    }

    /// A coalesced range contains whole pages. Decline on an unknown header
    /// or if its length disagrees with the offset index.
    pub(crate) fn pages_without_dictionary(mut bytes: &[u8], locations: &[PageLocation]) -> bool {
        for loc in locations {
            let Ok(len) = usize::try_from(loc.compressed_page_size) else {
                return false;
            };
            let Some((page, rest)) = bytes.split_at_checked(len) else {
                return false;
            };
            let Some(hdr) = Self::parse_header(page) else {
                return false;
            };
            let (ParsedSubHeader::DataV1 { encoding, .. }
            | ParsedSubHeader::DataV2 { encoding, .. }) = hdr.sub
            else {
                return false;
            };
            if hdr.page_len() != Some(len)
                || matches!(
                    encoding,
                    Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
                )
            {
                return false;
            }
            if rest.is_empty() {
                return true;
            }
            bytes = rest;
        }
        false
    }

    fn parse_header(bytes: &[u8]) -> Option<ParsedPageHeader> {
        let mut r = FastThriftReader::new(bytes);
        let mut crc = None;
        let mut page_type: Option<PageType> = None;
        let mut uncomp_sz: Option<i32> = None;
        let mut comp_sz: Option<i32> = None;
        let mut sub: Option<ParsedSubHeader> = None;
        let mut last_id = 0i16;

        loop {
            let (ft, id) = r.read_field_begin(last_id)?;
            if ft == 0 {
                break;
            }
            match (id, ft) {
                (1, 5) => page_type = Some(Self::page_type_from_i32(r.read_zigzag_i32()?)?),
                (2, 5) => uncomp_sz = Some(r.read_zigzag_i32()?),
                (3, 5) => comp_sz = Some(r.read_zigzag_i32()?),
                (4, 5) => crc = Some(r.read_zigzag_i32()?.cast_unsigned()),
                (4, _) | (6, _) => return None,
                (5, 12) => sub = Some(Self::parse_v1(&mut r)?),
                (7, 12) => sub = Some(Self::parse_dict(&mut r)?),
                (8, 12) => sub = Some(Self::parse_v2(&mut r)?),
                _ => r.skip_field(ft, 0)?,
            }
            last_id = id;
        }

        let pt = page_type?;
        let u_len = usize::try_from(uncomp_sz?).ok()?;
        let c_len = usize::try_from(comp_sz?).ok()?;
        let parsed = sub?;
        let matches_type = matches!(
            (pt, &parsed),
            (PageType::DATA_PAGE, ParsedSubHeader::DataV1 { .. })
                | (PageType::DATA_PAGE_V2, ParsedSubHeader::DataV2 { .. })
                | (PageType::DICTIONARY_PAGE, ParsedSubHeader::Dict { .. })
        );
        if !matches_type {
            return None;
        }
        Some(ParsedPageHeader {
            header_len: r.pos,
            uncomp_len: u_len,
            comp_len: c_len,
            sub: parsed,
            crc,
        })
    }

    fn parse_v1(r: &mut FastThriftReader<'_>) -> Option<ParsedSubHeader> {
        let mut num_values: Option<u32> = None;
        let mut enc: Option<Encoding> = None;
        let mut def_enc: Option<Encoding> = None;
        let mut rep_enc: Option<Encoding> = None;
        let mut last = 0i16;
        loop {
            let (ft, id) = r.read_field_begin(last)?;
            if ft == 0 {
                break;
            }
            match (id, ft) {
                (1, 5) => num_values = Some(u32::try_from(r.read_zigzag_i32()?).ok()?),
                (2, 5) => enc = Some(Self::encoding_from_i32(r.read_zigzag_i32()?)?),
                (3, 5) => def_enc = Some(Self::encoding_from_i32(r.read_zigzag_i32()?)?),
                (4, 5) => rep_enc = Some(Self::encoding_from_i32(r.read_zigzag_i32()?)?),
                _ => r.skip_field(ft, 1)?,
            }
            last = id;
        }
        Some(ParsedSubHeader::DataV1 {
            num_values: num_values?,
            encoding: enc?,
            def_level_encoding: def_enc?,
            rep_level_encoding: rep_enc?,
        })
    }

    fn parse_v2(r: &mut FastThriftReader<'_>) -> Option<ParsedSubHeader> {
        let mut num_values: Option<u32> = None;
        let mut num_nulls: Option<u32> = None;
        let mut num_rows: Option<u32> = None;
        let mut enc: Option<Encoding> = None;
        let mut def_len: Option<u32> = None;
        let mut rep_len: Option<u32> = None;
        let mut is_compressed = true;
        let mut last = 0i16;
        loop {
            let (ft, id) = r.read_field_begin(last)?;
            if ft == 0 {
                break;
            }
            match (id, ft) {
                (1, 5) => num_values = Some(u32::try_from(r.read_zigzag_i32()?).ok()?),
                (2, 5) => num_nulls = Some(u32::try_from(r.read_zigzag_i32()?).ok()?),
                (3, 5) => num_rows = Some(u32::try_from(r.read_zigzag_i32()?).ok()?),
                (4, 5) => enc = Some(Self::encoding_from_i32(r.read_zigzag_i32()?)?),
                (5, 5) => def_len = Some(u32::try_from(r.read_zigzag_i32()?).ok()?),
                (6, 5) => rep_len = Some(u32::try_from(r.read_zigzag_i32()?).ok()?),
                (7, 1) => is_compressed = true,
                (7, 2) => is_compressed = false,
                _ => r.skip_field(ft, 1)?,
            }
            last = id;
        }
        Some(ParsedSubHeader::DataV2 {
            num_values: num_values?,
            num_nulls: num_nulls?,
            num_rows: num_rows?,
            encoding: enc?,
            def_levels_byte_len: def_len?,
            rep_levels_byte_len: rep_len?,
            is_compressed,
        })
    }

    fn parse_dict(r: &mut FastThriftReader<'_>) -> Option<ParsedSubHeader> {
        let mut num_values: Option<u32> = None;
        let mut enc: Option<Encoding> = None;
        let mut is_sorted = false;
        let mut last = 0i16;
        loop {
            let (ft, id) = r.read_field_begin(last)?;
            if ft == 0 {
                break;
            }
            match (id, ft) {
                (1, 5) => num_values = Some(u32::try_from(r.read_zigzag_i32()?).ok()?),
                (2, 5) => enc = Some(Self::encoding_from_i32(r.read_zigzag_i32()?)?),
                (3, 1) => is_sorted = true,
                (3, 2) => is_sorted = false,
                _ => r.skip_field(ft, 1)?,
            }
            last = id;
        }
        Some(ParsedSubHeader::Dict {
            num_values: num_values?,
            encoding: enc?,
            is_sorted,
        })
    }
}

/// Decompressed Parquet pages shared across windows and probes of one row group.
#[derive(Debug, Default)]
pub struct SharedBoundaryPageCache(BoundaryPageCache<Page>);

impl SharedBoundaryPageCache {
    /// Creates an empty cache for one physical row group.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub(crate) fn get(&self, page_offset: u64, compressed_len: usize) -> Option<Page> {
        self.0.get((page_offset, compressed_len))
    }

    #[inline]
    pub(crate) fn insert(&self, page_offset: u64, compressed_len: usize, page: &Page) {
        // A V2 page may opt out of its chunk's codec. Its bytes can still
        // alias the full input transfer, which this cache cannot charge.
        if matches!(
            page,
            Page::DataPageV2 {
                is_compressed: false,
                ..
            }
        ) {
            return;
        }
        self.0
            .insert((page_offset, compressed_len), page, page.buffer().len());
    }
}

/// Clears thread-local Parquet page buffer pools on the calling thread.
pub fn trim_thread_local_page_caches() {
    PageBufferPool::trim_thread_local();
}
