//! Range discovery and decoding for a flat column window.
use crate::metadata::ParquetRangeSlicer;
use crate::pages::decompress::{FastPageDecompressor, SharedBoundaryPageCache};
use crate::pages::{DecodedDictValues, PageRangePlanner};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoRequest, ObjectId, ReadBatchBuilder, ReadTarget,
};
use scandal::kernel::SortOrder;
use scandal::plan::{
    DecodeContext, KeySlice, LeafNode, ReadBuffers, ReadDiscovery, RowSet, SeekGranularity,
    SplitAdvice,
};
use std::ops::Range;
use std::sync::{Arc, OnceLock};
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::{
    ColumnState, ParquetColumnChunk, data_page_encodings, parquet_column_split_advice,
    slice_range_pairs_from_read_buffers, uses_dictionary,
};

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
            Arc::new(col_meta),
            col_descr,
            page_locations,
            dtype,
            false,
            Arc::new(ColumnState {
                values: shared_dict,
                ..Default::default()
            }),
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(super) fn from_validated(
        allocator: BufferAllocatorRef,
        object_id: ObjectId,
        file_len: u64,
        rg_rows: u64,
        window_range: Range<u64>,
        col_meta: Arc<ColumnChunkMetaData>,
        col_descr: ColumnDescPtr,
        page_locations: Option<Arc<[PageLocation]>>,
        dtype: DType,
        prefer_dict_array: bool,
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
            prefer_dict_array,
            state,
            boundary_page_cache: None,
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

    /// Computes exact `Alignment::none()` byte ranges required to decode `rows` (zero I/O, zero Arrow!).
    pub fn planned_ranges(&self, rows: &RowSet) -> VortexResult<Vec<Range<u64>>> {
        if rows.is_empty() || self.window_range.is_empty() {
            return Ok(Vec::new());
        }
        // Both the fast parser and parquet-rs publish a verified page. Without an OffsetIndex,
        // `ArrayReader` fallback still seeks from `col_meta.byte_range().0`.
        let include_dictionary = self.state.page.get().is_none() || self.page_locations.is_none();
        let bounds = PageRangePlanner::validate_chunk_bounds(&self.col_meta, self.file_len)?;
        let data_page_offset =
            u64::try_from(self.col_meta.data_page_offset()).unwrap_or(bounds.start);
        PageRangePlanner::plan_validated(
            bounds,
            data_page_offset,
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
        // the same transfer. Preserve independent keys for partial hits.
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
        // Header inspection requires a contiguous buffer. A split run can
        // cross a page boundary, so declare the prefix in the same wave and
        // leave stitching individual pages to SparseChunkReader.
        (prefix.end == first.offset.cast_unsigned()
            && data.first()?.start > prefix.end
            && ranges
                .iter()
                .all(|r| r.end - r.start <= crate::metadata::MAX_SINGLE_READ_BYTES))
        .then_some((prefix, data))
    }

    fn append_reads(&self, ranges: &[Range<u64>], out: &mut Vec<IoRequest>) -> VortexResult<()> {
        let targets = ParquetRangeSlicer::build_targets(self.object_id, ranges)?;
        out.extend(
            targets
                .into_iter()
                .map(|target| IoRequest::new(target, IoIntent::Fetch(FetchPriority::Normal))),
        );
        Ok(())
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
            col_meta: Arc::clone(&self.col_meta),
            col_descr: Arc::clone(&self.col_descr),
            page_locations: self.page_locations.as_ref().map(Arc::clone),
            dtype: self.dtype.clone(),
            prefer_dict_array: self.prefer_dict_array,
            state: Arc::clone(&self.state),
            boundary_page_cache: self.boundary_page_cache.as_ref().map(Arc::clone),
        }))
    }

    fn reads(
        &self,
        rows: &RowSet,
        buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery> {
        let ranges = self.scan_ranges(rows, buffers)?;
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
                    self.append_reads(data, out)?;
                    let len = prefix.end - prefix.start;
                    return Ok(ReadDiscovery::Conditional(ReadTarget::new(
                        self.object_id,
                        ByteRead::range(prefix.start, u32::try_from(len)?),
                    )));
                };
                let start =
                    locations.partition_point(|loc| loc.offset.cast_unsigned() < range.start);
                if !FastPageDecompressor::pages_without_dictionary(&bytes, &locations[start..]) {
                    self.append_reads(&ranges, out)?;
                    return Ok(ReadDiscovery::Complete);
                }
            }
            self.append_reads(data, out)?;
        } else {
            self.append_reads(&ranges, out)?;
        }
        Ok(ReadDiscovery::Complete)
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
        vortex_ensure!(
            self.col_descr.max_rep_level() == 0 && self.col_descr.max_def_level() <= 1,
            "ParquetColumnChunk handles flat columns (max_rep_level=0, max_def_level<=1); got rep={}, def={}",
            self.col_descr.max_rep_level(),
            self.col_descr.max_def_level()
        );
        crate::pages::array_reader::try_decode_flat_column_via_array_reader(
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
            self.prefer_dict_array,
            Some(Arc::clone(&self.state.page)),
            Some(Arc::clone(&self.state.values)),
            Some(Arc::clone(&self.state.vortex_dict)),
            self.boundary_page_cache.clone(),
        )?
        .ok_or_else(|| {
            vortex_err!(
                "Unsupported flat Parquet column ({:?}, {})",
                self.col_descr.physical_type(),
                self.dtype
            )
        })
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
