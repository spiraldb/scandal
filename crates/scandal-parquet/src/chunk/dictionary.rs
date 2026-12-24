//! Separate data-page and dictionary-page leaves for fully encoded chunks.
use crate::metadata::ParquetRangeSlicer;
use crate::pages::decompress::{SharedBoundaryPageCache, SparseChunkReader};
use crate::pages::{PageRangePlanner, ParquetPageDecoder};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::schema::types::ColumnDescPtr;
use scandal::io::{FetchPriority, IoIntent, IoRequest, ObjectId};
use scandal::plan::{
    DecodeContext, LeafNode, ReadBuffers, RowSet, SeekGranularity, ShareId, SplitAdvice,
};
use std::ops::Range;
use std::sync::{Arc, OnceLock};
use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;

use super::{parquet_column_split_advice, slice_range_pairs_from_read_buffers};

/// `LeafNode` for `Plan::Dict::values`: reads **only** `[dictionary_page_offset .. data_page_offset)`
/// and decodes the Parquet dictionary page directly into a Vortex `ArrayRef` (zero data-page I/O, zero Arrow!).
#[derive(Debug)]
pub struct ParquetDictValuesLeaf {
    object_id: ObjectId,
    dict_range: Range<u64>,
    col_meta: Arc<ColumnChunkMetaData>,
    col_descr: ColumnDescPtr,
    value_dtype: DType,
    cached_values: OnceLock<ArrayRef>,
}

impl ParquetDictValuesLeaf {
    /// Constructs a `ParquetDictValuesLeaf` if `[dict_off .. data_off)` is valid within `file_len`.
    pub fn try_new(
        object_id: ObjectId,
        file_len: u64,
        _share_id: ShareId,
        col_meta: impl Into<Arc<ColumnChunkMetaData>>,
        col_descr: ColumnDescPtr,
        value_dtype: DType,
    ) -> Option<Self> {
        let col_meta = col_meta.into();
        let _ = PageRangePlanner::validate_chunk_bounds(&col_meta, file_len).ok()?;
        let dict_off = u64::try_from(col_meta.dictionary_page_offset()?).ok()?;
        let data_off = u64::try_from(col_meta.data_page_offset()).ok()?;
        if data_off <= dict_off || data_off > file_len {
            return None;
        }
        Some(Self {
            object_id,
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

    fn reads(
        &self,
        _rows: &RowSet,
        _buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        if self.cached_values.get().is_some() {
            return Ok(scandal::plan::ReadDiscovery::Complete);
        }
        let targets = ParquetRangeSlicer::build_targets(
            self.object_id,
            std::slice::from_ref(&self.dict_range),
        )?;
        for target in targets {
            out.push(IoRequest::new(
                target,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        _rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        if let Some(cached) = self.cached_values.get() {
            return Ok(cached.clone());
        }
        let dict_bytes = match bufs.slice_range(self.object_id, self.dict_range.clone()) {
            Some(bytes) => bytes,
            None => {
                let slices = slice_range_pairs_from_read_buffers(
                    self.object_id,
                    std::slice::from_ref(&self.dict_range),
                    bufs,
                )?;
                SparseChunkReader::from_slices(self.dict_range.end, &slices)?.slice_range(
                    self.dict_range.start,
                    usize::try_from(self.dict_range.end - self.dict_range.start)?,
                )?
            }
        };
        let decoded = ParquetPageDecoder::decode_dictionary_slice(
            &self.col_meta,
            &self.col_descr,
            &self.dict_range,
            dict_bytes,
            &self.value_dtype,
        )?;
        let _ = self.cached_values.set(decoded.clone());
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
    col_meta: Arc<ColumnChunkMetaData>,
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
        col_meta: impl Into<Arc<ColumnChunkMetaData>>,
        col_descr: ColumnDescPtr,
        page_locations: Option<Arc<[PageLocation]>>,
        nullable_codes: bool,
    ) -> Self {
        let col_meta = col_meta.into();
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
    pub(super) fn from_validated(
        object_id: ObjectId,
        file_len: u64,
        rg_rows: u64,
        window_range: Range<u64>,
        col_meta: Arc<ColumnChunkMetaData>,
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
            col_meta: Arc::clone(&self.col_meta),
            col_descr: Arc::clone(&self.col_descr),
            page_locations: self.page_locations.as_ref().map(Arc::clone),
            nullable_codes: self.nullable_codes,
            codes_dtype: self.codes_dtype.clone(),
            boundary_page_cache: self.boundary_page_cache.as_ref().map(Arc::clone),
        }))
    }

    fn reads(
        &self,
        rows: &RowSet,
        _buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        let ranges = self.planned_ranges(rows)?;
        let targets = ParquetRangeSlicer::build_targets(self.object_id, &ranges)?;
        for target in targets {
            out.push(IoRequest::new(
                target,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
        Ok(scandal::plan::ReadDiscovery::Complete)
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
