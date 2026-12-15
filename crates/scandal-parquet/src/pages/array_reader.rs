//! Zero-syscall `parquet::arrow::array_reader` (`ArrayReaderBuilder` / `RowGroups`) adapter for
//! flat materialized Parquet column decoding.
//!
//! Backed by [`SparseChunkReader`], `FastPageDecompressor` (`ThreadCodecPool` + `PageBufferPool`),
//! and `DecompressedPageCache`, so `parquet-rs` `ArrayReader`s reuse 1 `ZSTD_DCtx` per worker
//! thread, skip untouched pages without decompression (`supports_deferred_dictionary`), share
//! RowGroup dictionary pages across intra-RowGroup page windows, and zero-copy convert Arrow
//! `StringViewArray` / `BinaryViewArray` / `PrimitiveArray` / `Decimal*Array` / `BooleanArray` into
//! Vortex `ArrayRef`.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::{Array, BooleanArray};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, Buffer as ArrowBuffer};
use arrow_schema::{DataType as ArrowDataType, TimeUnit as ArrowTimeUnit};
use bytes::Bytes;
use parquet::arrow::array_reader::{
    ArrayReader, PrimitiveArrayReader, RowGroups, make_byte_array_dictionary_reader,
    make_byte_view_array_reader, make_fixed_len_byte_array_reader,
};
use parquet::basic::Type as PhysicalType;
use parquet::column::page::{Page, PageIterator, PageMetadata, PageReader};
use parquet::data_type::{BoolType, DoubleType, FloatType, Int32Type, Int64Type, Int96Type};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{
    ColumnChunkMetaData, FileMetaData, ParquetMetaData, RowGroupMetaData,
};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::schema::types::{ColumnDescPtr, SchemaDescriptor, Type as SchemaType};
use vortex_array::arrays::{ExtensionArray, PrimitiveArray, VarBinArray};
use vortex_array::dtype::{DType, DecimalType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::convert::from_arrow_dyn;
use vortex_buffer::{Alignment, Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_temporal::datetime::{AnyTemporal, TemporalMetadata, TimeUnit as VortexTimeUnit};

use scandal::plan::RowSet;

use super::decompress::{
    FastPageDecompressor, PageRangePlanner, PageStream, SharedBoundaryPageCache, SparseChunkReader,
    row_set_overlaps_range, should_cache_boundary_page,
};

/// Single-column `PageReader` backed by [`SparseChunkReader`], `FastPageDecompressor`
/// (`ThreadCodecPool` + `PageBufferPool`), and `SharedBoundaryPageCache`.
///
/// Shared by both flat [`SingleColumnRowGroup`] and nested `shredded_pack::SparseRowGroup`.
pub(crate) enum PooledColumnPageReader {
    Indexed {
        reader: Arc<SparseChunkReader>,
        col_meta: Box<ColumnChunkMetaData>,
        #[allow(dead_code)]
        file_len: u64,
        rg_rows: u64,
        locations: Vec<PageLocation>,
        dict_range: Option<Range<u64>>,
        dict_pending: bool,
        dict_deferred: bool,
        shared_dict_page: Option<Arc<OnceLock<Page>>>,
        fast_dict_ok: Option<Arc<AtomicBool>>,
        next_page_idx: usize,
        first_needed_row: u64,
        last_needed_row: u64,
        window_range: Range<u64>,
        is_flat: bool,
        cache_all_pages: bool,
        boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
    },
    Sequential {
        reader: SerializedPageReader<SparseChunkReader>,
    },
}

impl PooledColumnPageReader {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        reader: Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        #[allow(dead_code)] file_len: u64,
        rg_rows: u64,
        sound_locs: Option<&[PageLocation]>,
        start_page_idx: usize,
        first_needed_row: u64,
        last_needed_row: u64,
        shared_dict_page: Option<Arc<OnceLock<Page>>>,
        fast_dict_ok: Option<Arc<AtomicBool>>,
        is_flat: bool,
        cache_all_pages: bool,
        boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
    ) -> ParquetResult<Self> {
        Self::try_new_with_window(
            reader,
            col_meta,
            file_len,
            rg_rows,
            sound_locs,
            start_page_idx,
            first_needed_row,
            last_needed_row,
            0..rg_rows,
            shared_dict_page,
            fast_dict_ok,
            is_flat,
            cache_all_pages,
            boundary_page_cache,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn try_new_with_window(
        reader: Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        #[allow(dead_code)] file_len: u64,
        rg_rows: u64,
        sound_locs: Option<&[PageLocation]>,
        start_page_idx: usize,
        first_needed_row: u64,
        last_needed_row: u64,
        window_range: Range<u64>,
        shared_dict_page: Option<Arc<OnceLock<Page>>>,
        fast_dict_ok: Option<Arc<AtomicBool>>,
        is_flat: bool,
        cache_all_pages: bool,
        boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
    ) -> ParquetResult<Self> {
        if let Some(locs) = sound_locs {
            let first_data_off = u64::try_from(locs[0].offset)
                .map_err(|e| ParquetError::General(format!("Invalid first page offset: {e}")))?;
            let dict_range = col_meta
                .dictionary_page_offset()
                .filter(|&d| d >= 0)
                .and_then(|d| u64::try_from(d).ok())
                .filter(|&d| d < first_data_off)
                .map(|d| d..first_data_off)
                .or_else(|| {
                    let chunk_start = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)
                        .ok()?
                        .start;
                    (chunk_start < first_data_off).then_some(chunk_start..first_data_off)
                });
            let has_cached_dict = shared_dict_page.as_ref().is_some_and(|c| c.get().is_some());
            let dict_pending = dict_range.is_some() || has_cached_dict;
            Ok(Self::Indexed {
                reader,
                col_meta: Box::new(col_meta.clone()),
                file_len,
                rg_rows,
                locations: locs.to_vec(),
                dict_range,
                dict_pending,
                dict_deferred: false,
                shared_dict_page,
                fast_dict_ok,
                next_page_idx: start_page_idx,
                first_needed_row,
                last_needed_row,
                window_range,
                is_flat,
                cache_all_pages,
                boundary_page_cache,
            })
        } else {
            let total_rows = usize::try_from(rg_rows)
                .map_err(|e| ParquetError::General(format!("RowGroup row count overflow: {e}")))?;
            let seq = SerializedPageReader::new(reader, col_meta, total_rows, None)?;
            Ok(Self::Sequential { reader: seq })
        }
    }

    fn resolve_dict_page(
        reader: &Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        rg_rows: u64,
        first_loc: &PageLocation,
        dict_range: Option<&Range<u64>>,
        shared_dict_page: Option<&Arc<OnceLock<Page>>>,
        fast_dict_ok: Option<&Arc<AtomicBool>>,
    ) -> ParquetResult<Page> {
        if let Some(cell) = shared_dict_page
            && let Some(cached) = cell.get()
        {
            return Ok(cached.clone());
        }
        if let Some(dr) = dict_range {
            let dict_len = usize::try_from(dr.end.saturating_sub(dr.start))
                .map_err(|e| ParquetError::General(format!("Dict length overflow: {e}")))?;
            if let Ok(raw_dict) = reader.slice_range(dr.start, dict_len)
                && let Some(page) =
                    FastPageDecompressor::try_decode_page(&raw_dict, dr.start, col_meta)
                        .map_err(|e| ParquetError::General(e.to_string()))?
                && page.is_dictionary_page()
            {
                if let Some(cell) = shared_dict_page {
                    let _ = cell.set(page.clone());
                    if let Some(flag) = fast_dict_ok {
                        flag.store(true, Ordering::Release);
                    }
                }
                return Ok(page);
            }
        }
        let page = PageStream::decode_dictionary_only(
            Arc::clone(reader),
            col_meta,
            rg_rows,
            first_loc.clone(),
        )
        .map_err(|e| ParquetError::General(e.to_string()))?
        .ok_or_else(|| ParquetError::General("Missing Parquet dictionary page".into()))?;
        if let Some(cell) = shared_dict_page {
            let _ = cell.set(page.clone());
        }
        Ok(page)
    }

    fn decode_indexed_data_page(
        reader: &Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        rg_rows: u64,
        loc: &PageLocation,
        cache_page: bool,
        boundary_page_cache: Option<&SharedBoundaryPageCache>,
    ) -> ParquetResult<Page> {
        let off = u64::try_from(loc.offset)
            .map_err(|e| ParquetError::General(format!("Invalid page offset: {e}")))?;
        let len = usize::try_from(loc.compressed_page_size)
            .map_err(|e| ParquetError::General(format!("Invalid compressed_page_size: {e}")))?;
        let raw = reader
            .slice_range(off, len)
            .map_err(|e| ParquetError::General(e.to_string()))?;

        if cache_page
            && let Some(cache) = boundary_page_cache
            && let Some(cached) = cache.get(off, len)
        {
            return Ok(cached);
        }
        if let Some(page) = FastPageDecompressor::try_decode_page(&raw, off, col_meta)
            .map_err(|e| ParquetError::General(e.to_string()))?
        {
            if cache_page && let Some(cache) = boundary_page_cache {
                cache.insert(off, len, &page);
            }
            return Ok(page);
        }

        let mut stream = PageStream::try_new(
            Arc::clone(reader),
            col_meta,
            rg_rows,
            Some(vec![loc.clone()]),
        )
        .map_err(|e| ParquetError::General(e.to_string()))?;
        if let Some(peek) = stream
            .peek_next()
            .map_err(|e| ParquetError::General(e.to_string()))?
            && peek.is_dictionary
        {
            stream
                .skip_next()
                .map_err(|e| ParquetError::General(e.to_string()))?;
        }
        let page = stream
            .next_page()
            .map_err(|e| ParquetError::General(e.to_string()))?
            .ok_or_else(|| ParquetError::EOF(format!("Unexpected EOF at page offset {off}")))?;
        if cache_page && let Some(cache) = boundary_page_cache {
            cache.insert(off, len, &page);
        }
        Ok(page)
    }
}

impl Iterator for PooledColumnPageReader {
    type Item = ParquetResult<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

impl PageReader for PooledColumnPageReader {
    fn get_next_page(&mut self) -> ParquetResult<Option<Page>> {
        match self {
            Self::Indexed {
                reader,
                col_meta,
                file_len: _,
                rg_rows,
                locations,
                dict_range,
                dict_pending,
                shared_dict_page,
                fast_dict_ok,
                next_page_idx,
                first_needed_row,
                last_needed_row,
                window_range,
                cache_all_pages,
                boundary_page_cache,
                ..
            } => {
                if *dict_pending {
                    *dict_pending = false;
                    match Self::resolve_dict_page(
                        reader,
                        col_meta,
                        *rg_rows,
                        &locations[0],
                        dict_range.as_ref(),
                        shared_dict_page.as_ref(),
                        fast_dict_ok.as_ref(),
                    ) {
                        Ok(page) => return Ok(Some(page)),
                        Err(_) if col_meta.dictionary_page_offset().is_none() => {
                            let total_rows = usize::try_from(*rg_rows).map_err(|e| {
                                ParquetError::General(format!("RowGroup row count overflow: {e}"))
                            })?;
                            let seq = SerializedPageReader::new(
                                Arc::clone(reader),
                                col_meta,
                                total_rows,
                                None,
                            )?;
                            *self = Self::Sequential { reader: seq };
                            return self.get_next_page();
                        }
                        Err(err) => return Err(err),
                    }
                }
                if *next_page_idx >= locations.len() {
                    return Ok(None);
                }
                let idx = *next_page_idx;
                let loc = &locations[idx];
                let page_start = u64::try_from(loc.first_row_index).unwrap_or(0);
                if page_start >= *last_needed_row {
                    return Ok(None);
                }
                let page_end = locations
                    .get(idx + 1)
                    .and_then(|n| u64::try_from(n.first_row_index).ok())
                    .unwrap_or(*rg_rows);
                *next_page_idx += 1;
                let should_cache = !matches!(
                    col_meta.compression(),
                    parquet::basic::Compression::UNCOMPRESSED
                ) && (*cache_all_pages
                    || should_cache_boundary_page(
                        page_start,
                        page_end,
                        *rg_rows,
                        window_range,
                        Some((*first_needed_row, *last_needed_row)),
                    ));
                let page = Self::decode_indexed_data_page(
                    reader,
                    col_meta,
                    *rg_rows,
                    loc,
                    should_cache,
                    boundary_page_cache.as_deref(),
                )?;
                Ok(Some(page))
            }
            Self::Sequential { reader } => reader
                .get_next_page()
                .inspect(crate::pages::observe_fallback),
        }
    }

    fn peek_next_page(&mut self) -> ParquetResult<Option<PageMetadata>> {
        match self {
            Self::Indexed {
                rg_rows,
                locations,
                dict_pending,
                next_page_idx,
                is_flat,
                ..
            } => {
                if *dict_pending {
                    return Ok(Some(PageMetadata {
                        num_rows: None,
                        num_levels: None,
                        is_dict: true,
                    }));
                }
                let Some(loc) = locations.get(*next_page_idx) else {
                    return Ok(None);
                };
                let start = usize::try_from(loc.first_row_index).unwrap_or(0);
                let end = locations
                    .get(*next_page_idx + 1)
                    .and_then(|n| usize::try_from(n.first_row_index).ok())
                    .unwrap_or_else(|| usize::try_from(*rg_rows).unwrap_or(0));
                let n = end.saturating_sub(start);
                Ok(Some(PageMetadata {
                    num_rows: Some(n),
                    num_levels: (*is_flat).then_some(n),
                    is_dict: false,
                }))
            }
            Self::Sequential { reader } => reader.peek_next_page(),
        }
    }

    fn skip_next_page(&mut self) -> ParquetResult<()> {
        match self {
            Self::Indexed {
                locations,
                dict_pending,
                dict_deferred,
                next_page_idx,
                ..
            } => {
                if *dict_pending {
                    *dict_pending = false;
                    *dict_deferred = true;
                    return Ok(());
                }
                if *next_page_idx < locations.len() {
                    *next_page_idx += 1;
                }
                Ok(())
            }
            Self::Sequential { reader } => reader.skip_next_page(),
        }
    }

    fn supports_deferred_dictionary(&self) -> bool {
        match self {
            Self::Indexed {
                dict_pending,
                dict_deferred,
                ..
            } => *dict_pending || *dict_deferred,
            Self::Sequential { reader } => reader.supports_deferred_dictionary(),
        }
    }

    fn take_deferred_dictionary(&mut self) -> ParquetResult<Option<Page>> {
        match self {
            Self::Indexed {
                reader,
                col_meta,
                rg_rows,
                locations,
                dict_range,
                dict_deferred,
                shared_dict_page,
                fast_dict_ok,
                ..
            } => {
                if !*dict_deferred {
                    return Ok(None);
                }
                *dict_deferred = false;
                let page = Self::resolve_dict_page(
                    reader,
                    col_meta,
                    *rg_rows,
                    &locations[0],
                    dict_range.as_ref(),
                    shared_dict_page.as_ref(),
                    fast_dict_ok.as_ref(),
                )?;
                Ok(Some(page))
            }
            Self::Sequential { reader } => reader
                .take_deferred_dictionary()
                .inspect(crate::pages::observe_fallback),
        }
    }

    fn at_record_boundary(&mut self) -> ParquetResult<bool> {
        match self {
            Self::Indexed { .. } => Ok(true),
            Self::Sequential { reader } => reader.at_record_boundary(),
        }
    }
}

pub(crate) struct SingleChunkPageIterator {
    pub(crate) reader: Option<Box<dyn PageReader>>,
}

impl Iterator for SingleChunkPageIterator {
    type Item = ParquetResult<Box<dyn PageReader>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.take().map(Ok)
    }
}

impl PageIterator for SingleChunkPageIterator {}

/// Zero-syscall single-column [`RowGroups`] implementation backed by [`SparseChunkReader`] +
/// [`PooledColumnPageReader`] (`ThreadCodecPool` + `PageBufferPool` + `DecompressedPageCache`).
pub(crate) struct SingleColumnRowGroup<'a> {
    reader: Arc<SparseChunkReader>,
    col_meta: &'a ColumnChunkMetaData,
    file_len: u64,
    rg_rows: u64,
    sound_locs: Option<&'a [PageLocation]>,
    start_page_idx: usize,
    first_needed_row: u64,
    last_needed_row: u64,
    window_range: Range<u64>,
    shared_dict_page: Option<Arc<OnceLock<Page>>>,
    fast_dict_ok: Option<Arc<AtomicBool>>,
    synthetic_meta: Arc<ParquetMetaData>,
    boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
}

impl<'a> SingleColumnRowGroup<'a> {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        reader: Arc<SparseChunkReader>,
        col_meta: &'a ColumnChunkMetaData,
        descr: &ColumnDescPtr,
        #[allow(dead_code)] file_len: u64,
        rg_rows: u64,
        sound_locs: Option<&'a [PageLocation]>,
        start_page_idx: usize,
        first_needed_row: u64,
        last_needed_row: u64,
        window_range: Range<u64>,
        shared_dict_page: Option<Arc<OnceLock<Page>>>,
        fast_dict_ok: Option<Arc<AtomicBool>>,
        cached_meta: Option<&OnceLock<Arc<ParquetMetaData>>>,
        boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
    ) -> VortexResult<Self> {
        let synthetic_meta = if let Some(slot) = cached_meta {
            if let Some(meta) = slot.get() {
                Arc::clone(meta)
            } else {
                let meta = Arc::new(Self::build_synthetic_meta(descr, rg_rows)?);
                let _ = slot.set(Arc::clone(&meta));
                meta
            }
        } else {
            Arc::new(Self::build_synthetic_meta(descr, rg_rows)?)
        };
        Ok(Self {
            reader,
            col_meta,
            file_len,
            rg_rows,
            sound_locs,
            start_page_idx,
            first_needed_row,
            last_needed_row,
            window_range,
            shared_dict_page,
            fast_dict_ok,
            synthetic_meta,
            boundary_page_cache,
        })
    }

    fn build_synthetic_meta(descr: &ColumnDescPtr, rg_rows: u64) -> VortexResult<ParquetMetaData> {
        let root = SchemaType::group_type_builder("schema")
            .with_fields(vec![descr.self_type_ptr()])
            .build()
            .map_err(|e| vortex_err!("Failed to build single-column Parquet schema: {e}"))?;
        let schema_descr = Arc::new(SchemaDescriptor::new(Arc::new(root)));
        let file_meta = FileMetaData::new(
            1,
            i64::try_from(rg_rows).unwrap_or(0),
            None,
            None,
            schema_descr,
            None,
        );
        Ok(ParquetMetaData::new(file_meta, Vec::new()))
    }
}

impl RowGroups for SingleColumnRowGroup<'_> {
    fn num_rows(&self) -> usize {
        usize::try_from(self.rg_rows).unwrap_or(0)
    }

    fn column_chunks(&self, i: usize) -> ParquetResult<Box<dyn PageIterator>> {
        if i != 0 {
            return Err(ParquetError::General(format!(
                "SingleColumnRowGroup only holds column 0, requested {i}"
            )));
        }
        let page_reader = PooledColumnPageReader::try_new_with_window(
            Arc::clone(&self.reader),
            self.col_meta,
            self.file_len,
            self.rg_rows,
            self.sound_locs,
            self.start_page_idx,
            self.first_needed_row,
            self.last_needed_row,
            self.window_range.clone(),
            self.shared_dict_page.clone(),
            self.fast_dict_ok.clone(),
            true,
            false,
            self.boundary_page_cache.as_ref().map(Arc::clone),
        )?;
        Ok(Box::new(SingleChunkPageIterator {
            reader: Some(Box::new(page_reader)),
        }))
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(std::iter::empty())
    }

    fn metadata(&self) -> &ParquetMetaData {
        &self.synthetic_meta
    }
}

/// Maps `(descr, dtype, eager_dict)` to the optimal Arrow target `DataType` for `ArrayReader`:
/// - `BYTE_ARRAY` -> `Utf8View` / `BinaryView` (`eager_dict = true`) or `Dictionary(Int32, BinaryView)`
/// - `Decimal` -> `Decimal32` / `Decimal64` / `Decimal128` / `Decimal256` matching Vortex's `canonical_values_type()`!
/// - `FIXED_LEN_BYTE_ARRAY(N)` -> `FixedSizeBinary(N)`
/// - `INT96` -> `Timestamp(Nanosecond, None)`
fn target_arrow_type_for_flat_column(
    descr: &ColumnDescPtr,
    dtype: &DType,
    eager_dict: bool,
    has_dictionary: bool,
) -> Option<ArrowDataType> {
    let phys = descr.physical_type();
    if let DType::Extension(ext) = dtype {
        if let Some(temporal) = ext.metadata_opt::<AnyTemporal>() {
            return match temporal {
                TemporalMetadata::Date(VortexTimeUnit::Days) => Some(ArrowDataType::Date32),
                TemporalMetadata::Date(VortexTimeUnit::Milliseconds) => Some(ArrowDataType::Date64),
                TemporalMetadata::Time(VortexTimeUnit::Seconds) => {
                    Some(ArrowDataType::Time32(ArrowTimeUnit::Second))
                }
                TemporalMetadata::Time(VortexTimeUnit::Milliseconds) => {
                    Some(ArrowDataType::Time32(ArrowTimeUnit::Millisecond))
                }
                TemporalMetadata::Time(VortexTimeUnit::Microseconds) => {
                    Some(ArrowDataType::Time64(ArrowTimeUnit::Microsecond))
                }
                TemporalMetadata::Time(VortexTimeUnit::Nanoseconds) => {
                    Some(ArrowDataType::Time64(ArrowTimeUnit::Nanosecond))
                }
                TemporalMetadata::Timestamp(unit, tz) => {
                    let au = match unit {
                        VortexTimeUnit::Seconds => ArrowTimeUnit::Second,
                        VortexTimeUnit::Milliseconds => ArrowTimeUnit::Millisecond,
                        VortexTimeUnit::Microseconds => ArrowTimeUnit::Microsecond,
                        VortexTimeUnit::Nanoseconds => ArrowTimeUnit::Nanosecond,
                        VortexTimeUnit::Days => return None,
                    };
                    Some(ArrowDataType::Timestamp(au, tz.clone()))
                }
                TemporalMetadata::Duration(unit) => {
                    let au = match unit {
                        VortexTimeUnit::Seconds => ArrowTimeUnit::Second,
                        VortexTimeUnit::Milliseconds => ArrowTimeUnit::Millisecond,
                        VortexTimeUnit::Microseconds => ArrowTimeUnit::Microsecond,
                        VortexTimeUnit::Nanoseconds => ArrowTimeUnit::Nanosecond,
                        VortexTimeUnit::Days => return None,
                    };
                    Some(ArrowDataType::Duration(au))
                }
                _ => None,
            };
        }
        return target_arrow_type_for_flat_column(
            descr,
            ext.storage_dtype(),
            eager_dict,
            has_dictionary,
        );
    }

    match dtype {
        DType::Bool(_) => Some(ArrowDataType::Boolean),
        DType::Primitive(p, _) => {
            if phys == PhysicalType::INT96 && *p == PType::I64 {
                return Some(ArrowDataType::Timestamp(ArrowTimeUnit::Nanosecond, None));
            }
            match p {
                PType::I32 => Some(ArrowDataType::Int32),
                PType::U32 => Some(ArrowDataType::UInt32),
                PType::I64 => Some(ArrowDataType::Int64),
                PType::U64 => Some(ArrowDataType::UInt64),
                PType::F32 => Some(ArrowDataType::Float32),
                PType::F64 => Some(ArrowDataType::Float64),
                PType::I8 | PType::I16 | PType::U8 | PType::U16 if phys == PhysicalType::INT32 => {
                    Some(ArrowDataType::Int32)
                }
                PType::I8 | PType::I16 | PType::U8 | PType::U16 | PType::F16 => None,
            }
        }
        DType::Decimal(dec_dt, _) => {
            let p = dec_dt.precision();
            let s = dec_dt.scale();
            match dec_dt.canonical_values_type() {
                DecimalType::I8 | DecimalType::I16 => {
                    if phys == PhysicalType::INT64 {
                        Some(ArrowDataType::Decimal64(p, s))
                    } else {
                        Some(ArrowDataType::Decimal32(p, s))
                    }
                }
                DecimalType::I32 => {
                    if phys == PhysicalType::INT64 {
                        Some(ArrowDataType::Decimal64(p, s))
                    } else {
                        Some(ArrowDataType::Decimal32(p, s))
                    }
                }
                DecimalType::I64 => Some(ArrowDataType::Decimal64(p, s)),
                DecimalType::I128 => Some(ArrowDataType::Decimal128(p, s)),
                DecimalType::I256 => Some(ArrowDataType::Decimal256(p, s)),
            }
        }
        DType::Utf8(_) => {
            if !eager_dict && has_dictionary {
                // `ParquetPageDecoder::decode_column` (`eager_dict = false`) preserves Vortex
                // `DictArray` with deferred UTF-8 validation on unreferenced dictionary entries.
                return None;
            }
            Some(ArrowDataType::Utf8View)
        }
        DType::Binary(_) => match phys {
            PhysicalType::BYTE_ARRAY => {
                if !eager_dict && has_dictionary {
                    Some(ArrowDataType::Dictionary(
                        Box::new(ArrowDataType::Int32),
                        Box::new(ArrowDataType::BinaryView),
                    ))
                } else {
                    Some(ArrowDataType::BinaryView)
                }
            }
            PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                Some(ArrowDataType::FixedSizeBinary(descr.type_length()))
            }
            _ => None,
        },
        DType::FixedSizeList(elem, list_size, _)
            if phys == PhysicalType::FIXED_LEN_BYTE_ARRAY
                && matches!(elem.as_ref(), DType::Primitive(PType::U8, _))
                && i32::try_from(*list_size).ok() == Some(descr.type_length()) =>
        {
            Some(ArrowDataType::FixedSizeBinary(descr.type_length()))
        }
        _ => None,
    }
}

/// Converts a decoded Arrow `ArrayRef` from `ArrayReader` into a Vortex `ArrayRef` matching `dtype`
/// with zero-copy buffer sharing!
fn convert_arrow_to_vortex(
    arrow_arr: arrow_array::ArrayRef,
    descr: &ColumnDescPtr,
    dtype: &DType,
) -> VortexResult<ArrayRef> {
    let nullable = dtype.is_nullable();

    if let DType::Extension(ext) = dtype {
        if ext.metadata_opt::<AnyTemporal>().is_some() {
            return from_arrow_dyn(arrow_arr.as_ref(), nullable);
        }
        let storage = convert_arrow_to_vortex(arrow_arr, descr, ext.storage_dtype())?;
        return Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array());
    }

    match dtype {
        DType::Primitive(ptype @ (PType::I8 | PType::I16 | PType::U8 | PType::U16), _)
            if arrow_arr.data_type() == &ArrowDataType::Int32 =>
        {
            let i32_arr = arrow_arr.as_primitive::<arrow_array::types::Int32Type>();
            let validity = vortex_arrow::convert::nulls(i32_arr.nulls(), nullable)?;
            return narrow_arrow_i32_checked(i32_arr, *ptype, validity);
        }
        DType::Primitive(PType::I64, _) if descr.physical_type() == PhysicalType::INT96 => {
            let ts = arrow_arr.as_primitive::<arrow_array::types::TimestampNanosecondType>();
            let buf = Buffer::<i64>::from_arrow_scalar_buffer(ts.values().clone());
            let validity = vortex_arrow::convert::nulls(ts.nulls(), nullable)?;
            return Ok(PrimitiveArray::new(buf, validity).into_array());
        }
        DType::Binary(_) if matches!(arrow_arr.data_type(), ArrowDataType::FixedSizeBinary(_)) => {
            let fsb = arrow_arr.as_fixed_size_binary();
            return fixed_size_binary_to_varbin(fsb, nullable);
        }
        DType::FixedSizeList(elem, list_size, _)
            if matches!(elem.as_ref(), DType::Primitive(PType::U8, _))
                && matches!(arrow_arr.data_type(), ArrowDataType::FixedSizeBinary(_)) =>
        {
            let fsb = arrow_arr.as_fixed_size_binary();
            let validity = vortex_arrow::convert::nulls(fsb.nulls(), nullable)?;
            let byte_buf =
                ByteBuffer::from_arrow_buffer(fsb.values().clone(), Alignment::of::<u8>());
            let u8_arr =
                PrimitiveArray::from_byte_buffer(byte_buf, PType::U8, Validity::NonNullable)
                    .into_array();
            return Ok(vortex_array::arrays::FixedSizeListArray::try_new(
                u8_arr,
                *list_size,
                validity,
                fsb.len(),
            )?
            .into_array());
        }
        _ => {}
    }

    from_arrow_dyn(arrow_arr.as_ref(), nullable)
}

fn narrow_arrow_i32_checked(
    i32_arr: &arrow_array::Int32Array,
    ptype: PType,
    validity: Validity,
) -> VortexResult<ArrayRef> {
    let vals = i32_arr.values();
    let nulls = i32_arr.nulls();
    macro_rules! checked_narrow {
        ($ty:ty, $conv:expr) => {{
            let mut out = BufferMut::<$ty>::with_capacity(vals.len());
            if let Some(nb) = nulls
                && nb.null_count() > 0
            {
                for (idx, &v) in vals.iter().enumerate() {
                    if nb.is_valid(idx) {
                        out.push($conv(v)?);
                    } else {
                        out.push(0);
                    }
                }
            } else {
                for &v in vals.iter() {
                    out.push($conv(v)?);
                }
            }
            Ok(PrimitiveArray::new(out.freeze(), validity).into_array())
        }};
    }
    match ptype {
        PType::I8 => checked_narrow!(i8, |v: i32| {
            i8::try_from(v).map_err(|_| vortex_err!("INT32 value {v} exceeds I8 range"))
        }),
        PType::I16 => checked_narrow!(i16, |v: i32| {
            i16::try_from(v).map_err(|_| vortex_err!("INT32 value {v} exceeds I16 range"))
        }),
        PType::U8 => checked_narrow!(u8, |v: i32| {
            u8::try_from(u32::from_ne_bytes(v.to_ne_bytes()))
                .map_err(|_| vortex_err!("INT32 value {v} exceeds U8 range"))
        }),
        PType::U16 => checked_narrow!(u16, |v: i32| {
            u16::try_from(u32::from_ne_bytes(v.to_ne_bytes()))
                .map_err(|_| vortex_err!("INT32 value {v} exceeds U16 range"))
        }),
        other => vortex_bail!("Unexpected narrow target PType {other}"),
    }
}

pub(crate) fn fixed_size_binary_to_varbin(
    fsb: &arrow_array::FixedSizeBinaryArray,
    nullable: bool,
) -> VortexResult<ArrayRef> {
    let len = fsb.len();
    let width = usize::try_from(fsb.value_length())
        .map_err(|e| vortex_err!("Invalid FixedSizeBinary length: {e}"))?;
    let validity = vortex_arrow::convert::nulls(fsb.nulls(), nullable)?;
    let bin_dt = DType::Binary(if nullable {
        Nullability::Nullable
    } else {
        Nullability::NonNullable
    });
    let total_bytes = len.saturating_mul(width);
    let offsets_arr = if let Ok(w_i32) = i32::try_from(width)
        && i32::try_from(total_bytes).is_ok()
    {
        let mut offsets = BufferMut::<i32>::with_capacity(len + 1);
        let mut cur = 0i32;
        offsets.push(0);
        for _ in 0..len {
            cur += w_i32;
            offsets.push(cur);
        }
        PrimitiveArray::new(offsets.freeze(), Validity::NonNullable).into_array()
    } else {
        let w_i64 =
            i64::try_from(width).map_err(|e| vortex_err!("FixedSizeBinary width overflow: {e}"))?;
        let mut offsets = BufferMut::<i64>::with_capacity(len + 1);
        let mut cur = 0i64;
        offsets.push(0);
        for _ in 0..len {
            cur += w_i64;
            offsets.push(cur);
        }
        PrimitiveArray::new(offsets.freeze(), Validity::NonNullable).into_array()
    };
    let bytes = ByteBuffer::from_arrow_buffer(
        fsb.values().slice_with_length(0, total_bytes),
        Alignment::of::<u8>(),
    );
    // SAFETY: `bytes` has `len * width` bytes (Arrow FixedSizeBinary pads null slots to `width`),
    // `offsets_arr` has `len + 1` monotonically non-decreasing offsets `0, w, ..., len*w`,
    // and `validity` matches `bin_dt` nullability.
    Ok(unsafe { VarBinArray::new_unchecked(offsets_arr, bytes, bin_dt, validity) }.into_array())
}

/// Decodes `rows` of a flat Parquet column chunk via `parquet::arrow::array_reader` over
/// [`SingleColumnRowGroup`], returning `Ok(Some(array))` when supported or `Ok(None)` to defer to
/// custom deferred-UTF8 dictionary paths.
#[expect(clippy::too_many_arguments)]
pub(crate) fn try_decode_flat_column_via_array_reader(
    col_meta: &ColumnChunkMetaData,
    descr: &ColumnDescPtr,
    dtype: &DType,
    file_len: u64,
    rg_rows: u64,
    locations: Option<&[PageLocation]>,
    window_range: &Range<u64>,
    rows: &RowSet,
    slices: &[(Range<u64>, Bytes)],
    eager_dict: bool,
    shared_dict_page: Option<Arc<OnceLock<Page>>>,
    fast_dict_ok: Option<Arc<AtomicBool>>,
    cached_meta: Option<&OnceLock<Arc<ParquetMetaData>>>,
    boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
) -> VortexResult<Option<ArrayRef>> {
    if descr.max_rep_level() != 0 || descr.max_def_level() > 1 {
        return Ok(None);
    }
    let has_dict = col_meta.dictionary_page_offset().is_some();
    let Some(arrow_target) = target_arrow_type_for_flat_column(descr, dtype, eager_dict, has_dict)
    else {
        return Ok(None);
    };

    let chunk_range = PageRangePlanner::validate_chunk_bounds(col_meta, file_len)?;
    let is_bitmap = matches!(rows, RowSet::Bitmap { .. });
    if is_bitmap {
        let win_len = window_range.end.saturating_sub(window_range.start);
        if rows.is_empty() || win_len == 0 || window_range.start >= rg_rows {
            return Ok(None);
        }
        let effective_win_len = win_len.min(rg_rows - window_range.start);
        let Some(local_mask) = rows.slice_to_mask(0..effective_win_len) else {
            return Ok(None);
        };
        let total_selected = local_mask.true_count();
        if total_selected == 0 {
            return Ok(None);
        }
        let first_rel = u64::try_from(local_mask.first().unwrap_or(0)).unwrap_or(0);
        let last_rel = u64::try_from(local_mask.last().unwrap_or(0))
            .unwrap_or(0)
            .saturating_add(1);
        let first_needed_row = window_range.start.saturating_add(first_rel);
        let last_needed_row = window_range.start.saturating_add(last_rel).min(rg_rows);
        let sound_locs =
            locations.filter(|l| PageRangePlanner::offset_index_is_sound(l, &chunk_range, rg_rows));

        let (start_page_idx, base_row_offset) = if let Some(locs) = sound_locs {
            let idx = locs
                .partition_point(|l| {
                    u64::try_from(l.first_row_index).unwrap_or(0) <= first_needed_row
                })
                .saturating_sub(1);
            let base = locs
                .get(idx)
                .and_then(|l| u64::try_from(l.first_row_index).ok())
                .unwrap_or(0);
            (idx, base)
        } else {
            (0, 0)
        };

        let reader = Arc::new(SparseChunkReader::from_slices(file_len, slices)?);
        let single_rg = SingleColumnRowGroup::try_new(
            reader,
            col_meta,
            descr,
            file_len,
            rg_rows,
            sound_locs,
            start_page_idx,
            first_needed_row,
            last_needed_row,
            window_range.clone(),
            shared_dict_page,
            fast_dict_ok,
            cached_meta,
            boundary_page_cache.as_ref().map(Arc::clone),
        )?;

        let arrow_arr = drive_array_reader_over_bitmap(
            &single_rg,
            descr,
            arrow_target,
            sound_locs,
            start_page_idx,
            base_row_offset,
            rg_rows,
            window_range,
            rows,
            first_needed_row,
            last_needed_row,
        )?;

        vortex_ensure!(
            arrow_arr.len() == total_selected,
            "ArrayReader returned {} rows, expected {total_selected}",
            arrow_arr.len()
        );

        let vortex_arr = convert_arrow_to_vortex(arrow_arr, descr, dtype)?;
        return Ok(Some(vortex_arr));
    }

    let rg_runs = PageRangePlanner::to_rg_row_runs(rows, window_range, rg_rows);
    if rg_runs.is_empty() {
        return Ok(None);
    }

    let total_selected: usize = rg_runs
        .iter()
        .map(|r| usize::try_from(r.end.saturating_sub(r.start)).unwrap_or(0))
        .sum();
    if total_selected == 0 {
        return Ok(None);
    }

    let first_needed_row = rg_runs[0].start;
    let last_needed_row = rg_runs.last().map_or(0, |r| r.end);
    let sound_locs =
        locations.filter(|l| PageRangePlanner::offset_index_is_sound(l, &chunk_range, rg_rows));

    // When `OffsetIndex` is sound, jump directly to the first page covering `first_needed_row` in O(log P)!
    let (start_page_idx, base_row_offset) = if let Some(locs) = sound_locs {
        let idx = locs
            .partition_point(|l| u64::try_from(l.first_row_index).unwrap_or(0) <= first_needed_row)
            .saturating_sub(1);
        let base = locs
            .get(idx)
            .and_then(|l| u64::try_from(l.first_row_index).ok())
            .unwrap_or(0);
        (idx, base)
    } else {
        (0, 0)
    };

    let reader = Arc::new(SparseChunkReader::from_slices(file_len, slices)?);

    let single_rg = SingleColumnRowGroup::try_new(
        reader,
        col_meta,
        descr,
        file_len,
        rg_rows,
        sound_locs,
        start_page_idx,
        first_needed_row,
        last_needed_row,
        window_range.clone(),
        shared_dict_page,
        fast_dict_ok,
        cached_meta,
        boundary_page_cache,
    )?;

    let arrow_arr = drive_array_reader_over_runs(
        &single_rg,
        descr,
        arrow_target,
        sound_locs,
        start_page_idx,
        base_row_offset,
        rg_rows,
        &rg_runs,
        total_selected,
    )?;

    vortex_ensure!(
        arrow_arr.len() == total_selected,
        "ArrayReader returned {} rows, expected {total_selected}",
        arrow_arr.len()
    );

    let vortex_arr = convert_arrow_to_vortex(arrow_arr, descr, dtype)?;
    Ok(Some(vortex_arr))
}

/// Fast-path `ArrayReader` driver for `RowSet::Bitmap`: avoids `to_runs_vec()` and
/// `BooleanBufferBuilder::append_n` loops by slicing `RowSet::Bitmap` directly into
/// `BitBuffer`s and building an Arrow `BooleanBuffer` for vectorized `arrow_select::filter::filter`.
#[expect(clippy::too_many_arguments)]
fn drive_array_reader_over_bitmap(
    single_rg: &SingleColumnRowGroup<'_>,
    descr: &ColumnDescPtr,
    arrow_target: ArrowDataType,
    sound_locs: Option<&[PageLocation]>,
    start_page_idx: usize,
    base_row_offset: u64,
    rg_rows: u64,
    window_range: &Range<u64>,
    rows: &RowSet,
    first_needed_row: u64,
    last_needed_row: u64,
) -> VortexResult<arrow_array::ArrayRef> {
    let clusters: Vec<Range<u64>> = if let Some(locs) = sound_locs {
        let mut out: Vec<Range<u64>> = Vec::new();
        for (offset, loc) in locs[start_page_idx..].iter().enumerate() {
            let p_start = u64::try_from(loc.first_row_index).unwrap_or(0);
            if p_start >= last_needed_row {
                break;
            }
            let p_end = locs
                .get(start_page_idx + offset + 1)
                .and_then(|next| u64::try_from(next.first_row_index).ok())
                .unwrap_or(rg_rows);
            let c_start = p_start.max(first_needed_row);
            let c_end = p_end.min(last_needed_row);
            if c_start >= c_end {
                continue;
            }
            let local_span = (c_start - window_range.start)..(c_end - window_range.start);
            if row_set_overlaps_range(rows, local_span) {
                if let Some(last) = out.last_mut()
                    && last.end == c_start
                {
                    last.end = c_end;
                } else {
                    out.push(c_start..c_end);
                }
            }
        }
        out
    } else {
        std::iter::once(first_needed_row..last_needed_row).collect()
    };

    let total_cluster_rows: usize = clusters
        .iter()
        .map(|c| usize::try_from(c.end - c.start).unwrap_or(0))
        .sum();
    let total_selected =
        usize::try_from(rows.len()).map_err(|e| vortex_err!("RowSet::Bitmap len overflow: {e}"))?;

    let is_byte_array = matches!(
        descr.physical_type(),
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
    );
    let sparse_byte_array = is_byte_array
        && total_selected > 0
        && total_selected.saturating_mul(4) < total_cluster_rows;
    let sparse_primitive = !is_byte_array
        && total_selected > 0
        && total_selected.saturating_mul(16) < total_cluster_rows;

    if sparse_byte_array || sparse_primitive {
        let rg_runs = PageRangePlanner::to_rg_row_runs(rows, window_range, rg_rows);
        let span_rows = usize::try_from(
            rg_runs
                .last()
                .map_or(0, |r| r.end)
                .saturating_sub(base_row_offset),
        )
        .unwrap_or(total_selected);
        let is_coarse = !(rg_runs.len() > 16 && span_rows < rg_runs.len().saturating_mul(64));
        if sparse_byte_array || is_coarse {
            return drive_array_reader_direct_runs(
                single_rg,
                descr,
                arrow_target,
                base_row_offset,
                &rg_runs,
                total_selected,
            );
        }
    }

    let mut array_reader =
        build_leaf_array_reader(single_rg, descr, arrow_target, total_cluster_rows.max(1))?;
    let mut row_cursor = base_row_offset;

    for cluster in &clusters {
        if cluster.start > row_cursor {
            let gap = usize::try_from(cluster.start - row_cursor)
                .map_err(|e| vortex_err!("Cluster skip overflow: {e}"))?;
            let skipped = array_reader
                .skip_records(gap)
                .map_err(|e| vortex_err!("ArrayReader::skip_records failed: {e}"))?;
            vortex_ensure!(skipped == gap, "Skipped {skipped} of {gap} cluster rows");
        }
        let to_read = usize::try_from(cluster.end - cluster.start)
            .map_err(|e| vortex_err!("Cluster read overflow: {e}"))?;
        let read = array_reader
            .read_records(to_read)
            .map_err(|e| vortex_err!("ArrayReader::read_records failed: {e}"))?;
        vortex_ensure!(read == to_read, "Read {read} of {to_read} cluster rows");
        row_cursor = cluster.end;
    }

    let unfiltered = array_reader
        .consume_batch()
        .map_err(|e| vortex_err!("ArrayReader::consume_batch failed: {e}"))?;

    let bool_buf = if clusters.len() == 1 {
        let c = &clusters[0];
        let c_len = usize::try_from(c.end - c.start).unwrap_or(0);
        let c_local = (c.start - window_range.start)..(c.end - window_range.start);
        let bit_buf = rows.slice_to_mask(c_local).map_or_else(
            || vortex_buffer::BitBuffer::new_unset(c_len),
            |m| m.to_bit_buffer(),
        );
        let arrow_buf = ArrowBuffer::from_slice_ref(bit_buf.inner().as_slice());
        BooleanBuffer::new(arrow_buf, bit_buf.offset(), bit_buf.len())
    } else {
        let mut bit_builder = vortex_buffer::BitBufferMut::with_capacity(total_cluster_rows);
        for c in &clusters {
            let c_len = usize::try_from(c.end - c.start).unwrap_or(0);
            let c_local = (c.start - window_range.start)..(c.end - window_range.start);
            match rows.slice_to_mask(c_local) {
                Some(m) => bit_builder.append_buffer(&m.to_bit_buffer()),
                None => bit_builder.append_n(false, c_len),
            }
        }
        let bit_buf = bit_builder.freeze();
        let arrow_buf = ArrowBuffer::from_slice_ref(bit_buf.inner().as_slice());
        BooleanBuffer::new(arrow_buf, bit_buf.offset(), bit_buf.len())
    };

    let filter_arr = BooleanArray::from(bool_buf);
    arrow_select::filter::filter(unfiltered.as_ref(), &filter_arr)
        .map_err(|e| vortex_err!("arrow_select::filter failed: {e}"))
}

/// Drives `ArrayReader` across `rg_runs` starting at `base_row_offset`:
/// - Uses direct `skip_records` + `read_records` when `rg_runs` has coarse runs (average run + skip >= 32,
///   matching `parquet-rs` `RowSelectionPolicy::Auto { threshold: 32 }`).
/// - Uses loaded-page-cluster mask batching (`read_records` over each contiguous cluster of touched
///   pages, skipping untouched page gaps via `skip_records`, followed by a single vectorized
///   `arrow_select::filter::filter`) when `rg_runs` is heavily fragmented (thousands of 1..5 row runs).
#[expect(clippy::too_many_arguments)]
fn drive_array_reader_over_runs(
    single_rg: &SingleColumnRowGroup<'_>,
    descr: &ColumnDescPtr,
    arrow_target: ArrowDataType,
    sound_locs: Option<&[PageLocation]>,
    start_page_idx: usize,
    base_row_offset: u64,
    rg_rows: u64,
    rg_runs: &[Range<u64>],
    total_selected: usize,
) -> VortexResult<arrow_array::ArrayRef> {
    let span_rows = usize::try_from(
        rg_runs
            .last()
            .map_or(0, |r| r.end)
            .saturating_sub(base_row_offset),
    )
    .unwrap_or(total_selected);

    // Match `parquet-rs` `RowSelectionPolicy::Auto { threshold: 32 }`: when `rg_runs` is fragmented
    // into many short runs (`> 16` runs and average run+skip selector `< 32`, i.e. `< 64` rows per run),
    // reading contiguous loaded page spans + vectorized `arrow_select::filter::filter` avoids thousands
    // of per-run `skip_records` + `read_records` calls!
    let use_mask_plan = rg_runs.len() > 16 && span_rows < rg_runs.len().saturating_mul(64);

    if use_mask_plan && let Some(locs) = sound_locs {
        let clusters = build_loaded_page_clusters(locs, start_page_idx, rg_rows, rg_runs);
        let total_cluster_rows: usize = clusters
            .iter()
            .map(|c| usize::try_from(c.end - c.start).unwrap_or(0))
            .sum();
        if total_cluster_rows > 0 {
            let mut array_reader =
                build_leaf_array_reader(single_rg, descr, arrow_target, total_cluster_rows.max(1))?;
            let mut mask_builder = BooleanBufferBuilder::new(total_cluster_rows);
            let mut row_cursor = base_row_offset;
            let mut run_idx = 0usize;

            for cluster in &clusters {
                if cluster.start > row_cursor {
                    let gap = usize::try_from(cluster.start - row_cursor)
                        .map_err(|e| vortex_err!("Cluster skip overflow: {e}"))?;
                    let skipped = array_reader
                        .skip_records(gap)
                        .map_err(|e| vortex_err!("ArrayReader::skip_records failed: {e}"))?;
                    vortex_ensure!(skipped == gap, "Skipped {skipped} of {gap} cluster rows");
                }
                let to_read = usize::try_from(cluster.end - cluster.start)
                    .map_err(|e| vortex_err!("Cluster read overflow: {e}"))?;
                let read = array_reader
                    .read_records(to_read)
                    .map_err(|e| vortex_err!("ArrayReader::read_records failed: {e}"))?;
                vortex_ensure!(read == to_read, "Read {read} of {to_read} cluster rows");

                let mut mask_pos = cluster.start;
                while run_idx < rg_runs.len() && rg_runs[run_idx].end <= cluster.start {
                    run_idx += 1;
                }
                let mut probe = run_idx;
                while probe < rg_runs.len() && rg_runs[probe].start < cluster.end {
                    let s = rg_runs[probe].start.max(cluster.start);
                    let e = rg_runs[probe].end.min(cluster.end);
                    if s > mask_pos {
                        mask_builder.append_n(usize::try_from(s - mask_pos).unwrap_or(0), false);
                    }
                    if e > s {
                        mask_builder.append_n(usize::try_from(e - s).unwrap_or(0), true);
                    }
                    mask_pos = e;
                    if rg_runs[probe].end <= cluster.end {
                        probe += 1;
                    } else {
                        break;
                    }
                }
                if mask_pos < cluster.end {
                    mask_builder
                        .append_n(usize::try_from(cluster.end - mask_pos).unwrap_or(0), false);
                }
                run_idx = probe;
                row_cursor = cluster.end;
            }

            let unfiltered = array_reader
                .consume_batch()
                .map_err(|e| vortex_err!("ArrayReader::consume_batch failed: {e}"))?;
            let filter_arr = BooleanArray::from(mask_builder.finish());
            return arrow_select::filter::filter(unfiltered.as_ref(), &filter_arr)
                .map_err(|e| vortex_err!("arrow_select::filter failed: {e}"));
        }
    }

    drive_array_reader_direct_runs(
        single_rg,
        descr,
        arrow_target,
        base_row_offset,
        rg_runs,
        total_selected,
    )
}

fn drive_array_reader_direct_runs(
    single_rg: &SingleColumnRowGroup<'_>,
    descr: &ColumnDescPtr,
    arrow_target: ArrowDataType,
    base_row_offset: u64,
    rg_runs: &[Range<u64>],
    total_selected: usize,
) -> VortexResult<arrow_array::ArrayRef> {
    let mut array_reader =
        build_leaf_array_reader(single_rg, descr, arrow_target, total_selected.max(1))?;

    let mut row_cursor = base_row_offset;
    for run in rg_runs {
        if run.start > row_cursor {
            let to_skip = usize::try_from(run.start - row_cursor)
                .map_err(|e| vortex_err!("Skip count overflow: {e}"))?;
            let skipped = array_reader
                .skip_records(to_skip)
                .map_err(|e| vortex_err!("ArrayReader::skip_records failed: {e}"))?;
            vortex_ensure!(
                skipped == to_skip,
                "ArrayReader::skip_records skipped {skipped} of {to_skip} rows"
            );
        }
        let to_read = usize::try_from(run.end - run.start)
            .map_err(|e| vortex_err!("Read count overflow: {e}"))?;
        if to_read > 0 {
            let read = array_reader
                .read_records(to_read)
                .map_err(|e| vortex_err!("ArrayReader::read_records failed: {e}"))?;
            vortex_ensure!(
                read == to_read,
                "ArrayReader::read_records read {read} of {to_read} rows"
            );
        }
        row_cursor = run.end;
    }

    array_reader
        .consume_batch()
        .map_err(|e| vortex_err!("ArrayReader::consume_batch failed: {e}"))
}

/// Computes merged `[start_row .. end_row)` clusters of pages in `locs[start_page_idx..]` that
/// overlap `rg_runs`, trimmed on the first/last page of each cluster to `[first_run_start .. last_run_end)`
/// so trailing rows on the final page are not decoded unnecessarily, while gaps of untouched pages
/// between clusters are skipped as exact page-aligned ranges!
fn build_loaded_page_clusters(
    locs: &[PageLocation],
    start_page_idx: usize,
    rg_rows: u64,
    rg_runs: &[Range<u64>],
) -> Vec<Range<u64>> {
    let last_needed = rg_runs.last().map_or(0, |r| r.end);
    let mut clusters: Vec<Range<u64>> = Vec::new();
    let mut run_idx = 0usize;

    for (off, loc) in locs[start_page_idx..].iter().enumerate() {
        let p_idx = start_page_idx + off;
        let page_start = u64::try_from(loc.first_row_index).unwrap_or(0);
        if page_start >= last_needed {
            break;
        }
        let page_end = locs
            .get(p_idx + 1)
            .and_then(|n| u64::try_from(n.first_row_index).ok())
            .unwrap_or(rg_rows);

        while run_idx < rg_runs.len() && rg_runs[run_idx].end <= page_start {
            run_idx += 1;
        }
        if run_idx >= rg_runs.len() {
            break;
        }
        if rg_runs[run_idx].start >= page_end {
            // Untouched page: leave a page-aligned gap so `skip_records` skips the entire page without decompressing!
            continue;
        }

        // Find the last run overlapping `[page_start .. page_end)` so we stop at `max_end <= page_end`.
        let first_ov_start = rg_runs[run_idx].start.max(page_start);
        let mut last_ov_end = rg_runs[run_idx].end.min(page_end);
        let mut probe = run_idx + 1;
        while probe < rg_runs.len() && rg_runs[probe].start < page_end {
            last_ov_end = rg_runs[probe].end.min(page_end);
            probe += 1;
        }

        if let Some(prev) = clusters.last_mut()
            && prev.end == page_start
        {
            // Previous touched page ran right up to `page_start`; extend contiguous cluster!
            prev.end = if probe < rg_runs.len() && rg_runs[probe].start < rg_rows {
                // Keep page_end aligned if next page might also be touched, else trim to last_ov_end if next page is untouched
                let next_page_touched = locs.get(p_idx + 1).is_some_and(|_| {
                    let next_end = locs
                        .get(p_idx + 2)
                        .and_then(|n2| u64::try_from(n2.first_row_index).ok())
                        .unwrap_or(rg_rows);
                    let mut p2 = run_idx;
                    while p2 < rg_runs.len() && rg_runs[p2].end <= page_end {
                        p2 += 1;
                    }
                    p2 < rg_runs.len() && rg_runs[p2].start < next_end
                });
                if next_page_touched {
                    page_end
                } else {
                    last_ov_end
                }
            } else {
                last_ov_end
            };
        } else {
            let next_page_touched = locs.get(p_idx + 1).is_some_and(|_| {
                let next_end = locs
                    .get(p_idx + 2)
                    .and_then(|n2| u64::try_from(n2.first_row_index).ok())
                    .unwrap_or(rg_rows);
                let mut p2 = run_idx;
                while p2 < rg_runs.len() && rg_runs[p2].end <= page_end {
                    p2 += 1;
                }
                p2 < rg_runs.len() && rg_runs[p2].start < next_end
            });
            let end = if next_page_touched {
                page_end
            } else {
                last_ov_end
            };
            clusters.push(first_ov_start..end);
        }
    }

    clusters
}

fn build_leaf_array_reader(
    row_groups: &dyn RowGroups,
    descr: &ColumnDescPtr,
    arrow_target: ArrowDataType,
    batch_size: usize,
) -> VortexResult<Box<dyn ArrayReader>> {
    let page_iter = row_groups
        .column_chunks(0)
        .map_err(|e| vortex_err!("SingleColumnRowGroup::column_chunks: {e}"))?;
    let col_desc = Arc::clone(descr);
    let arrow_opt = Some(arrow_target);

    let reader: Box<dyn ArrayReader> = match col_desc.physical_type() {
        PhysicalType::BOOLEAN => Box::new(
            PrimitiveArrayReader::<BoolType>::new(page_iter, col_desc, arrow_opt, batch_size, None)
                .map_err(|e| vortex_err!("PrimitiveArrayReader(Bool): {e}"))?,
        ),
        PhysicalType::INT32 => Box::new(
            PrimitiveArrayReader::<Int32Type>::new(
                page_iter, col_desc, arrow_opt, batch_size, None,
            )
            .map_err(|e| vortex_err!("PrimitiveArrayReader(Int32): {e}"))?,
        ),
        PhysicalType::INT64 => Box::new(
            PrimitiveArrayReader::<Int64Type>::new(
                page_iter, col_desc, arrow_opt, batch_size, None,
            )
            .map_err(|e| vortex_err!("PrimitiveArrayReader(Int64): {e}"))?,
        ),
        PhysicalType::INT96 => Box::new(
            PrimitiveArrayReader::<Int96Type>::new(
                page_iter, col_desc, arrow_opt, batch_size, None,
            )
            .map_err(|e| vortex_err!("PrimitiveArrayReader(Int96): {e}"))?,
        ),
        PhysicalType::FLOAT => Box::new(
            PrimitiveArrayReader::<FloatType>::new(
                page_iter, col_desc, arrow_opt, batch_size, None,
            )
            .map_err(|e| vortex_err!("PrimitiveArrayReader(Float): {e}"))?,
        ),
        PhysicalType::DOUBLE => Box::new(
            PrimitiveArrayReader::<DoubleType>::new(
                page_iter, col_desc, arrow_opt, batch_size, None,
            )
            .map_err(|e| vortex_err!("PrimitiveArrayReader(Double): {e}"))?,
        ),
        PhysicalType::BYTE_ARRAY => match &arrow_opt {
            Some(ArrowDataType::Dictionary(_, _)) => {
                make_byte_array_dictionary_reader(page_iter, col_desc, arrow_opt, batch_size, None)
                    .map_err(|e| vortex_err!("make_byte_array_dictionary_reader: {e}"))?
            }
            _ => make_byte_view_array_reader(page_iter, col_desc, arrow_opt, batch_size, None)
                .map_err(|e| vortex_err!("make_byte_view_array_reader: {e}"))?,
        },
        PhysicalType::FIXED_LEN_BYTE_ARRAY => {
            make_fixed_len_byte_array_reader(page_iter, col_desc, arrow_opt, batch_size, None)
                .map_err(|e| vortex_err!("make_fixed_len_byte_array_reader: {e}"))?
        }
    };
    Ok(reader)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, BinaryArray, Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::Compression;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::WriterProperties;
    use scandal::plan::RowSet;
    use vortex_buffer::BitBufferMut;

    use super::*;

    fn build_multipage_parquet(
        compression: Compression,
        nullable: bool,
        num_rows: usize,
    ) -> VortexResult<(Bytes, RecordBatch)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, nullable),
            Field::new("b", DataType::Binary, nullable),
            Field::new("i", DataType::Int64, nullable),
            Field::new("f", DataType::Float64, nullable),
        ]));

        let s_vals: Vec<Option<String>> = (0..num_rows)
            .map(|i| {
                if nullable && i % 7 == 0 {
                    None
                } else {
                    Some(format!("row_{i:05}_payload"))
                }
            })
            .collect();
        let b_vals: Vec<Option<Vec<u8>>> = (0..num_rows)
            .map(|i| {
                if nullable && i % 11 == 0 {
                    None
                } else {
                    Some(format!("bin_{i:05}").into_bytes())
                }
            })
            .collect();
        let i_vals: Vec<Option<i64>> = (0..num_rows)
            .map(|i| {
                if nullable && i % 5 == 0 {
                    None
                } else {
                    Some(i64::try_from(i).unwrap_or(0) * 17 - 100)
                }
            })
            .collect();
        let f_vals: Vec<Option<f64>> = (0..num_rows)
            .map(|i| {
                if nullable && i % 13 == 0 {
                    None
                } else {
                    Some(f64::from(u32::try_from(i).unwrap_or(0)) * 0.25)
                }
            })
            .collect();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(s_vals)) as ArrayRef,
                Arc::new(BinaryArray::from(
                    b_vals.iter().map(|v| v.as_deref()).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(Int64Array::from(i_vals)) as ArrayRef,
                Arc::new(Float64Array::from(f_vals)) as ArrayRef,
            ],
        )
        .map_err(|e| vortex_err!("RecordBatch::try_new failed: {e}"))?;

        let props = WriterProperties::builder()
            .set_compression(compression)
            .set_data_page_row_count_limit(64)
            .set_write_batch_size(64)
            .build();

        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))
                .map_err(|e| vortex_err!("ArrowWriter::try_new failed: {e}"))?;
            writer
                .write(&batch)
                .map_err(|e| vortex_err!("ArrowWriter::write failed: {e}"))?;
            writer
                .close()
                .map_err(|e| vortex_err!("ArrowWriter::close failed: {e}"))?;
        }
        Ok((Bytes::from(buf), batch))
    }

    fn make_bitmap_for_selectivity(num_rows: usize, per_mille: usize) -> RowSet {
        let mut builder = BitBufferMut::with_capacity(num_rows);
        for i in 0..num_rows {
            let selected = match per_mille {
                0 => false,
                1000 => true,
                _ => (i.wrapping_mul(2654435761) % 1000) < per_mille,
            };
            builder.append(selected);
        }
        let bits = builder.freeze();
        RowSet::Bitmap {
            base: 0,
            mask: vortex_mask::Mask::from_buffer(bits),
        }
    }

    #[test]
    fn sparse_bitmap_differential_against_oracle() -> VortexResult<()> {
        let num_rows = 1024usize;
        let selectivities_per_mille = [0usize, 1, 10, 100, 250, 500, 999, 1000];
        let compressions = [Compression::ZSTD(Default::default()), Compression::SNAPPY];

        for compression in compressions {
            for nullable in [false, true] {
                let (parquet_bytes, _written) =
                    build_multipage_parquet(compression, nullable, num_rows)?;
                let file_len = u64::try_from(parquet_bytes.len())
                    .map_err(|e| vortex_err!("file_len overflow: {e}"))?;

                let mut reader = ParquetMetaDataReader::new()
                    .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Required);
                reader
                    .try_parse(&parquet_bytes)
                    .map_err(|e| vortex_err!("metadata parse failed: {e}"))?;
                let meta = reader
                    .finish()
                    .map_err(|e| vortex_err!("metadata finish failed: {e}"))?;

                let full_batch = ParquetRecordBatchReaderBuilder::try_new(parquet_bytes.clone())
                    .map_err(|e| vortex_err!("builder failed: {e}"))?
                    .build()
                    .map_err(|e| vortex_err!("build failed: {e}"))?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| vortex_err!("collect failed: {e}"))?;
                let oracle_batch =
                    arrow_select::concat::concat_batches(&full_batch[0].schema(), &full_batch)
                        .map_err(|e| vortex_err!("concat failed: {e}"))?;

                let rg = meta.row_group(0);
                let rg_rows = u64::try_from(rg.num_rows())
                    .map_err(|e| vortex_err!("rg_rows overflow: {e}"))?;
                let window_range = 0..rg_rows;

                for per_mille in selectivities_per_mille {
                    let rows = make_bitmap_for_selectivity(num_rows, per_mille);
                    let mask_buf = rows.slice_to_mask(0..rg_rows).map_or_else(
                        || vortex_buffer::BitBuffer::new_unset(num_rows),
                        |m| m.to_bit_buffer(),
                    );
                    let arrow_mask = BooleanArray::from(BooleanBuffer::new(
                        ArrowBuffer::from_slice_ref(mask_buf.inner().as_slice()),
                        mask_buf.offset(),
                        mask_buf.len(),
                    ));

                    for col_idx in 0..4 {
                        let col_meta = rg.column(col_idx);
                        let descr = rg.schema_descr().column(col_idx);
                        let oracle_type = oracle_batch.schema().field(col_idx).data_type().clone();
                        let arrow_target = match &oracle_type {
                            DataType::Utf8 => DataType::Utf8View,
                            DataType::Binary => DataType::BinaryView,
                            other => other.clone(),
                        };
                        let sound_locs: Option<&[PageLocation]> = None;

                        let (byte_start, byte_len) = col_meta.byte_range();
                        let start_usize = usize::try_from(byte_start)
                            .map_err(|e| vortex_err!("byte_start overflow: {e}"))?;
                        let len_usize = usize::try_from(byte_len)
                            .map_err(|e| vortex_err!("byte_len overflow: {e}"))?;
                        let slice = parquet_bytes.slice(start_usize..start_usize + len_usize);
                        let sparse_reader = Arc::new(SparseChunkReader::from_slices(
                            file_len,
                            &[(byte_start..(byte_start + byte_len), slice)],
                        )?);
                        let single_rg = SingleColumnRowGroup::try_new(
                            sparse_reader,
                            col_meta,
                            &descr,
                            file_len,
                            rg_rows,
                            sound_locs,
                            0,
                            0,
                            rg_rows,
                            window_range.clone(),
                            None,
                            None,
                            None,
                            None,
                        )?;

                        let actual = drive_array_reader_over_bitmap(
                            &single_rg,
                            &descr,
                            arrow_target,
                            sound_locs,
                            0,
                            0,
                            rg_rows,
                            &window_range,
                            &rows,
                            0,
                            rg_rows,
                        )?;
                        let actual = arrow_cast::cast(actual.as_ref(), &oracle_type)
                            .map_err(|e| vortex_err!("arrow_cast failed: {e}"))?;
                        let expected = arrow_select::filter::filter(
                            oracle_batch.column(col_idx).as_ref(),
                            &arrow_mask,
                        )
                        .map_err(|e| vortex_err!("oracle filter failed: {e}"))?;
                        assert_eq!(
                            actual.as_ref(),
                            expected.as_ref(),
                            "mismatch for compression={compression:?}, nullable={nullable}, per_mille={per_mille}, col_idx={col_idx}"
                        );
                    }
                }
            }
        }
        Ok(())
    }
}
