//! Zero-syscall `parquet::arrow::array_reader` (`ArrayReaderBuilder` / `RowGroups`) adapter for
//! flat materialized Parquet column decoding.
//!
//! Backed by [`SparseChunkReader`], `FastPageDecompressor` (`ThreadCodecPool` + `PageBufferPool`),
//! and `SharedBoundaryPageCache`, so `parquet-rs` `ArrayReader`s reuse 1 `ZSTD_DCtx` per worker
//! thread, skip untouched pages without decompression (`supports_deferred_dictionary`), share
//! RowGroup dictionary pages across intra-RowGroup page windows, and zero-copy convert Arrow
//! `StringViewArray` / `BinaryViewArray` / `PrimitiveArray` / `Decimal*Array` / `BooleanArray` into
//! Vortex `ArrayRef`.

use std::borrow::Borrow;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::{Array, BooleanArray};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_schema::{DataType as ArrowDataType, TimeUnit as ArrowTimeUnit};
use bytes::Bytes;
use parquet::arrow::array_reader::{
    ArrayReader, PrimitiveArrayReader, make_byte_view_array_reader,
    make_fixed_len_byte_array_reader,
};
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::{Page, PageIterator, PageMetadata, PageReader};
use parquet::data_type::{BoolType, DoubleType, FloatType, Int32Type, Int64Type, Int96Type};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::{ExtensionArray, PrimitiveArray, VarBinArray};
use vortex_array::dtype::{DType, DecimalType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::convert::from_arrow_dyn;
use vortex_buffer::{Alignment, Buffer, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::AllOr;
use vortex_temporal::datetime::{AnyTemporal, TemporalMetadata, TimeUnit as VortexTimeUnit};

use scandal::cache::BoundaryPageCache;
use scandal::plan::RowSet;

use super::decompress::{
    ColMetaHandle, FastPageDecompressor, FastSequentialPageReader, PageRangePlanner, PageStream,
    SharedBoundaryPageCache, SparseChunkReader,
};
use super::dict::DecodedDictValues;
use super::vortex_page::ParquetPageDict;

/// Single-column `PageReader` backed by [`SparseChunkReader`], `FastPageDecompressor`
/// (`ThreadCodecPool` + `PageBufferPool`), and `SharedBoundaryPageCache`.
///
/// Shared by both flat [`SingleColumnRowGroup`] and nested `shredded_pack::SparseRowGroup`.
pub(crate) enum PooledColumnPageReader<M: Borrow<ColumnChunkMetaData>> {
    Indexed {
        reader: Arc<SparseChunkReader>,
        col_meta: M,
        rg_rows: u64,
        locations: Arc<[PageLocation]>,
        dict_pending: bool,
        dict_deferred: bool,
        shared_dict_page: Option<Arc<OnceLock<Page>>>,
        next_page_idx: usize,
        first_needed_row: u64,
        last_needed_row: u64,
        window_range: Range<u64>,
        is_flat: bool,
        boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
    },
    FastSequential(FastSequentialPageReader<M>),
    Sequential {
        reader: SerializedPageReader<SparseChunkReader>,
    },
}

impl<M: Borrow<ColumnChunkMetaData>> PooledColumnPageReader<M> {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn try_new_with_window(
        reader: Arc<SparseChunkReader>,
        col_meta: M,
        file_len: u64,
        rg_rows: u64,
        sound_locs: Option<&Arc<[PageLocation]>>,
        start_page_idx: usize,
        first_needed_row: u64,
        last_needed_row: u64,
        window_range: Range<u64>,
        shared_dict_page: Option<Arc<OnceLock<Page>>>,
        is_flat: bool,
        boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
    ) -> ParquetResult<Self> {
        let meta = col_meta.borrow();
        if let Some(locs) = sound_locs {
            let first_data_off = u64::try_from(locs[0].offset)
                .map_err(|e| ParquetError::General(format!("Invalid first page offset: {e}")))?;
            let dict_range = meta
                .dictionary_page_offset()
                .filter(|&d| d >= 0)
                .and_then(|d| u64::try_from(d).ok())
                .filter(|&d| d < first_data_off)
                .map(|d| d..first_data_off)
                .or_else(|| {
                    let chunk_start = PageRangePlanner::validate_chunk_bounds(meta, file_len)
                        .ok()?
                        .start;
                    (chunk_start < first_data_off).then_some(chunk_start..first_data_off)
                });
            let has_cached_dict = shared_dict_page.as_ref().is_some_and(|c| c.get().is_some());
            // Even a page-aligned read can start after dictionary fallback.
            // In that case only an encoded page may ask for the prefix.
            let dict_deferred = dict_range.is_some()
                && !has_cached_dict
                && reader
                    .first_offset()
                    .is_some_and(|offset| offset >= first_data_off);
            let dict_pending = !dict_deferred && (dict_range.is_some() || has_cached_dict);
            Ok(Self::Indexed {
                reader,
                col_meta,
                rg_rows,
                locations: Arc::clone(locs),
                dict_pending,
                dict_deferred,
                shared_dict_page,
                next_page_idx: start_page_idx,
                first_needed_row,
                last_needed_row,
                window_range,
                is_flat,
                boundary_page_cache,
            })
        } else if is_flat {
            match FastSequentialPageReader::try_new(&reader, col_meta, file_len, rg_rows) {
                Ok(fast) => Ok(Self::FastSequential(fast)),
                Err(col_meta) => {
                    let total_rows = usize::try_from(rg_rows).map_err(|e| {
                        ParquetError::General(format!("RowGroup row count overflow: {e}"))
                    })?;
                    let seq =
                        SerializedPageReader::new(reader, col_meta.borrow(), total_rows, None)?;
                    Ok(Self::Sequential { reader: seq })
                }
            }
        } else {
            let total_rows = usize::try_from(rg_rows)
                .map_err(|e| ParquetError::General(format!("RowGroup row count overflow: {e}")))?;
            let seq = SerializedPageReader::new(reader, meta, total_rows, None)?;
            Ok(Self::Sequential { reader: seq })
        }
    }

    /// Returns the encoding of the next unread page when already parsed without decompressing.
    #[inline]
    pub(crate) fn peek_next_encoding(&mut self) -> Option<Encoding> {
        match self {
            Self::FastSequential(reader) => reader.peek_next_encoding(),
            Self::Indexed { .. } | Self::Sequential { .. } => None,
        }
    }

    /// Pre-scans resident Thrift page headers without decompressing any payload and returns
    /// `true` iff every touched data page up to `last_needed_row` is dictionary-encoded and a
    /// dictionary is available. Prevents wasted decompression on mixed dict+PLAIN columns.
    pub(crate) fn all_touched_data_pages_dictionary(
        &self,
        last_needed_row: u64,
        has_cached_dict: bool,
        mut is_touched: impl FnMut(u64, u64) -> bool,
    ) -> bool {
        match self {
            Self::FastSequential(reader) => {
                reader.all_touched_data_pages_dictionary(last_needed_row, is_touched)
            }
            Self::Indexed {
                reader,
                rg_rows,
                locations,
                dict_pending,
                dict_deferred,
                shared_dict_page,
                next_page_idx,
                ..
            } => {
                let has_dict = has_cached_dict
                    || *dict_pending
                    || *dict_deferred
                    || shared_dict_page.as_ref().is_some_and(|c| c.get().is_some());
                if !has_dict {
                    return false;
                }
                let mut saw_touched = false;
                for (offset, loc) in locations[*next_page_idx..].iter().enumerate() {
                    let idx = *next_page_idx + offset;
                    let page_start = u64::try_from(loc.first_row_index).unwrap_or(0);
                    if page_start >= last_needed_row {
                        break;
                    }
                    let page_end = locations
                        .get(idx + 1)
                        .and_then(|n| u64::try_from(n.first_row_index).ok())
                        .unwrap_or(*rg_rows);
                    if !is_touched(page_start, page_end) {
                        continue;
                    }
                    let Ok(off) = u64::try_from(loc.offset) else {
                        return false;
                    };
                    let Ok(len) = usize::try_from(loc.compressed_page_size) else {
                        return false;
                    };
                    let Ok(raw) = reader.slice_range(off, len) else {
                        return false;
                    };
                    let Some(enc) = FastPageDecompressor::parse_data_page_encoding(&raw) else {
                        return false;
                    };
                    if !crate::chunk::uses_dictionary(enc) {
                        return false;
                    }
                    saw_touched = true;
                }
                saw_touched
            }
            Self::Sequential { .. } => false,
        }
    }

    fn resolve_dict_page(
        reader: &Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        rg_rows: u64,
        first_loc: &PageLocation,
        shared_dict_page: Option<&Arc<OnceLock<Page>>>,
    ) -> ParquetResult<Page> {
        if let Some(cell) = shared_dict_page
            && let Some(cached) = cell.get()
        {
            return Ok(cached.clone());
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
}

impl<M: Borrow<ColumnChunkMetaData> + Send> Iterator for PooledColumnPageReader<M> {
    type Item = ParquetResult<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

impl<M: Borrow<ColumnChunkMetaData> + Send> PageReader for PooledColumnPageReader<M> {
    fn get_next_page(&mut self) -> ParquetResult<Option<Page>> {
        match self {
            Self::Indexed {
                reader,
                col_meta,
                rg_rows,
                locations,
                dict_pending,
                shared_dict_page,
                next_page_idx,
                first_needed_row,
                last_needed_row,
                window_range,
                boundary_page_cache,
                ..
            } => {
                let meta: &ColumnChunkMetaData = (*col_meta).borrow();
                if *dict_pending {
                    *dict_pending = false;
                    match Self::resolve_dict_page(
                        reader,
                        meta,
                        *rg_rows,
                        &locations[0],
                        shared_dict_page.as_ref(),
                    ) {
                        Ok(page) => return Ok(Some(page)),
                        Err(_) if meta.dictionary_page_offset().is_none() => {
                            let total_rows = usize::try_from(*rg_rows).map_err(|e| {
                                ParquetError::General(format!("RowGroup row count overflow: {e}"))
                            })?;
                            let seq = SerializedPageReader::new(
                                Arc::clone(reader),
                                meta,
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
                let cache = boundary_page_cache.as_deref().filter(|_| {
                    BoundaryPageCache::<Page>::should_cache(
                        page_start..page_end,
                        *rg_rows,
                        window_range,
                        Some(*first_needed_row..*last_needed_row),
                    )
                });
                let page = PageStream::indexed_page(reader, meta, *rg_rows, loc, cache)
                    .map_err(|err| ParquetError::General(err.to_string()))?;
                Ok(Some(page))
            }
            Self::FastSequential(reader) => reader.get_next_page(),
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
            Self::FastSequential(reader) => reader.peek_next_page(),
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
            Self::FastSequential(reader) => reader.skip_next_page(),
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
            Self::FastSequential(reader) => reader.supports_deferred_dictionary(),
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
                dict_deferred,
                shared_dict_page,
                ..
            } => {
                if !*dict_deferred {
                    return Ok(None);
                }
                *dict_deferred = false;
                let page = Self::resolve_dict_page(
                    reader,
                    (*col_meta).borrow(),
                    *rg_rows,
                    &locations[0],
                    shared_dict_page.as_ref(),
                )?;
                Ok(Some(page))
            }
            Self::FastSequential(reader) => reader.take_deferred_dictionary(),
            Self::Sequential { reader } => reader
                .take_deferred_dictionary()
                .inspect(crate::pages::observe_fallback),
        }
    }

    fn at_record_boundary(&mut self) -> ParquetResult<bool> {
        match self {
            Self::Indexed { .. } => Ok(true),
            Self::FastSequential(_) => Ok(true),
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

/// Zero-syscall single-column page source backed by [`SparseChunkReader`] +
/// [`PooledColumnPageReader`] (`ThreadCodecPool` + `PageBufferPool` + `SharedBoundaryPageCache`).
pub(crate) struct SingleColumnRowGroup<'a> {
    reader: Arc<SparseChunkReader>,
    pub(crate) col_meta: &'a Arc<ColumnChunkMetaData>,
    file_len: u64,
    pub(crate) rg_rows: u64,
    sound_locs: Option<Arc<[PageLocation]>>,
    start_page_idx: usize,
    pub(crate) first_needed_row: u64,
    pub(crate) last_needed_row: u64,
    pub(crate) window_range: Range<u64>,
    pub(crate) shared_dict_page: Option<Arc<OnceLock<Page>>>,
    pub(crate) shared_dict_values: Option<Arc<OnceLock<Arc<DecodedDictValues>>>>,
    pub(crate) shared_vortex_dict: Option<Arc<OnceLock<Arc<ParquetPageDict>>>>,
    boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
}

impl<'a> SingleColumnRowGroup<'a> {
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        reader: Arc<SparseChunkReader>,
        col_meta: &'a Arc<ColumnChunkMetaData>,
        file_len: u64,
        rg_rows: u64,
        sound_locs: Option<Arc<[PageLocation]>>,
        start_page_idx: usize,
        first_needed_row: u64,
        last_needed_row: u64,
        window_range: Range<u64>,
        shared_dict_page: Option<Arc<OnceLock<Page>>>,
        shared_dict_values: Option<Arc<OnceLock<Arc<DecodedDictValues>>>>,
        shared_vortex_dict: Option<Arc<OnceLock<Arc<ParquetPageDict>>>>,
        boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
    ) -> Self {
        Self {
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
            shared_dict_values,
            shared_vortex_dict,
            boundary_page_cache,
        }
    }

    pub(crate) fn page_reader_borrowed(
        &self,
    ) -> ParquetResult<PooledColumnPageReader<&ColumnChunkMetaData>> {
        PooledColumnPageReader::try_new_with_window(
            Arc::clone(&self.reader),
            self.col_meta.as_ref(),
            self.file_len,
            self.rg_rows,
            self.sound_locs.as_ref(),
            self.start_page_idx,
            self.first_needed_row,
            self.last_needed_row,
            self.window_range.clone(),
            self.shared_dict_page.clone(),
            true,
            self.boundary_page_cache.as_ref().map(Arc::clone),
        )
    }

    fn page_iterator(&self) -> ParquetResult<Box<dyn PageIterator>> {
        let page_reader = PooledColumnPageReader::try_new_with_window(
            Arc::clone(&self.reader),
            ColMetaHandle::Shared(Arc::clone(self.col_meta)),
            self.file_len,
            self.rg_rows,
            self.sound_locs.as_ref(),
            self.start_page_idx,
            self.first_needed_row,
            self.last_needed_row,
            self.window_range.clone(),
            self.shared_dict_page.clone(),
            true,
            self.boundary_page_cache.as_ref().map(Arc::clone),
        )?;
        Ok(Box::new(SingleChunkPageIterator {
            reader: Some(Box::new(page_reader)),
        }))
    }
}

/// Maps `(descr, dtype)` to the optimal Arrow target `DataType` for `ArrayReader`.
fn target_arrow_type_for_flat_column(
    descr: &ColumnDescPtr,
    dtype: &DType,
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
        return target_arrow_type_for_flat_column(descr, ext.storage_dtype());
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
        DType::Utf8(_) => Some(ArrowDataType::Utf8View),
        DType::Binary(_) => match phys {
            PhysicalType::BYTE_ARRAY => Some(ArrowDataType::BinaryView),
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

/// Decodes `rows` of a flat Parquet column chunk via native single-pass decoders (`DictArray`
/// preservation + `PageAccumulator` / zero-copy `PLAIN`) with fallback to
/// `parquet::arrow::array_reader` over [`SingleColumnRowGroup`].
#[expect(clippy::too_many_arguments)]
pub(crate) fn try_decode_flat_column_via_array_reader(
    allocator: &BufferAllocatorRef,
    col_meta: &Arc<ColumnChunkMetaData>,
    descr: &ColumnDescPtr,
    dtype: &DType,
    file_len: u64,
    rg_rows: u64,
    locations: Option<&Arc<[PageLocation]>>,
    window_range: &Range<u64>,
    rows: &RowSet,
    slices: &[(Range<u64>, Bytes)],
    prefer_dict_array: bool,
    shared_dict_page: Option<Arc<OnceLock<Page>>>,
    shared_dict_values: Option<Arc<OnceLock<Arc<DecodedDictValues>>>>,
    shared_vortex_dict: Option<Arc<OnceLock<Arc<ParquetPageDict>>>>,
    boundary_page_cache: Option<Arc<SharedBoundaryPageCache>>,
) -> VortexResult<Option<ArrayRef>> {
    if descr.max_rep_level() != 0 || descr.max_def_level() > 1 {
        return Ok(None);
    }
    let Some(arrow_target) = target_arrow_type_for_flat_column(descr, dtype) else {
        return Ok(None);
    };

    let (first_needed_row, last_needed_row, total_selected, bitmap_local_mask, mut runs) =
        if rows.is_bitmap() {
            let win_len = window_range.end.saturating_sub(window_range.start);
            if rows.is_empty() || win_len == 0 || window_range.start >= rg_rows {
                return Ok(Some(vortex_array::Canonical::empty(dtype).into_array()));
            }
            let effective_win_len = win_len.min(rg_rows - window_range.start);
            let Some(local_mask) = rows.slice_to_mask(0..effective_win_len) else {
                return Ok(Some(vortex_array::Canonical::empty(dtype).into_array()));
            };
            let total_selected = local_mask.true_count();
            if total_selected == 0 {
                return Ok(Some(vortex_array::Canonical::empty(dtype).into_array()));
            }
            let first_rel = u64::try_from(local_mask.first().unwrap_or(0)).unwrap_or(0);
            let last_rel = u64::try_from(local_mask.last().unwrap_or(0))
                .unwrap_or(0)
                .saturating_add(1);
            let first_needed_row = window_range.start.saturating_add(first_rel);
            let last_needed_row = window_range.start.saturating_add(last_rel).min(rg_rows);
            // Defer bitmap -> runs materialization until `ArrayReader` fallback; native decoders
            // operate directly on `rows` with zero run-vector overhead.
            (
                first_needed_row,
                last_needed_row,
                total_selected,
                Some((local_mask, first_rel, last_rel)),
                None,
            )
        } else {
            let rg_runs = PageRangePlanner::to_rg_row_runs(rows, window_range, rg_rows);
            if rg_runs.is_empty() {
                return Ok(Some(vortex_array::Canonical::empty(dtype).into_array()));
            }

            let total_selected: usize = rg_runs
                .iter()
                .map(|r| usize::try_from(r.end.saturating_sub(r.start)).unwrap_or(0))
                .sum();
            if total_selected == 0 {
                return Ok(Some(vortex_array::Canonical::empty(dtype).into_array()));
            }

            let first_needed_row = rg_runs[0].start;
            let last_needed_row = rg_runs.last().map_or(0, |r| r.end);
            (
                first_needed_row,
                last_needed_row,
                total_selected,
                None,
                Some(rg_runs),
            )
        };
    let sound_locs = locations.map(AsRef::as_ref);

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

    let single_rg = SingleColumnRowGroup::new(
        reader,
        col_meta,
        file_len,
        rg_rows,
        locations.cloned(),
        start_page_idx,
        first_needed_row,
        last_needed_row,
        window_range.clone(),
        shared_dict_page,
        shared_dict_values,
        shared_vortex_dict,
        boundary_page_cache,
    );

    if prefer_dict_array
        && let Some(array) = single_rg.try_decode_dict_array(
            allocator,
            descr,
            dtype,
            rows,
            runs.as_deref(),
            base_row_offset,
            total_selected,
        )?
    {
        return Ok(Some(array));
    }

    if let Some(array) = single_rg.decode_vortex_pages(
        allocator,
        dtype,
        descr.physical_type(),
        descr.type_length(),
        descr.max_def_level(),
        rows,
        runs.as_deref(),
        base_row_offset,
        total_selected,
    )? {
        return Ok(Some(array));
    }

    if runs.is_none()
        && let Some((local_mask, first_rel, last_rel)) = bitmap_local_mask
    {
        let span = usize::try_from(last_rel - first_rel)?;
        let limit = max_direct_runs(span);
        let fragmented = total_selected > limit
            && matches!(local_mask.bit_buffer(), AllOr::Some(bits)
                if bits.set_slices().nth(limit).is_some());
        runs = (!fragmented)
            .then(|| RowSet::from_mask(window_range.start, local_mask))
            .transpose()?
            .map(|rows| rows.to_runs_vec());
    }

    let arrow_arr = if let Some(runs) = runs {
        drive_array_reader_over_runs(
            &single_rg,
            descr,
            arrow_target,
            sound_locs,
            start_page_idx,
            base_row_offset,
            rg_rows,
            &runs,
            total_selected,
        )?
    } else {
        drive_array_reader_over_bitmap(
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
        )?
    };

    vortex_ensure!(
        arrow_arr.len() == total_selected,
        "ArrayReader returned {} rows, expected {total_selected}",
        arrow_arr.len()
    );

    let vortex_arr = convert_arrow_to_vortex(arrow_arr, descr, dtype)?;
    Ok(Some(vortex_arr))
}

/// Reads each `[start .. end)` span in `spans` starting from `base_row_offset` via a single
/// `ArrayReader`, skipping untouched gaps between spans.
fn read_spans_via_array_reader(
    single_rg: &SingleColumnRowGroup<'_>,
    descr: &ColumnDescPtr,
    arrow_target: ArrowDataType,
    base_row_offset: u64,
    spans: &[Range<u64>],
    total_rows: usize,
) -> VortexResult<arrow_array::ArrayRef> {
    let mut array_reader =
        build_leaf_array_reader(single_rg, descr, arrow_target, total_rows.max(1))?;
    let mut row_cursor = base_row_offset;
    for span in spans {
        if span.start > row_cursor {
            let gap = usize::try_from(span.start - row_cursor)
                .map_err(|e| vortex_err!("Skip count overflow: {e}"))?;
            let skipped = array_reader
                .skip_records(gap)
                .map_err(|e| vortex_err!("ArrayReader::skip_records failed: {e}"))?;
            vortex_ensure!(
                skipped == gap,
                "ArrayReader::skip_records skipped {skipped} of {gap} rows"
            );
        }
        let to_read = usize::try_from(span.end - span.start)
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
        row_cursor = span.end;
    }
    array_reader
        .consume_batch()
        .map_err(|e| vortex_err!("ArrayReader::consume_batch failed: {e}"))
}

/// Fast-path `ArrayReader` driver for `RowSet` (Bitmap): avoids `to_runs_vec()` and
/// `BooleanBufferBuilder::append_n` loops by slicing `RowSet` (Bitmap) directly into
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
            if rows.overlaps_range(local_span) {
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
    let unfiltered = read_spans_via_array_reader(
        single_rg,
        descr,
        arrow_target,
        base_row_offset,
        &clusters,
        total_cluster_rows,
    )?;

    let bool_buf = if clusters.len() == 1 {
        let c = &clusters[0];
        let c_len = usize::try_from(c.end - c.start).unwrap_or(0);
        let c_local = (c.start - window_range.start)..(c.end - window_range.start);
        let bit_buf = rows.slice_to_mask(c_local).map_or_else(
            || vortex_buffer::BitBuffer::new_unset(c_len),
            |m| m.to_bit_buffer(),
        );
        BooleanBuffer::from(bit_buf)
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
        BooleanBuffer::from(bit_builder.freeze())
    };

    arrow_select::filter::filter(unfiltered.as_ref(), &BooleanArray::from(bool_buf))
        .map_err(|e| vortex_err!("arrow_select::filter failed: {e}"))
}

// Keep small selections direct. Otherwise target parquet-rs Auto's
// 32 rows per selector, counting a skip and a read per run.
fn max_direct_runs(span: usize) -> usize {
    (span / 64).max(16)
}

/// Drives `ArrayReader` across `rg_runs` starting at `base_row_offset`:
/// - Uses direct `skip_records` + `read_records` for coarse runs.
/// - Uses loaded-page-cluster mask batching when `rg_runs` is heavily fragmented.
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
            .saturating_sub(rg_runs.first().map_or(0, |r| r.start)),
    )
    .unwrap_or(total_selected);

    if rg_runs.len() > max_direct_runs(span_rows)
        && let Some(locs) = sound_locs
    {
        let clusters = build_loaded_page_clusters(locs, start_page_idx, rg_rows, rg_runs);
        let total_cluster_rows: usize = clusters
            .iter()
            .map(|c| usize::try_from(c.end - c.start).unwrap_or(0))
            .sum();
        if total_cluster_rows > 0 {
            let unfiltered = read_spans_via_array_reader(
                single_rg,
                descr,
                arrow_target,
                base_row_offset,
                &clusters,
                total_cluster_rows,
            )?;
            let mut mask_builder = BooleanBufferBuilder::new(total_cluster_rows);
            let mut run_idx = 0usize;
            for cluster in &clusters {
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
            }
            return arrow_select::filter::filter(
                unfiltered.as_ref(),
                &BooleanArray::from(mask_builder.finish()),
            )
            .map_err(|e| vortex_err!("arrow_select::filter failed: {e}"));
        }
    }

    read_spans_via_array_reader(
        single_rg,
        descr,
        arrow_target,
        base_row_offset,
        rg_runs,
        total_selected,
    )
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
    let mut previous_page_end = None;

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

        // Consecutive touched pages form one cluster. Remember the last
        // physical page separately so its trailing rows stay unmaterialized.
        if previous_page_end == Some(page_start)
            && let Some(prev) = clusters.last_mut()
        {
            prev.end = last_ov_end;
        } else {
            clusters.push(first_ov_start..last_ov_end);
        }
        previous_page_end = Some(page_end);
    }

    clusters
}

fn build_leaf_array_reader(
    single_rg: &SingleColumnRowGroup<'_>,
    descr: &ColumnDescPtr,
    arrow_target: ArrowDataType,
    batch_size: usize,
) -> VortexResult<Box<dyn ArrayReader>> {
    let page_iter = single_rg
        .page_iterator()
        .map_err(|e| vortex_err!("SingleColumnRowGroup::page_iterator: {e}"))?;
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
        PhysicalType::BYTE_ARRAY => {
            make_byte_view_array_reader(page_iter, col_desc, arrow_opt, batch_size, None)
                .map_err(|e| vortex_err!("make_byte_view_array_reader: {e}"))?
        }
        PhysicalType::FIXED_LEN_BYTE_ARRAY => {
            make_fixed_len_byte_array_reader(page_iter, col_desc, arrow_opt, batch_size, None)
                .map_err(|e| vortex_err!("make_fixed_len_byte_array_reader: {e}"))?
        }
    };
    Ok(reader)
}
