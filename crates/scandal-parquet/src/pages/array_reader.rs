//! Flat and nested Parquet page readers over resident bytes.
use std::borrow::Borrow;
use std::ops::Range;
use std::sync::Arc;

use super::PageValidity;
use super::vortex_page::PageValues;
use crate::metadata::pq_err;
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_schema::{DataType as ArrowDataType, TimeUnit as ArrowTimeUnit};
use bytes::Bytes;
use parquet::arrow::array_reader::{
    ArrayReader, PrimitiveArrayReader, make_byte_array_reader, make_byte_view_array_reader,
    make_fixed_len_byte_array_reader,
};
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::{Page, PageIterator, PageMetadata, PageReader};
use parquet::data_type::{BoolType, DoubleType, FloatType, Int32Type, Int64Type, Int96Type};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::schema::types::{ColumnDescPtr, ColumnDescriptor};
use vortex_array::arrays::{ExtensionArray, PrimitiveArray, VarBinArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_arrow::convert::from_arrow_dyn;
use vortex_buffer::{Alignment, Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_temporal::datetime::{AnyTemporal, TemporalMetadata, TimeUnit as VortexTimeUnit};

use super::decompress::{
    ColMetaHandle, FastSequentialPageReader, PageRangePlanner, PageStream, SparseChunkReader,
};
pub(crate) enum PooledColumnPageReader<M: Borrow<ColumnChunkMetaData>> {
    Indexed {
        reader: Arc<SparseChunkReader>,
        col_meta: M,
        rg_rows: u64,
        locations: Arc<[PageLocation]>,
        dict_pending: bool,
        dict_deferred: bool,
        next_page_idx: usize,
        last_needed_row: u64,
        is_flat: bool,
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
        last_needed_row: u64,
        is_flat: bool,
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
            // Even a page-aligned read can start after dictionary fallback.
            // In that case only an encoded page may ask for the prefix.
            let dict_deferred = dict_range.is_some()
                && reader
                    .first_offset()
                    .is_some_and(|offset| offset >= first_data_off);
            let dict_pending = !dict_deferred && dict_range.is_some();
            Ok(Self::Indexed {
                reader,
                col_meta,
                rg_rows,
                locations: Arc::clone(locs),
                dict_pending,
                dict_deferred,
                next_page_idx: start_page_idx,
                last_needed_row,
                is_flat,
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

    fn resolve_dict_page(
        reader: &Arc<SparseChunkReader>,
        col_meta: &ColumnChunkMetaData,
        rg_rows: u64,
        first_loc: &PageLocation,
    ) -> ParquetResult<Page> {
        let page = PageStream::decode_dictionary_only(
            Arc::clone(reader),
            col_meta,
            rg_rows,
            first_loc.clone(),
        )
        .map_err(|e| ParquetError::General(e.to_string()))?
        .ok_or_else(|| ParquetError::General("Missing Parquet dictionary page".into()))?;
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
                next_page_idx,
                last_needed_row,
                ..
            } => {
                let meta: &ColumnChunkMetaData = (*col_meta).borrow();
                if *dict_pending {
                    *dict_pending = false;
                    match Self::resolve_dict_page(reader, meta, *rg_rows, &locations[0]) {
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
                *next_page_idx += 1;
                let page = PageStream::indexed_page(reader, meta, *rg_rows, loc)
                    .map_err(|err| ParquetError::General(err.to_string()))?;
                Ok(Some(page))
            }
            Self::FastSequential(reader) => reader.get_next_page(),
            Self::Sequential { reader } => reader.get_next_page(),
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
                ..
            } => {
                if !*dict_deferred {
                    return Ok(None);
                }
                *dict_deferred = false;
                let page =
                    Self::resolve_dict_page(reader, (*col_meta).borrow(), *rg_rows, &locations[0])?;
                Ok(Some(page))
            }
            Self::FastSequential(reader) => reader.take_deferred_dictionary(),
            Self::Sequential { reader } => reader.take_deferred_dictionary(),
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

/// Maps `(descr, dtype)` to the optimal Arrow target `DataType` for `ArrayReader`.
pub(super) fn target_arrow_type_for_flat_column(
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
            // Parquet can sign-extend a decimal beyond its precision's minimum width.
            let width = match phys {
                PhysicalType::INT32 => 4,
                PhysicalType::INT64 => 8,
                PhysicalType::FIXED_LEN_BYTE_ARRAY => usize::try_from(descr.type_length()).ok()?,
                // parquet-rs decodes variable byte arrays as Decimal128 or Decimal256.
                PhysicalType::BYTE_ARRAY => 16,
                _ => return None,
            };
            let width = width.max(dec_dt.canonical_values_type().byte_width());
            Some(match width {
                1..=4 => ArrowDataType::Decimal32(p, s),
                5..=8 => ArrowDataType::Decimal64(p, s),
                9..=16 => ArrowDataType::Decimal128(p, s),
                17..=32 => ArrowDataType::Decimal256(p, s),
                _ => return None,
            })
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

/// Read a whole flat chunk when the physical layout or encoding needs parquet-rs.
pub(crate) fn decode_whole(
    meta: &ColumnChunkMetaData,
    dtype: &DType,
    file_len: u64,
    rows: u64,
    range: Range<u64>,
    raw: Bytes,
) -> VortexResult<ArrayRef> {
    let column = meta.column_descr_ptr();
    let target = target_arrow_type_for_flat_column(&column, dtype)
        .ok_or_else(|| vortex_err!("unsupported Parquet leaf {dtype}"))?;
    let reader = Arc::new(SparseChunkReader::from_slices(file_len, &[(range, raw)])?);
    let pages = PooledColumnPageReader::try_new_with_window(
        reader,
        ColMetaHandle::Shared(Arc::new(meta.clone())),
        file_len,
        rows,
        None,
        0,
        rows,
        true,
    )
    .map_err(pq_err)?;
    let iter = SingleChunkPageIterator {
        reader: Some(Box::new(pages)),
    };
    let n = usize::try_from(rows)?;
    let mut reader = leaf_reader(Box::new(iter), Arc::clone(&column), target, n.max(1))?;
    let array = reader.next_batch(n).map_err(pq_err)?;
    vortex_ensure!(
        array.len() == n,
        "ArrayReader returned {} rows, expected {n}",
        array.len()
    );
    convert_arrow_to_vortex(array, &column, dtype)
}

fn leaf_reader(
    pages: Box<dyn PageIterator>,
    column: ColumnDescPtr,
    ty: ArrowDataType,
    batch: usize,
) -> VortexResult<Box<dyn ArrayReader>> {
    macro_rules! primitive {
        ($ty:ty) => {
            return PrimitiveArrayReader::<$ty>::new(pages, column, Some(ty), batch, None)
                .map(|r| Box::new(r) as Box<dyn ArrayReader>)
                .map_err(pq_err)
        };
    }
    let make = match column.physical_type() {
        PhysicalType::BOOLEAN => primitive!(BoolType),
        PhysicalType::INT32 => primitive!(Int32Type),
        PhysicalType::INT64 => primitive!(Int64Type),
        PhysicalType::INT96 => primitive!(Int96Type),
        PhysicalType::FLOAT => primitive!(FloatType),
        PhysicalType::DOUBLE => primitive!(DoubleType),
        PhysicalType::FIXED_LEN_BYTE_ARRAY => make_fixed_len_byte_array_reader,
        PhysicalType::BYTE_ARRAY if ty.is_decimal() => make_byte_array_reader,
        PhysicalType::BYTE_ARRAY => make_byte_view_array_reader,
    };
    make(pages, column, Some(ty), batch, None).map_err(pq_err)
}

/// A payload whose levels have already been consumed. The flat reader sees
/// only the physical values, including for DELTA and BYTE_STREAM_SPLIT.
struct Payload(Option<Page>);

impl Iterator for Payload {
    type Item = ParquetResult<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.take().map(Ok)
    }
}

impl PageReader for Payload {
    fn get_next_page(&mut self) -> ParquetResult<Option<Page>> {
        Ok(self.0.take())
    }

    fn peek_next_page(&mut self) -> ParquetResult<Option<PageMetadata>> {
        Ok(self.0.as_ref().map(|p| PageMetadata {
            num_rows: Some(p.num_values() as usize),
            num_levels: Some(p.num_values() as usize),
            is_dict: false,
        }))
    }

    fn skip_next_page(&mut self) -> ParquetResult<()> {
        self.0 = None;
        Ok(())
    }
}

pub(crate) fn decode_payload(
    descr: &ColumnDescPtr,
    dtype: &DType,
    encoding: Encoding,
    values: PageValues,
) -> VortexResult<ArrayRef> {
    let n = values.validity.present_count();
    let target = target_arrow_type_for_flat_column(descr, dtype)
        .ok_or_else(|| vortex_err!("unsupported Parquet leaf {dtype}"))?;
    let column = Arc::new(ColumnDescriptor::new(
        descr.self_type_ptr(),
        0,
        0,
        descr.path().clone(),
    ));
    let page = Page::DataPage {
        buf: values.bytes,
        num_values: u32::try_from(n)?,
        encoding,
        def_level_encoding: Encoding::RLE,
        rep_level_encoding: Encoding::RLE,
        statistics: None,
    };
    let pages = SingleChunkPageIterator {
        reader: Some(Box::new(Payload(Some(page)))),
    };
    let mut reader = leaf_reader(Box::new(pages), column, target, n.max(1))?;
    let mut array = reader.next_batch(n).map_err(pq_err)?;
    vortex_ensure!(array.len() == n, "short Parquet payload");
    if let PageValidity::Nullable { valid, .. } = values.validity {
        // A required child still occupies a slot beneath a null struct.
        let mut at = 0;
        let indices = arrow_array::UInt32Array::from_iter(valid.iter().map(|present| {
            if present {
                at += 1;
                Some(at - 1)
            } else {
                (!dtype.is_nullable()).then_some(0)
            }
        }));
        array = arrow_select::take::take(&array, &indices, None)?;
    }
    convert_arrow_to_vortex(array, descr, dtype)?.slice(values.rows)
}
