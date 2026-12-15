//! Direct Parquet-to-Vortex page decoders (`PLAIN`, `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`,
//! `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, `RLE` booleans, `INT96`, `Decimal`, and `Extension`).
//!
//! Zero Arrow arrays or `from_arrow_array` calls: decodes directly from decompressed Parquet `Bytes`
//! into Vortex `PrimitiveArray`, `VarBinViewArray` (`BinaryView`), `BoolArray`, `DecimalArray`, and
//! `ExtensionArray`.

use std::sync::Arc;

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::Page;
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, DoubleType, FixedLenByteArray, FixedLenByteArrayType,
    FloatType, Int32Type, Int64Type, Int96,
};
use parquet::encodings::decoding::{
    ByteStreamSplitDecoder, Decoder, DeltaBitPackDecoder, DeltaByteArrayDecoder,
    DeltaLengthByteArrayDecoder, RleValueDecoder, VariableWidthByteStreamSplitDecoder,
};
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::decimal::check_precision;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{
    BoolArray, DecimalArray, ExtensionArray, FixedSizeListArray, PrimitiveArray, VarBinArray,
    VarBinViewArray,
};
use vortex_array::dtype::{
    DType, DecimalDType, DecimalType, NativeDecimalType, Nullability, PType, i256,
};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Alignment, BitBuffer, BitBufferMut, Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::hybrid_codes::{DefLevelSplitter, PageValidity};

/// Stateless direct Parquet-to-Vortex value page decoder.
#[derive(Debug, Default)]
pub struct PlainDecoder;

impl PlainDecoder {
    /// Decodes a flat (`max_rep_level == 0`, `max_def_level <= 1`) non-dictionary Parquet data page
    /// directly into a Vortex [`ArrayRef`] of `dtype`.
    pub fn decode_data_page(
        page: &Page,
        descr: &ColumnDescPtr,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let encoding = page.encoding();
        let (values, page_valid) = DefLevelSplitter::split_flat_page(page, descr.max_def_level())?;
        Self::decode_values_with_validity(
            encoding,
            descr.physical_type(),
            descr.type_length(),
            &values,
            &page_valid,
            dtype,
        )
    }

    /// Decodes `values` encoded with `encoding` and `page_valid` into a Vortex [`ArrayRef`] of `dtype`.
    pub fn decode_values_with_validity(
        encoding: Encoding,
        phys: PhysicalType,
        fixed_type_len: i32,
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        // Unwrap ExtensionArray storage transparently (except INT96 which converts 12B -> i64 nanos).
        if let DType::Extension(ext) = dtype
            && phys != PhysicalType::INT96
        {
            let storage = Self::decode_values_with_validity(
                encoding,
                phys,
                fixed_type_len,
                values,
                page_valid,
                ext.storage_dtype(),
            )?;
            return Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array());
        }

        match phys {
            PhysicalType::BOOLEAN => Self::decode_boolean(encoding, values, page_valid, dtype),
            PhysicalType::INT32 => {
                if let DType::Decimal(dec_dt, _) = dtype {
                    Self::decode_int32_decimal(
                        encoding,
                        values,
                        page_valid,
                        *dec_dt,
                        dtype.is_nullable(),
                    )
                } else {
                    Self::decode_int32(encoding, values, page_valid, dtype)
                }
            }
            PhysicalType::INT64 => {
                if let DType::Decimal(dec_dt, _) = dtype {
                    Self::decode_int64_decimal(
                        encoding,
                        values,
                        page_valid,
                        *dec_dt,
                        dtype.is_nullable(),
                    )
                } else {
                    Self::decode_int64(encoding, values, page_valid, dtype)
                }
            }
            PhysicalType::FLOAT => Self::decode_float32(encoding, values, page_valid, dtype),
            PhysicalType::DOUBLE => Self::decode_float64(encoding, values, page_valid, dtype),
            PhysicalType::BYTE_ARRAY => {
                Self::decode_byte_array(encoding, values, page_valid, dtype)
            }
            PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                let width = usize::try_from(fixed_type_len).map_err(|e| {
                    vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY length {fixed_type_len}: {e}")
                })?;
                Self::decode_fixed_len_byte_array(encoding, width, values, page_valid, dtype)
            }
            PhysicalType::INT96 => Self::decode_int96(encoding, values, page_valid, dtype),
        }
    }

    fn decode_boolean(
        encoding: Encoding,
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let present = page_valid.present_count();
        let present_bits: BitBuffer = match encoding {
            Encoding::PLAIN => {
                let byte_len = present.div_ceil(8);
                vortex_ensure!(
                    values.len() >= byte_len,
                    "Truncated PLAIN BOOLEAN page: need {byte_len} bytes, have {}",
                    values.len()
                );
                // Zero-copy: Parquet PLAIN BOOLEAN is LSB-packed, identical to Vortex `BitBuffer`!
                BitBuffer::new(ByteBuffer::from(values.slice(..byte_len)), present)
            }
            Encoding::RLE => {
                if present == 0 {
                    BitBuffer::empty()
                } else {
                    let mut dec = RleValueDecoder::<BoolType>::new();
                    dec.set_data(values.clone(), present)
                        .map_err(|e| vortex_err!("RleValueDecoder::set_data failed: {e}"))?;
                    let mut bools = vec![false; present];
                    let read = dec
                        .get(&mut bools)
                        .map_err(|e| vortex_err!("RleValueDecoder::get failed: {e}"))?;
                    vortex_ensure!(
                        read == present,
                        "Truncated RLE BOOLEAN page: decoded {read} of {present}"
                    );
                    BitBuffer::from(bools.as_slice())
                }
            }
            other => vortex_bail!("Unsupported BOOLEAN page encoding {other:?}"),
        };

        let validity = page_valid.to_vortex_validity(dtype.is_nullable());
        match page_valid {
            PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                Ok(BoolArray::new(present_bits, validity).into_array())
            }
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                if *present_count == valid.len() {
                    return Ok(BoolArray::new(present_bits, validity).into_array());
                }
                let mut scattered = BitBufferMut::with_capacity(valid.len());
                let mut p_idx = 0usize;
                for &is_v in valid {
                    if is_v {
                        scattered.append(present_bits.value(p_idx));
                        p_idx += 1;
                    } else {
                        scattered.append(false);
                    }
                }
                Ok(BoolArray::new(scattered.freeze(), validity).into_array())
            }
        }
    }

    fn decode_int32(
        encoding: Encoding,
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let DType::Primitive(ptype, _) = dtype else {
            vortex_bail!("Expected Primitive dtype for INT32 physical column, got {dtype}");
        };
        let present = page_valid.present_count();
        let validity = page_valid.to_vortex_validity(dtype.is_nullable());

        // Fast zero-copy path for all-present 32-bit I32 / U32 PLAIN pages!
        if encoding == Encoding::PLAIN
            && page_valid.is_all_present()
            && matches!(ptype, PType::I32 | PType::U32)
        {
            let byte_len = present
                .checked_mul(4)
                .ok_or_else(|| vortex_err!("PLAIN INT32 byte_len overflow"))?;
            vortex_ensure!(
                values.len() >= byte_len,
                "Truncated PLAIN INT32 page: need {byte_len}, have {}",
                values.len()
            );
            let aligned =
                ByteBuffer::from(values.slice(..byte_len)).aligned(Alignment::of::<i32>());
            return Ok(match ptype {
                PType::I32 => {
                    PrimitiveArray::new(Buffer::<i32>::from_byte_buffer(aligned), validity)
                        .into_array()
                }
                PType::U32 => {
                    PrimitiveArray::new(Buffer::<u32>::from_byte_buffer(aligned), validity)
                        .into_array()
                }
                _ => vortex_bail!("Unreachable ptype {ptype}"),
            });
        }

        // Fast narrow PLAIN INT32 -> I8 / I16 / U8 / U16 (with aarch64 NEON for I16)!
        if encoding == Encoding::PLAIN
            && page_valid.is_all_present()
            && matches!(ptype, PType::I8 | PType::I16 | PType::U8 | PType::U16)
        {
            return Self::decode_plain_narrow_all_present(values, present, *ptype, validity);
        }

        let raw_i32 = Self::decode_present_i32_vec(encoding, values, present)?;
        Self::scatter_i32_to_ptype(&raw_i32, page_valid, *ptype, validity)
    }

    fn decode_int64(
        encoding: Encoding,
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let DType::Primitive(ptype, _) = dtype else {
            vortex_bail!("Expected Primitive dtype for INT64 physical column, got {dtype}");
        };
        let present = page_valid.present_count();
        let validity = page_valid.to_vortex_validity(dtype.is_nullable());

        if encoding == Encoding::PLAIN
            && page_valid.is_all_present()
            && matches!(ptype, PType::I64 | PType::U64)
        {
            let byte_len = present
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("PLAIN INT64 byte_len overflow"))?;
            vortex_ensure!(
                values.len() >= byte_len,
                "Truncated PLAIN INT64 page: need {byte_len}, have {}",
                values.len()
            );
            let aligned =
                ByteBuffer::from(values.slice(..byte_len)).aligned(Alignment::of::<i64>());
            return Ok(match ptype {
                PType::I64 => {
                    PrimitiveArray::new(Buffer::<i64>::from_byte_buffer(aligned), validity)
                        .into_array()
                }
                PType::U64 => {
                    PrimitiveArray::new(Buffer::<u64>::from_byte_buffer(aligned), validity)
                        .into_array()
                }
                _ => vortex_bail!("Unreachable ptype {ptype}"),
            });
        }

        let raw_i64 = Self::decode_present_i64_vec(encoding, values, present)?;
        match ptype {
            PType::I64 => Ok(PrimitiveArray::new(
                Self::scatter_slice(&raw_i64, page_valid),
                validity,
            )
            .into_array()),
            PType::U64 => {
                let raw_u64: Vec<u64> = raw_i64
                    .into_iter()
                    .map(|v| u64::from_ne_bytes(v.to_ne_bytes()))
                    .collect();
                Ok(
                    PrimitiveArray::new(Self::scatter_slice(&raw_u64, page_valid), validity)
                        .into_array(),
                )
            }
            other => vortex_bail!("Unsupported target PType {other} for INT64 physical column"),
        }
    }

    fn decode_float32(
        encoding: Encoding,
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let present = page_valid.present_count();
        let validity = page_valid.to_vortex_validity(dtype.is_nullable());

        if encoding == Encoding::PLAIN && page_valid.is_all_present() {
            let byte_len = present
                .checked_mul(4)
                .ok_or_else(|| vortex_err!("PLAIN FLOAT byte_len overflow"))?;
            vortex_ensure!(values.len() >= byte_len, "Truncated PLAIN FLOAT page");
            let aligned =
                ByteBuffer::from(values.slice(..byte_len)).aligned(Alignment::of::<f32>());
            return Ok(
                PrimitiveArray::new(Buffer::<f32>::from_byte_buffer(aligned), validity)
                    .into_array(),
            );
        }

        let decoded: Vec<f32> = match encoding {
            Encoding::PLAIN => {
                let need = present
                    .checked_mul(4)
                    .ok_or_else(|| vortex_err!("FLOAT overflow"))?;
                vortex_ensure!(values.len() >= need, "Truncated PLAIN FLOAT page");
                values[..need]
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|c| f32::from_le_bytes(*c))
                    .collect()
            }
            Encoding::BYTE_STREAM_SPLIT => {
                let mut dec = ByteStreamSplitDecoder::<FloatType>::new();
                dec.set_data(values.clone(), present)
                    .map_err(|e| vortex_err!("ByteStreamSplitDecoder(FLOAT)::set_data: {e}"))?;
                let mut out = vec![0.0f32; present];
                let read = dec
                    .get(&mut out)
                    .map_err(|e| vortex_err!("ByteStreamSplitDecoder(FLOAT)::get: {e}"))?;
                vortex_ensure!(
                    read == present,
                    "Truncated BYTE_STREAM_SPLIT FLOAT page: decoded {read} of {present}"
                );
                out
            }
            other => vortex_bail!("Unsupported FLOAT encoding {other:?}"),
        };
        Ok(PrimitiveArray::new(Self::scatter_slice(&decoded, page_valid), validity).into_array())
    }

    fn decode_float64(
        encoding: Encoding,
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let present = page_valid.present_count();
        let validity = page_valid.to_vortex_validity(dtype.is_nullable());

        if encoding == Encoding::PLAIN && page_valid.is_all_present() {
            let byte_len = present
                .checked_mul(8)
                .ok_or_else(|| vortex_err!("PLAIN DOUBLE byte_len overflow"))?;
            vortex_ensure!(values.len() >= byte_len, "Truncated PLAIN DOUBLE page");
            let aligned =
                ByteBuffer::from(values.slice(..byte_len)).aligned(Alignment::of::<f64>());
            return Ok(
                PrimitiveArray::new(Buffer::<f64>::from_byte_buffer(aligned), validity)
                    .into_array(),
            );
        }

        let decoded: Vec<f64> = match encoding {
            Encoding::PLAIN => {
                let need = present
                    .checked_mul(8)
                    .ok_or_else(|| vortex_err!("DOUBLE overflow"))?;
                vortex_ensure!(values.len() >= need, "Truncated PLAIN DOUBLE page");
                values[..need]
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|c| f64::from_le_bytes(*c))
                    .collect()
            }
            Encoding::BYTE_STREAM_SPLIT => {
                let mut dec = ByteStreamSplitDecoder::<DoubleType>::new();
                dec.set_data(values.clone(), present)
                    .map_err(|e| vortex_err!("ByteStreamSplitDecoder(DOUBLE)::set_data: {e}"))?;
                let mut out = vec![0.0f64; present];
                let read = dec
                    .get(&mut out)
                    .map_err(|e| vortex_err!("ByteStreamSplitDecoder(DOUBLE)::get: {e}"))?;
                vortex_ensure!(
                    read == present,
                    "Truncated BYTE_STREAM_SPLIT DOUBLE page: decoded {read} of {present}"
                );
                out
            }
            other => vortex_bail!("Unsupported DOUBLE encoding {other:?}"),
        };
        Ok(PrimitiveArray::new(Self::scatter_slice(&decoded, page_valid), validity).into_array())
    }

    /// Zero-copy `PLAIN BYTE_ARRAY` & `DELTA_LENGTH_BYTE_ARRAY` -> single `ByteBuffer` + `Buffer<BinaryView>`
    /// -> `VarBinViewArray` (zero per-row `Bytes` allocs!), plus `DELTA_BYTE_ARRAY`.
    pub fn decode_byte_array(
        encoding: Encoding,
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            matches!(dtype, DType::Utf8(_) | DType::Binary(_)),
            "Parquet BYTE_ARRAY requires Utf8 or Binary dtype, got {dtype}"
        );
        let present = page_valid.present_count();
        let validity = page_valid.to_vortex_validity(dtype.is_nullable());

        match encoding {
            Encoding::PLAIN => {
                let mut views = BufferMut::<BinaryView>::with_capacity(page_valid.logical_len());
                Self::append_plain_views_fused(values, page_valid, 0, dtype.is_utf8(), &mut views)?;
                let backing: Arc<[ByteBuffer]> = if values.is_empty() {
                    Arc::from([] as [ByteBuffer; 0])
                } else {
                    Arc::from([ByteBuffer::from(values.clone())])
                };
                // SAFETY: `append_plain_views_fused` validates every offset/length against `values`,
                // builds views at buffer index `0`, pads null slots with `BinaryView::empty_view()`,
                // and SIMD-validates UTF-8 via `parquet::utf8::check_valid_utf8` when `dtype.is_utf8()`.
                Ok(unsafe {
                    VarBinViewArray::new_unchecked(views.freeze(), backing, dtype.clone(), validity)
                }
                .into_array())
            }
            Encoding::DELTA_LENGTH_BYTE_ARRAY => {
                let mut dec = DeltaLengthByteArrayDecoder::<ByteArrayType>::new();
                dec.set_data(values.clone(), present)
                    .map_err(|e| vortex_err!("DeltaLengthByteArrayDecoder::set_data: {e}"))?;
                let mut items = vec![ByteArray::default(); present];
                let read = dec
                    .get(&mut items)
                    .map_err(|e| vortex_err!("DeltaLengthByteArrayDecoder::get: {e}"))?;
                vortex_ensure!(
                    read == present,
                    "Truncated DELTA_LENGTH_BYTE_ARRAY page: decoded {read} of {present}"
                );
                vortex_ensure!(
                    u32::try_from(values.len()).is_ok(),
                    "DELTA_LENGTH_BYTE_ARRAY payload exceeds 4GiB BinaryView limit"
                );
                let check_utf8 = dtype.is_utf8();
                let base_ptr = values.as_ptr() as usize;
                let mut views = BufferMut::<BinaryView>::with_capacity(page_valid.logical_len());
                let mut item_iter = items.into_iter();
                let emit_present = |item: ByteArray| -> VortexResult<BinaryView> {
                    let slice = item.data();
                    if check_utf8 && !Self::is_valid_utf8_slice(slice) {
                        vortex_bail!("Invalid UTF-8 in DELTA_LENGTH_BYTE_ARRAY page");
                    }
                    let ptr = slice.as_ptr() as usize;
                    let len = slice.len();
                    vortex_ensure!(
                        ptr >= base_ptr && (ptr - base_ptr).saturating_add(len) <= values.len(),
                        "DELTA_LENGTH_BYTE_ARRAY slice outside page buffer"
                    );
                    let start = ptr - base_ptr;
                    let raw_len = u32::try_from(len)
                        .map_err(|_| vortex_err!("DELTA_LENGTH_BYTE_ARRAY item > 4GiB"))?;
                    Ok(Self::make_binary_view_inline(
                        values, start, len, raw_len, 0,
                    ))
                };
                match page_valid {
                    PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                        for item in item_iter {
                            views.push(emit_present(item)?);
                        }
                    }
                    PageValidity::Nullable { valid, .. } => {
                        for &is_v in valid {
                            if is_v {
                                let item = item_iter.next().ok_or_else(|| {
                                    vortex_err!("Validity exceeds DELTA_LENGTH_BYTE_ARRAY items")
                                })?;
                                views.push(emit_present(item)?);
                            } else {
                                views.push(BinaryView::empty_view());
                            }
                        }
                    }
                }
                let backing: Arc<[ByteBuffer]> = if values.is_empty() {
                    Arc::from([] as [ByteBuffer; 0])
                } else {
                    Arc::from([ByteBuffer::from(values.clone())])
                };
                // SAFETY: `DeltaLengthByteArrayDecoder` slices directly from `values` (`base_ptr`),
                // and all slices and UTF-8 invariants were validated above.
                Ok(unsafe {
                    VarBinViewArray::new_unchecked(views.freeze(), backing, dtype.clone(), validity)
                }
                .into_array())
            }
            Encoding::DELTA_BYTE_ARRAY => Self::decode_delta_byte_array(values, page_valid, dtype),
            other => vortex_bail!("Unsupported BYTE_ARRAY encoding {other:?}"),
        }
    }

    /// Constructs a `BinaryView` inline:
    /// - `size == 0`: `BinaryView::empty_view()`.
    /// - `size > 12`: `BinaryView::new_ref`.
    /// - `1 <= size <= 12`: `BinaryView::make_view`.
    #[inline(always)]
    pub(crate) fn make_binary_view_inline(
        buf: &[u8],
        start: usize,
        size: usize,
        raw_len: u32,
        buf_index: u32,
    ) -> BinaryView {
        let start_u32 = u32::try_from(start).unwrap_or(u32::MAX);
        if size > BinaryView::MAX_INLINED_SIZE {
            BinaryView::new_ref(
                raw_len,
                [buf[start], buf[start + 1], buf[start + 2], buf[start + 3]],
                buf_index,
                start_u32,
            )
        } else if size == 0 {
            BinaryView::empty_view()
        } else {
            BinaryView::make_view(&buf[start..start + size], buf_index, start_u32)
        }
    }

    /// Validates UTF-8 via `simdutf8` (`parquet::utf8::check_valid_utf8`).
    #[inline(always)]
    pub(crate) fn is_valid_utf8_slice(slice: &[u8]) -> bool {
        parquet::utf8::check_valid_utf8(slice).is_ok()
    }

    /// Single-pass fused `PLAIN BYTE_ARRAY` `BinaryView` builder + NEON `simdutf8` validator!
    /// Walks the serial `[4B len | payload]` pointer chain **ONCE** instead of twice, writing
    /// directly into `views.spare_capacity_mut()` and validating contiguous ASCII-header spans via
    /// `parquet::utf8::check_valid_utf8`.
    pub(crate) fn append_plain_views_fused(
        buffer: &[u8],
        page_valid: &PageValidity,
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
    ) -> VortexResult<()> {
        let logical_len = page_valid.logical_len();
        if logical_len == 0 {
            return Ok(());
        }
        vortex_ensure!(
            u32::try_from(buffer.len()).is_ok(),
            "PLAIN BYTE_ARRAY page buffer ({} bytes) exceeds 4GiB BinaryView limit",
            buffer.len()
        );
        views.reserve(logical_len);
        let base_len = views.len();
        let buf_len = buffer.len();
        let mut cursor = 0usize;
        let mut utf8_run_start = 0usize;

        {
            let spare = &mut views.spare_capacity_mut()[..logical_len];
            match page_valid {
                PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                    for slot in spare.iter_mut().take(*n) {
                        if cursor.wrapping_add(4) > buf_len || cursor > buf_len - 4 {
                            vortex_bail!("Truncated PLAIN BYTE_ARRAY length at {cursor}");
                        }
                        let raw_len = u32::from_le_bytes([
                            buffer[cursor],
                            buffer[cursor + 1],
                            buffer[cursor + 2],
                            buffer[cursor + 3],
                        ]);
                        let size = raw_len as usize;
                        let start = cursor + 4;
                        if size > buf_len - start {
                            vortex_bail!(
                                "Truncated PLAIN BYTE_ARRAY payload at {start}..{}",
                                start.saturating_add(size)
                            );
                        }
                        if check_utf8 && (raw_len & 0x8080_8080) != 0 {
                            vortex_ensure!(
                                parquet::utf8::check_valid_utf8(&buffer[utf8_run_start..cursor])
                                    .is_ok(),
                                "Invalid UTF-8 in PLAIN BYTE_ARRAY page"
                            );
                            utf8_run_start = start;
                        }
                        slot.write(Self::make_binary_view_inline(
                            buffer, start, size, raw_len, buf_index,
                        ));
                        cursor = start + size;
                    }
                }
                PageValidity::Nullable { valid, .. } => {
                    for (slot, &is_v) in spare.iter_mut().zip(valid.iter()) {
                        if is_v {
                            if cursor > buf_len.saturating_sub(4) || buf_len < 4 {
                                vortex_bail!("Truncated PLAIN BYTE_ARRAY length at {cursor}");
                            }
                            let raw_len = u32::from_le_bytes([
                                buffer[cursor],
                                buffer[cursor + 1],
                                buffer[cursor + 2],
                                buffer[cursor + 3],
                            ]);
                            let size = raw_len as usize;
                            let start = cursor + 4;
                            if size > buf_len - start {
                                vortex_bail!(
                                    "Truncated PLAIN BYTE_ARRAY payload at {start}..{}",
                                    start.saturating_add(size)
                                );
                            }
                            if check_utf8 && (raw_len & 0x8080_8080) != 0 {
                                vortex_ensure!(
                                    parquet::utf8::check_valid_utf8(
                                        &buffer[utf8_run_start..cursor]
                                    )
                                    .is_ok(),
                                    "Invalid UTF-8 in PLAIN BYTE_ARRAY page"
                                );
                                utf8_run_start = start;
                            }
                            slot.write(Self::make_binary_view_inline(
                                buffer, start, size, raw_len, buf_index,
                            ));
                            cursor = start + size;
                        } else {
                            slot.write(BinaryView::empty_view());
                        }
                    }
                }
            }
        }

        if check_utf8 && utf8_run_start < cursor {
            vortex_ensure!(
                parquet::utf8::check_valid_utf8(&buffer[utf8_run_start..cursor]).is_ok(),
                "Invalid UTF-8 in PLAIN BYTE_ARRAY page"
            );
        }
        // SAFETY: every slot in `spare[..logical_len]` was initialized before reaching this line.
        unsafe {
            views.set_len(base_len + logical_len);
        }
        Ok(())
    }

    /// Bulk-validates UTF-8 over a `PLAIN` `BYTE_ARRAY` buffer `[4B len | bytes]...`.
    /// ASCII length headers allow contiguous `simdutf8` sweeps without per-string calls!
    pub fn validate_plain_utf8(buffer: &[u8], present_count: usize) -> VortexResult<()> {
        let buf_len = buffer.len();
        let mut cursor = 0usize;
        let mut run_start = 0usize;
        for _ in 0..present_count {
            if buf_len < 4 || cursor > buf_len - 4 {
                vortex_bail!("Truncated PLAIN BYTE_ARRAY length at {cursor}");
            }
            let raw_len = u32::from_le_bytes([
                buffer[cursor],
                buffer[cursor + 1],
                buffer[cursor + 2],
                buffer[cursor + 3],
            ]);
            let size = raw_len as usize;
            let start = cursor + 4;
            if size > buf_len - start {
                vortex_bail!(
                    "Truncated PLAIN BYTE_ARRAY payload: need {}, have {buf_len}",
                    start.saturating_add(size)
                );
            }
            if (raw_len & 0x8080_8080) != 0 {
                vortex_ensure!(
                    parquet::utf8::check_valid_utf8(&buffer[run_start..cursor]).is_ok(),
                    "Invalid UTF-8 in PLAIN BYTE_ARRAY page"
                );
                run_start = start;
            }
            cursor = start + size;
        }
        if run_start < cursor {
            vortex_ensure!(
                parquet::utf8::check_valid_utf8(&buffer[run_start..cursor]).is_ok(),
                "Invalid UTF-8 in PLAIN BYTE_ARRAY page"
            );
        }
        Ok(())
    }

    /// Builds `Buffer<BinaryView>` over a `PLAIN` `BYTE_ARRAY` buffer (`buffer_index = 0`).
    pub fn build_plain_views(
        buffer: &[u8],
        page_valid: &PageValidity,
    ) -> VortexResult<Buffer<BinaryView>> {
        let mut views = BufferMut::<BinaryView>::with_capacity(page_valid.logical_len());
        Self::append_plain_views_fused(buffer, page_valid, 0, false, &mut views)?;
        Ok(views.freeze())
    }

    fn decode_delta_byte_array(
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let present = page_valid.present_count();
        let mut items = vec![ByteArray::default(); present];
        if present > 0 {
            let mut dec = DeltaByteArrayDecoder::<ByteArrayType>::new();
            dec.set_data(values.clone(), present)
                .map_err(|e| vortex_err!("DeltaByteArrayDecoder::set_data: {e}"))?;
            let read = dec
                .get(&mut items)
                .map_err(|e| vortex_err!("DeltaByteArrayDecoder::get: {e}"))?;
            vortex_ensure!(
                read == present,
                "Truncated DELTA_BYTE_ARRAY page: decoded {read} of {present}"
            );
        }

        let total_long_bytes: usize = items
            .iter()
            .map(|it| it.data().len())
            .filter(|&l| l > BinaryView::MAX_INLINED_SIZE)
            .sum();
        let mut payload = Vec::<u8>::with_capacity(total_long_bytes);
        let mut views = BufferMut::<BinaryView>::with_capacity(page_valid.logical_len());
        let mut item_iter = items.into_iter();
        let emit_present = |item: ByteArray,
                            views: &mut BufferMut<BinaryView>,
                            payload: &mut Vec<u8>|
         -> VortexResult<()> {
            let slice = item.data();
            if dtype.is_utf8() && !Self::is_valid_utf8_slice(slice) {
                vortex_bail!("Invalid UTF-8 in DELTA_BYTE_ARRAY page");
            }
            if slice.len() > BinaryView::MAX_INLINED_SIZE {
                let offset = u32::try_from(payload.len())
                    .map_err(|e| vortex_err!("DELTA_BYTE_ARRAY payload > 4GiB: {e}"))?;
                let raw_len = u32::try_from(slice.len())
                    .map_err(|e| vortex_err!("DELTA_BYTE_ARRAY item > 4GiB: {e}"))?;
                payload.extend_from_slice(slice);
                views.push(BinaryView::new_ref(
                    raw_len,
                    [slice[0], slice[1], slice[2], slice[3]],
                    0,
                    offset,
                ));
            } else {
                views.push(BinaryView::make_view(slice, 0, 0));
            }
            Ok(())
        };

        match page_valid {
            PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                for item in item_iter {
                    emit_present(item, &mut views, &mut payload)?;
                }
            }
            PageValidity::Nullable { valid, .. } => {
                for &is_v in valid {
                    if is_v {
                        let item = item_iter.next().ok_or_else(|| {
                            vortex_err!("Validity exceeds DELTA_BYTE_ARRAY items")
                        })?;
                        emit_present(item, &mut views, &mut payload)?;
                    } else {
                        views.push(BinaryView::empty_view());
                    }
                }
            }
        }
        let validity = page_valid.to_vortex_validity(dtype.is_nullable());
        let backing: Arc<[ByteBuffer]> = if payload.is_empty() {
            Arc::from([] as [ByteBuffer; 0])
        } else {
            Arc::from([ByteBuffer::from(payload)])
        };
        // SAFETY: `views` and `backing` were constructed in lockstep and UTF-8 was verified above.
        Ok(unsafe {
            VarBinViewArray::new_unchecked(views.freeze(), backing, dtype.clone(), validity)
        }
        .into_array())
    }

    pub(crate) fn decode_fixed_len_raw_bytes(
        encoding: Encoding,
        width: usize,
        values: &Bytes,
        present: usize,
    ) -> VortexResult<Bytes> {
        let need = present
            .checked_mul(width)
            .ok_or_else(|| vortex_err!("FIXED_LEN_BYTE_ARRAY byte_len overflow"))?;
        if present == 0 || need == 0 {
            return Ok(Bytes::new());
        }
        match encoding {
            Encoding::PLAIN => {
                vortex_ensure!(
                    values.len() >= need,
                    "Truncated FIXED_LEN_BYTE_ARRAY page: need {need}, have {}",
                    values.len()
                );
                Ok(values.slice(..need))
            }
            Encoding::BYTE_STREAM_SPLIT => {
                let width_i32 = i32::try_from(width)
                    .map_err(|e| vortex_err!("FIXED_LEN_BYTE_ARRAY width overflow: {e}"))?;
                let mut dec =
                    VariableWidthByteStreamSplitDecoder::<FixedLenByteArrayType>::new(width_i32);
                dec.set_data(values.slice(..need.min(values.len())), present)
                    .map_err(|e| {
                        vortex_err!("VariableWidthByteStreamSplitDecoder::set_data: {e}")
                    })?;
                vortex_ensure!(
                    values.len() >= need,
                    "Truncated BYTE_STREAM_SPLIT FIXED_LEN_BYTE_ARRAY page: need {need}, have {}",
                    values.len()
                );
                let mut items = vec![FixedLenByteArray::default(); present];
                let read = dec
                    .get(&mut items)
                    .map_err(|e| vortex_err!("VariableWidthByteStreamSplitDecoder::get: {e}"))?;
                vortex_ensure!(read == present, "Truncated BYTE_STREAM_SPLIT FLBA page");
                let mut out = Vec::with_capacity(need);
                for item in &items {
                    out.extend_from_slice(item.data());
                }
                Ok(Bytes::from(out))
            }
            Encoding::DELTA_BYTE_ARRAY => {
                let mut dec = DeltaByteArrayDecoder::<FixedLenByteArrayType>::new();
                dec.set_data(values.clone(), present)
                    .map_err(|e| vortex_err!("DeltaByteArrayDecoder(FLBA)::set_data: {e}"))?;
                let mut items = vec![FixedLenByteArray::default(); present];
                let read = dec
                    .get(&mut items)
                    .map_err(|e| vortex_err!("DeltaByteArrayDecoder(FLBA)::get: {e}"))?;
                vortex_ensure!(read == present, "Truncated DELTA_BYTE_ARRAY FLBA page");
                let mut out = Vec::with_capacity(need);
                for item in &items {
                    let s = item.data();
                    vortex_ensure!(
                        s.len() == width,
                        "Invalid DELTA_BYTE_ARRAY FIXED_LEN_BYTE_ARRAY length {} != {width}",
                        s.len()
                    );
                    out.extend_from_slice(s);
                }
                Ok(Bytes::from(out))
            }
            other => vortex_bail!("Unsupported FIXED_LEN_BYTE_ARRAY encoding {other:?}"),
        }
    }

    fn decode_fixed_len_byte_array(
        encoding: Encoding,
        width: usize,
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let present = page_valid.present_count();
        let raw_contiguous = Self::decode_fixed_len_raw_bytes(encoding, width, values, present)?;

        if let DType::Decimal(dec_dt, _) = dtype {
            return Self::decode_be_bytes_to_decimal(
                &raw_contiguous,
                width,
                page_valid,
                *dec_dt,
                dtype.is_nullable(),
            );
        }

        // `vortex.uuid` storage (`FixedSizeList<u8, N>`): zero-copy when all-present, scattered on nulls.
        if let DType::FixedSizeList(elem, list_size, _) = dtype
            && matches!(elem.as_ref(), DType::Primitive(PType::U8, _))
        {
            vortex_ensure!(
                width == usize::try_from(*list_size).unwrap_or(usize::MAX),
                "FIXED_LEN_BYTE_ARRAY width {width} != FixedSizeList size {list_size}"
            );
            let validity = page_valid.to_vortex_validity(dtype.is_nullable());
            let logical_len = page_valid.logical_len();
            let u8_buf = match page_valid {
                PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                    Buffer::<u8>::from_byte_buffer(ByteBuffer::from(raw_contiguous))
                }
                PageValidity::Nullable {
                    valid,
                    present_count,
                } => {
                    if *present_count == valid.len() {
                        Buffer::<u8>::from_byte_buffer(ByteBuffer::from(raw_contiguous))
                    } else {
                        let mut out = BufferMut::<u8>::with_capacity(logical_len * width);
                        let mut p = 0usize;
                        for &is_v in valid {
                            if is_v {
                                let s = p * width;
                                out.extend_from_slice(&raw_contiguous[s..s + width]);
                                p += 1;
                            } else {
                                out.push_n(0u8, width);
                            }
                        }
                        out.freeze()
                    }
                }
            };
            let u8_arr = PrimitiveArray::new(u8_buf, Validity::NonNullable).into_array();
            return Ok(
                FixedSizeListArray::try_new(u8_arr, *list_size, validity, logical_len)?
                    .into_array(),
            );
        }

        // Plain `FixedSizeBinary(N)` (`DType::Binary`): zero-copy `VarBinArray` (`i32`/`i64` offsets)
        // over `raw_contiguous` (null slots repeat the previous offset -> 0 byte copies, and Arrow
        // export emits `DataType::Binary` which casts cleanly to `DataType::FixedSizeBinary(N)`!).
        Self::build_fixed_len_varbin_array(raw_contiguous, width, page_valid, dtype.is_nullable())
    }

    pub(crate) fn build_fixed_len_varbin_array(
        raw_contiguous: Bytes,
        width: usize,
        page_valid: &PageValidity,
        nullable: bool,
    ) -> VortexResult<ArrayRef> {
        let logical_len = page_valid.logical_len();
        let validity = page_valid.to_vortex_validity(nullable);
        let bin_dt = DType::Binary(if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        });
        let total_bytes = raw_contiguous.len();
        let offsets_arr = if let Ok(w_i32) = i32::try_from(width)
            && i32::try_from(total_bytes).is_ok()
        {
            let mut offsets = BufferMut::<i32>::with_capacity(logical_len + 1);
            offsets.push(0);
            match page_valid {
                PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                    let mut cur = 0i32;
                    for _ in 0..*n {
                        cur += w_i32;
                        offsets.push(cur);
                    }
                }
                PageValidity::Nullable { valid, .. } => {
                    let mut cur = 0i32;
                    for &is_v in valid {
                        if is_v {
                            cur += w_i32;
                        }
                        offsets.push(cur);
                    }
                }
            }
            PrimitiveArray::new(offsets.freeze(), Validity::NonNullable).into_array()
        } else {
            let w_i64 = i64::try_from(width)
                .map_err(|e| vortex_err!("FixedSizeBinary width overflow: {e}"))?;
            let mut offsets = BufferMut::<i64>::with_capacity(logical_len + 1);
            offsets.push(0);
            match page_valid {
                PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                    let mut cur = 0i64;
                    for _ in 0..*n {
                        cur += w_i64;
                        offsets.push(cur);
                    }
                }
                PageValidity::Nullable { valid, .. } => {
                    let mut cur = 0i64;
                    for &is_v in valid {
                        if is_v {
                            cur += w_i64;
                        }
                        offsets.push(cur);
                    }
                }
            }
            PrimitiveArray::new(offsets.freeze(), Validity::NonNullable).into_array()
        };
        // SAFETY: `offsets_arr` is non-nullable monotonic non-negative integers of length
        // `logical_len + 1` ending at `present * width == raw_contiguous.len()`, and `bin_dt`
        // nullability matches `validity`.
        Ok(unsafe {
            VarBinArray::new_unchecked(
                offsets_arr,
                ByteBuffer::from(raw_contiguous),
                bin_dt,
                validity,
            )
        }
        .into_array())
    }

    fn decode_int96(
        encoding: Encoding,
        values: &Bytes,
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            encoding == Encoding::PLAIN,
            "Unsupported INT96 encoding {encoding:?}"
        );
        let present = page_valid.present_count();
        let need = present
            .checked_mul(12)
            .ok_or_else(|| vortex_err!("INT96 byte_len overflow"))?;
        vortex_ensure!(values.len() >= need, "Truncated INT96 page");

        let nanos_vec: Vec<i64> = values[..need]
            .as_chunks::<12>()
            .0
            .iter()
            .map(Self::int96_bytes_to_nanos)
            .collect();
        let validity = page_valid.to_vortex_validity(dtype.is_nullable());
        let buf = Self::scatter_slice(&nanos_vec, page_valid);
        let prim = PrimitiveArray::new(buf, validity).into_array();
        match dtype {
            DType::Extension(ext) => Ok(ExtensionArray::try_new(ext.clone(), prim)?.into_array()),
            DType::Primitive(PType::I64, _) => Ok(prim),
            other => vortex_bail!("Unsupported target DType {other} for INT96 column"),
        }
    }

    #[inline]
    pub(crate) fn int96_bytes_to_nanos(b: &[u8; 12]) -> i64 {
        let mut val = Int96::new();
        val.set_data(
            u32::from_le_bytes([b[0], b[1], b[2], b[3]]),
            u32::from_le_bytes([b[4], b[5], b[6], b[7]]),
            u32::from_le_bytes([b[8], b[9], b[10], b[11]]),
        );
        val.to_nanos()
    }

    fn decode_int32_decimal(
        encoding: Encoding,
        values: &Bytes,
        page_valid: &PageValidity,
        dec_dt: DecimalDType,
        nullable: bool,
    ) -> VortexResult<ArrayRef> {
        let raw = Self::decode_present_i32_vec(encoding, values, page_valid.present_count())?;
        let validity = page_valid.to_vortex_validity(nullable);
        Self::build_decimal_from_i128_iter(
            raw.into_iter().map(i128::from),
            page_valid,
            dec_dt,
            validity,
        )
    }

    fn decode_int64_decimal(
        encoding: Encoding,
        values: &Bytes,
        page_valid: &PageValidity,
        dec_dt: DecimalDType,
        nullable: bool,
    ) -> VortexResult<ArrayRef> {
        let raw = Self::decode_present_i64_vec(encoding, values, page_valid.present_count())?;
        let validity = page_valid.to_vortex_validity(nullable);
        Self::build_decimal_from_i128_iter(
            raw.into_iter().map(i128::from),
            page_valid,
            dec_dt,
            validity,
        )
    }

    pub(crate) fn decode_be_bytes_to_decimal(
        raw_bytes: &[u8],
        width: usize,
        page_valid: &PageValidity,
        dec_dt: DecimalDType,
        nullable: bool,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            (1..=32).contains(&width),
            "Decimal FIXED_LEN_BYTE_ARRAY width {width} out of 1..=32 range"
        );
        let validity = page_valid.to_vortex_validity(nullable);
        if dec_dt.canonical_values_type() == DecimalType::I256 {
            let vals: Vec<i256> = raw_bytes
                .chunks_exact(width)
                .map(Self::be_twos_complement_to_i256)
                .collect();
            let buf = Self::scatter_slice(&vals, page_valid);
            return Self::checked_decimal(buf, dec_dt, validity);
        }
        if width > 16 {
            for bytes in raw_bytes.chunks_exact(width) {
                let (prefix, low) = bytes.split_at(width - 16);
                let sign = if low[0] & 0x80 == 0 { 0 } else { 0xff };
                vortex_ensure!(
                    prefix.iter().all(|&b| b == sign),
                    "Decimal value overflows i128"
                );
            }
        }
        let iter = raw_bytes
            .chunks_exact(width)
            .map(Self::be_twos_complement_to_i128);
        Self::build_decimal_from_i128_iter(iter, page_valid, dec_dt, validity)
    }

    #[inline]
    pub(crate) fn be_twos_complement_to_i128(bytes: &[u8]) -> i128 {
        let sign_fill = if bytes.first().is_some_and(|&b| (b & 0x80) != 0) {
            0xffu8
        } else {
            0x00u8
        };
        let mut buf = [sign_fill; 16];
        let copy_len = bytes.len().min(16);
        buf[16 - copy_len..].copy_from_slice(&bytes[bytes.len() - copy_len..]);
        i128::from_be_bytes(buf)
    }

    #[inline]
    pub(crate) fn be_twos_complement_to_i256(bytes: &[u8]) -> i256 {
        let sign_fill = if bytes.first().is_some_and(|&b| (b & 0x80) != 0) {
            0xffu8
        } else {
            0x00u8
        };
        let mut buf = [sign_fill; 32];
        let copy_len = bytes.len().min(32);
        buf[32 - copy_len..].copy_from_slice(&bytes[bytes.len() - copy_len..]);
        let hi = i128::from_be_bytes([
            buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7], buf[8], buf[9],
            buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
        ]);
        let lo = u128::from_be_bytes([
            buf[16], buf[17], buf[18], buf[19], buf[20], buf[21], buf[22], buf[23], buf[24],
            buf[25], buf[26], buf[27], buf[28], buf[29], buf[30], buf[31],
        ]);
        i256::from_parts(lo, hi)
    }

    fn checked_decimal<T: NativeDecimalType>(
        values: Buffer<T>,
        dtype: DecimalDType,
        validity: Validity,
    ) -> VortexResult<ArrayRef> {
        // Null slots are zero-filled, so we can check every slot without executing validity.
        check_precision(values.as_slice(), &Mask::AllTrue(values.len()), dtype)?;
        // SAFETY: Both decoders use the canonical width and scatter to the validity length.
        // The precision check above covers all present values.
        Ok(unsafe { DecimalArray::new_unchecked(values, dtype, validity) }.into_array())
    }

    pub(crate) fn build_decimal_from_i128_iter(
        mut iter: impl Iterator<Item = i128>,
        page_valid: &PageValidity,
        dec_dt: DecimalDType,
        validity: Validity,
    ) -> VortexResult<ArrayRef> {
        macro_rules! build_canon {
            ($ty:ty) => {{
                let mut out = BufferMut::<$ty>::with_capacity(page_valid.logical_len());
                match page_valid {
                    PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                        for _ in 0..*n {
                            let v = iter
                                .next()
                                .ok_or_else(|| vortex_err!("Short decimal value stream"))?;
                            let narrow = <$ty>::try_from(v).map_err(|_| {
                                vortex_err!("Decimal value {v} overflows canonical width")
                            })?;
                            out.push(narrow);
                        }
                    }
                    PageValidity::Nullable { valid, .. } => {
                        for &is_v in valid {
                            if is_v {
                                let v = iter
                                    .next()
                                    .ok_or_else(|| vortex_err!("Short decimal value stream"))?;
                                let narrow = <$ty>::try_from(v).map_err(|_| {
                                    vortex_err!("Decimal value {v} overflows canonical width")
                                })?;
                                out.push(narrow);
                            } else {
                                out.push(0 as $ty);
                            }
                        }
                    }
                }
                Self::checked_decimal(out.freeze(), dec_dt, validity)
            }};
        }

        match dec_dt.canonical_values_type() {
            DecimalType::I8 => build_canon!(i8),
            DecimalType::I16 => build_canon!(i16),
            DecimalType::I32 => build_canon!(i32),
            DecimalType::I64 => build_canon!(i64),
            DecimalType::I128 => build_canon!(i128),
            DecimalType::I256 => {
                let mut out = BufferMut::<i256>::with_capacity(page_valid.logical_len());
                match page_valid {
                    PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                        for _ in 0..*n {
                            let v = iter
                                .next()
                                .ok_or_else(|| vortex_err!("Short decimal value stream"))?;
                            out.push(i256::from_i128(v));
                        }
                    }
                    PageValidity::Nullable { valid, .. } => {
                        for &is_v in valid {
                            if is_v {
                                let v = iter
                                    .next()
                                    .ok_or_else(|| vortex_err!("Short decimal value stream"))?;
                                out.push(i256::from_i128(v));
                            } else {
                                out.push(i256::ZERO);
                            }
                        }
                    }
                }
                Self::checked_decimal(out.freeze(), dec_dt, validity)
            }
        }
    }

    pub(crate) fn decode_present_i32_vec(
        encoding: Encoding,
        values: &Bytes,
        present: usize,
    ) -> VortexResult<Vec<i32>> {
        if present == 0 {
            return Ok(Vec::new());
        }
        match encoding {
            Encoding::PLAIN => {
                let need = present
                    .checked_mul(4)
                    .ok_or_else(|| vortex_err!("INT32 overflow"))?;
                vortex_ensure!(values.len() >= need, "Truncated PLAIN INT32 page");
                Ok(values[..need]
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|c| i32::from_le_bytes(*c))
                    .collect())
            }
            Encoding::DELTA_BINARY_PACKED => {
                let mut dec = DeltaBitPackDecoder::<Int32Type>::new();
                dec.set_data(values.clone(), present)
                    .map_err(|e| vortex_err!("DeltaBitPackDecoder(INT32)::set_data: {e}"))?;
                let mut out = vec![0i32; present];
                let read = dec
                    .get(&mut out)
                    .map_err(|e| vortex_err!("DeltaBitPackDecoder(INT32)::get: {e}"))?;
                vortex_ensure!(
                    read == present,
                    "Truncated DELTA_BINARY_PACKED INT32 page: decoded {read} of {present}"
                );
                Ok(out)
            }
            Encoding::BYTE_STREAM_SPLIT => {
                let mut dec = ByteStreamSplitDecoder::<Int32Type>::new();
                dec.set_data(values.clone(), present)
                    .map_err(|e| vortex_err!("ByteStreamSplitDecoder(INT32)::set_data: {e}"))?;
                let mut out = vec![0i32; present];
                let read = dec
                    .get(&mut out)
                    .map_err(|e| vortex_err!("ByteStreamSplitDecoder(INT32)::get: {e}"))?;
                vortex_ensure!(
                    read == present,
                    "Truncated BYTE_STREAM_SPLIT INT32 page: decoded {read} of {present}"
                );
                Ok(out)
            }
            other => vortex_bail!("Unsupported INT32 encoding {other:?}"),
        }
    }

    pub(crate) fn decode_present_i64_vec(
        encoding: Encoding,
        values: &Bytes,
        present: usize,
    ) -> VortexResult<Vec<i64>> {
        if present == 0 {
            return Ok(Vec::new());
        }
        match encoding {
            Encoding::PLAIN => {
                let need = present
                    .checked_mul(8)
                    .ok_or_else(|| vortex_err!("INT64 overflow"))?;
                vortex_ensure!(values.len() >= need, "Truncated PLAIN INT64 page");
                Ok(values[..need]
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|c| i64::from_le_bytes(*c))
                    .collect())
            }
            Encoding::DELTA_BINARY_PACKED => {
                let mut dec = DeltaBitPackDecoder::<Int64Type>::new();
                dec.set_data(values.clone(), present)
                    .map_err(|e| vortex_err!("DeltaBitPackDecoder(INT64)::set_data: {e}"))?;
                let mut out = vec![0i64; present];
                let read = dec
                    .get(&mut out)
                    .map_err(|e| vortex_err!("DeltaBitPackDecoder(INT64)::get: {e}"))?;
                vortex_ensure!(
                    read == present,
                    "Truncated DELTA_BINARY_PACKED INT64 page: decoded {read} of {present}"
                );
                Ok(out)
            }
            Encoding::BYTE_STREAM_SPLIT => {
                let mut dec = ByteStreamSplitDecoder::<Int64Type>::new();
                dec.set_data(values.clone(), present)
                    .map_err(|e| vortex_err!("ByteStreamSplitDecoder(INT64)::set_data: {e}"))?;
                let mut out = vec![0i64; present];
                let read = dec
                    .get(&mut out)
                    .map_err(|e| vortex_err!("ByteStreamSplitDecoder(INT64)::get: {e}"))?;
                vortex_ensure!(
                    read == present,
                    "Truncated BYTE_STREAM_SPLIT INT64 page: decoded {read} of {present}"
                );
                Ok(out)
            }
            other => vortex_bail!("Unsupported INT64 encoding {other:?}"),
        }
    }

    pub(crate) fn scatter_slice<T: Copy + Default>(
        present_vals: &[T],
        page_valid: &PageValidity,
    ) -> Buffer<T> {
        match page_valid {
            PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                Buffer::copy_from(present_vals)
            }
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                if *present_count == valid.len() {
                    return Buffer::copy_from(present_vals);
                }
                let mut out = BufferMut::<T>::with_capacity(valid.len());
                let mut p_idx = 0usize;
                for &is_v in valid {
                    if is_v {
                        out.push(present_vals.get(p_idx).copied().unwrap_or_default());
                        p_idx += 1;
                    } else {
                        out.push(T::default());
                    }
                }
                out.freeze()
            }
        }
    }

    pub(crate) fn scatter_i32_to_ptype(
        raw_i32: &[i32],
        page_valid: &PageValidity,
        ptype: PType,
        validity: Validity,
    ) -> VortexResult<ArrayRef> {
        macro_rules! map_int {
            ($ty:ty, $conv:expr) => {{
                let mut conv_vec: Vec<$ty> = Vec::with_capacity(raw_i32.len());
                for &v in raw_i32 {
                    conv_vec.push($conv(v)?);
                }
                Ok(
                    PrimitiveArray::new(Self::scatter_slice(&conv_vec, page_valid), validity)
                        .into_array(),
                )
            }};
        }
        match ptype {
            PType::I32 => Ok(PrimitiveArray::new(
                Self::scatter_slice(raw_i32, page_valid),
                validity,
            )
            .into_array()),
            PType::U32 => map_int!(u32, |v: i32| -> VortexResult<u32> {
                Ok(u32::from_ne_bytes(v.to_ne_bytes()))
            }),
            PType::I8 => map_int!(i8, |v: i32| -> VortexResult<i8> {
                i8::try_from(v).map_err(|_| vortex_err!("INT32 value {v} exceeds I8 range"))
            }),
            PType::I16 => map_int!(i16, |v: i32| -> VortexResult<i16> {
                i16::try_from(v).map_err(|_| vortex_err!("INT32 value {v} exceeds I16 range"))
            }),
            PType::U8 => map_int!(u8, |v: i32| -> VortexResult<u8> {
                u8::try_from(u32::from_ne_bytes(v.to_ne_bytes()))
                    .map_err(|_| vortex_err!("INT32 value {v} exceeds U8 range"))
            }),
            PType::U16 => map_int!(u16, |v: i32| -> VortexResult<u16> {
                u16::try_from(u32::from_ne_bytes(v.to_ne_bytes()))
                    .map_err(|_| vortex_err!("INT32 value {v} exceeds U16 range"))
            }),
            other => vortex_bail!("Unsupported target PType {other} for INT32 column"),
        }
    }

    fn decode_plain_narrow_all_present(
        values: &[u8],
        present: usize,
        ptype: PType,
        validity: Validity,
    ) -> VortexResult<ArrayRef> {
        let byte_len = present
            .checked_mul(4)
            .ok_or_else(|| vortex_err!("PLAIN narrow INT32 overflow"))?;
        vortex_ensure!(
            values.len() >= byte_len,
            "Truncated PLAIN narrow INT32 page"
        );
        let (chunks, _) = values[..byte_len].as_chunks::<4>();

        macro_rules! narrow_loop {
            ($ty:ty, $conv:expr) => {{
                let mut out = BufferMut::<$ty>::with_capacity(chunks.len());
                for b in chunks {
                    let v = i32::from_le_bytes(*b);
                    out.push($conv(v)?);
                }
                Ok(PrimitiveArray::new(out.freeze(), validity).into_array())
            }};
        }

        match ptype {
            PType::I8 => narrow_loop!(i8, |v: i32| {
                i8::try_from(v)
                    .map_err(|_| vortex_err!("PLAIN INT32 value exceeds logical I8 range"))
            }),
            PType::I16 => narrow_loop!(i16, |v: i32| {
                i16::try_from(v)
                    .map_err(|_| vortex_err!("PLAIN INT32 value exceeds logical I16 range"))
            }),
            PType::U8 => narrow_loop!(u8, |v: i32| {
                u8::try_from(u32::from_ne_bytes(v.to_ne_bytes()))
                    .map_err(|_| vortex_err!("PLAIN INT32 value exceeds logical U8 range"))
            }),
            PType::U16 => narrow_loop!(u16, |v: i32| {
                u16::try_from(u32::from_ne_bytes(v.to_ne_bytes()))
                    .map_err(|_| vortex_err!("PLAIN INT32 value exceeds logical U16 range"))
            }),
            other => vortex_bail!("Unreachable narrow PType {other}"),
        }
    }
}
