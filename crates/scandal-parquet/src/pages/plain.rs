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
use parquet::schema::types::ColumnDescPtr;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{
    BoolArray, DecimalArray, ExtensionArray, FixedSizeListArray, PrimitiveArray, VarBinArray,
    VarBinViewArray,
};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::{DType, DecimalDType, DecimalType, Nullability, PType, i256};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Alignment, BitBuffer, BitBufferMut, Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use super::hybrid_codes::{DefLevelSplitter, HybridRleDecoder, PageValidity};

const JULIAN_DAY_OF_EPOCH: i64 = 2_440_588;
const NANOS_PER_DAY: i64 = 86_400_000_000_000;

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
            Encoding::RLE => HybridRleDecoder::decode_rle_bool_data(values, present)?,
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
                Self::decode_byte_stream_split_4(values, present, f32::from_le_bytes)?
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
                Self::decode_byte_stream_split_8(values, present, f64::from_le_bytes)?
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
                let mut cursor = values.as_ref();
                let lengths = Self::decode_delta_binary_packed_i32(&mut cursor, present)?;
                let payload_offset = values.len() - cursor.len();
                let payload_bytes = values.slice(payload_offset..);
                vortex_ensure!(
                    u32::try_from(payload_bytes.len()).is_ok(),
                    "DELTA_LENGTH_BYTE_ARRAY payload exceeds 4GiB BinaryView limit"
                );
                let check_utf8 = dtype.is_utf8();
                let payload_ref = payload_bytes.as_ref();
                let mut views = BufferMut::<BinaryView>::with_capacity(page_valid.logical_len());
                let mut p_off = 0usize;
                let mut len_iter = lengths.into_iter();
                let emit_present = |len_i32: i32, p_off: &mut usize| -> VortexResult<BinaryView> {
                    let len = usize::try_from(len_i32)
                        .map_err(|_| vortex_err!("Negative DELTA_LENGTH_BYTE_ARRAY length"))?;
                    let start = *p_off;
                    let end = start
                        .checked_add(len)
                        .ok_or_else(|| vortex_err!("DELTA_LENGTH_BYTE_ARRAY end overflow"))?;
                    vortex_ensure!(
                        end <= payload_ref.len(),
                        "Truncated DELTA_LENGTH_BYTE_ARRAY payload"
                    );
                    if check_utf8 && !Self::is_valid_utf8_slice(&payload_ref[start..end]) {
                        vortex_bail!("Invalid UTF-8 in DELTA_LENGTH_BYTE_ARRAY page");
                    }
                    #[expect(clippy::cast_possible_truncation)]
                    let v = Self::make_binary_view_inline(payload_ref, start, len, len as u32, 0);
                    *p_off = end;
                    Ok(v)
                };
                match page_valid {
                    PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                        for l in len_iter {
                            views.push(emit_present(l, &mut p_off)?);
                        }
                    }
                    PageValidity::Nullable { valid, .. } => {
                        for &is_v in valid {
                            if is_v {
                                let l = len_iter.next().ok_or_else(|| {
                                    vortex_err!("Validity exceeds DELTA_LENGTH_BYTE_ARRAY lengths")
                                })?;
                                views.push(emit_present(l, &mut p_off)?);
                            } else {
                                views.push(BinaryView::empty_view());
                            }
                        }
                    }
                }
                let backing: Arc<[ByteBuffer]> = if payload_bytes.is_empty() {
                    Arc::from([] as [ByteBuffer; 0])
                } else {
                    Arc::from([ByteBuffer::from(payload_bytes)])
                };
                // SAFETY: all slices and UTF-8 invariants validated above.
                Ok(unsafe {
                    VarBinViewArray::new_unchecked(views.freeze(), backing, dtype.clone(), validity)
                }
                .into_array())
            }
            Encoding::DELTA_BYTE_ARRAY => Self::decode_delta_byte_array(values, page_valid, dtype),
            other => vortex_bail!("Unsupported BYTE_ARRAY encoding {other:?}"),
        }
    }

    /// Constructs a `BinaryView` completely inline without calling `#[inline(never)] BinaryView::make_view`:
    /// - `size > 12`: `BinaryView::new_ref` (`u128` pack -> 1 wide 16B store).
    /// - `size == 0`: `BinaryView::empty_view()`.
    /// - `1 <= size <= 12`: 12-byte load + bitmask when `start + 12 <= buf.len()`, falling back to
    ///   `BinaryView::make_view` only at the final `< 12` bytes of a page buffer.
    #[inline(always)]
    #[expect(clippy::cast_possible_truncation)]
    pub(crate) fn make_binary_view_inline(
        buf: &[u8],
        start: usize,
        size: usize,
        raw_len: u32,
        buf_index: u32,
    ) -> BinaryView {
        if size > BinaryView::MAX_INLINED_SIZE {
            BinaryView::new_ref(
                raw_len,
                [buf[start], buf[start + 1], buf[start + 2], buf[start + 3]],
                buf_index,
                start as u32,
            )
        } else if size == 0 {
            BinaryView::empty_view()
        } else if cfg!(target_endian = "little") && start.wrapping_add(12) <= buf.len() {
            let lo8 = u64::from_le_bytes([
                buf[start],
                buf[start + 1],
                buf[start + 2],
                buf[start + 3],
                buf[start + 4],
                buf[start + 5],
                buf[start + 6],
                buf[start + 7],
            ]);
            let hi4 = u32::from_le_bytes([
                buf[start + 8],
                buf[start + 9],
                buf[start + 10],
                buf[start + 11],
            ]);
            let payload96 = u128::from(lo8) | (u128::from(hi4) << 64);
            let keep_bits = (size as u32) * 8;
            let masked = if keep_bits == 96 {
                payload96
            } else {
                payload96 & ((1u128 << keep_bits) - 1)
            };
            BinaryView::from(u128::from(raw_len) | (masked << 32))
        } else {
            BinaryView::make_view(&buf[start..start + size], buf_index, start as u32)
        }
    }

    /// Fast inline ASCII word check for short individual slices, delegating to `simdutf8` via
    /// `parquet::utf8::check_valid_utf8` when high bits or longer buffers are encountered.
    #[inline(always)]
    pub(crate) fn is_valid_utf8_slice(slice: &[u8]) -> bool {
        if slice.len() <= 64 {
            let mut acc = 0u64;
            let mut i = 0usize;
            while i + 8 <= slice.len() {
                let w = u64::from_ne_bytes([
                    slice[i],
                    slice[i + 1],
                    slice[i + 2],
                    slice[i + 3],
                    slice[i + 4],
                    slice[i + 5],
                    slice[i + 6],
                    slice[i + 7],
                ]);
                acc |= w;
                i += 8;
            }
            let mut rem = 0u8;
            while i < slice.len() {
                rem |= slice[i];
                i += 1;
            }
            if (acc & 0x8080_8080_8080_8080) == 0 && (rem & 0x80) == 0 {
                return true;
            }
        }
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

    #[allow(deprecated)]
    fn decode_delta_byte_array(
        values: &[u8],
        page_valid: &PageValidity,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        let present = page_valid.present_count();
        let mut cursor = values;
        let prefix_lens = Self::decode_delta_binary_packed_i32(&mut cursor, present)?;
        let suffix_lens = Self::decode_delta_binary_packed_i32(&mut cursor, present)?;

        let mut builder = VarBinViewBuilder::with_capacity(dtype.clone(), page_valid.logical_len());
        let mut prev: Vec<u8> = Vec::new();
        let mut current: Vec<u8> = Vec::new();
        let mut p_idx = 0usize;

        let mut decode_next = |b: &mut VarBinViewBuilder| -> VortexResult<()> {
            let p_len = usize::try_from(prefix_lens[p_idx])
                .map_err(|_| vortex_err!("Negative DELTA_BYTE_ARRAY prefix length"))?;
            let s_len = usize::try_from(suffix_lens[p_idx])
                .map_err(|_| vortex_err!("Negative DELTA_BYTE_ARRAY suffix length"))?;
            vortex_ensure!(
                p_len <= prev.len() && s_len <= cursor.len(),
                "Invalid DELTA_BYTE_ARRAY prefix/suffix bounds"
            );
            current.clear();
            current.extend_from_slice(&prev[..p_len]);
            current.extend_from_slice(&cursor[..s_len]);
            cursor = &cursor[s_len..];
            if dtype.is_utf8() && std::str::from_utf8(&current).is_err() {
                vortex_bail!("Invalid UTF-8 in DELTA_BYTE_ARRAY page");
            }
            b.append_value(&current);
            std::mem::swap(&mut prev, &mut current);
            p_idx += 1;
            Ok(())
        };

        match page_valid {
            PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                for _ in 0..*n {
                    decode_next(&mut builder)?;
                }
            }
            PageValidity::Nullable { valid, .. } => {
                for &is_v in valid {
                    if is_v {
                        decode_next(&mut builder)?;
                    } else {
                        builder.append_null();
                    }
                }
            }
        }
        Ok(builder.finish())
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
                vortex_ensure!(
                    values.len() >= need,
                    "Truncated BYTE_STREAM_SPLIT FIXED_LEN_BYTE_ARRAY page: need {need}, have {}",
                    values.len()
                );
                let mut out = vec![0u8; need];
                for i in 0..present {
                    for b in 0..width {
                        out[i * width + b] = values[b * present + i];
                    }
                }
                Ok(Bytes::from(out))
            }
            Encoding::DELTA_BYTE_ARRAY => {
                let mut cursor = values.as_ref();
                let prefix_lens = Self::decode_delta_binary_packed_i32(&mut cursor, present)?;
                let suffix_lens = Self::decode_delta_binary_packed_i32(&mut cursor, present)?;
                let mut out = Vec::with_capacity(need);
                let mut prev: Vec<u8> = Vec::with_capacity(width);
                let mut current: Vec<u8> = Vec::with_capacity(width);
                for i in 0..present {
                    let p_len = usize::try_from(prefix_lens[i])
                        .map_err(|_| vortex_err!("Negative DELTA_BYTE_ARRAY prefix length"))?;
                    let s_len = usize::try_from(suffix_lens[i])
                        .map_err(|_| vortex_err!("Negative DELTA_BYTE_ARRAY suffix length"))?;
                    vortex_ensure!(
                        p_len <= prev.len() && s_len <= cursor.len() && p_len + s_len == width,
                        "Invalid DELTA_BYTE_ARRAY FIXED_LEN_BYTE_ARRAY bounds (prefix={p_len}, suffix={s_len}, width={width})"
                    );
                    current.clear();
                    current.extend_from_slice(&prev[..p_len]);
                    current.extend_from_slice(&cursor[..s_len]);
                    cursor = &cursor[s_len..];
                    out.extend_from_slice(&current);
                    std::mem::swap(&mut prev, &mut current);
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
        let nanos_of_day = u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
        let julian_day = u32::from_le_bytes([b[8], b[9], b[10], b[11]]);
        let days = i64::from(julian_day) - JULIAN_DAY_OF_EPOCH;
        days.wrapping_mul(NANOS_PER_DAY)
            .wrapping_add(i64::from_ne_bytes(nanos_of_day.to_ne_bytes()))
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
        match dec_dt.canonical_values_type() {
            DecimalType::I32 if width <= 4 => {
                let mut out = BufferMut::<i32>::with_capacity(page_valid.logical_len());
                Self::append_be_bytes_to_i32_scattered(raw_bytes, width, page_valid, &mut out)?;
                // SAFETY: `out` has canonical `i32` type and matching `validity` length.
                return Ok(
                    unsafe { DecimalArray::new_unchecked(out.freeze(), dec_dt, validity) }
                        .into_array(),
                );
            }
            DecimalType::I64 if width <= 8 => {
                let mut out = BufferMut::<i64>::with_capacity(page_valid.logical_len());
                Self::append_be_bytes_to_i64_scattered(raw_bytes, width, page_valid, &mut out)?;
                // SAFETY: `out` has canonical `i64` type and matching `validity` length.
                return Ok(
                    unsafe { DecimalArray::new_unchecked(out.freeze(), dec_dt, validity) }
                        .into_array(),
                );
            }
            DecimalType::I128 if width <= 16 => {
                let mut out = BufferMut::<i128>::with_capacity(page_valid.logical_len());
                Self::append_be_bytes_to_i128_scattered(raw_bytes, width, page_valid, &mut out)?;
                // SAFETY: `out` has canonical `i128` type and matching `validity` length.
                return Ok(
                    unsafe { DecimalArray::new_unchecked(out.freeze(), dec_dt, validity) }
                        .into_array(),
                );
            }
            DecimalType::I256 => {
                let vals: Vec<i256> = raw_bytes
                    .chunks_exact(width)
                    .map(Self::be_twos_complement_to_i256)
                    .collect();
                let buf = Self::scatter_slice(&vals, page_valid);
                // SAFETY: `buf` has canonical `i256` type and matching `validity` length.
                return Ok(
                    unsafe { DecimalArray::new_unchecked(buf, dec_dt, validity) }.into_array(),
                );
            }
            _ => {}
        }
        let iter = raw_bytes
            .chunks_exact(width)
            .map(Self::be_twos_complement_to_i128);
        Self::build_decimal_from_i128_iter(iter, page_valid, dec_dt, validity)
    }

    /// Direct `width <= 4` big-endian two's-complement -> `i32` without widening to `i128`!
    #[inline(always)]
    pub(crate) fn be_twos_complement_to_i32_const<const W: usize>(b: &[u8; W]) -> i32 {
        match W {
            1 => i32::from(b[0].cast_signed()),
            2 => i32::from(i16::from_be_bytes([b[0], b[1]])),
            3 => {
                let v = (u32::from(b[0]) << 24) | (u32::from(b[1]) << 16) | (u32::from(b[2]) << 8);
                v.cast_signed() >> 8
            }
            4 => i32::from_be_bytes([b[0], b[1], b[2], b[3]]),
            _ => 0,
        }
    }

    /// Direct `width <= 8` big-endian two's-complement -> `i64` (e.g. TPC-H `Decimal(15, 2)`
    /// `FIXED_LEN_BYTE_ARRAY(7)`) using 1 shift-sign-extend without widening to `i128`!
    #[inline(always)]
    pub(crate) fn be_twos_complement_to_i64_const<const W: usize>(b: &[u8; W]) -> i64 {
        match W {
            1 => i64::from(b[0].cast_signed()),
            2 => i64::from(i16::from_be_bytes([b[0], b[1]])),
            3 => {
                let v = (u32::from(b[0]) << 24) | (u32::from(b[1]) << 16) | (u32::from(b[2]) << 8);
                i64::from(v.cast_signed() >> 8)
            }
            4 => i64::from(i32::from_be_bytes([b[0], b[1], b[2], b[3]])),
            5 => {
                let hi = u64::from(u32::from_be_bytes([b[0], b[1], b[2], b[3]])) << 32;
                let lo = u64::from(b[4]) << 24;
                (hi | lo).cast_signed() >> 24
            }
            6 => {
                let hi = u64::from(u32::from_be_bytes([b[0], b[1], b[2], b[3]])) << 32;
                let lo = u64::from(u16::from_be_bytes([b[4], b[5]])) << 16;
                (hi | lo).cast_signed() >> 16
            }
            7 => {
                let hi = u64::from(u32::from_be_bytes([b[0], b[1], b[2], b[3]])) << 32;
                let lo = (u64::from(b[4]) << 24) | (u64::from(b[5]) << 16) | (u64::from(b[6]) << 8);
                (hi | lo).cast_signed() >> 8
            }
            8 => i64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]),
            _ => 0,
        }
    }

    /// Appends `count` all-present big-endian two's-complement decimals (`width in 1..=4`) into `out`.
    pub(crate) fn append_be_bytes_to_i32_all_present(
        raw: &[u8],
        width: usize,
        count: usize,
        out: &mut BufferMut<i32>,
    ) -> VortexResult<()> {
        let need = count
            .checked_mul(width)
            .ok_or_else(|| vortex_err!("Decimal FIXED_LEN_BYTE_ARRAY byte_len overflow"))?;
        vortex_ensure!(
            raw.len() >= need,
            "Truncated Decimal FIXED_LEN_BYTE_ARRAY({width}) page: need {need}, have {}",
            raw.len()
        );
        let base_len = out.len();
        out.reserve(count);
        let dst = &mut out.spare_capacity_mut()[..count];
        macro_rules! loop_w {
            ($w:literal) => {{
                let (chunks, _) = raw[..need].as_chunks::<$w>();
                for (slot, chunk) in dst.iter_mut().zip(chunks.iter()) {
                    slot.write(Self::be_twos_complement_to_i32_const::<$w>(chunk));
                }
            }};
        }
        match width {
            1 => loop_w!(1),
            2 => loop_w!(2),
            3 => loop_w!(3),
            4 => loop_w!(4),
            _ => vortex_bail!("Invalid DecimalType::I32 FIXED_LEN_BYTE_ARRAY width {width}"),
        }
        // SAFETY: all `count` slots in `dst` were initialized above.
        unsafe { out.set_len(base_len + count) };
        Ok(())
    }

    /// Appends `count` all-present big-endian two's-complement decimals (`width in 1..=8`) into `out`.
    pub(crate) fn append_be_bytes_to_i64_all_present(
        raw: &[u8],
        width: usize,
        count: usize,
        out: &mut BufferMut<i64>,
    ) -> VortexResult<()> {
        let need = count
            .checked_mul(width)
            .ok_or_else(|| vortex_err!("Decimal FIXED_LEN_BYTE_ARRAY byte_len overflow"))?;
        vortex_ensure!(
            raw.len() >= need,
            "Truncated Decimal FIXED_LEN_BYTE_ARRAY({width}) page: need {need}, have {}",
            raw.len()
        );
        let base_len = out.len();
        out.reserve(count);
        let dst = &mut out.spare_capacity_mut()[..count];
        macro_rules! loop_w {
            ($w:literal) => {{
                let (chunks, _) = raw[..need].as_chunks::<$w>();
                for (slot, chunk) in dst.iter_mut().zip(chunks.iter()) {
                    slot.write(Self::be_twos_complement_to_i64_const::<$w>(chunk));
                }
            }};
        }
        match width {
            1 => loop_w!(1),
            2 => loop_w!(2),
            3 => loop_w!(3),
            4 => loop_w!(4),
            5 => loop_w!(5),
            6 => loop_w!(6),
            7 => loop_w!(7),
            8 => loop_w!(8),
            _ => vortex_bail!("Invalid DecimalType::I64 FIXED_LEN_BYTE_ARRAY width {width}"),
        }
        // SAFETY: all `count` slots in `dst` were initialized above.
        unsafe { out.set_len(base_len + count) };
        Ok(())
    }

    /// Appends `count` all-present big-endian two's-complement decimals (`width in 1..=16`) into `out`.
    pub(crate) fn append_be_bytes_to_i128_all_present(
        raw: &[u8],
        width: usize,
        count: usize,
        out: &mut BufferMut<i128>,
    ) -> VortexResult<()> {
        let need = count
            .checked_mul(width)
            .ok_or_else(|| vortex_err!("Decimal FIXED_LEN_BYTE_ARRAY byte_len overflow"))?;
        vortex_ensure!(
            raw.len() >= need,
            "Truncated Decimal FIXED_LEN_BYTE_ARRAY({width}) page: need {need}, have {}",
            raw.len()
        );
        let base_len = out.len();
        out.reserve(count);
        let dst = &mut out.spare_capacity_mut()[..count];
        if width <= 8 {
            macro_rules! loop_w8 {
                ($w:literal) => {{
                    let (chunks, _) = raw[..need].as_chunks::<$w>();
                    for (slot, chunk) in dst.iter_mut().zip(chunks.iter()) {
                        slot.write(i128::from(Self::be_twos_complement_to_i64_const::<$w>(
                            chunk,
                        )));
                    }
                }};
            }
            match width {
                1 => loop_w8!(1),
                2 => loop_w8!(2),
                3 => loop_w8!(3),
                4 => loop_w8!(4),
                5 => loop_w8!(5),
                6 => loop_w8!(6),
                7 => loop_w8!(7),
                8 => loop_w8!(8),
                _ => vortex_bail!("Invalid Decimal FIXED_LEN_BYTE_ARRAY width {width}"),
            }
        } else if width == 16 {
            let (chunks, _) = raw[..need].as_chunks::<16>();
            for (slot, chunk) in dst.iter_mut().zip(chunks.iter()) {
                slot.write(i128::from_be_bytes(*chunk));
            }
        } else {
            for (slot, chunk) in dst.iter_mut().zip(raw[..need].chunks_exact(width)) {
                slot.write(Self::be_twos_complement_to_i128(chunk));
            }
        }
        // SAFETY: all `count` slots in `dst` were initialized above.
        unsafe { out.set_len(base_len + count) };
        Ok(())
    }

    fn append_be_bytes_to_i32_scattered(
        raw_bytes: &[u8],
        width: usize,
        page_valid: &PageValidity,
        out: &mut BufferMut<i32>,
    ) -> VortexResult<()> {
        match page_valid {
            PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                Self::append_be_bytes_to_i32_all_present(raw_bytes, width, *n, out)
            }
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                if *present_count == valid.len() {
                    return Self::append_be_bytes_to_i32_all_present(
                        raw_bytes,
                        width,
                        valid.len(),
                        out,
                    );
                }
                let mut present = BufferMut::<i32>::with_capacity(*present_count);
                Self::append_be_bytes_to_i32_all_present(
                    raw_bytes,
                    width,
                    *present_count,
                    &mut present,
                )?;
                let p_slice = present.as_slice();
                let mut p_idx = 0usize;
                for &is_v in valid {
                    if is_v {
                        out.push(p_slice[p_idx]);
                        p_idx += 1;
                    } else {
                        out.push(0);
                    }
                }
                Ok(())
            }
        }
    }

    fn append_be_bytes_to_i64_scattered(
        raw_bytes: &[u8],
        width: usize,
        page_valid: &PageValidity,
        out: &mut BufferMut<i64>,
    ) -> VortexResult<()> {
        match page_valid {
            PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                Self::append_be_bytes_to_i64_all_present(raw_bytes, width, *n, out)
            }
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                if *present_count == valid.len() {
                    return Self::append_be_bytes_to_i64_all_present(
                        raw_bytes,
                        width,
                        valid.len(),
                        out,
                    );
                }
                let mut present = BufferMut::<i64>::with_capacity(*present_count);
                Self::append_be_bytes_to_i64_all_present(
                    raw_bytes,
                    width,
                    *present_count,
                    &mut present,
                )?;
                let p_slice = present.as_slice();
                let mut p_idx = 0usize;
                for &is_v in valid {
                    if is_v {
                        out.push(p_slice[p_idx]);
                        p_idx += 1;
                    } else {
                        out.push(0);
                    }
                }
                Ok(())
            }
        }
    }

    fn append_be_bytes_to_i128_scattered(
        raw_bytes: &[u8],
        width: usize,
        page_valid: &PageValidity,
        out: &mut BufferMut<i128>,
    ) -> VortexResult<()> {
        match page_valid {
            PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                Self::append_be_bytes_to_i128_all_present(raw_bytes, width, *n, out)
            }
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                if *present_count == valid.len() {
                    return Self::append_be_bytes_to_i128_all_present(
                        raw_bytes,
                        width,
                        valid.len(),
                        out,
                    );
                }
                let mut present = BufferMut::<i128>::with_capacity(*present_count);
                Self::append_be_bytes_to_i128_all_present(
                    raw_bytes,
                    width,
                    *present_count,
                    &mut present,
                )?;
                let p_slice = present.as_slice();
                let mut p_idx = 0usize;
                for &is_v in valid {
                    if is_v {
                        out.push(p_slice[p_idx]);
                        p_idx += 1;
                    } else {
                        out.push(0);
                    }
                }
                Ok(())
            }
        }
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
                // SAFETY: `out` has canonical `$ty` for `dec_dt` and matches `validity` length.
                Ok(
                    unsafe { DecimalArray::new_unchecked(out.freeze(), dec_dt, validity) }
                        .into_array(),
                )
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
                // SAFETY: `out` has canonical `i256` for `dec_dt` and matches `validity` length.
                Ok(
                    unsafe { DecimalArray::new_unchecked(out.freeze(), dec_dt, validity) }
                        .into_array(),
                )
            }
        }
    }

    pub(crate) fn decode_present_i32_vec(
        encoding: Encoding,
        values: &[u8],
        present: usize,
    ) -> VortexResult<Vec<i32>> {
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
                let mut cur = values;
                Self::decode_delta_binary_packed_i32(&mut cur, present)
            }
            Encoding::BYTE_STREAM_SPLIT => {
                Self::decode_byte_stream_split_4(values, present, i32::from_le_bytes)
            }
            other => vortex_bail!("Unsupported INT32 encoding {other:?}"),
        }
    }

    pub(crate) fn decode_present_i64_vec(
        encoding: Encoding,
        values: &[u8],
        present: usize,
    ) -> VortexResult<Vec<i64>> {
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
                let mut cur = values;
                Self::decode_delta_binary_packed_i64(&mut cur, present)
            }
            Encoding::BYTE_STREAM_SPLIT => {
                Self::decode_byte_stream_split_8(values, present, i64::from_le_bytes)
            }
            other => vortex_bail!("Unsupported INT64 encoding {other:?}"),
        }
    }

    fn decode_byte_stream_split_4<T>(
        values: &[u8],
        present: usize,
        from_le: fn([u8; 4]) -> T,
    ) -> VortexResult<Vec<T>> {
        let need = present
            .checked_mul(4)
            .ok_or_else(|| vortex_err!("BYTE_STREAM_SPLIT 4B overflow"))?;
        vortex_ensure!(
            values.len() >= need,
            "Truncated 4B BYTE_STREAM_SPLIT page: need {need}, have {}",
            values.len()
        );
        let s0 = &values[..present];
        let s1 = &values[present..present * 2];
        let s2 = &values[present * 2..present * 3];
        let s3 = &values[present * 3..present * 4];
        let mut out = Vec::with_capacity(present);
        for i in 0..present {
            out.push(from_le([s0[i], s1[i], s2[i], s3[i]]));
        }
        Ok(out)
    }

    fn decode_byte_stream_split_8<T>(
        values: &[u8],
        present: usize,
        from_le: fn([u8; 8]) -> T,
    ) -> VortexResult<Vec<T>> {
        let need = present
            .checked_mul(8)
            .ok_or_else(|| vortex_err!("BYTE_STREAM_SPLIT 8B overflow"))?;
        vortex_ensure!(
            values.len() >= need,
            "Truncated 8B BYTE_STREAM_SPLIT page: need {need}, have {}",
            values.len()
        );
        let s0 = &values[..present];
        let s1 = &values[present..present * 2];
        let s2 = &values[present * 2..present * 3];
        let s3 = &values[present * 3..present * 4];
        let s4 = &values[present * 4..present * 5];
        let s5 = &values[present * 5..present * 6];
        let s6 = &values[present * 6..present * 7];
        let s7 = &values[present * 7..present * 8];
        let mut out = Vec::with_capacity(present);
        for i in 0..present {
            out.push(from_le([
                s0[i], s1[i], s2[i], s3[i], s4[i], s5[i], s6[i], s7[i],
            ]));
        }
        Ok(out)
    }

    /// Pure-Rust Parquet `DELTA_BINARY_PACKED` (`INT32`) stream decoder, advancing `cursor` past the
    /// exact consumed miniblocks (required when followed by `DELTA_LENGTH_BYTE_ARRAY` suffix bytes!).
    pub fn decode_delta_binary_packed_i32(
        cursor: &mut &[u8],
        wanted: usize,
    ) -> VortexResult<Vec<i32>> {
        let vals64 = Self::decode_delta_binary_packed_core(cursor, wanted, 32)?;
        #[expect(
            clippy::cast_possible_truncation,
            reason = "Parquet INT32 DELTA_BINARY_PACKED uses wrapping 32-bit modular arithmetic"
        )]
        Ok(vals64.into_iter().map(|v| v as i32).collect())
    }

    /// Pure-Rust Parquet `DELTA_BINARY_PACKED` (`INT64`) stream decoder.
    pub fn decode_delta_binary_packed_i64(
        cursor: &mut &[u8],
        wanted: usize,
    ) -> VortexResult<Vec<i64>> {
        Self::decode_delta_binary_packed_core(cursor, wanted, 64)
    }

    fn decode_delta_binary_packed_core(
        cursor: &mut &[u8],
        wanted: usize,
        max_bit_width: u8,
    ) -> VortexResult<Vec<i64>> {
        let block_size = usize::try_from(
            Self::read_uleb_u64(cursor)
                .ok_or_else(|| vortex_err!("Truncated DELTA_BINARY_PACKED block_size"))?,
        )
        .map_err(|_| vortex_err!("DELTA_BINARY_PACKED block_size overflow"))?;
        let miniblocks = usize::try_from(
            Self::read_uleb_u64(cursor)
                .ok_or_else(|| vortex_err!("Truncated DELTA_BINARY_PACKED miniblocks"))?,
        )
        .map_err(|_| vortex_err!("DELTA_BINARY_PACKED miniblocks overflow"))?;
        let total_values = usize::try_from(
            Self::read_uleb_u64(cursor)
                .ok_or_else(|| vortex_err!("Truncated DELTA_BINARY_PACKED total_values"))?,
        )
        .map_err(|_| vortex_err!("DELTA_BINARY_PACKED total_values overflow"))?;
        let first_val = Self::read_zigzag_i64(cursor)
            .ok_or_else(|| vortex_err!("Truncated DELTA_BINARY_PACKED first_value"))?;

        vortex_ensure!(
            block_size > 0
                && block_size.is_multiple_of(128)
                && miniblocks > 0
                && block_size.is_multiple_of(miniblocks)
                && (block_size / miniblocks).is_multiple_of(32),
            "Invalid DELTA_BINARY_PACKED block geometry ({block_size}, {miniblocks})"
        );
        vortex_ensure!(
            wanted <= total_values || total_values == 0,
            "Requested {wanted} values from DELTA_BINARY_PACKED stream with {total_values} values"
        );
        if wanted == 0 || total_values == 0 {
            return Ok(Vec::new());
        }

        let vals_per_mini = block_size / miniblocks;
        let mut out = Vec::with_capacity(wanted);
        let mut current = first_val;
        out.push(current);

        // Consume all `total_values` from `cursor` so `DELTA_LENGTH_BYTE_ARRAY` / `DELTA_BYTE_ARRAY`
        // leave `cursor` positioned at the exact start of the trailing byte payload!
        let mut decoded_in_stream = 1usize;
        while decoded_in_stream < total_values {
            let min_delta = Self::read_zigzag_i64(cursor)
                .ok_or_else(|| vortex_err!("Truncated DELTA_BINARY_PACKED min_delta"))?;
            let bit_widths = cursor
                .get(..miniblocks)
                .ok_or_else(|| vortex_err!("Truncated DELTA_BINARY_PACKED bit_widths"))?;
            *cursor = &cursor[miniblocks..];

            for &bw in bit_widths {
                if decoded_in_stream >= total_values {
                    // Per Parquet spec: unneeded trailing miniblocks in the final block still have
                    // their bit_widths in the header, or 0 bytes if unallocated; only read miniblocks
                    // while `decoded_in_stream < total_values`!
                    break;
                }
                vortex_ensure!(
                    bw <= max_bit_width,
                    "DELTA_BINARY_PACKED bit_width {bw} > {max_bit_width}"
                );
                let bw_usize = usize::from(bw);
                let mb_bytes = (vals_per_mini * bw_usize) / 8;
                let mb_data = cursor
                    .get(..mb_bytes)
                    .ok_or_else(|| vortex_err!("Truncated DELTA_BINARY_PACKED miniblock"))?;
                *cursor = &cursor[mb_bytes..];

                let count_this_mb = vals_per_mini.min(total_values - decoded_in_stream);
                for j in 0..count_this_mb {
                    let delta_u = Self::unpack_lsb_u64(mb_data, bw_usize, j);
                    let delta_i = i64::from_ne_bytes(delta_u.to_ne_bytes());
                    if max_bit_width == 32 {
                        #[expect(
                            clippy::cast_possible_truncation,
                            reason = "INT32 DELTA_BINARY_PACKED wraps at 32 bits per Parquet spec"
                        )]
                        {
                            let cur32 = (current as i32)
                                .wrapping_add(min_delta as i32)
                                .wrapping_add(delta_i as i32);
                            current = i64::from(cur32);
                        }
                    } else {
                        current = current.wrapping_add(min_delta).wrapping_add(delta_i);
                    }
                    if out.len() < wanted {
                        out.push(current);
                    }
                }
                decoded_in_stream += count_this_mb;
            }
        }
        Ok(out)
    }

    #[inline]
    fn unpack_lsb_u64(data: &[u8], bw: usize, idx: usize) -> u64 {
        if bw == 0 {
            return 0;
        }
        let bit_pos = idx * bw;
        let byte_pos = bit_pos / 8;
        let bit_off = bit_pos % 8;
        let mut lo_bytes = [0u8; 8];
        let avail_lo = data.len().saturating_sub(byte_pos).min(8);
        lo_bytes[..avail_lo].copy_from_slice(&data[byte_pos..byte_pos + avail_lo]);
        let lo = u64::from_le_bytes(lo_bytes);
        let mut val = lo >> bit_off;
        if bit_off + bw > 64 && byte_pos + 8 < data.len() {
            let hi = u64::from(data[byte_pos + 8]);
            val |= hi << (64 - bit_off);
        }
        if bw == 64 {
            val
        } else {
            val & (u64::MAX >> (64 - bw))
        }
    }

    #[inline]
    fn read_uleb_u64(cursor: &mut &[u8]) -> Option<u64> {
        let mut val = 0u64;
        let mut shift = 0u32;
        loop {
            let (&b, rest) = cursor.split_first()?;
            *cursor = rest;
            if shift == 63 && b > 1 {
                return None;
            }
            val |= u64::from(b & 0x7f) << shift;
            if (b & 0x80) == 0 {
                return Some(val);
            }
            shift += 7;
            if shift > 63 {
                return None;
            }
        }
    }

    #[inline]
    fn read_zigzag_i64(cursor: &mut &[u8]) -> Option<i64> {
        let u = Self::read_uleb_u64(cursor)?;
        let shifted = i64::from_ne_bytes((u >> 1).to_ne_bytes());
        let mask = -i64::from_ne_bytes((u & 1).to_ne_bytes());
        Some(shifted ^ mask)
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

        #[cfg(all(
            target_arch = "aarch64",
            target_endian = "little",
            target_feature = "neon"
        ))]
        if ptype == PType::I16 {
            // SAFETY: compiled only for little-endian aarch64 NEON.
            let (buf, ok) = unsafe { neon_narrow::decode_i16(chunks) };
            vortex_ensure!(ok, "PLAIN INT32 value exceeds logical I16 range");
            return Ok(PrimitiveArray::new(buf, validity).into_array());
        }

        macro_rules! narrow_loop {
            ($ty:ty) => {{
                let mut lost = 0i32;
                let mut out = BufferMut::<$ty>::with_capacity(chunks.len());
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "bitwise round-trip XOR check rejects any out-of-range truncation"
                )]
                for (b, slot) in chunks
                    .iter()
                    .zip(&mut out.spare_capacity_mut()[..chunks.len()])
                {
                    let v = i32::from_le_bytes(*b);
                    let n = v as $ty;
                    lost |= v ^ i32::from(n);
                    slot.write(n);
                }
                vortex_ensure!(lost == 0, "PLAIN INT32 value exceeds logical {ptype} range");
                // SAFETY: all `chunks.len()` slots were initialized above.
                unsafe { out.set_len(chunks.len()) };
                Ok(PrimitiveArray::new(out.freeze(), validity).into_array())
            }};
        }

        match ptype {
            PType::I8 => narrow_loop!(i8),
            PType::I16 => narrow_loop!(i16),
            PType::U8 => narrow_loop!(u8),
            PType::U16 => narrow_loop!(u16),
            other => vortex_bail!("Unreachable narrow PType {other}"),
        }
    }
}

#[cfg(all(
    target_arch = "aarch64",
    target_endian = "little",
    target_feature = "neon"
))]
mod neon_narrow {
    use std::arch::aarch64::{
        vdupq_n_u16, veorq_u16, vld2q_u16, vmaxvq_u16, vorrq_u16, vreinterpretq_s16_u16,
        vreinterpretq_u16_s16, vshrq_n_s16, vst1q_s16,
    };
    use vortex_buffer::{Buffer, BufferMut};

    #[target_feature(enable = "neon")]
    pub(super) unsafe fn decode_i16(values: &[[u8; 4]]) -> (Buffer<i16>, bool) {
        let mut out = BufferMut::<i16>::with_capacity(values.len());
        let dst = &mut out.spare_capacity_mut()[..values.len()];
        let (blocks, tail) = values.as_chunks::<8>();
        let mut high = vdupq_n_u16(0);

        for (block, slots) in blocks.iter().zip(dst.as_chunks_mut::<8>().0) {
            // SAFETY: `block` has 32 bytes (`8 * [u8; 4]`) and `slots` has 8 writable `i16`s.
            unsafe {
                let halves = vld2q_u16(block.as_ptr().cast());
                let low = vreinterpretq_s16_u16(halves.0);
                let sign = vreinterpretq_u16_s16(vshrq_n_s16::<15>(low));
                high = vorrq_u16(high, veorq_u16(halves.1, sign));
                vst1q_s16(slots.as_mut_ptr().cast(), low);
            }
        }

        let mut invalid = i32::from(vmaxvq_u16(high));
        for (bytes, slot) in tail.iter().zip(&mut dst[blocks.len() * 8..]) {
            let low = i16::from_le_bytes([bytes[0], bytes[1]]);
            invalid |= i32::from_le_bytes(*bytes) ^ i32::from(low);
            slot.write(low);
        }
        // SAFETY: every slot in `0..values.len()` was initialized above.
        unsafe { out.set_len(values.len()) };
        (out.freeze(), invalid == 0)
    }
}
