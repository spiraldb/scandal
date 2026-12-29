//! Direct Parquet-to-Vortex present-value decoders.
//!
//! Keeps fast zero-copy `PLAIN` paths for `BYTE_ARRAY` (`VarBinViewArray`) and fixed-width
//! primitives (used on dictionary pages and `probe_sorted`), while delegating all other encodings
//! (`DELTA_*`, `BYTE_STREAM_SPLIT`, `RLE` booleans, `INT96`, `FIXED_LEN_BYTE_ARRAY`) to
//! `parquet::encodings::decoding::get_decoder`.

use std::sync::Arc;

use bytes::Bytes;
use memchr::memmem::Finder;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, DataType, DoubleType, FixedLenByteArray,
    FixedLenByteArrayType, FloatType, Int32Type, Int64Type, Int96, Int96Type,
};
use parquet::encodings::decoding::get_decoder;
use vortex_array::arrays::decimal::check_precision;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{
    BoolArray, DecimalArray, ExtensionArray, FixedSizeListArray, PrimitiveArray, VarBinArray,
    VarBinViewArray,
};
use vortex_array::dtype::{
    DType, DecimalDType, DecimalType, NativeDecimalType, NativePType, Nullability, PType, i256,
};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Alignment, BitBuffer, BitBufferMut, Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::hybrid_codes::PageValidity;

/// Physical values only. Null slots consume no bytes.
struct PlainByteArrays<'a> {
    buffer: &'a [u8],
    offset: usize,
    run_start: usize,
    check_utf8: bool,
    has_non_inlined: bool,
}

impl<'a> PlainByteArrays<'a> {
    fn new(buffer: &'a [u8], check_utf8: bool) -> Self {
        Self {
            buffer,
            offset: 0,
            run_start: 0,
            check_utf8,
            has_non_inlined: false,
        }
    }

    fn validate_run(&mut self, end: usize) -> VortexResult<()> {
        if self.check_utf8 && self.run_start < end {
            vortex_ensure!(
                PlainDecoder::is_valid_utf8_slice(&self.buffer[self.run_start..end]),
                "Invalid UTF-8 in PLAIN BYTE_ARRAY"
            );
        }
        self.run_start = end;
        Ok(())
    }

    #[inline(always)]
    fn advance(&mut self, validate: bool) -> VortexResult<(usize, u32)> {
        let end = self
            .offset
            .checked_add(4)
            .ok_or_else(|| vortex_err!("BYTE_ARRAY offset overflow"))?;
        let len_bytes = self
            .buffer
            .get(self.offset..end)
            .ok_or_else(|| vortex_err!("Truncated BYTE_ARRAY length at {}", self.offset))?;
        let raw_len = u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]);
        let size = usize::try_from(raw_len)
            .map_err(|e| vortex_err!("BYTE_ARRAY item length overflow: {e}"))?;
        let start = end;
        let next = start
            .checked_add(size)
            .ok_or_else(|| vortex_err!("BYTE_ARRAY item end overflow"))?;
        vortex_ensure!(
            next <= self.buffer.len(),
            "Truncated BYTE_ARRAY payload at {start}..{next} (buf len = {})",
            self.buffer.len()
        );
        vortex_ensure!(u32::try_from(start).is_ok(), "BYTE_ARRAY offset > u32::MAX");
        if validate && self.check_utf8 && raw_len >= 128 {
            // Length prefix has non-ASCII bytes; flush prior ASCII-header run and coalesce this
            // string payload with the following run.
            self.validate_run(self.offset)?;
            self.run_start = start;
        }
        self.offset = next;
        Ok((start, raw_len))
    }

    #[inline(always)]
    fn next_view(&mut self, buf_index: u32) -> VortexResult<BinaryView> {
        let (start, raw_len) = self.advance(true)?;
        let size = self.offset - start;
        if size > BinaryView::MAX_INLINED_SIZE {
            self.has_non_inlined = true;
        }
        Ok(PlainDecoder::make_binary_view_inline(
            self.buffer,
            start,
            size,
            raw_len,
            buf_index,
        ))
    }
}

/// Decodes contiguous present Parquet values into canonical Vortex arrays.
pub struct PlainDecoder;

impl PlainDecoder {
    /// Decodes `present_count` non-null Parquet values encoded with `encoding` into a non-nullable
    /// Vortex [`ArrayRef`] of `dtype` (extension storage is wrapped automatically).
    pub fn decode_present_values(
        encoding: Encoding,
        phys: PhysicalType,
        fixed_type_len: i32,
        values: &Bytes,
        present_count: usize,
        dtype: &DType,
    ) -> VortexResult<ArrayRef> {
        vortex_ensure!(
            !dtype.is_nullable(),
            "decode_present_values requires a non-nullable DType, got {dtype}"
        );
        if let DType::Extension(ext) = dtype {
            let storage = Self::decode_present_values(
                encoding,
                phys,
                fixed_type_len,
                values,
                present_count,
                ext.storage_dtype(),
            )?;
            return Ok(ExtensionArray::try_new(ext.clone(), storage)?.into_array());
        }
        let n = present_count;
        let out = match phys {
            PhysicalType::BOOLEAN => {
                vortex_ensure!(matches!(dtype, DType::Bool(_)), "Expected Bool for BOOLEAN");
                if encoding == Encoding::PLAIN {
                    let need = n.div_ceil(8);
                    vortex_ensure!(values.len() >= need, "Truncated PLAIN BOOLEAN page");
                    BoolArray::new(
                        BitBuffer::new(ByteBuffer::from(values.slice(..need)), n),
                        Validity::NonNullable,
                    )
                    .into_array()
                } else {
                    let raw = decode_via_parquet::<BoolType>(phys, encoding, values, n)?;
                    BoolArray::new(BitBuffer::from_iter(raw), Validity::NonNullable).into_array()
                }
            }
            PhysicalType::INT32 => match dtype {
                DType::Primitive(PType::I32, _) => {
                    let buf = decode_fixed_buffer_or_parquet::<Int32Type, i32, 4>(
                        encoding,
                        phys,
                        values,
                        n,
                        i32::from_le_bytes,
                    )?;
                    PrimitiveArray::new(buf, Validity::NonNullable).into_array()
                }
                DType::Primitive(PType::U32, _) => {
                    let buf = decode_fixed_buffer_or_parquet::<Int32Type, i32, 4>(
                        encoding,
                        phys,
                        values,
                        n,
                        i32::from_le_bytes,
                    )?;
                    let u_buf = Buffer::<u32>::from_byte_buffer(buf.into_byte_buffer());
                    PrimitiveArray::new(u_buf, Validity::NonNullable).into_array()
                }
                DType::Decimal(d, _) if d.canonical_values_type() == DecimalType::I32 => {
                    let buf = decode_fixed_buffer_or_parquet::<Int32Type, i32, 4>(
                        encoding,
                        phys,
                        values,
                        n,
                        i32::from_le_bytes,
                    )?;
                    Self::checked_decimal(buf, *d, Validity::NonNullable)?
                }
                DType::Decimal(d, _) if encoding == Encoding::PLAIN => {
                    let need = n
                        .checked_mul(4)
                        .ok_or_else(|| vortex_err!("PLAIN INT32 byte_len overflow"))?;
                    vortex_ensure!(values.len() >= need, "Truncated PLAIN INT32 page");
                    let iter = values[..need]
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|&c| i128::from(i32::from_le_bytes(c)));
                    decode_i128_iter_to_decimal(iter, *d)?
                }
                DType::Primitive(p, _) if encoding == Encoding::PLAIN => {
                    let need = n
                        .checked_mul(4)
                        .ok_or_else(|| vortex_err!("PLAIN INT32 byte_len overflow"))?;
                    vortex_ensure!(values.len() >= need, "Truncated PLAIN INT32 page");
                    i32_iter_to_primitive(
                        values[..need]
                            .as_chunks::<4>()
                            .0
                            .iter()
                            .map(|&c| i32::from_le_bytes(c)),
                        n,
                        *p,
                    )?
                }
                DType::Decimal(d, _) => {
                    let raw = decode_via_parquet::<Int32Type>(phys, encoding, values, n)?;
                    decode_i128_iter_to_decimal(raw.into_iter().map(i128::from), *d)?
                }
                DType::Primitive(p, _) => {
                    let raw = decode_via_parquet::<Int32Type>(phys, encoding, values, n)?;
                    i32_iter_to_primitive(raw.into_iter(), n, *p)?
                }
                other => vortex_bail!("Unsupported DType {other} for INT32"),
            },
            PhysicalType::INT64 => match dtype {
                DType::Primitive(PType::I64, _) => {
                    let buf = decode_fixed_buffer_or_parquet::<Int64Type, i64, 8>(
                        encoding,
                        phys,
                        values,
                        n,
                        i64::from_le_bytes,
                    )?;
                    PrimitiveArray::new(buf, Validity::NonNullable).into_array()
                }
                DType::Primitive(PType::U64, _) => {
                    let buf = decode_fixed_buffer_or_parquet::<Int64Type, i64, 8>(
                        encoding,
                        phys,
                        values,
                        n,
                        i64::from_le_bytes,
                    )?;
                    let u_buf = Buffer::<u64>::from_byte_buffer(buf.into_byte_buffer());
                    PrimitiveArray::new(u_buf, Validity::NonNullable).into_array()
                }
                DType::Decimal(d, _) if d.canonical_values_type() == DecimalType::I64 => {
                    let buf = decode_fixed_buffer_or_parquet::<Int64Type, i64, 8>(
                        encoding,
                        phys,
                        values,
                        n,
                        i64::from_le_bytes,
                    )?;
                    Self::checked_decimal(buf, *d, Validity::NonNullable)?
                }
                DType::Decimal(d, _) if encoding == Encoding::PLAIN => {
                    let need = n
                        .checked_mul(8)
                        .ok_or_else(|| vortex_err!("PLAIN INT64 byte_len overflow"))?;
                    vortex_ensure!(values.len() >= need, "Truncated PLAIN INT64 page");
                    let iter = values[..need]
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|&c| i128::from(i64::from_le_bytes(c)));
                    decode_i128_iter_to_decimal(iter, *d)?
                }
                DType::Decimal(d, _) => {
                    let raw = decode_via_parquet::<Int64Type>(phys, encoding, values, n)?;
                    decode_i128_iter_to_decimal(raw.into_iter().map(i128::from), *d)?
                }
                other => vortex_bail!("Unsupported DType {other} for INT64"),
            },
            PhysicalType::FLOAT => {
                vortex_ensure!(
                    matches!(dtype, DType::Primitive(PType::F32, _)),
                    "Expected F32 for FLOAT"
                );
                let buf = decode_fixed_buffer_or_parquet::<FloatType, f32, 4>(
                    encoding,
                    phys,
                    values,
                    n,
                    f32::from_le_bytes,
                )?;
                PrimitiveArray::new(buf, Validity::NonNullable).into_array()
            }
            PhysicalType::DOUBLE => {
                vortex_ensure!(
                    matches!(dtype, DType::Primitive(PType::F64, _)),
                    "Expected F64 for DOUBLE"
                );
                let buf = decode_fixed_buffer_or_parquet::<DoubleType, f64, 8>(
                    encoding,
                    phys,
                    values,
                    n,
                    f64::from_le_bytes,
                )?;
                PrimitiveArray::new(buf, Validity::NonNullable).into_array()
            }
            PhysicalType::INT96 => {
                vortex_ensure!(
                    matches!(dtype, DType::Primitive(PType::I64, _)),
                    "Expected I64 for INT96"
                );
                let raw = decode_via_parquet::<Int96Type>(phys, encoding, values, n)?;
                let buf: Buffer<i64> = raw.iter().map(Int96::to_nanos).collect();
                PrimitiveArray::new(buf, Validity::NonNullable).into_array()
            }
            PhysicalType::BYTE_ARRAY => {
                let is_utf8 = dtype.is_utf8();
                vortex_ensure!(
                    is_utf8 || matches!(dtype, DType::Binary(_)),
                    "Unsupported DType {dtype} for BYTE_ARRAY"
                );
                if encoding == Encoding::PLAIN {
                    let mut views = BufferMut::<BinaryView>::with_capacity(n);
                    Self::append_plain_views_fused(
                        values,
                        &PageValidity::NonNullable(n),
                        0,
                        is_utf8,
                        &mut views,
                    )?;
                    let backing: Arc<[ByteBuffer]> = if n == 0 {
                        Arc::from([] as [ByteBuffer; 0])
                    } else {
                        Arc::from([ByteBuffer::from(values.clone())])
                    };
                    // SAFETY: `append_plain_views_fused` validated offsets and UTF-8.
                    unsafe {
                        VarBinViewArray::new_unchecked(
                            views.freeze(),
                            backing,
                            dtype.clone(),
                            Validity::NonNullable,
                        )
                    }
                    .into_array()
                } else {
                    let items = decode_via_parquet::<ByteArrayType>(phys, encoding, values, n)?;
                    byte_arrays_to_varbinview(items, dtype, is_utf8)?
                }
            }
            PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                vortex_ensure!(
                    fixed_type_len > 0,
                    "Invalid FIXED_LEN_BYTE_ARRAY len: {fixed_type_len}"
                );
                let width = usize::try_from(fixed_type_len)
                    .map_err(|e| vortex_err!("Invalid FIXED_LEN_BYTE_ARRAY len: {e}"))?;
                let raw = decode_flba_bytes(encoding, width, values, n)?;
                match dtype {
                    DType::Decimal(d, _) => decode_be_decimal(&raw, width, n, *d)?,
                    DType::Binary(_) => Self::build_fixed_len_varbin_array(
                        raw,
                        width,
                        &PageValidity::NonNullable(n),
                        false,
                    )?,
                    DType::FixedSizeList(elem, list_size, _)
                        if matches!(elem.as_ref(), DType::Primitive(PType::U8, _))
                            && *list_size == u32::try_from(width).unwrap_or(u32::MAX) =>
                    {
                        let child = PrimitiveArray::new(
                            Buffer::<u8>::from_byte_buffer(ByteBuffer::from(raw)),
                            Validity::NonNullable,
                        )
                        .into_array();
                        FixedSizeListArray::try_new(child, *list_size, Validity::NonNullable, n)?
                            .into_array()
                    }
                    other => vortex_bail!("Unsupported DType {other} for FIXED_LEN_BYTE_ARRAY"),
                }
            }
        };
        Ok(out)
    }

    #[inline]
    pub(crate) fn make_binary_view_inline(
        buffer: &[u8],
        start: usize,
        size: usize,
        raw_len: u32,
        buf_index: u32,
    ) -> BinaryView {
        let slice = &buffer[start..start + size];
        if size <= BinaryView::MAX_INLINED_SIZE {
            BinaryView::make_view(slice, buf_index, 0)
        } else {
            BinaryView::new_ref(
                raw_len,
                [slice[0], slice[1], slice[2], slice[3]],
                buf_index,
                u32::try_from(start).unwrap_or(u32::MAX),
            )
        }
    }

    #[inline]
    pub(crate) fn is_valid_utf8_slice(slice: &[u8]) -> bool {
        parquet::utf8::check_valid_utf8(slice).is_ok()
    }

    /// A contiguous slice needs no per-row selection. Offsets still address the whole page.
    pub(super) fn append_plain_range(
        buffer: &[u8],
        start: usize,
        count: usize,
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
        increasing: &mut Option<u64>,
    ) -> VortexResult<bool> {
        let mut cursor = PlainByteArrays::new(buffer, check_utf8);
        for _ in 0..start {
            cursor.advance(false)?;
        }
        cursor.run_start = cursor.offset;
        views.reserve(count);
        let base = views.len();
        let dst = &mut views.spare_capacity_mut()[..count];
        // Equal-length records let us issue independent loads. Check every
        // header before committing the views or the cross-page order proof.
        if start == 0
            && let Some(header) = buffer.first_chunk::<4>()
            && let len = u32::from_le_bytes(*header)
            && len as usize > BinaryView::MAX_INLINED_SIZE
            && (!check_utf8 || header.is_ascii())
            && u32::try_from(buffer.len()).is_ok()
            && let Some(stride) = (len as usize).checked_add(4)
            && stride.checked_mul(count) == Some(buffer.len())
        {
            let mut previous = increasing.unwrap_or_default();
            let mut ordered = increasing.is_some();
            let complete = buffer
                .chunks_exact(stride)
                .zip(dst.iter_mut())
                .enumerate()
                .all(|(i, (record, slot))| {
                    if record.first_chunk() != Some(header) {
                        return false;
                    }
                    let prefix = &record[4..];
                    let Some(bytes) = prefix.first_chunk() else {
                        return false;
                    };
                    let word = u64::from_be_bytes(*bytes);
                    ordered &= word > previous;
                    previous = word;
                    slot.write(BinaryView::new_ref(
                        len,
                        [bytes[0], bytes[1], bytes[2], bytes[3]],
                        buf_index,
                        u32::try_from(i * stride + 4).unwrap_or(u32::MAX),
                    ));
                    true
                });
            if complete {
                cursor.validate_run(buffer.len())?;
                *increasing = ordered.then_some(previous);
                // SAFETY: exactly count complete records initialized dst.
                unsafe { views.set_len(base + count) };
                return Ok(true);
            }
        }
        // Strictly increasing big-endian prefixes suffice to prove binary
        // order. A short or equal prefix leaves order unknown.
        for slot in dst.iter_mut() {
            let header = cursor.offset;
            slot.write(cursor.next_view(buf_index)?);
            if let Some(previous) = *increasing {
                *increasing = buffer[header + 4..cursor.offset]
                    .first_chunk()
                    .map(|b| u64::from_be_bytes(*b))
                    .filter(|&prefix| prefix > previous);
            }
        }
        // SAFETY: all `count` slots in `dst` were initialized above.
        unsafe { views.set_len(base + count) };
        cursor.validate_run(cursor.offset)?;
        Ok(cursor.has_non_inlined)
    }

    /// Appends `BinaryView` entries for `PLAIN` `BYTE_ARRAY` directly into `views`, validating
    /// offsets and (when `check_utf8` is true) UTF-8 for each contiguous run of valid entries.
    /// Returns `true` iff any appended view references `buffer` (i.e. length > `MAX_INLINED_SIZE`).
    pub(crate) fn append_plain_views_fused(
        buffer: &[u8],
        page_valid: &PageValidity,
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
    ) -> VortexResult<bool> {
        let mut cursor = PlainByteArrays::new(buffer, check_utf8);
        match page_valid {
            PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
                return Self::append_plain_range(
                    buffer, 0, *n, buf_index, check_utf8, views, &mut None,
                );
            }
            PageValidity::Nullable { valid, .. } => {
                let count = valid.len();
                views.reserve(count);
                let chunks = valid.chunks();
                for word in chunks.iter() {
                    if word == 0 {
                        views.push_n(BinaryView::empty_view(), 64);
                    } else if word == !0u64 {
                        let base = views.len();
                        let dst = &mut views.spare_capacity_mut()[..64];
                        for slot in dst.iter_mut() {
                            slot.write(cursor.next_view(buf_index)?);
                        }
                        // SAFETY: all 64 slots initialized above.
                        unsafe { views.set_len(base + 64) };
                    } else {
                        let mut w = word;
                        let base = views.len();
                        let dst = &mut views.spare_capacity_mut()[..64];
                        for slot in dst.iter_mut() {
                            slot.write(if (w & 1) != 0 {
                                cursor.next_view(buf_index)?
                            } else {
                                BinaryView::empty_view()
                            });
                            w >>= 1;
                        }
                        // SAFETY: all 64 slots initialized above.
                        unsafe { views.set_len(base + 64) };
                    }
                }
                let rem_len = chunks.remainder_len();
                if rem_len > 0 {
                    let mut w = chunks.remainder_bits();
                    let base = views.len();
                    let dst = &mut views.spare_capacity_mut()[..rem_len];
                    for slot in dst.iter_mut() {
                        slot.write(if (w & 1) != 0 {
                            cursor.next_view(buf_index)?
                        } else {
                            BinaryView::empty_view()
                        });
                        w >>= 1;
                    }
                    // SAFETY: all `rem_len` slots initialized above.
                    unsafe { views.set_len(base + rem_len) };
                }
                cursor.validate_run(cursor.offset)?;
            }
        }
        Ok(cursor.has_non_inlined)
    }

    /// Appends views for the strictly increasing physical positions yielded by `indices`.
    /// Returns `true` iff any appended view references `buffer`.
    pub(super) fn append_selected_views(
        buffer: &[u8],
        indices: impl IntoIterator<Item = usize>,
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
    ) -> VortexResult<bool> {
        let mut cursor = PlainByteArrays::new(buffer, check_utf8);
        let mut pos = 0usize;
        for target in indices {
            vortex_ensure!(
                target >= pos,
                "append_selected_views requires strictly increasing indices (got {target} < {pos})"
            );
            if target > pos {
                cursor.validate_run(cursor.offset)?;
                for _ in pos..target {
                    cursor.advance(false)?;
                }
                cursor.run_start = cursor.offset;
            }
            views.push(cursor.next_view(buf_index)?);
            pos = target + 1;
        }
        cursor.validate_run(cursor.offset)?;
        Ok(cursor.has_non_inlined)
    }

    /// Appends views and validity bits for strictly increasing logical rows of a nullable `PLAIN`
    /// `BYTE_ARRAY` page. Returns `true` iff any appended view references `buffer`.
    pub(super) fn append_selected_nullable_views(
        buffer: &[u8],
        valid: &BitBuffer,
        logical_rows: impl IntoIterator<Item = usize>,
        buf_index: u32,
        check_utf8: bool,
        views: &mut BufferMut<BinaryView>,
        out_valid: &mut vortex_buffer::BitBufferMut,
    ) -> VortexResult<bool> {
        let mut cursor = PlainByteArrays::new(buffer, check_utf8);
        let mut prior_logical = 0usize;
        let mut physical = 0usize;
        let mut cursor_phys = 0usize;
        for row in logical_rows {
            vortex_ensure!(
                row >= prior_logical && row < valid.len(),
                "Invalid selected nullable BYTE_ARRAY row {row}"
            );
            physical += valid.count_range(prior_logical, row);
            prior_logical = row + 1;
            if !valid.value(row) {
                views.push(BinaryView::empty_view());
                out_valid.append(false);
                continue;
            }
            if physical > cursor_phys {
                cursor.validate_run(cursor.offset)?;
                for _ in cursor_phys..physical {
                    cursor.advance(false)?;
                }
                cursor.run_start = cursor.offset;
            }
            views.push(cursor.next_view(buf_index)?);
            out_valid.append(true);
            physical += 1;
            cursor_phys = physical;
        }
        cursor.validate_run(cursor.offset)?;
        Ok(cursor.has_non_inlined)
    }

    /// Read only the lengths, with the same bounds and UTF-8 checks as view construction.
    pub(super) fn plain_lengths(
        buffer: &[u8],
        check_utf8: bool,
        start: usize,
        count: usize,
        out: &mut BufferMut<u64>,
    ) -> VortexResult<()> {
        let mut cursor = PlainByteArrays::new(buffer, check_utf8);
        for _ in 0..start {
            cursor.advance(false)?;
        }
        cursor.run_start = cursor.offset;
        for _ in 0..count {
            out.push(u64::from(cursor.advance(true)?.1));
        }
        cursor.validate_run(cursor.offset)
    }

    /// Search across the payload in one stream. A candidate must lie
    /// entirely inside one value, clear of every length prefix. Resume
    /// at the next value even if a rejected hit overlaps its first bytes.
    pub(super) fn contains(
        buffer: &[u8],
        start: usize,
        count: usize,
        needle: &[u8],
        negated: bool,
    ) -> VortexResult<BitBuffer> {
        let mut cursor = PlainByteArrays::new(buffer, true);
        for _ in 0..start {
            cursor.advance(false)?;
        }
        cursor.run_start = cursor.offset;
        let finder = Finder::new(needle);
        let mut next = 0;
        let mut result = BitBufferMut::with_capacity(count);
        for _ in 0..count {
            let (at, _) = cursor.advance(true)?;
            if next < at {
                next = finder
                    .find(&buffer[at..])
                    .map_or(usize::MAX, |pos| at + pos);
            }
            result.append(negated ^ (next.saturating_add(needle.len()) <= cursor.offset));
        }
        cursor.validate_run(cursor.offset)?;
        Ok(result.freeze())
    }

    /// Validates UTF-8 across `present_count` `PLAIN`-encoded `BYTE_ARRAY` items in `buffer`.
    pub fn validate_plain_utf8(buffer: &[u8], present_count: usize) -> VortexResult<()> {
        let mut cursor = PlainByteArrays::new(buffer, true);
        for _ in 0..present_count {
            cursor.advance(true)?;
        }
        cursor.validate_run(cursor.offset)?;
        Ok(())
    }

    /// Wraps contiguous `width`-byte `FIXED_LEN_BYTE_ARRAY` payloads as a `VarBinArray`.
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
        let offsets_arr = if let Ok(w_i32) = i32::try_from(width)
            && i32::try_from(raw_contiguous.len()).is_ok()
        {
            build_fixed_offsets::<i32>(page_valid, logical_len, w_i32)
        } else {
            let w_i64 = i64::try_from(width)
                .map_err(|e| vortex_err!("FixedSizeBinary width overflow: {e}"))?;
            build_fixed_offsets::<i64>(page_valid, logical_len, w_i64)
        };
        // SAFETY: monotonic non-negative offsets of length `logical_len + 1` matching `raw_contiguous`.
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

    #[inline]
    pub(crate) fn be_twos_complement_to_i128(bytes: &[u8]) -> i128 {
        let fill = if bytes.first().is_some_and(|&b| (b & 0x80) != 0) {
            0xff
        } else {
            0x00
        };
        let mut buf = [fill; 16];
        let copy = bytes.len().min(16);
        buf[16 - copy..].copy_from_slice(&bytes[bytes.len() - copy..]);
        i128::from_be_bytes(buf)
    }

    #[inline]
    pub(crate) fn be_twos_complement_to_i256(bytes: &[u8]) -> i256 {
        let fill = if bytes.first().is_some_and(|&b| (b & 0x80) != 0) {
            0xff
        } else {
            0x00
        };
        let mut buf = [fill; 32];
        let copy = bytes.len().min(32);
        buf[32 - copy..].copy_from_slice(&bytes[bytes.len() - copy..]);
        let hi = i128::from_be_bytes(buf[..16].try_into().unwrap_or([0; 16]));
        let lo = u128::from_be_bytes(buf[16..].try_into().unwrap_or([0; 16]));
        i256::from_parts(lo, hi)
    }

    pub(crate) fn checked_decimal<T: NativeDecimalType>(
        values: Buffer<T>,
        dtype: DecimalDType,
        validity: Validity,
    ) -> VortexResult<ArrayRef> {
        check_precision(values.as_slice(), &Mask::AllTrue(values.len()), dtype)?;
        // SAFETY: precision check above covers every slot (nulls are zero-filled).
        Ok(unsafe { DecimalArray::new_unchecked(values, dtype, validity) }.into_array())
    }
}

fn decode_via_parquet<T: DataType>(
    phys: PhysicalType,
    encoding: Encoding,
    values: &Bytes,
    n: usize,
) -> VortexResult<Vec<T::T>>
where
    T::T: Default + Clone,
{
    let mut out = vec![T::T::default(); n];
    if n == 0 {
        return Ok(out);
    }
    let descr = Arc::new(parquet::schema::types::ColumnDescriptor::new(
        Arc::new(
            parquet::schema::types::Type::primitive_type_builder("c", phys)
                .build()
                .map_err(|e| vortex_err!("{e}"))?,
        ),
        0,
        0,
        parquet::schema::types::ColumnPath::from("c"),
    ));
    let mut dec = get_decoder::<T>(descr, encoding).map_err(|e| vortex_err!("{e}"))?;
    dec.set_data(values.clone(), n)
        .map_err(|e| vortex_err!("{e}"))?;
    let read = dec.get(&mut out).map_err(|e| vortex_err!("{e}"))?;
    vortex_ensure!(
        read == n,
        "Truncated {encoding:?} {phys:?} page: decoded {read} of {n}"
    );
    Ok(out)
}

fn decode_fixed_buffer_or_parquet<
    DT: DataType<T = T>,
    T: Copy + Default + 'static,
    const N: usize,
>(
    encoding: Encoding,
    phys: PhysicalType,
    values: &Bytes,
    n: usize,
    from_le: fn([u8; N]) -> T,
) -> VortexResult<Buffer<T>> {
    if encoding == Encoding::PLAIN {
        let need = n
            .checked_mul(N)
            .ok_or_else(|| vortex_err!("PLAIN page byte_len overflow"))?;
        vortex_ensure!(values.len() >= need, "Truncated PLAIN {phys:?} page");
        #[cfg(target_endian = "little")]
        {
            debug_assert_eq!(std::mem::size_of::<T>(), N);
            let byte_buf = ByteBuffer::from(values.slice(..need));
            if byte_buf.is_aligned(Alignment::of::<T>()) {
                return Ok(Buffer::<T>::from_byte_buffer(byte_buf));
            }
            let mut out = BufferMut::<T>::with_capacity(n);
            // SAFETY: `need == n * size_of::<T>()`, `values.len() >= need`, and `out` has capacity `n`.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    values.as_ptr(),
                    out.spare_capacity_mut().as_mut_ptr().cast::<u8>(),
                    need,
                );
                out.set_len(n);
            }
            return Ok(out.freeze());
        }
        #[cfg(not(target_endian = "little"))]
        {
            return Ok(values[..need]
                .as_chunks::<N>()
                .0
                .iter()
                .map(|&c| from_le(c))
                .collect());
        }
    }
    let _ = from_le;
    Ok(Buffer::from_iter(decode_via_parquet::<DT>(
        phys, encoding, values, n,
    )?))
}

fn decode_flba_bytes(
    encoding: Encoding,
    width: usize,
    values: &Bytes,
    n: usize,
) -> VortexResult<Bytes> {
    let need = n
        .checked_mul(width)
        .ok_or_else(|| vortex_err!("FLBA byte_len overflow"))?;
    if encoding == Encoding::PLAIN {
        vortex_ensure!(values.len() >= need, "Truncated PLAIN FLBA page");
        return Ok(values.slice(..need));
    }
    if n == 0 {
        return Ok(Bytes::new());
    }
    let descr = Arc::new(parquet::schema::types::ColumnDescriptor::new(
        Arc::new(
            parquet::schema::types::Type::primitive_type_builder(
                "c",
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
            )
            .with_length(i32::try_from(width).map_err(|e| vortex_err!("{e}"))?)
            .build()
            .map_err(|e| vortex_err!("{e}"))?,
        ),
        0,
        0,
        parquet::schema::types::ColumnPath::from("c"),
    ));
    let mut dec =
        get_decoder::<FixedLenByteArrayType>(descr, encoding).map_err(|e| vortex_err!("{e}"))?;
    dec.set_data(values.clone(), n)
        .map_err(|e| vortex_err!("{e}"))?;
    let mut items = vec![FixedLenByteArray::default(); n];
    let read = dec.get(&mut items).map_err(|e| vortex_err!("{e}"))?;
    vortex_ensure!(
        read == n,
        "Truncated {encoding:?} FLBA page: decoded {read} of {n}"
    );
    let mut out = Vec::with_capacity(need);
    for it in items {
        vortex_ensure!(it.data().len() == width, "FLBA item width mismatch");
        out.extend_from_slice(it.data());
    }
    Ok(Bytes::from(out))
}

fn i32_iter_to_primitive(
    iter: impl Iterator<Item = i32>,
    len: usize,
    ptype: PType,
) -> VortexResult<ArrayRef> {
    macro_rules! narrow {
        ($t:ty) => {{
            let mut out = BufferMut::<$t>::with_capacity(len);
            for v in iter {
                out.push(
                    <$t>::try_from(v)
                        .map_err(|_| vortex_err!("Value {v} out of range for {:?}", ptype))?,
                );
            }
            PrimitiveArray::new(out.freeze(), Validity::NonNullable).into_array()
        }};
    }
    Ok(match ptype {
        PType::I32 => {
            PrimitiveArray::new(Buffer::from_iter(iter), Validity::NonNullable).into_array()
        }
        PType::U32 => {
            let buf: Buffer<u32> = iter.map(i32::cast_unsigned).collect();
            PrimitiveArray::new(buf, Validity::NonNullable).into_array()
        }
        PType::I8 => narrow!(i8),
        PType::I16 => narrow!(i16),
        PType::U8 => narrow!(u8),
        PType::U16 => narrow!(u16),
        other => vortex_bail!("Unsupported PType {other:?} for INT32"),
    })
}

fn byte_arrays_to_varbinview(
    items: Vec<ByteArray>,
    dtype: &DType,
    is_utf8: bool,
) -> VortexResult<ArrayRef> {
    let long_bytes: usize = items
        .iter()
        .map(|it| it.data().len())
        .filter(|&l| l > BinaryView::MAX_INLINED_SIZE)
        .sum();
    let mut payload = Vec::with_capacity(long_bytes);
    let mut views = BufferMut::<BinaryView>::with_capacity(items.len());
    for item in items {
        let s = item.data();
        if is_utf8 {
            vortex_ensure!(PlainDecoder::is_valid_utf8_slice(s), "Invalid UTF-8");
        }
        if s.len() > BinaryView::MAX_INLINED_SIZE {
            let off = u32::try_from(payload.len())
                .map_err(|e| vortex_err!("BYTE_ARRAY payload > 4GiB: {e}"))?;
            let len =
                u32::try_from(s.len()).map_err(|e| vortex_err!("BYTE_ARRAY item > 4GiB: {e}"))?;
            payload.extend_from_slice(s);
            views.push(BinaryView::new_ref(len, [s[0], s[1], s[2], s[3]], 0, off));
        } else {
            views.push(BinaryView::make_view(s, 0, 0));
        }
    }
    let backing: Arc<[ByteBuffer]> = if payload.is_empty() {
        Arc::from([] as [ByteBuffer; 0])
    } else {
        Arc::from([ByteBuffer::from(payload)])
    };
    // SAFETY: views and backing constructed together; UTF-8 verified above.
    Ok(unsafe {
        VarBinViewArray::new_unchecked(
            views.freeze(),
            backing,
            dtype.clone(),
            Validity::NonNullable,
        )
    }
    .into_array())
}

fn checked_be_i128(bytes: &[u8]) -> VortexResult<i128> {
    let val = PlainDecoder::be_twos_complement_to_i128(bytes);
    if bytes.len() > 16 {
        let sign_fill = if val < 0 { 0xff } else { 0x00 };
        vortex_ensure!(
            bytes[..bytes.len() - 16].iter().all(|&b| b == sign_fill),
            "Decimal value overflows i128"
        );
    }
    Ok(val)
}

fn decode_i128_iter_to_decimal(
    iter: impl Iterator<Item = i128>,
    dec_dt: DecimalDType,
) -> VortexResult<ArrayRef> {
    let v = Validity::NonNullable;
    match dec_dt.canonical_values_type() {
        DecimalType::I8 => PlainDecoder::checked_decimal(
            iter.map(|x| i8::try_from(x).map_err(|_| vortex_err!("Decimal i8 overflow")))
                .collect::<VortexResult<Buffer<i8>>>()?,
            dec_dt,
            v,
        ),
        DecimalType::I16 => PlainDecoder::checked_decimal(
            iter.map(|x| i16::try_from(x).map_err(|_| vortex_err!("Decimal i16 overflow")))
                .collect::<VortexResult<Buffer<i16>>>()?,
            dec_dt,
            v,
        ),
        DecimalType::I32 => PlainDecoder::checked_decimal(
            iter.map(|x| i32::try_from(x).map_err(|_| vortex_err!("Decimal i32 overflow")))
                .collect::<VortexResult<Buffer<i32>>>()?,
            dec_dt,
            v,
        ),
        DecimalType::I64 => PlainDecoder::checked_decimal(
            iter.map(|x| i64::try_from(x).map_err(|_| vortex_err!("Decimal i64 overflow")))
                .collect::<VortexResult<Buffer<i64>>>()?,
            dec_dt,
            v,
        ),
        DecimalType::I128 => {
            PlainDecoder::checked_decimal(iter.collect::<Buffer<i128>>(), dec_dt, v)
        }
        DecimalType::I256 => PlainDecoder::checked_decimal(
            iter.map(i256::from_i128).collect::<Buffer<i256>>(),
            dec_dt,
            v,
        ),
    }
}

fn decode_be_decimal(
    raw: &[u8],
    width: usize,
    n: usize,
    dec_dt: DecimalDType,
) -> VortexResult<ArrayRef> {
    vortex_ensure!(
        (1..=32).contains(&width),
        "Invalid FLBA decimal width {width}: expected 1..=32"
    );
    let v = Validity::NonNullable;
    match dec_dt.canonical_values_type() {
        DecimalType::I256 => {
            vortex_ensure!(n == 0 || width <= 32, "FLBA decimal width {width} > 32");
            PlainDecoder::checked_decimal(
                raw.chunks_exact(width)
                    .map(PlainDecoder::be_twos_complement_to_i256)
                    .collect::<Buffer<i256>>(),
                dec_dt,
                v,
            )
        }
        DecimalType::I128 => PlainDecoder::checked_decimal(
            raw.chunks_exact(width)
                .map(checked_be_i128)
                .collect::<VortexResult<Buffer<i128>>>()?,
            dec_dt,
            v,
        ),
        DecimalType::I64 => PlainDecoder::checked_decimal(
            raw.chunks_exact(width)
                .map(|c| {
                    i64::try_from(checked_be_i128(c)?)
                        .map_err(|_| vortex_err!("Decimal i64 overflow"))
                })
                .collect::<VortexResult<Buffer<i64>>>()?,
            dec_dt,
            v,
        ),
        DecimalType::I32 => PlainDecoder::checked_decimal(
            raw.chunks_exact(width)
                .map(|c| {
                    i32::try_from(checked_be_i128(c)?)
                        .map_err(|_| vortex_err!("Decimal i32 overflow"))
                })
                .collect::<VortexResult<Buffer<i32>>>()?,
            dec_dt,
            v,
        ),
        DecimalType::I16 => PlainDecoder::checked_decimal(
            raw.chunks_exact(width)
                .map(|c| {
                    i16::try_from(checked_be_i128(c)?)
                        .map_err(|_| vortex_err!("Decimal i16 overflow"))
                })
                .collect::<VortexResult<Buffer<i16>>>()?,
            dec_dt,
            v,
        ),
        DecimalType::I8 => PlainDecoder::checked_decimal(
            raw.chunks_exact(width)
                .map(|c| {
                    i8::try_from(checked_be_i128(c)?)
                        .map_err(|_| vortex_err!("Decimal i8 overflow"))
                })
                .collect::<VortexResult<Buffer<i8>>>()?,
            dec_dt,
            v,
        ),
    }
}

fn build_fixed_offsets<T: NativePType + std::ops::AddAssign>(
    page_valid: &PageValidity,
    logical_len: usize,
    step: T,
) -> ArrayRef {
    let mut offsets = BufferMut::<T>::with_capacity(logical_len + 1);
    offsets.push(T::default());
    let mut cur = T::default();
    match page_valid {
        PageValidity::NonNullable(n) | PageValidity::AllValid(n) => {
            for _ in 0..*n {
                cur += step;
                offsets.push(cur);
            }
        }
        PageValidity::Nullable { valid, .. } => {
            for is_v in valid.iter() {
                if is_v {
                    cur += step;
                }
                offsets.push(cur);
            }
        }
    }
    PrimitiveArray::new(offsets.freeze(), Validity::NonNullable).into_array()
}
