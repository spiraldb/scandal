//! Single-pass [`PageAccumulator`] and single-page zero-copy fast path for
//! [`super::ParquetPageData`] and [`super::stream`].

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{
    BoolArray, DecimalArray, ExtensionArray, PrimitiveArray, VarBinViewArray,
};
use vortex_array::dtype::{DType, DecimalType, PType};
use vortex_array::stats::{Precision, Stat};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_buffer::{
    Alignment, BitBuffer, BitBufferMut, Buffer, BufferAllocatorRef, BufferMut, ByteBuffer,
};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use super::dict::{
    append_dict_fixed, append_dict_fixed_nullable, append_dict_views, append_dict_views_nullable,
};
use super::plain::{
    append_plain_bool, append_plain_bool_nullable, append_plain_fixed, append_plain_fixed_nullable,
    append_plain_flba_mapped, append_plain_flba_mapped_nullable, append_plain_mapped,
    append_plain_mapped_nullable, be_i128,
};
use super::{ParquetPageData, ParquetPageDict, ParquetPageDictInner};
use crate::pages::{PageValidity, PlainDecoder};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageLayout {
    NarrowInt32(PType),
    NarrowInt64(DecimalType),
    Fixed4,
    Fixed8,
    FlbaDecimal { width: usize, target: DecimalType },
    Bool,
    ByteArray { utf8: bool },
}

impl PageLayout {
    pub fn classify(phys: PhysicalType, type_length: i32, dtype: &DType) -> Option<Self> {
        if let DType::Extension(ext) = dtype {
            return Self::classify(phys, type_length, ext.storage_dtype());
        }
        match (phys, dtype) {
            (PhysicalType::BOOLEAN, DType::Bool(_)) => Some(Self::Bool),
            (
                PhysicalType::INT32,
                DType::Primitive(p @ (PType::I8 | PType::I16 | PType::U8 | PType::U16), _),
            ) => Some(Self::NarrowInt32(*p)),
            (PhysicalType::INT32, DType::Primitive(PType::I32 | PType::U32, _))
            | (PhysicalType::FLOAT, DType::Primitive(PType::F32, _)) => Some(Self::Fixed4),
            (PhysicalType::INT64, DType::Primitive(PType::I64 | PType::U64, _))
            | (PhysicalType::DOUBLE, DType::Primitive(PType::F64, _)) => Some(Self::Fixed8),
            (PhysicalType::INT32, DType::Decimal(d, _)) => match d.canonical_values_type() {
                DecimalType::I8 => Some(Self::NarrowInt32(PType::I8)),
                DecimalType::I16 => Some(Self::NarrowInt32(PType::I16)),
                DecimalType::I32 => Some(Self::Fixed4),
                _ => None,
            },
            (PhysicalType::INT64, DType::Decimal(d, _)) => match d.canonical_values_type() {
                t @ (DecimalType::I8 | DecimalType::I16 | DecimalType::I32) => {
                    Some(Self::NarrowInt64(t))
                }
                DecimalType::I64 => Some(Self::Fixed8),
                _ => None,
            },
            (PhysicalType::FIXED_LEN_BYTE_ARRAY, DType::Decimal(d, _))
                if (1..=16).contains(&type_length) =>
            {
                let target = d.canonical_values_type();
                match target {
                    DecimalType::I8
                    | DecimalType::I16
                    | DecimalType::I32
                    | DecimalType::I64
                    | DecimalType::I128 => usize::try_from(type_length)
                        .ok()
                        .map(|width| Self::FlbaDecimal { width, target }),
                    _ => None,
                }
            }
            (PhysicalType::BYTE_ARRAY, DType::Utf8(_)) => Some(Self::ByteArray { utf8: true }),
            (PhysicalType::BYTE_ARRAY, DType::Binary(_)) => Some(Self::ByteArray { utf8: false }),
            _ => None,
        }
    }
}

#[inline]
#[allow(deprecated)]
pub const fn is_supported_encoding(encoding: Encoding) -> bool {
    matches!(
        encoding,
        Encoding::PLAIN | Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
    )
}

#[inline]
pub(super) fn is_supported_page(
    phys: PhysicalType,
    type_length: i32,
    dtype: &DType,
    encoding: Encoding,
) -> bool {
    let Some(layout) = PageLayout::classify(phys, type_length, dtype) else {
        return false;
    };
    if layout == PageLayout::Bool {
        return encoding == Encoding::PLAIN;
    }
    is_supported_encoding(encoding)
}

pub(super) fn empty_canonical(dtype: &DType) -> ArrayRef {
    Canonical::empty(dtype).into_array()
}

/// Converts accumulated validity bits into a Vortex [`Validity`] strictly matching `dtype`'s
/// nullability invariant (rejecting actual nulls in a `NonNullable` column and compacting
/// all-valid bitmaps).
pub fn finalize_validity(
    validity: Option<BitBufferMut>,
    dtype: &DType,
) -> VortexResult<Validity> {
    match validity {
        Some(b) => {
            let bits = b.freeze();
            let all_valid = bits.true_count() == bits.len();
            if dtype.is_nullable() {
                Ok(if all_valid {
                    Validity::AllValid
                } else {
                    Validity::from(bits)
                })
            } else {
                vortex_ensure!(
                    all_valid,
                    "Null value decoded into non-nullable Parquet column {dtype}"
                );
                Ok(Validity::NonNullable)
            }
        }
        None if dtype.is_nullable() => Ok(Validity::AllValid),
        None => Ok(Validity::NonNullable),
    }
}

/// Zero-copy fast path for a single contiguous aligned `PLAIN` fixed-width or `BOOLEAN` page
/// (including `max_def_level == 1` single-present-run pages after `buf.slice(8..)`).
#[expect(clippy::too_many_arguments)]
pub fn try_decode_single_plain_zero_copy(
    layout: PageLayout,
    payload: &Bytes,
    page_rows: usize,
    page_valid: &PageValidity,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
) -> VortexResult<Option<ArrayRef>> {
    if mask.is_some() || !page_valid.is_all_present() {
        return Ok(None);
    }
    if layout == PageLayout::Bool {
        let expected = page_rows.div_ceil(8);
        vortex_ensure!(
            payload.len() >= expected,
            "PLAIN BOOLEAN page too short: expected >= {expected}, got {}",
            payload.len()
        );
        let bits = BitBuffer::new(ByteBuffer::from(payload.slice(..expected)), page_rows)
            .slice(slice_offset..slice_offset + slice_len);
        let validity = page_valid.to_vortex_validity(dtype.is_nullable());
        let storage = BoolArray::new(bits, validity).into_array();
        return Ok(Some(rewrap_extension(dtype, storage)?));
    }
    if !cfg!(target_endian = "little") {
        return Ok(None);
    }
    let (width, align) = match layout {
        PageLayout::Fixed4 => (4usize, Alignment::of::<u32>()),
        PageLayout::Fixed8 => (8usize, Alignment::of::<u64>()),
        PageLayout::NarrowInt32(_)
        | PageLayout::NarrowInt64(_)
        | PageLayout::FlbaDecimal { .. }
        | PageLayout::Bool
        | PageLayout::ByteArray { .. } => return Ok(None),
    };
    let expected = page_rows
        .checked_mul(width)
        .ok_or_else(|| vortex_err!("PLAIN page byte size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "PLAIN page byte size mismatch: expected {expected}, got {}",
        payload.len()
    );
    let byte_buf =
        ByteBuffer::from(payload.slice(slice_offset * width..(slice_offset + slice_len) * width));
    if !byte_buf.is_aligned(align) {
        return Ok(None);
    }
    let validity = page_valid.to_vortex_validity(dtype.is_nullable());
    let storage = wrap_fixed_buffer(byte_buf, unwrap_extension_dtype(dtype), validity, true)?;
    Ok(Some(rewrap_extension(dtype, storage)?))
}

/// Single-pass multi-page accumulator eliminating `ChunkedArray::execute::<Canonical>()`
/// double-copies, duplicate dictionary backing handles, and multi-page `PageBuffer` pinning.
pub struct PageAccumulator {
    layout: PageLayout,
    inner: AccumulatorInner,
    validity: Option<BitBufferMut>,
    scratch: BufferMut<u32>,
    expected_count: usize,
    rows: usize,
    needs_decimal_check: bool,
    // Last proven byte prefix across contiguous PLAIN runs. None once
    // a prefix is inconclusive or an append bypasses the check.
    increasing: Option<u64>,
}

enum AccumulatorInner {
    Fixed1(BufferMut<u8>),
    Fixed2(BufferMut<u16>),
    Fixed4(BufferMut<u32>),
    Fixed8(BufferMut<u64>),
    FlbaI128(BufferMut<i128>),
    Bool(BitBufferMut),
    ByteArray {
        views: BufferMut<BinaryView>,
        buffers: Vec<ByteBuffer>,
        dict_buf_idx: Option<u32>,
    },
}

impl PageAccumulator {
    pub fn new(
        layout: PageLayout,
        expected_count: usize,
        allocator: &BufferAllocatorRef,
    ) -> Self {
        let inner = match layout {
            PageLayout::NarrowInt32(PType::I8 | PType::U8)
            | PageLayout::NarrowInt64(DecimalType::I8)
            | PageLayout::FlbaDecimal {
                target: DecimalType::I8,
                ..
            } => AccumulatorInner::Fixed1(allocator.with_capacity(expected_count)),
            PageLayout::NarrowInt32(PType::I16 | PType::U16)
            | PageLayout::NarrowInt64(DecimalType::I16)
            | PageLayout::FlbaDecimal {
                target: DecimalType::I16,
                ..
            } => AccumulatorInner::Fixed2(allocator.with_capacity(expected_count)),
            PageLayout::Fixed4
            | PageLayout::NarrowInt64(DecimalType::I32)
            | PageLayout::FlbaDecimal {
                target: DecimalType::I32,
                ..
            } => AccumulatorInner::Fixed4(allocator.with_capacity(expected_count)),
            PageLayout::Fixed8
            | PageLayout::FlbaDecimal {
                target: DecimalType::I64,
                ..
            } => AccumulatorInner::Fixed8(allocator.with_capacity(expected_count)),
            PageLayout::FlbaDecimal {
                target: DecimalType::I128,
                ..
            } => AccumulatorInner::FlbaI128(allocator.with_capacity(expected_count)),
            PageLayout::Bool => AccumulatorInner::Bool(BitBufferMut::with_capacity_in(
                expected_count,
                allocator.clone(),
            )),
            PageLayout::ByteArray { .. } => AccumulatorInner::ByteArray {
                views: allocator.with_capacity(expected_count),
                buffers: Vec::new(),
                dict_buf_idx: None,
            },
            // Unreachable from `PageLayout::classify`.
            PageLayout::NarrowInt32(_)
            | PageLayout::NarrowInt64(_)
            | PageLayout::FlbaDecimal { .. } => {
                unreachable!("Unsupported narrowed layout {layout:?}")
            }
        };
        Self {
            layout,
            inner,
            validity: None,
            scratch: BufferMut::empty(),
            expected_count,
            rows: 0,
            needs_decimal_check: false,
            increasing: Some(0),
        }
    }

    pub(super) const fn len(&self) -> usize {
        self.rows
    }

    /// Appends selected rows from a single decompressed Parquet data page directly into this
    /// accumulator's pre-sized output buffer.
    #[allow(deprecated)]
    #[expect(clippy::too_many_arguments)]
    pub fn append_page(
        &mut self,
        payload: &Bytes,
        encoding: Encoding,
        page_rows: usize,
        page_valid: &PageValidity,
        dict: Option<&ParquetPageDict>,
        slice_offset: usize,
        slice_len: usize,
        mask: Option<&Mask>,
    ) -> VortexResult<()> {
        let selected = mask.map_or(slice_len, Mask::true_count);
        if page_rows == 0 || selected == 0 {
            return Ok(());
        }
        let prior_rows = self.rows;
        let expected_cap = self.expected_count;
        let is_dict = matches!(
            encoding,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        );

        if is_dict || mask.is_some() || matches!(page_valid, PageValidity::Nullable { .. }) {
            self.increasing = None;
        }
        match page_valid {
            PageValidity::NonNullable(_) | PageValidity::AllValid(_) => {
                if is_dict {
                    let dict = dict.ok_or_else(|| {
                        vortex_err!("Missing dictionary for dictionary-encoded ParquetPage")
                    })?;
                    self.append_dict_all_valid(
                        payload,
                        page_rows,
                        dict,
                        slice_offset,
                        slice_len,
                        mask,
                    )?;
                } else {
                    self.needs_decimal_check = true;
                    self.append_plain_all_valid(payload, page_rows, slice_offset, slice_len, mask)?;
                }
                if let Some(vbits) = &mut self.validity {
                    vbits.append_n(true, selected);
                }
            }
            PageValidity::Nullable {
                valid,
                present_count,
            } => {
                let vbits = self.validity.get_or_insert_with(|| {
                    let mut b = BitBufferMut::with_capacity(expected_cap);
                    b.append_n(true, prior_rows);
                    b
                });
                if is_dict {
                    if *present_count == 0 {
                        Self::append_null_values(&mut self.inner, selected);
                        vbits.append_n(false, selected);
                    } else {
                        let dict = dict.ok_or_else(|| {
                            vortex_err!("Missing dictionary for dictionary-encoded ParquetPage")
                        })?;
                        Self::append_dict_nullable(
                            &mut self.inner,
                            self.layout,
                            self.expected_count,
                            payload,
                            valid,
                            *present_count,
                            dict,
                            slice_offset,
                            slice_len,
                            mask,
                            &mut self.scratch,
                            vbits,
                        )?;
                    }
                } else {
                    self.needs_decimal_check = true;
                    Self::append_plain_nullable(
                        &mut self.inner,
                        self.layout,
                        payload,
                        valid,
                        *present_count,
                        slice_offset,
                        slice_len,
                        mask,
                        vbits,
                    )?;
                }
            }
        }
        self.rows += selected;
        Ok(())
    }

    fn append_null_values(inner: &mut AccumulatorInner, count: usize) {
        match inner {
            AccumulatorInner::Fixed1(out) => out.push_n(0, count),
            AccumulatorInner::Fixed2(out) => out.push_n(0, count),
            AccumulatorInner::Fixed4(out) => out.push_n(0, count),
            AccumulatorInner::Fixed8(out) => out.push_n(0, count),
            AccumulatorInner::FlbaI128(out) => out.push_n(0, count),
            AccumulatorInner::Bool(out) => out.append_n(false, count),
            AccumulatorInner::ByteArray { views, .. } => {
                views.push_n(BinaryView::empty_view(), count);
            }
        }
    }

    fn append_plain_all_valid(
        &mut self,
        payload: &Bytes,
        page_rows: usize,
        slice_offset: usize,
        slice_len: usize,
        mask: Option<&Mask>,
    ) -> VortexResult<()> {
        match (&mut self.inner, self.layout) {
            (AccumulatorInner::Fixed1(out), PageLayout::NarrowInt32(PType::I8)) => {
                append_plain_mapped(
                    payload,
                    page_rows,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 4]| {
                        let v = i32::from_le_bytes(c);
                        i8::try_from(v)
                            .map(i8::cast_unsigned)
                            .map_err(|_| vortex_err!("INT32 value {v} exceeds I8 range"))
                    },
                    out,
                )
            }
            (AccumulatorInner::Fixed1(out), PageLayout::NarrowInt32(PType::U8)) => {
                append_plain_mapped(
                    payload,
                    page_rows,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 4]| {
                        let v = i32::from_le_bytes(c);
                        u8::try_from(v.cast_unsigned())
                            .map_err(|_| vortex_err!("INT32 value {v} exceeds U8 range"))
                    },
                    out,
                )
            }
            (AccumulatorInner::Fixed2(out), PageLayout::NarrowInt32(PType::I16)) => {
                append_plain_mapped(
                    payload,
                    page_rows,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 4]| {
                        let v = i32::from_le_bytes(c);
                        i16::try_from(v)
                            .map(i16::cast_unsigned)
                            .map_err(|_| vortex_err!("INT32 value {v} exceeds I16 range"))
                    },
                    out,
                )
            }
            (AccumulatorInner::Fixed2(out), PageLayout::NarrowInt32(PType::U16)) => {
                append_plain_mapped(
                    payload,
                    page_rows,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 4]| {
                        let v = i32::from_le_bytes(c);
                        u16::try_from(v.cast_unsigned())
                            .map_err(|_| vortex_err!("INT32 value {v} exceeds U16 range"))
                    },
                    out,
                )
            }
            (AccumulatorInner::Fixed1(out), PageLayout::NarrowInt64(DecimalType::I8)) => {
                append_plain_mapped(
                    payload,
                    page_rows,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 8]| {
                        let v = i64::from_le_bytes(c);
                        i8::try_from(v)
                            .map(i8::cast_unsigned)
                            .map_err(|_| vortex_err!("INT64 value {v} exceeds I8 range"))
                    },
                    out,
                )
            }
            (AccumulatorInner::Fixed2(out), PageLayout::NarrowInt64(DecimalType::I16)) => {
                append_plain_mapped(
                    payload,
                    page_rows,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 8]| {
                        let v = i64::from_le_bytes(c);
                        i16::try_from(v)
                            .map(i16::cast_unsigned)
                            .map_err(|_| vortex_err!("INT64 value {v} exceeds I16 range"))
                    },
                    out,
                )
            }
            (AccumulatorInner::Fixed4(out), PageLayout::NarrowInt64(DecimalType::I32)) => {
                append_plain_mapped(
                    payload,
                    page_rows,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 8]| {
                        let v = i64::from_le_bytes(c);
                        i32::try_from(v)
                            .map(i32::cast_unsigned)
                            .map_err(|_| vortex_err!("INT64 value {v} exceeds I32 range"))
                    },
                    out,
                )
            }
            (AccumulatorInner::Fixed4(out), PageLayout::Fixed4) => append_plain_fixed(
                payload,
                page_rows,
                slice_offset,
                slice_len,
                mask,
                u32::from_le_bytes,
                out,
            ),
            (AccumulatorInner::Fixed8(out), PageLayout::Fixed8) => append_plain_fixed(
                payload,
                page_rows,
                slice_offset,
                slice_len,
                mask,
                u64::from_le_bytes,
                out,
            ),
            (
                AccumulatorInner::Fixed1(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I8,
                },
            ) => append_plain_flba_mapped(
                payload,
                page_rows,
                width,
                slice_offset,
                slice_len,
                mask,
                |b| {
                    i8::try_from(PlainDecoder::be_twos_complement_to_i128(b))
                        .map(i8::cast_unsigned)
                        .map_err(|_| vortex_err!("FLBA decimal exceeds I8 range"))
                },
                out,
            ),
            (
                AccumulatorInner::Fixed2(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I16,
                },
            ) => append_plain_flba_mapped(
                payload,
                page_rows,
                width,
                slice_offset,
                slice_len,
                mask,
                |b| {
                    i16::try_from(PlainDecoder::be_twos_complement_to_i128(b))
                        .map(i16::cast_unsigned)
                        .map_err(|_| vortex_err!("FLBA decimal exceeds I16 range"))
                },
                out,
            ),
            (
                AccumulatorInner::Fixed4(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I32,
                },
            ) => append_plain_flba_mapped(
                payload,
                page_rows,
                width,
                slice_offset,
                slice_len,
                mask,
                |b| {
                    i32::try_from(PlainDecoder::be_twos_complement_to_i128(b))
                        .map(i32::cast_unsigned)
                        .map_err(|_| vortex_err!("FLBA decimal exceeds I32 range"))
                },
                out,
            ),
            (
                AccumulatorInner::Fixed8(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I64,
                },
            ) => append_plain_flba_mapped(
                payload,
                page_rows,
                width,
                slice_offset,
                slice_len,
                mask,
                |b| {
                    i64::try_from(PlainDecoder::be_twos_complement_to_i128(b))
                        .map(i64::cast_unsigned)
                        .map_err(|_| vortex_err!("FLBA decimal exceeds I64 range"))
                },
                out,
            ),
            (
                AccumulatorInner::FlbaI128(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I128,
                },
            ) => append_plain_flba_mapped(
                payload,
                page_rows,
                width,
                slice_offset,
                slice_len,
                mask,
                be_i128,
                out,
            ),
            (AccumulatorInner::Bool(out), PageLayout::Bool) => {
                append_plain_bool(payload, page_rows, slice_offset, slice_len, mask, out)
            }
            (
                AccumulatorInner::ByteArray { views, buffers, .. },
                PageLayout::ByteArray { utf8 },
            ) => {
                let buf_idx = u32::try_from(buffers.len())
                    .map_err(|_| vortex_err!("Too many VarBinView buffers"))?;
                let any_non_inlined = match mask {
                    None => PlainDecoder::append_plain_range(
                        payload,
                        slice_offset,
                        slice_len,
                        buf_idx,
                        utf8,
                        views,
                        &mut self.increasing,
                    )?,
                    Some(mask) => PlainDecoder::append_selected_views(
                        payload,
                        mask.to_bit_buffer().set_indices().map(|i| slice_offset + i),
                        buf_idx,
                        utf8,
                        views,
                    )?,
                };
                if any_non_inlined {
                    buffers.push(ByteBuffer::from(payload.clone()));
                }
                Ok(())
            }
            _ => vortex_bail!("PageAccumulator layout mismatch"),
        }
    }

    fn append_dict_all_valid(
        &mut self,
        payload: &[u8],
        page_rows: usize,
        dict: &ParquetPageDict,
        slice_offset: usize,
        slice_len: usize,
        mask: Option<&Mask>,
    ) -> VortexResult<()> {
        match (&mut self.inner, &dict.inner, self.layout) {
            (AccumulatorInner::Fixed1(out), ParquetPageDictInner::Fixed1(d), _) => {
                append_dict_fixed(
                    payload,
                    page_rows,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    &mut self.scratch,
                    out,
                )
            }
            (AccumulatorInner::Fixed2(out), ParquetPageDictInner::Fixed2(d), _) => {
                append_dict_fixed(
                    payload,
                    page_rows,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    &mut self.scratch,
                    out,
                )
            }
            (AccumulatorInner::Fixed4(out), ParquetPageDictInner::Fixed4(d), _) => {
                append_dict_fixed(
                    payload,
                    page_rows,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    &mut self.scratch,
                    out,
                )
            }
            (AccumulatorInner::Fixed8(out), ParquetPageDictInner::Fixed8(d), _) => {
                append_dict_fixed(
                    payload,
                    page_rows,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    &mut self.scratch,
                    out,
                )
            }
            (AccumulatorInner::FlbaI128(out), ParquetPageDictInner::FlbaI128(d), _) => {
                append_dict_fixed(
                    payload,
                    page_rows,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    &mut self.scratch,
                    out,
                )
            }
            (
                AccumulatorInner::ByteArray {
                    views,
                    buffers,
                    dict_buf_idx,
                },
                ParquetPageDictInner::ByteArray {
                    views: dict_views,
                    backing,
                    validated,
                    utf8_bulk_state,
                },
                PageLayout::ByteArray { utf8 },
            ) => {
                vortex_ensure!(
                    !utf8 || validated.is_some(),
                    "Utf8 dictionary ParquetPage requires UTF-8 validation bitmap"
                );
                let buf_idx = match *dict_buf_idx {
                    Some(idx) => idx,
                    None => {
                        let idx = u32::try_from(buffers.len())
                            .map_err(|_| vortex_err!("Too many VarBinView buffers"))?;
                        buffers.push(backing.clone());
                        *dict_buf_idx = Some(idx);
                        idx
                    }
                };
                append_dict_views(
                    payload,
                    page_rows,
                    self.expected_count,
                    dict_views.as_slice(),
                    backing,
                    validated.as_deref(),
                    utf8_bulk_state,
                    buf_idx,
                    slice_offset,
                    slice_len,
                    mask,
                    &mut self.scratch,
                    views,
                )
            }
            _ => vortex_bail!("ParquetPageDict variant does not match accumulator layout"),
        }
    }

    #[expect(clippy::too_many_arguments)]
    fn append_plain_nullable(
        inner: &mut AccumulatorInner,
        layout: PageLayout,
        payload: &Bytes,
        valid: &BitBuffer,
        present_count: usize,
        slice_offset: usize,
        slice_len: usize,
        mask: Option<&Mask>,
        out_valid: &mut BitBufferMut,
    ) -> VortexResult<()> {
        let is_full = mask.is_none() && slice_offset == 0 && slice_len == valid.len();
        match (inner, layout) {
            (AccumulatorInner::Fixed1(out), PageLayout::NarrowInt32(PType::I8)) => {
                append_plain_mapped_nullable(
                    payload,
                    present_count,
                    valid,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 4]| {
                        let v = i32::from_le_bytes(c);
                        i8::try_from(v)
                            .map(i8::cast_unsigned)
                            .map_err(|_| vortex_err!("INT32 value {v} exceeds I8 range"))
                    },
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed1(out), PageLayout::NarrowInt32(PType::U8)) => {
                append_plain_mapped_nullable(
                    payload,
                    present_count,
                    valid,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 4]| {
                        let v = i32::from_le_bytes(c);
                        u8::try_from(v.cast_unsigned())
                            .map_err(|_| vortex_err!("INT32 value {v} exceeds U8 range"))
                    },
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed2(out), PageLayout::NarrowInt32(PType::I16)) => {
                append_plain_mapped_nullable(
                    payload,
                    present_count,
                    valid,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 4]| {
                        let v = i32::from_le_bytes(c);
                        i16::try_from(v)
                            .map(i16::cast_unsigned)
                            .map_err(|_| vortex_err!("INT32 value {v} exceeds I16 range"))
                    },
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed2(out), PageLayout::NarrowInt32(PType::U16)) => {
                append_plain_mapped_nullable(
                    payload,
                    present_count,
                    valid,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 4]| {
                        let v = i32::from_le_bytes(c);
                        u16::try_from(v.cast_unsigned())
                            .map_err(|_| vortex_err!("INT32 value {v} exceeds U16 range"))
                    },
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed1(out), PageLayout::NarrowInt64(DecimalType::I8)) => {
                append_plain_mapped_nullable(
                    payload,
                    present_count,
                    valid,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 8]| {
                        let v = i64::from_le_bytes(c);
                        i8::try_from(v)
                            .map(i8::cast_unsigned)
                            .map_err(|_| vortex_err!("INT64 value {v} exceeds I8 range"))
                    },
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed2(out), PageLayout::NarrowInt64(DecimalType::I16)) => {
                append_plain_mapped_nullable(
                    payload,
                    present_count,
                    valid,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 8]| {
                        let v = i64::from_le_bytes(c);
                        i16::try_from(v)
                            .map(i16::cast_unsigned)
                            .map_err(|_| vortex_err!("INT64 value {v} exceeds I16 range"))
                    },
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed4(out), PageLayout::NarrowInt64(DecimalType::I32)) => {
                append_plain_mapped_nullable(
                    payload,
                    present_count,
                    valid,
                    slice_offset,
                    slice_len,
                    mask,
                    |c: [u8; 8]| {
                        let v = i64::from_le_bytes(c);
                        i32::try_from(v)
                            .map(i32::cast_unsigned)
                            .map_err(|_| vortex_err!("INT64 value {v} exceeds I32 range"))
                    },
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed4(out), PageLayout::Fixed4) => append_plain_fixed_nullable(
                payload,
                present_count,
                valid,
                slice_offset,
                slice_len,
                mask,
                u32::from_le_bytes,
                out,
                out_valid,
            ),
            (AccumulatorInner::Fixed8(out), PageLayout::Fixed8) => append_plain_fixed_nullable(
                payload,
                present_count,
                valid,
                slice_offset,
                slice_len,
                mask,
                u64::from_le_bytes,
                out,
                out_valid,
            ),
            (
                AccumulatorInner::Fixed1(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I8,
                },
            ) => append_plain_flba_mapped_nullable(
                payload,
                present_count,
                width,
                valid,
                slice_offset,
                slice_len,
                mask,
                |b| {
                    i8::try_from(PlainDecoder::be_twos_complement_to_i128(b))
                        .map(i8::cast_unsigned)
                        .map_err(|_| vortex_err!("FLBA decimal exceeds I8 range"))
                },
                out,
                out_valid,
            ),
            (
                AccumulatorInner::Fixed2(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I16,
                },
            ) => append_plain_flba_mapped_nullable(
                payload,
                present_count,
                width,
                valid,
                slice_offset,
                slice_len,
                mask,
                |b| {
                    i16::try_from(PlainDecoder::be_twos_complement_to_i128(b))
                        .map(i16::cast_unsigned)
                        .map_err(|_| vortex_err!("FLBA decimal exceeds I16 range"))
                },
                out,
                out_valid,
            ),
            (
                AccumulatorInner::Fixed4(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I32,
                },
            ) => append_plain_flba_mapped_nullable(
                payload,
                present_count,
                width,
                valid,
                slice_offset,
                slice_len,
                mask,
                |b| {
                    i32::try_from(PlainDecoder::be_twos_complement_to_i128(b))
                        .map(i32::cast_unsigned)
                        .map_err(|_| vortex_err!("FLBA decimal exceeds I32 range"))
                },
                out,
                out_valid,
            ),
            (
                AccumulatorInner::Fixed8(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I64,
                },
            ) => append_plain_flba_mapped_nullable(
                payload,
                present_count,
                width,
                valid,
                slice_offset,
                slice_len,
                mask,
                |b| {
                    i64::try_from(PlainDecoder::be_twos_complement_to_i128(b))
                        .map(i64::cast_unsigned)
                        .map_err(|_| vortex_err!("FLBA decimal exceeds I64 range"))
                },
                out,
                out_valid,
            ),
            (
                AccumulatorInner::FlbaI128(out),
                PageLayout::FlbaDecimal {
                    width,
                    target: DecimalType::I128,
                },
            ) => append_plain_flba_mapped_nullable(
                payload,
                present_count,
                width,
                valid,
                slice_offset,
                slice_len,
                mask,
                be_i128,
                out,
                out_valid,
            ),
            (AccumulatorInner::Bool(out), PageLayout::Bool) => append_plain_bool_nullable(
                payload,
                present_count,
                valid,
                slice_offset,
                slice_len,
                mask,
                out,
                out_valid,
            ),
            (
                AccumulatorInner::ByteArray { views, buffers, .. },
                PageLayout::ByteArray { utf8 },
            ) => {
                let buf_idx = u32::try_from(buffers.len())
                    .map_err(|_| vortex_err!("Too many VarBinView buffers"))?;
                let any_non_inlined = if is_full {
                    out_valid.append_buffer(valid);
                    PlainDecoder::append_plain_views_fused(
                        payload,
                        &PageValidity::Nullable {
                            valid: valid.clone(),
                            present_count,
                        },
                        buf_idx,
                        utf8,
                        views,
                    )?
                } else {
                    match mask {
                        None => PlainDecoder::append_selected_nullable_views(
                            payload,
                            valid,
                            slice_offset..slice_offset + slice_len,
                            buf_idx,
                            utf8,
                            views,
                            out_valid,
                        )?,
                        Some(mask) => PlainDecoder::append_selected_nullable_views(
                            payload,
                            valid,
                            mask.to_bit_buffer().set_indices().map(|i| slice_offset + i),
                            buf_idx,
                            utf8,
                            views,
                            out_valid,
                        )?,
                    }
                };
                if any_non_inlined {
                    buffers.push(ByteBuffer::from(payload.clone()));
                }
                Ok(())
            }
            _ => vortex_bail!("PageAccumulator nullable layout mismatch"),
        }
    }

    #[expect(clippy::too_many_arguments)]
    fn append_dict_nullable(
        inner: &mut AccumulatorInner,
        layout: PageLayout,
        expected_count: usize,
        payload: &[u8],
        valid: &BitBuffer,
        present_count: usize,
        dict: &ParquetPageDict,
        slice_offset: usize,
        slice_len: usize,
        mask: Option<&Mask>,
        scratch: &mut BufferMut<u32>,
        out_valid: &mut BitBufferMut,
    ) -> VortexResult<()> {
        match (inner, &dict.inner, layout) {
            (AccumulatorInner::Fixed1(out), ParquetPageDictInner::Fixed1(d), _) => {
                append_dict_fixed_nullable(
                    payload,
                    valid,
                    present_count,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    scratch,
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed2(out), ParquetPageDictInner::Fixed2(d), _) => {
                append_dict_fixed_nullable(
                    payload,
                    valid,
                    present_count,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    scratch,
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed4(out), ParquetPageDictInner::Fixed4(d), _) => {
                append_dict_fixed_nullable(
                    payload,
                    valid,
                    present_count,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    scratch,
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::Fixed8(out), ParquetPageDictInner::Fixed8(d), _) => {
                append_dict_fixed_nullable(
                    payload,
                    valid,
                    present_count,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    scratch,
                    out,
                    out_valid,
                )
            }
            (AccumulatorInner::FlbaI128(out), ParquetPageDictInner::FlbaI128(d), _) => {
                append_dict_fixed_nullable(
                    payload,
                    valid,
                    present_count,
                    d.as_slice(),
                    slice_offset,
                    slice_len,
                    mask,
                    scratch,
                    out,
                    out_valid,
                )
            }
            (
                AccumulatorInner::ByteArray {
                    views,
                    buffers,
                    dict_buf_idx,
                },
                ParquetPageDictInner::ByteArray {
                    views: dict_views,
                    backing,
                    validated,
                    utf8_bulk_state,
                },
                PageLayout::ByteArray { utf8 },
            ) => {
                vortex_ensure!(
                    !utf8 || validated.is_some(),
                    "Utf8 dictionary ParquetPage requires UTF-8 validation bitmap"
                );
                let buf_idx = match *dict_buf_idx {
                    Some(idx) => idx,
                    None => {
                        let idx = u32::try_from(buffers.len())
                            .map_err(|_| vortex_err!("Too many VarBinView buffers"))?;
                        buffers.push(backing.clone());
                        *dict_buf_idx = Some(idx);
                        idx
                    }
                };
                append_dict_views_nullable(
                    payload,
                    valid,
                    present_count,
                    expected_count,
                    dict_views.as_slice(),
                    backing,
                    validated.as_deref(),
                    utf8_bulk_state,
                    buf_idx,
                    slice_offset,
                    slice_len,
                    mask,
                    scratch,
                    views,
                    out_valid,
                )
            }
            _ => vortex_bail!("ParquetPageDict nullable variant mismatch"),
        }
    }

    pub fn finish(
        self,
        dtype: &DType,
        explicit_validity: Option<Validity>,
    ) -> VortexResult<ArrayRef> {
        let validity = match explicit_validity {
            Some(v) => v,
            None => finalize_validity(self.validity, dtype)?,
        };
        let storage_dtype = unwrap_extension_dtype(dtype);
        let storage = match self.inner {
            AccumulatorInner::Fixed1(out) => wrap_fixed_buffer(
                out.freeze().into_byte_buffer(),
                storage_dtype,
                validity,
                self.needs_decimal_check,
            )?,
            AccumulatorInner::Fixed2(out) => wrap_fixed_buffer(
                out.freeze().into_byte_buffer(),
                storage_dtype,
                validity,
                self.needs_decimal_check,
            )?,
            AccumulatorInner::Fixed4(out) => wrap_fixed_buffer(
                out.freeze().into_byte_buffer(),
                storage_dtype,
                validity,
                self.needs_decimal_check,
            )?,
            AccumulatorInner::Fixed8(out) => wrap_fixed_buffer(
                out.freeze().into_byte_buffer(),
                storage_dtype,
                validity,
                self.needs_decimal_check,
            )?,
            AccumulatorInner::FlbaI128(out) => wrap_fixed_buffer(
                out.freeze().into_byte_buffer(),
                storage_dtype,
                validity,
                self.needs_decimal_check,
            )?,
            AccumulatorInner::Bool(out) => BoolArray::new(out.freeze(), validity).into_array(),
            AccumulatorInner::ByteArray { views, buffers, .. } => {
                let sorted = self.increasing.is_some()
                    && matches!(validity, Validity::NonNullable | Validity::AllValid);
                // SAFETY: Every view's buffer_index, offset, and UTF-8 validity was validated
                // against `buffers` during `append_page`, and `finalize_validity` guaranteed
                // `validity` matches `storage_dtype.nullability()`.
                let array = unsafe {
                    VarBinViewArray::new_unchecked(
                        views.freeze(),
                        buffers.into(),
                        storage_dtype.clone(),
                        validity,
                    )
                }
                .into_array();
                if sorted {
                    array
                        .statistics()
                        .set(Stat::IsSorted, Precision::Exact(true.into()));
                }
                array
            }
        };
        rewrap_extension(dtype, storage)
    }
}

#[inline]
fn unwrap_extension_dtype(mut dtype: &DType) -> &DType {
    while let DType::Extension(ext) = dtype {
        dtype = ext.storage_dtype();
    }
    dtype
}

fn rewrap_extension(dtype: &DType, storage: ArrayRef) -> VortexResult<ArrayRef> {
    if let DType::Extension(ext) = dtype {
        let inner = rewrap_extension(ext.storage_dtype(), storage)?;
        Ok(ExtensionArray::try_new(ext.clone(), inner)?.into_array())
    } else {
        Ok(storage)
    }
}

pub(super) fn decode_page(
    data: &ParquetPageData,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    out_validity: Validity,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ArrayRef> {
    let selected = mask.map_or(slice_len, Mask::true_count);
    if data.page_rows == 0 || selected == 0 {
        return Ok(empty_canonical(dtype));
    }
    let Some(layout) = PageLayout::classify(data.physical_type, data.type_length, dtype) else {
        vortex_bail!(
            "Unsupported ParquetPage ({:?}, {dtype})",
            data.physical_type
        );
    };
    let page_valid = PageValidity::NonNullable(data.page_rows);
    if data.encoding == Encoding::PLAIN
        && let Some(zero_copy) = try_decode_single_plain_zero_copy(
            layout,
            &data.payload,
            data.page_rows,
            &page_valid,
            dtype,
            slice_offset,
            slice_len,
            mask,
        )?
    {
        return Ok(zero_copy);
    }
    let mut acc = PageAccumulator::new(layout, selected, allocator);
    acc.append_page(
        &data.payload,
        data.encoding,
        data.page_rows,
        &page_valid,
        data.dict.as_deref(),
        slice_offset,
        slice_len,
        mask,
    )?;
    acc.finish(dtype, Some(out_validity))
}

fn wrap_fixed_buffer(
    bytes: ByteBuffer,
    dtype: &DType,
    validity: Validity,
    check_decimal: bool,
) -> VortexResult<ArrayRef> {
    match dtype {
        DType::Primitive(PType::I8, _) => {
            Ok(PrimitiveArray::new(Buffer::<i8>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U8, _) => {
            Ok(PrimitiveArray::new(Buffer::<u8>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::I16, _) => {
            Ok(PrimitiveArray::new(Buffer::<i16>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U16, _) => {
            Ok(PrimitiveArray::new(Buffer::<u16>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::I32, _) => {
            Ok(PrimitiveArray::new(Buffer::<i32>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U32, _) => {
            Ok(PrimitiveArray::new(Buffer::<u32>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::F32, _) => {
            Ok(PrimitiveArray::new(Buffer::<f32>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::I64, _) => {
            Ok(PrimitiveArray::new(Buffer::<i64>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::U64, _) => {
            Ok(PrimitiveArray::new(Buffer::<u64>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Primitive(PType::F64, _) => {
            Ok(PrimitiveArray::new(Buffer::<f64>::from_byte_buffer(bytes), validity).into_array())
        }
        DType::Decimal(dec_dt, _) => match dec_dt.canonical_values_type() {
            DecimalType::I8 => {
                let buf = Buffer::<i8>::from_byte_buffer(bytes);
                if check_decimal {
                    PlainDecoder::checked_decimal(buf, *dec_dt, validity)
                } else {
                    // SAFETY: Every non-null value came from a precision-checked `ParquetPageDict`,
                    // and every null slot is zero-filled (`0` is valid for every `DecimalDType`).
                    Ok(unsafe { DecimalArray::new_unchecked(buf, *dec_dt, validity) }.into_array())
                }
            }
            DecimalType::I16 => {
                let buf = Buffer::<i16>::from_byte_buffer(bytes);
                if check_decimal {
                    PlainDecoder::checked_decimal(buf, *dec_dt, validity)
                } else {
                    // SAFETY: Same as `DecimalType::I8` above.
                    Ok(unsafe { DecimalArray::new_unchecked(buf, *dec_dt, validity) }.into_array())
                }
            }
            DecimalType::I32 => {
                let buf = Buffer::<i32>::from_byte_buffer(bytes);
                if check_decimal {
                    PlainDecoder::checked_decimal(buf, *dec_dt, validity)
                } else {
                    // SAFETY: Same as `DecimalType::I8` above.
                    Ok(unsafe { DecimalArray::new_unchecked(buf, *dec_dt, validity) }.into_array())
                }
            }
            DecimalType::I64 => {
                let buf = Buffer::<i64>::from_byte_buffer(bytes);
                if check_decimal {
                    PlainDecoder::checked_decimal(buf, *dec_dt, validity)
                } else {
                    // SAFETY: Same as `DecimalType::I8` above.
                    Ok(unsafe { DecimalArray::new_unchecked(buf, *dec_dt, validity) }.into_array())
                }
            }
            DecimalType::I128 => {
                let buf = Buffer::<i128>::from_byte_buffer(bytes);
                if check_decimal {
                    PlainDecoder::checked_decimal(buf, *dec_dt, validity)
                } else {
                    // SAFETY: Same as `DecimalType::I8` above.
                    Ok(unsafe { DecimalArray::new_unchecked(buf, *dec_dt, validity) }.into_array())
                }
            }
            other => vortex_bail!("Unsupported ParquetPage decimal type {other:?}"),
        },
        other => vortex_bail!("Unsupported ParquetPage fixed dtype {other}"),
    }
}
