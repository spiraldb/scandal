//! Vortex-native encoded Parquet data page array (`ParquetPage`).
//!
//! Each decompressed flat required Parquet data page (`max_def_level == 0`,
//! `PLAIN | RLE_DICTIONARY | PLAIN_DICTIONARY`) is wrapped as a [`ParquetPage`] Vortex array whose
//! `execute`, `Filter`, and `Slice` parent kernels perform single-pass fused decoding directly into
//! canonical Vortex buffers.

pub mod decode;
mod dict;
pub mod dict_array;
mod plain;
pub(crate) mod stream;
#[cfg(test)]
mod tests;

use std::any::Any;
use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::atomic::{AtomicU8, AtomicU64};
use std::sync::{Arc, Once};

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::decimal::check_precision;
use vortex_array::arrays::filter::{Filter, FilterExecuteAdaptor, FilterKernel};
use vortex_array::arrays::slice::{Slice, SliceReduce, SliceReduceAdaptor};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, DecimalDType, DecimalType, PType};
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::ScalarFnVTable;
use vortex_array::scalar_fn::builtin::cast::{Cast, CastReduce, CastReduceAdaptor};
use vortex_array::validity::Validity;
use vortex_array::vtable::{
    ArrayVTable, OperationsVTable, ValidityVTable, unsupported_buffer_replacement,
};
use vortex_array::{
    Array, ArrayEq, ArrayHash, ArrayId, ArrayParts, ArrayRef, ArrayView, Canonical, EqMode,
    ExecutionCtx, ExecutionResult, IntoArray,
};
use vortex_buffer::{Buffer, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_functions::byte_length::{ByteLength, ByteLengthExecuteAdaptor, ByteLengthKernel};
use vortex_functions::like::{Like, LikeExecuteAdaptor, LikeKernel, LikeOptions};
use vortex_mask::Mask;
use vortex_session::{SessionExt, SessionVar, VortexSession};

use self::decode::{PageLayout, is_supported_page};
use crate::pages::{PageValidity, PlainDecoder};

/// Session marker guaranteeing [`initialize_session`] runs at most once per
/// [`VortexSession`].
#[derive(Clone, Debug, Default)]
struct ParquetSession {
    initialized: Arc<Once>,
}

impl SessionVar for ParquetSession {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Opaque shared decoded dictionary for a single Parquet RowGroup column chunk.
///
/// Fixed-width values share little-endian storage by width (four or eight bytes).
/// Decimal precision is validated once on dictionary construction rather than per expanded row.
#[derive(Debug)]
pub struct ParquetPageDict {
    pub(crate) inner: ParquetPageDictInner,
    pub(crate) decimal_dtype: Option<DecimalDType>,
}

pub(crate) const DICT_UTF8_UNCHECKED: u8 = 0;
pub(crate) const DICT_UTF8_ALL_VALID: u8 = 1;
pub(crate) const DICT_UTF8_BULK_FAILED: u8 = 2;

#[derive(Debug)]
pub(crate) enum ParquetPageDictInner {
    Fixed1(Buffer<u8>),
    Fixed2(Buffer<u16>),
    Fixed4(Buffer<u32>),
    Fixed8(Buffer<u64>),
    FlbaI128(Buffer<i128>),
    ByteArray {
        views: Buffer<BinaryView>,
        backing: ByteBuffer,
        /// Per-entry lazy UTF-8 validation bitmap (64 entries per word) for `DType::Utf8`.
        validated: Option<Box<[AtomicU64]>>,
        /// 3-state bulk UTF-8 validation flag (`DICT_UTF8_*`) avoiding repeated bulk scans after failure.
        utf8_bulk_state: AtomicU8,
    },
}

impl ParquetPageDict {
    /// Decodes a raw Parquet dictionary page payload into a reusable, validated dictionary.
    pub fn try_decode(
        payload: Bytes,
        dict_len: usize,
        phys: PhysicalType,
        type_length: i32,
        dtype: &DType,
    ) -> VortexResult<Self> {
        vortex_ensure!(dict_len > 0, "Empty Parquet dictionary page");
        if let DType::Extension(ext) = dtype {
            return Self::try_decode(payload, dict_len, phys, type_length, ext.storage_dtype());
        }
        let Some(layout) = PageLayout::classify(phys, type_length, dtype) else {
            vortex_bail!("Unsupported ParquetPageDict ({phys:?}, {dtype})");
        };
        let decimal_dtype = match dtype {
            DType::Decimal(dec_dt, _) => Some(*dec_dt),
            _ => None,
        };
        let inner = match layout {
            PageLayout::NarrowInt32(target_ptype) => {
                let (chunks, tail) = payload.as_chunks::<4>();
                vortex_ensure!(
                    tail.is_empty() && chunks.len() == dict_len,
                    "Invalid INT32 Parquet dictionary length: expected {dict_len}, got {}",
                    chunks.len()
                );
                match target_ptype {
                    PType::I8 => {
                        let mut out = BufferMut::<i8>::with_capacity(dict_len);
                        for &c in chunks {
                            let v = i32::from_le_bytes(c);
                            out.push(
                                i8::try_from(v)
                                    .map_err(|_| vortex_err!("INT32 dict value {v} exceeds I8"))?,
                            );
                        }
                        let buf = out.freeze();
                        if let Some(dec_dt) = decimal_dtype {
                            check_precision(buf.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        }
                        ParquetPageDictInner::Fixed1(Buffer::<u8>::from_byte_buffer(
                            buf.into_byte_buffer(),
                        ))
                    }
                    PType::U8 => {
                        let mut out = BufferMut::<u8>::with_capacity(dict_len);
                        for &c in chunks {
                            let v = i32::from_le_bytes(c);
                            out.push(
                                u8::try_from(v.cast_unsigned())
                                    .map_err(|_| vortex_err!("INT32 dict value {v} exceeds U8"))?,
                            );
                        }
                        ParquetPageDictInner::Fixed1(out.freeze())
                    }
                    PType::I16 => {
                        let mut out = BufferMut::<i16>::with_capacity(dict_len);
                        for &c in chunks {
                            let v = i32::from_le_bytes(c);
                            out.push(
                                i16::try_from(v)
                                    .map_err(|_| vortex_err!("INT32 dict value {v} exceeds I16"))?,
                            );
                        }
                        let buf = out.freeze();
                        if let Some(dec_dt) = decimal_dtype {
                            check_precision(buf.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        }
                        ParquetPageDictInner::Fixed2(Buffer::<u16>::from_byte_buffer(
                            buf.into_byte_buffer(),
                        ))
                    }
                    PType::U16 => {
                        let mut out = BufferMut::<u16>::with_capacity(dict_len);
                        for &c in chunks {
                            let v = i32::from_le_bytes(c);
                            out.push(
                                u16::try_from(v.cast_unsigned())
                                    .map_err(|_| vortex_err!("INT32 dict value {v} exceeds U16"))?,
                            );
                        }
                        ParquetPageDictInner::Fixed2(out.freeze())
                    }
                    other => vortex_bail!("Unexpected NarrowInt32 target {other:?}"),
                }
            }
            PageLayout::NarrowInt64(target_dec) => {
                let (chunks, tail) = payload.as_chunks::<8>();
                vortex_ensure!(
                    tail.is_empty() && chunks.len() == dict_len,
                    "Invalid INT64 Parquet dictionary length: expected {dict_len}, got {}",
                    chunks.len()
                );
                let dec_dt = decimal_dtype
                    .ok_or_else(|| vortex_err!("NarrowInt64 requires Decimal dtype"))?;
                match target_dec {
                    DecimalType::I8 => {
                        let mut out = BufferMut::<i8>::with_capacity(dict_len);
                        for &c in chunks {
                            let v = i64::from_le_bytes(c);
                            out.push(
                                i8::try_from(v)
                                    .map_err(|_| vortex_err!("INT64 dict value {v} exceeds I8"))?,
                            );
                        }
                        let buf = out.freeze();
                        check_precision(buf.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        ParquetPageDictInner::Fixed1(Buffer::<u8>::from_byte_buffer(
                            buf.into_byte_buffer(),
                        ))
                    }
                    DecimalType::I16 => {
                        let mut out = BufferMut::<i16>::with_capacity(dict_len);
                        for &c in chunks {
                            let v = i64::from_le_bytes(c);
                            out.push(
                                i16::try_from(v)
                                    .map_err(|_| vortex_err!("INT64 dict value {v} exceeds I16"))?,
                            );
                        }
                        let buf = out.freeze();
                        check_precision(buf.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        ParquetPageDictInner::Fixed2(Buffer::<u16>::from_byte_buffer(
                            buf.into_byte_buffer(),
                        ))
                    }
                    DecimalType::I32 => {
                        let mut out = BufferMut::<i32>::with_capacity(dict_len);
                        for &c in chunks {
                            let v = i64::from_le_bytes(c);
                            out.push(
                                i32::try_from(v)
                                    .map_err(|_| vortex_err!("INT64 dict value {v} exceeds I32"))?,
                            );
                        }
                        let buf = out.freeze();
                        check_precision(buf.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        ParquetPageDictInner::Fixed4(Buffer::<u32>::from_byte_buffer(
                            buf.into_byte_buffer(),
                        ))
                    }
                    other => vortex_bail!("Unexpected NarrowInt64 target {other:?}"),
                }
            }
            PageLayout::Fixed4 => {
                let buf = decode_fixed_dict(&payload, dict_len, u32::from_le_bytes)?;
                if let Some(dec_dt) = decimal_dtype
                    && dec_dt.canonical_values_type() == DecimalType::I32
                {
                    let i32_buf = Buffer::<i32>::from_byte_buffer(buf.clone().into_byte_buffer());
                    check_precision(i32_buf.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                }
                ParquetPageDictInner::Fixed4(buf)
            }
            PageLayout::Fixed8 => {
                let buf = decode_fixed_dict(&payload, dict_len, u64::from_le_bytes)?;
                if let Some(dec_dt) = decimal_dtype
                    && dec_dt.canonical_values_type() == DecimalType::I64
                {
                    let i64_buf = Buffer::<i64>::from_byte_buffer(buf.clone().into_byte_buffer());
                    check_precision(i64_buf.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                }
                ParquetPageDictInner::Fixed8(buf)
            }
            PageLayout::FlbaDecimal { width, target } => {
                let expected = dict_len
                    .checked_mul(width)
                    .ok_or_else(|| vortex_err!("FLBA dictionary size overflow"))?;
                vortex_ensure!(
                    payload.len() == expected,
                    "Invalid FLBA dictionary length: expected {expected}, got {}",
                    payload.len()
                );
                let dec_dt = decimal_dtype
                    .ok_or_else(|| vortex_err!("FlbaDecimal requires Decimal dtype"))?;
                match target {
                    DecimalType::I8 => {
                        let out: Buffer<i8> = payload
                            .chunks_exact(width)
                            .map(|c| {
                                i8::try_from(PlainDecoder::be_twos_complement_to_i128(c))
                                    .map_err(|_| vortex_err!("FLBA dict decimal exceeds I8"))
                            })
                            .collect::<VortexResult<_>>()?;
                        check_precision(out.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        ParquetPageDictInner::Fixed1(Buffer::<u8>::from_byte_buffer(
                            out.into_byte_buffer(),
                        ))
                    }
                    DecimalType::I16 => {
                        let out: Buffer<i16> = payload
                            .chunks_exact(width)
                            .map(|c| {
                                i16::try_from(PlainDecoder::be_twos_complement_to_i128(c))
                                    .map_err(|_| vortex_err!("FLBA dict decimal exceeds I16"))
                            })
                            .collect::<VortexResult<_>>()?;
                        check_precision(out.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        ParquetPageDictInner::Fixed2(Buffer::<u16>::from_byte_buffer(
                            out.into_byte_buffer(),
                        ))
                    }
                    DecimalType::I32 => {
                        let out: Buffer<i32> = payload
                            .chunks_exact(width)
                            .map(|c| {
                                i32::try_from(PlainDecoder::be_twos_complement_to_i128(c))
                                    .map_err(|_| vortex_err!("FLBA dict decimal exceeds I32"))
                            })
                            .collect::<VortexResult<_>>()?;
                        check_precision(out.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        ParquetPageDictInner::Fixed4(Buffer::<u32>::from_byte_buffer(
                            out.into_byte_buffer(),
                        ))
                    }
                    DecimalType::I64 => {
                        let out: Buffer<i64> = payload
                            .chunks_exact(width)
                            .map(|c| {
                                i64::try_from(PlainDecoder::be_twos_complement_to_i128(c))
                                    .map_err(|_| vortex_err!("FLBA dict decimal exceeds I64"))
                            })
                            .collect::<VortexResult<_>>()?;
                        check_precision(out.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        ParquetPageDictInner::Fixed8(Buffer::<u64>::from_byte_buffer(
                            out.into_byte_buffer(),
                        ))
                    }
                    DecimalType::I128 => {
                        let out: Buffer<i128> = payload
                            .chunks_exact(width)
                            .map(PlainDecoder::be_twos_complement_to_i128)
                            .collect();
                        check_precision(out.as_slice(), &Mask::AllTrue(dict_len), dec_dt)?;
                        ParquetPageDictInner::FlbaI128(out)
                    }
                    other => vortex_bail!("Unsupported FlbaDecimal target {other:?}"),
                }
            }
            PageLayout::Bool => {
                vortex_bail!("Dictionary-encoded BOOLEAN is unsupported in ParquetPageDict");
            }
            PageLayout::ByteArray { utf8 } => {
                vortex_ensure!(
                    dict_len <= payload.len() / 4,
                    "Truncated dictionary lengths"
                );
                let mut views = BufferMut::<BinaryView>::with_capacity(dict_len);
                // Defer UTF-8 validation until a dictionary entry is actually referenced (or bulk-
                // validate once on dense scans).
                PlainDecoder::append_plain_views_fused(
                    &payload,
                    &PageValidity::NonNullable(dict_len),
                    0,
                    false,
                    &mut views,
                )?;
                let validated = utf8.then(|| {
                    (0..dict_len.div_ceil(64))
                        .map(|_| AtomicU64::new(0))
                        .collect()
                });
                ParquetPageDictInner::ByteArray {
                    views: views.freeze(),
                    backing: ByteBuffer::from(payload),
                    validated,
                    utf8_bulk_state: AtomicU8::new(if utf8 {
                        DICT_UTF8_UNCHECKED
                    } else {
                        DICT_UTF8_ALL_VALID
                    }),
                }
            }
        };
        Ok(Self {
            inner,
            decimal_dtype,
        })
    }

    fn validate_for(
        &self,
        phys: PhysicalType,
        type_length: i32,
        dtype: &DType,
    ) -> VortexResult<()> {
        if let DType::Extension(ext) = dtype {
            return self.validate_for(phys, type_length, ext.storage_dtype());
        }
        if let DType::Decimal(dec_dt, _) = dtype {
            vortex_ensure!(
                self.decimal_dtype == Some(*dec_dt),
                "ParquetPageDict decimal dtype {:?} does not match {dec_dt}",
                self.decimal_dtype
            );
        }
        let ok = match (PageLayout::classify(phys, type_length, dtype), &self.inner) {
            (
                Some(
                    PageLayout::NarrowInt32(PType::I8 | PType::U8)
                    | PageLayout::NarrowInt64(DecimalType::I8)
                    | PageLayout::FlbaDecimal {
                        target: DecimalType::I8,
                        ..
                    },
                ),
                ParquetPageDictInner::Fixed1(_),
            )
            | (
                Some(
                    PageLayout::NarrowInt32(PType::I16 | PType::U16)
                    | PageLayout::NarrowInt64(DecimalType::I16)
                    | PageLayout::FlbaDecimal {
                        target: DecimalType::I16,
                        ..
                    },
                ),
                ParquetPageDictInner::Fixed2(_),
            )
            | (
                Some(
                    PageLayout::Fixed4
                    | PageLayout::NarrowInt64(DecimalType::I32)
                    | PageLayout::FlbaDecimal {
                        target: DecimalType::I32,
                        ..
                    },
                ),
                ParquetPageDictInner::Fixed4(_),
            )
            | (
                Some(
                    PageLayout::Fixed8
                    | PageLayout::FlbaDecimal {
                        target: DecimalType::I64,
                        ..
                    },
                ),
                ParquetPageDictInner::Fixed8(_),
            )
            | (
                Some(PageLayout::FlbaDecimal {
                    target: DecimalType::I128,
                    ..
                }),
                ParquetPageDictInner::FlbaI128(_),
            ) => true,
            (
                Some(PageLayout::ByteArray { utf8 }),
                ParquetPageDictInner::ByteArray { validated, .. },
            ) => !utf8 || validated.is_some(),
            _ => false,
        };
        vortex_ensure!(
            ok,
            "ParquetPageDict variant does not match ({phys:?}, {dtype})"
        );
        Ok(())
    }
}

fn decode_fixed_dict<T: Copy + 'static, const N: usize>(
    payload: &[u8],
    dict_len: usize,
    from_le: fn([u8; N]) -> T,
) -> VortexResult<Buffer<T>> {
    let (chunks, tail) = payload.as_chunks::<N>();
    vortex_ensure!(
        tail.is_empty() && chunks.len() == dict_len,
        "Invalid {N}-byte Parquet dictionary length: expected {dict_len}, got {}",
        chunks.len()
    );
    Ok(chunks.iter().map(|&c| from_le(c)).collect())
}

/// Per-array metadata and payload owned by [`ParquetPage`].
#[derive(Clone, Debug)]
pub struct ParquetPageData {
    pub(crate) payload: Bytes,
    pub(crate) encoding: Encoding,
    pub(crate) physical_type: PhysicalType,
    pub(crate) type_length: i32,
    pub(crate) page_rows: usize,
    pub(crate) slice_offset: usize,
    pub(crate) dict: Option<Arc<ParquetPageDict>>,
}

impl ParquetPageData {
    /// Constructs a new [`ParquetPageData`] covering the entire `page_rows` payload.
    pub fn new(
        payload: Bytes,
        encoding: Encoding,
        physical_type: PhysicalType,
        type_length: i32,
        page_rows: usize,
        dict: Option<Arc<ParquetPageDict>>,
    ) -> Self {
        Self {
            payload,
            encoding,
            physical_type,
            type_length,
            page_rows,
            slice_offset: 0,
            dict,
        }
    }

    fn sliced(&self, extra_offset: usize) -> Self {
        let mut copy = self.clone();
        copy.slice_offset += extra_offset;
        copy
    }
}

impl Display for ParquetPageData {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "encoding={:?}, phys={:?}, rows={}, slice_offset={}, bytes={}",
            self.encoding,
            self.physical_type,
            self.page_rows,
            self.slice_offset,
            self.payload.len()
        )
    }
}

impl ArrayHash for ParquetPageData {
    fn array_hash<H: Hasher>(&self, state: &mut H, _accuracy: EqMode) {
        self.payload.hash(state);
        (self.encoding as i32).hash(state);
        (self.physical_type as i32).hash(state);
        self.type_length.hash(state);
        self.page_rows.hash(state);
        self.slice_offset.hash(state);
    }
}

impl ArrayEq for ParquetPageData {
    fn array_eq(&self, other: &Self, _accuracy: EqMode) -> bool {
        self.encoding == other.encoding
            && self.physical_type == other.physical_type
            && self.type_length == other.type_length
            && self.page_rows == other.page_rows
            && self.slice_offset == other.slice_offset
            && self.payload == other.payload
            && match (&self.dict, &other.dict) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            }
    }
}

/// Vortex [`ArrayVTable`] representing a single decompressed flat required Parquet data page.
#[derive(Clone, Debug, Default)]
pub struct ParquetPage;

impl ParquetPage {
    /// Wraps `data` as a Vortex [`ArrayRef`] of logical length `len` and dtype `dtype`.
    pub fn try_new(data: ParquetPageData, dtype: DType, len: usize) -> VortexResult<ArrayRef> {
        let parts = ArrayParts::new(Self, dtype, len, data, Default::default());
        Ok(Array::try_from_parts(parts)?.into_array())
    }
}

/// Install Arrow extension types and fused page kernels before looking up a cached footer.
pub fn initialize_session(session: &VortexSession) {
    let marker = session.get::<ParquetSession>();
    marker.initialized.call_once(|| {
        vortex_parquet_variant::initialize(session);
        vortex_uuid::initialize(session);
        let kernels = session.kernels();
        kernels.register_execute_parent_kernel(
            Filter.id(),
            ParquetPage,
            FilterExecuteAdaptor(ParquetPage),
        );
        kernels.register_execute_parent_kernel(
            ByteLength.id(),
            ParquetPage,
            ByteLengthExecuteAdaptor(ParquetPage),
        );
        kernels.register_execute_parent_kernel(
            Like.id(),
            ParquetPage,
            LikeExecuteAdaptor(ParquetPage),
        );
        kernels.register_reduce_parent_rule(Cast, ParquetPage, &CastReduceAdaptor(ParquetPage));
        kernels.register_reduce_parent_rule(Slice, ParquetPage, &SliceReduceAdaptor(ParquetPage));
    });
}

impl ArrayVTable for ParquetPage {
    type TypedArrayData = ParquetPageData;
    type OperationsVTable = Self;
    type ValidityVTable = Self;

    fn id(&self) -> ArrayId {
        ArrayId::new_static("scandal.parquet_page")
    }

    fn validate(
        &self,
        data: &Self::TypedArrayData,
        dtype: &DType,
        len: usize,
        slots: &[Option<ArrayRef>],
    ) -> VortexResult<()> {
        vortex_ensure!(
            slots.is_empty(),
            "ParquetPage expects 0 child slots, got {}",
            slots.len()
        );
        vortex_ensure!(
            is_supported_page(data.physical_type, data.type_length, dtype, data.encoding),
            "Unsupported ParquetPage ({:?}, {:?}, {dtype})",
            data.physical_type,
            data.encoding
        );
        vortex_ensure!(
            data.slice_offset
                .checked_add(len)
                .is_some_and(|end| end <= data.page_rows),
            "ParquetPage slice {}..{} exceeds page_rows {}",
            data.slice_offset,
            data.slice_offset.saturating_add(len),
            data.page_rows
        );
        if matches!(
            data.encoding,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        ) {
            if let Some(dict) = &data.dict {
                dict.validate_for(data.physical_type, data.type_length, dtype)?;
            } else {
                vortex_ensure!(
                    data.page_rows == 0 || len == 0,
                    "Dictionary-encoded ParquetPage requires a dictionary"
                );
            }
        }
        Ok(())
    }

    fn nbuffers(_array: ArrayView<'_, Self>) -> usize {
        1
    }

    fn buffer(array: ArrayView<'_, Self>, idx: usize) -> BufferHandle {
        assert_eq!(idx, 0, "ParquetPage has 1 buffer");
        BufferHandle::new_host(ByteBuffer::from(array.data().payload.clone()))
    }

    fn buffer_name(_array: ArrayView<'_, Self>, idx: usize) -> Option<String> {
        (idx == 0).then(|| "payload".to_string())
    }

    fn with_buffers(
        &self,
        array: ArrayView<'_, Self>,
        _buffers: &[BufferHandle],
    ) -> VortexResult<ArrayParts<Self>> {
        unsupported_buffer_replacement(array, _buffers)
    }

    fn slot_name(_array: ArrayView<'_, Self>, idx: usize) -> String {
        debug_assert!(false, "ParquetPage has no child slots, got index {idx}");
        String::new()
    }

    fn execute(array: Array<Self>, ctx: &mut ExecutionCtx) -> VortexResult<ExecutionResult> {
        let len = array.len();
        let dtype = array.dtype().clone();
        if len == 0 {
            return Ok(ExecutionResult::done(decode::empty_canonical(&dtype)));
        }
        let data = array.data();
        let decoded = decode::decode_page(
            data,
            &dtype,
            data.slice_offset,
            len,
            None,
            Validity::from(dtype.nullability()),
            ctx.allocator(),
        )?;
        Ok(ExecutionResult::done(decoded))
    }
}

impl OperationsVTable<ParquetPage> for ParquetPage {
    type ProbeState = ();

    fn scalar_at(
        array: ArrayView<'_, ParquetPage>,
        index: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Scalar> {
        let decoded = decode::decode_page(
            array.data(),
            array.dtype(),
            array.data().slice_offset + index,
            1,
            None,
            Validity::from(array.dtype().nullability()),
            ctx.allocator(),
        )?;
        decoded.execute_scalar(0, ctx)
    }
}

impl ValidityVTable<ParquetPage> for ParquetPage {
    fn validity(array: ArrayView<'_, ParquetPage>) -> VortexResult<Validity> {
        Ok(Validity::from(array.dtype().nullability()))
    }
}

/// Keep byte kernels available when a listing widens nullability.
impl CastReduce for ParquetPage {
    fn cast(array: ArrayView<'_, Self>, dtype: &DType) -> VortexResult<Option<ArrayRef>> {
        if array.dtype().is_nullable() || array.dtype().as_nullable() != *dtype {
            return Ok(None);
        }
        Self::try_new(array.data().clone(), dtype.clone(), array.len()).map(Some)
    }
}

impl ByteLengthKernel for ParquetPage {
    fn byte_length(
        array: ArrayView<'_, Self>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let data = array.data();
        if data.physical_type != PhysicalType::BYTE_ARRAY || data.encoding != Encoding::PLAIN {
            return Ok(None);
        }
        let mut lengths = ctx.allocator().with_capacity(array.len());
        PlainDecoder::plain_lengths(
            &data.payload,
            array.dtype().is_utf8(),
            data.slice_offset,
            array.len(),
            &mut lengths,
        )?;
        Ok(Some(
            PrimitiveArray::new(
                lengths.freeze(),
                Validity::from(array.dtype().nullability()),
            )
            .into_array(),
        ))
    }
}

impl LikeKernel for ParquetPage {
    fn like(
        array: ArrayView<'_, Self>,
        pattern: &ArrayRef,
        options: LikeOptions,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let data = array.data();
        if data.encoding != Encoding::PLAIN || !array.dtype().is_utf8() {
            return Ok(None);
        }
        let Some(pattern_value) = pattern.as_constant() else {
            return Ok(None);
        };
        let Some(text) = pattern_value.as_utf8().value() else {
            return Ok(None);
        };
        let Some(literal) = scandal::expr::like_substring(options, text.as_str()) else {
            return Ok(None);
        };
        let bits = PlainDecoder::contains(
            &data.payload,
            data.slice_offset,
            array.len(),
            literal.as_bytes(),
            options.negated,
            ctx.allocator(),
        )?;
        let nullable = array.dtype().is_nullable() || pattern.dtype().is_nullable();
        Ok(Some(
            BoolArray::new(
                bits,
                Validity::from(vortex_array::dtype::Nullability::from(nullable)),
            )
            .into_array(),
        ))
    }
}

impl FilterKernel for ParquetPage {
    fn filter(
        array: ArrayView<'_, Self>,
        mask: &Mask,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        match mask {
            Mask::AllFalse(_) => Ok(Some(decode::empty_canonical(array.dtype()))),
            Mask::AllTrue(_) => array
                .array()
                .clone()
                .execute::<Canonical>(ctx)
                .map(|c| Some(c.into_array())),
            Mask::Values(_) => {
                let data = array.data();
                decode::decode_page(
                    data,
                    array.dtype(),
                    data.slice_offset,
                    array.len(),
                    Some(mask),
                    Validity::from(array.dtype().nullability()),
                    ctx.allocator(),
                )
                .map(Some)
            }
        }
    }
}

impl SliceReduce for ParquetPage {
    fn slice(array: ArrayView<'_, Self>, range: Range<usize>) -> VortexResult<Option<ArrayRef>> {
        ParquetPage::try_new(
            array.data().sliced(range.start),
            array.dtype().clone(),
            range.len(),
        )
        .map(Some)
    }
}
