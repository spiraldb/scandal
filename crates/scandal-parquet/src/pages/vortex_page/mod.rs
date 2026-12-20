//! Vortex-native encoded Parquet data page array (`ParquetPage`).
//!
//! Each decompressed flat required Parquet data page (`max_def_level == 0`,
//! `PLAIN | RLE_DICTIONARY | PLAIN_DICTIONARY`) is wrapped as a [`ParquetPage`] Vortex array whose
//! `execute`, `Filter`, and `Slice` parent kernels perform single-pass fused decoding directly into
//! canonical Vortex buffers.

mod decode;
pub(crate) mod stream;
#[cfg(test)]
mod tests;

use std::any::Any;
use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Once};

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::filter::{Filter, FilterExecuteAdaptor, FilterKernel};
use vortex_array::arrays::slice::{Slice, SliceReduce, SliceReduceAdaptor};
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, DecimalType, PType};
use vortex_array::kernel::ExecuteParentKernel;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::scalar::Scalar;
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
use vortex_mask::Mask;
use vortex_session::{SessionExt, SessionVar, VortexSession};

use self::decode::is_supported_page;
use crate::pages::{PageValidity, PlainDecoder};

/// Session marker guaranteeing [`register_parquet_page_kernels`] runs at most once per
/// [`VortexSession`].
#[derive(Clone, Debug, Default)]
struct ParquetPageSession {
    initialized: Arc<Once>,
}

impl SessionVar for ParquetPageSession {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Opaque shared decoded dictionary for a single Parquet RowGroup column chunk.
///
/// All 4-byte LE fixed-width types share [`Self::Fixed4`] and all 8-byte LE types share
/// [`Self::Fixed8`]; logical interpretation and decimal precision checks happen on decode.
#[derive(Debug)]
pub struct ParquetPageDict(pub(crate) ParquetPageDictInner);

#[derive(Debug)]
pub(crate) enum ParquetPageDictInner {
    Fixed4(Buffer<u32>),
    Fixed8(Buffer<u64>),
    FlbaI128(Buffer<i128>),
    ByteArray {
        views: Buffer<BinaryView>,
        backing: ByteBuffer,
        /// Per-entry lazy UTF-8 validation bitmap (64 entries per word) for `DType::Utf8`.
        validated: Option<Box<[AtomicU64]>>,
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
        let inner = match (phys, dtype) {
            (PhysicalType::INT32, DType::Primitive(PType::I32 | PType::U32, _))
            | (PhysicalType::FLOAT, DType::Primitive(PType::F32, _)) => {
                ParquetPageDictInner::Fixed4(decode_fixed_dict(&payload, dict_len, u32::from_le_bytes)?)
            }
            (PhysicalType::INT32, DType::Decimal(dec_dt, _))
                if dec_dt.canonical_values_type() == DecimalType::I32 =>
            {
                ParquetPageDictInner::Fixed4(decode_fixed_dict(&payload, dict_len, u32::from_le_bytes)?)
            }
            (PhysicalType::INT64, DType::Primitive(PType::I64 | PType::U64, _))
            | (PhysicalType::DOUBLE, DType::Primitive(PType::F64, _)) => {
                ParquetPageDictInner::Fixed8(decode_fixed_dict(&payload, dict_len, u64::from_le_bytes)?)
            }
            (PhysicalType::INT64, DType::Decimal(dec_dt, _))
                if dec_dt.canonical_values_type() == DecimalType::I64 =>
            {
                ParquetPageDictInner::Fixed8(decode_fixed_dict(&payload, dict_len, u64::from_le_bytes)?)
            }
            (PhysicalType::FIXED_LEN_BYTE_ARRAY, DType::Decimal(dec_dt, _))
                if dec_dt.canonical_values_type() == DecimalType::I128
                    && (1..=16).contains(&type_length) =>
            {
                let width = usize::try_from(type_length)?;
                let expected = dict_len
                    .checked_mul(width)
                    .ok_or_else(|| vortex_err!("FLBA dictionary size overflow"))?;
                vortex_ensure!(
                    payload.len() == expected,
                    "Invalid FLBA dictionary length: expected {expected}, got {}",
                    payload.len()
                );
                let out = payload
                    .chunks_exact(width)
                    .map(decode::decode_be_i128)
                    .collect();
                ParquetPageDictInner::FlbaI128(out)
            }
            (PhysicalType::BYTE_ARRAY, DType::Utf8(_) | DType::Binary(_)) => {
                vortex_ensure!(dict_len <= payload.len() / 4, "Truncated dictionary lengths");
                let mut views = BufferMut::<BinaryView>::with_capacity(dict_len);
                // Defer UTF-8 validation until a dictionary entry is actually referenced.
                PlainDecoder::append_plain_views_fused(
                    &payload,
                    &PageValidity::NonNullable(dict_len),
                    0,
                    false,
                    &mut views,
                )?;
                let validated = dtype
                    .is_utf8()
                    .then(|| (0..dict_len.div_ceil(64)).map(|_| AtomicU64::new(0)).collect());
                ParquetPageDictInner::ByteArray {
                    views: views.freeze(),
                    backing: ByteBuffer::from(payload),
                    validated,
                }
            }
            _ => vortex_bail!("Unsupported ParquetPageDict ({phys:?}, {dtype})"),
        };
        Ok(Self(inner))
    }

    fn validate_for(&self, phys: PhysicalType, dtype: &DType) -> VortexResult<()> {
        if let DType::Extension(ext) = dtype {
            return self.validate_for(phys, ext.storage_dtype());
        }
        let ok = match (&self.0, phys, dtype) {
            (
                ParquetPageDictInner::Fixed4(_),
                PhysicalType::INT32,
                DType::Primitive(PType::I32 | PType::U32, _),
            )
            | (
                ParquetPageDictInner::Fixed4(_),
                PhysicalType::FLOAT,
                DType::Primitive(PType::F32, _),
            )
            | (
                ParquetPageDictInner::Fixed8(_),
                PhysicalType::INT64,
                DType::Primitive(PType::I64 | PType::U64, _),
            )
            | (
                ParquetPageDictInner::Fixed8(_),
                PhysicalType::DOUBLE,
                DType::Primitive(PType::F64, _),
            ) => true,
            (ParquetPageDictInner::Fixed4(_), PhysicalType::INT32, DType::Decimal(d, _)) => {
                d.canonical_values_type() == DecimalType::I32
            }
            (ParquetPageDictInner::Fixed8(_), PhysicalType::INT64, DType::Decimal(d, _)) => {
                d.canonical_values_type() == DecimalType::I64
            }
            (
                ParquetPageDictInner::FlbaI128(_),
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                DType::Decimal(d, _),
            ) => d.canonical_values_type() == DecimalType::I128,
            (
                ParquetPageDictInner::ByteArray { validated, .. },
                PhysicalType::BYTE_ARRAY,
                DType::Utf8(_),
            ) => validated.is_some(),
            (
                ParquetPageDictInner::ByteArray { .. },
                PhysicalType::BYTE_ARRAY,
                DType::Binary(_),
            ) => true,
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

/// Idempotently registers [`ParquetPage`]'s fused `Filter` and `Slice` reduce/execute kernels on
/// `session`.
pub fn register_parquet_page_kernels(session: &VortexSession) {
    let marker = session.get::<ParquetPageSession>();
    marker.initialized.call_once(|| {
        let kernels = session.kernels();
        kernels.register_execute_parent_kernel(
            Filter.id(),
            ParquetPage,
            FilterExecuteAdaptor(ParquetPage),
        );
        kernels.register_execute_parent_kernel(Slice.id(), ParquetPage, ParquetPageSliceKernel);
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
                dict.validate_for(data.physical_type, dtype)?;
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

/// Zero-decode `O(1)` slice execute kernel for [`ParquetPage`].
#[derive(Debug)]
struct ParquetPageSliceKernel;

impl ExecuteParentKernel<ParquetPage> for ParquetPageSliceKernel {
    type Parent = Slice;

    fn execute_parent(
        &self,
        array: ArrayView<'_, ParquetPage>,
        parent: ArrayView<'_, Slice>,
        _child_idx: usize,
        _ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let range = parent.slice_range();
        if range.start == 0 && range.end == array.len() {
            return Ok(Some(array.array().clone()));
        }
        if range.is_empty() {
            return Ok(Some(decode::empty_canonical(array.dtype())));
        }
        <ParquetPage as SliceReduce>::slice(array, range.clone())
    }
}
