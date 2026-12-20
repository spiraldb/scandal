//! Vortex-native encoded Parquet data page array (`ParquetPage`).
//!
//! Instead of parallel hand-rolled decode+filter loops, each decompressed flat required Parquet
//! data page (`max_def_level == 0`, `PLAIN | RLE_DICTIONARY | PLAIN_DICTIONARY`) is wrapped as a
//! [`ParquetPage`] Vortex array whose `execute`, `Filter`, `Dict` (`Take`), and `Slice` parent
//! kernels perform single-pass fused decoding directly into canonical Vortex buffers.

mod decode;
mod decode_dict;
mod decode_plain;
pub(crate) mod stream;
#[cfg(test)]
mod tests;

use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::dict::{Dict, TakeExecute, TakeExecuteAdaptor};
use vortex_array::arrays::filter::{Filter, FilterExecuteAdaptor, FilterKernel};
use vortex_array::arrays::slice::Slice;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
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
use vortex_buffer::{Buffer, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use self::decode::{decode_dict_payload, is_supported_page};

/// Shared decoded dictionary values for a single Parquet RowGroup column chunk.
#[derive(Debug)]
pub enum ParquetPageDict {
    I32(Box<[i32]>),
    U32(Box<[u32]>),
    F32(Box<[f32]>),
    I64(Box<[i64]>),
    U64(Box<[u64]>),
    F64(Box<[f64]>),
    I128(Box<[i128]>),
    ByteArray {
        views: Buffer<BinaryView>,
        backing: ByteBuffer,
        /// Per-entry lazy UTF-8 validation bitmap (64 entries per word) for `DType::Utf8`.
        validated: Option<Box<[AtomicU64]>>,
    },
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

/// Registers [`ParquetPage`]'s fused `Filter`, `Dict` (`Take`), and `Slice` parent execution
/// kernels on `session`.
pub fn register_parquet_page_kernels(session: &VortexSession) {
    let kernels = session.kernels();
    kernels.register_execute_parent_kernel(
        Filter.id(),
        ParquetPage,
        FilterExecuteAdaptor(ParquetPage),
    );
    kernels.register_execute_parent_kernel(Dict.id(), ParquetPage, TakeExecuteAdaptor(ParquetPage));
    kernels.register_execute_parent_kernel(Slice.id(), ParquetPage, ParquetPageSliceKernel);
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
            vortex_ensure!(
                data.dict.is_some() || data.page_rows == 0 || len == 0,
                "Dictionary-encoded ParquetPage requires a dictionary"
            );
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
        let allocator = ctx.allocator();
        let decoded = decode::decode_page(
            data,
            &dtype,
            data.slice_offset,
            len,
            decode::PageSelection::All,
            allocator,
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
            decode::PageSelection::All,
            ctx.allocator(),
        )?;
        decoded.execute_scalar(0, ctx)
    }
}

impl ValidityVTable<ParquetPage> for ParquetPage {
    fn validity(_array: ArrayView<'_, ParquetPage>) -> VortexResult<Validity> {
        Ok(Validity::AllValid)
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
                    decode::PageSelection::Mask(mask),
                    ctx.allocator(),
                )
                .map(Some)
            }
        }
    }
}

impl TakeExecute for ParquetPage {
    fn take(
        array: ArrayView<'_, Self>,
        indices: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if indices.is_empty() {
            return Ok(Some(decode::empty_canonical(array.dtype())));
        }
        let prim = indices.clone().execute::<Canonical>(ctx)?.into_primitive();
        let idx_vec: Vec<usize> = match prim.ptype() {
            vortex_array::dtype::PType::U8 => {
                prim.as_slice::<u8>().iter().map(|&i| i as usize).collect()
            }
            vortex_array::dtype::PType::U16 => {
                prim.as_slice::<u16>().iter().map(|&i| i as usize).collect()
            }
            vortex_array::dtype::PType::U32 => {
                prim.as_slice::<u32>().iter().map(|&i| i as usize).collect()
            }
            vortex_array::dtype::PType::U64 => {
                let mut out = Vec::with_capacity(prim.len());
                for &i in prim.as_slice::<u64>() {
                    out.push(usize::try_from(i)?);
                }
                out
            }
            vortex_array::dtype::PType::I8 => prim
                .as_slice::<i8>()
                .iter()
                .map(|&i| usize::try_from(i))
                .collect::<Result<_, _>>()?,
            vortex_array::dtype::PType::I16 => prim
                .as_slice::<i16>()
                .iter()
                .map(|&i| usize::try_from(i))
                .collect::<Result<_, _>>()?,
            vortex_array::dtype::PType::I32 => prim
                .as_slice::<i32>()
                .iter()
                .map(|&i| usize::try_from(i))
                .collect::<Result<_, _>>()?,
            vortex_array::dtype::PType::I64 => prim
                .as_slice::<i64>()
                .iter()
                .map(|&i| usize::try_from(i))
                .collect::<Result<_, _>>()?,
            _ => return Ok(None),
        };
        let data = array.data();
        decode::decode_page(
            data,
            array.dtype(),
            data.slice_offset,
            array.len(),
            decode::PageSelection::Indices(&idx_vec),
            ctx.allocator(),
        )
        .map(Some)
    }
}

/// Zero-decode `O(1)` slice kernel for [`ParquetPage`].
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
        let data = array.data().sliced(range.start);
        ParquetPage::try_new(data, array.dtype().clone(), range.len()).map(Some)
    }
}
