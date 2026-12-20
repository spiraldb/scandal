//! Vortex-native encoded Parquet data page array (`ParquetPage`).
//!
//! Each decompressed flat required Parquet data page (`max_def_level == 0`,
//! `PLAIN | RLE_DICTIONARY | PLAIN_DICTIONARY`) is wrapped as a [`ParquetPage`] Vortex array whose
//! `execute`, `Filter`, `Dict` (`Take`), and `Slice` parent kernels perform single-pass fused
//! decoding directly into canonical Vortex buffers.

mod decode;
mod decode_dict;
mod decode_dict_views;
mod decode_plain;
mod dict;
pub(crate) mod stream;
mod take;
#[cfg(test)]
mod tests;

use std::any::Any;
use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::{Arc, Once};

use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use vortex_array::arrays::dict::{Dict, TakeExecuteAdaptor};
use vortex_array::arrays::filter::{Filter, FilterExecuteAdaptor, FilterKernel};
use vortex_array::arrays::slice::{Slice, SliceReduce, SliceReduceAdaptor};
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
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;
use vortex_session::{SessionExt, SessionVar, VortexSession};

use self::decode::is_supported_page;
pub use self::dict::ParquetPageDict;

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

/// Idempotently registers [`ParquetPage`]'s fused `Filter`, `Dict` (`Take`), and `Slice`
/// reduce/execute kernels on `session`.
pub fn register_parquet_page_kernels(session: &VortexSession) {
    let marker = session.get::<ParquetPageSession>();
    marker.initialized.call_once(|| {
        let kernels = session.kernels();
        kernels.register_execute_parent_kernel(
            Filter.id(),
            ParquetPage,
            FilterExecuteAdaptor(ParquetPage),
        );
        kernels.register_execute_parent_kernel(
            Dict.id(),
            ParquetPage,
            TakeExecuteAdaptor(ParquetPage),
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
        let validity = Validity::from(dtype.nullability());
        let decoded = decode::decode_page(
            data,
            &dtype,
            data.slice_offset,
            len,
            decode::PageSelection::All,
            validity,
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
        let validity = Validity::from(array.dtype().nullability());
        let decoded = decode::decode_page(
            array.data(),
            array.dtype(),
            array.data().slice_offset + index,
            1,
            decode::PageSelection::All,
            validity,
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
                let validity = Validity::from(array.dtype().nullability());
                decode::decode_page(
                    data,
                    array.dtype(),
                    data.slice_offset,
                    array.len(),
                    decode::PageSelection::Mask(mask),
                    validity,
                    ctx.allocator(),
                )
                .map(Some)
            }
        }
    }
}

impl SliceReduce for ParquetPage {
    fn slice(array: ArrayView<'_, Self>, range: Range<usize>) -> VortexResult<Option<ArrayRef>> {
        let data = array.data().sliced(range.start);
        ParquetPage::try_new(data, array.dtype().clone(), range.len()).map(Some)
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
