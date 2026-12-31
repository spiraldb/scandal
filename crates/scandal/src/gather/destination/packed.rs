//! Vortex encoding of selected dictionary runs.
mod translate;
use super::{Destination, EncodedPage, IndexStream};
use std::fmt::{Debug, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use smallvec::smallvec;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{Decimal, DictArray, Extension, Primitive, PrimitiveArray, VarBinView};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::cast::CastReduce;
use vortex_array::validity::Validity;
use vortex_array::vtable::{ArrayVTable, OperationsVTable, ValidityVTable};
use vortex_array::{
    Array, ArrayEq, ArrayHash, ArrayId, ArrayParts, ArrayRef, ArrayView, EqMode, ExecutionCtx,
    ExecutionResult, IntoArray,
};
use vortex_buffer::{BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

#[derive(Clone, Debug)]
pub struct PackedData {
    decoder: Arc<dyn IndexStream>,
    pages: Arc<[EncodedPage]>,
    len: usize,
}
impl PackedData {
    pub(crate) fn buffers(&self) -> impl Iterator<Item = &ByteBuffer> {
        self.pages.iter().map(|p| &p.bytes).chain(
            self.pages
                .iter()
                .filter_map(|p| Some(p.selection.values()?.bit_buffer().inner())),
        )
    }

    pub fn append<T: Copy + 'static>(
        &self,
        out: &mut BufferMut<T>,
        lookup: impl Fn(u32) -> Option<T> + Copy,
    ) -> VortexResult<()> {
        for page in self.pages.iter() {
            Destination::new(out, &page.selection).indexed(lookup, |sink| {
                self.decoder
                    .write(page.bytes.as_slice(), page.selection.len(), sink)
            })?;
        }
        Ok(())
    }
}

impl Display for PackedData {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} packed pages", self.pages.len())
    }
}
impl ArrayHash for PackedData {
    fn array_hash<H: Hasher>(&self, state: &mut H, _: EqMode) {
        Arc::as_ptr(&self.pages).hash(state);
    }
}
impl ArrayEq for PackedData {
    fn array_eq(&self, other: &Self, _: EqMode) -> bool {
        Arc::ptr_eq(&self.pages, &other.pages) && Arc::ptr_eq(&self.decoder, &other.decoder)
    }
}

/// An all-present index stream. The ordinary Vortex executor requests
/// indices. A typed writer can consume the stream with its entries.
#[derive(Clone, Debug, Default)]
pub struct Packed;
impl Packed {
    /// A consumer of dictionary vectors needs an addressable code buffer.
    /// Check selected indices while unpacking into that buffer.
    pub fn dictionary(array: &ArrayRef, ctx: &ExecutionCtx) -> VortexResult<Option<DictArray>> {
        let Some(packed) = array.as_opt::<Self>() else {
            return Ok(None);
        };
        let [Some(entries)] = array.slots() else {
            return Ok(None);
        };
        let mut out = ctx.allocator().with_capacity(array.len());
        packed
            .data()
            .append(&mut out, |i| ((i as usize) < entries.len()).then_some(i))?;
        let codes = PrimitiveArray::new(out.freeze(), Validity::from(array.dtype().nullability()));
        DictArray::try_new(codes.into_array(), entries.clone()).map(Some)
    }

    #[doc(hidden)]
    pub fn project(
        codes: ArrayRef,
        values: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let dict = crate::plan::Dictionary::new(Arc::new(values));
        match Self::bind(&codes, &dict.array)? {
            Some(array) => Ok(array),
            None => dict.bind(codes, false, ctx),
        }
    }

    pub(crate) fn bind(codes: &ArrayRef, values: &ArrayRef) -> VortexResult<Option<ArrayRef>> {
        let Some(indices) = codes.as_opt::<Self>() else {
            return Ok(None);
        };
        if !codes.slots().is_empty() || !Self::supports(values)? {
            return Ok(None);
        }
        let dtype = values
            .dtype()
            .union_nullability(codes.dtype().nullability());
        Ok(Some(
            Array::try_from_parts(ArrayParts::new(
                Self,
                dtype,
                codes.len(),
                indices.data().clone(),
                smallvec![Some(values.clone())],
            ))?
            .into_array(),
        ))
    }
    fn supports(values: &ArrayRef) -> VortexResult<bool> {
        if values.is_empty()
            || !matches!(
                values.validity()?,
                Validity::NonNullable | Validity::AllValid
            )
        {
            return Ok(false);
        }
        let ext = values.as_opt::<Extension>();
        let storage = ext.as_ref().map_or(values, |ext| ext.storage_array());
        Ok(storage
            .as_opt::<Primitive>()
            .is_some_and(|p| p.buffer_handle().is_on_host())
            || values
                .as_opt::<Decimal>()
                .is_some_and(|d| d.buffer_handle().is_on_host())
            || values
                .as_opt::<VarBinView>()
                .is_some_and(|v| v.views_handle().is_on_host()))
    }
    pub fn encode(
        decoder: impl IndexStream,
        pages: Vec<EncodedPage>,
        dtype: DType,
    ) -> VortexResult<ArrayRef> {
        let len = pages.iter().map(|p| p.selection.true_count()).sum();
        let data = PackedData {
            decoder: Arc::new(decoder),
            pages: pages.into(),
            len,
        };
        Ok(
            Array::try_from_parts(ArrayParts::new(Self, dtype, len, data, Default::default()))?
                .into_array(),
        )
    }
}
impl ArrayVTable for Packed {
    type TypedArrayData = PackedData;
    type OperationsVTable = Self;
    type ValidityVTable = Self;
    fn id(&self) -> ArrayId {
        ArrayId::new_static("scandal.packed_indices")
    }
    fn validate(
        &self,
        data: &PackedData,
        dtype: &DType,
        len: usize,
        slots: &[Option<ArrayRef>],
    ) -> VortexResult<()> {
        vortex_ensure!(
            ((slots.is_empty() && matches!(dtype, DType::Primitive(PType::U32, _)))
                || matches!(slots,[Some(values)] if values.dtype().eq_ignore_nullability(dtype) && Self::supports(values)?))
                && len == data.len,
            "invalid packed indices"
        );
        Ok(())
    }
    fn nbuffers(array: ArrayView<'_, Self>) -> usize {
        array.data().buffers().count()
    }
    fn buffer(array: ArrayView<'_, Self>, idx: usize) -> BufferHandle {
        let bytes = array.data().buffers().nth(idx).expect("packed buffer");
        BufferHandle::new_host(bytes.clone())
    }
    fn buffer_name(_: ArrayView<'_, Self>, _: usize) -> Option<String> {
        Some("indices".into())
    }
    fn with_buffers(
        &self,
        array: ArrayView<'_, Self>,
        buffers: &[BufferHandle],
    ) -> VortexResult<ArrayParts<Self>> {
        let pages = &array.data().pages;
        let mut masks = buffers[pages.len()..].iter();
        let mut data = array.data().clone();
        data.len = 0;
        data.pages = pages
            .iter()
            .zip(buffers)
            .map(|(p, b)| {
                let selection = if let Some(mask) = p.selection.values() {
                    let bits = mask.bit_buffer();
                    Mask::from(vortex_buffer::BitBuffer::new_with_offset(
                        masks.next().expect("selection buffer").as_host().clone(),
                        bits.len(),
                        bits.offset(),
                    ))
                } else {
                    p.selection.clone()
                };
                data.len += selection.true_count();
                EncodedPage {
                    bytes: b.as_host().clone(),
                    selection,
                }
            })
            .collect();
        Ok(ArrayParts::new(
            Self,
            array.dtype().clone(),
            array.len(),
            data,
            array.slots().iter().cloned().collect(),
        ))
    }
    fn slot_name(_: ArrayView<'_, Self>, _: usize) -> String {
        "dictionary".into()
    }
    fn execute(array: Array<Self>, ctx: &mut ExecutionCtx) -> VortexResult<ExecutionResult> {
        if !array.slots().is_empty() {
            let result = super::Column(array.as_array(), ctx.allocator())
                .native()
                .ok_or_else(|| vortex_err!("unsupported dictionary entries"))??;
            return Ok(ExecutionResult::done(result));
        }
        let mut out = ctx.allocator().with_capacity(array.len());
        array.data().append(&mut out, Some)?;
        Ok(ExecutionResult::done(
            PrimitiveArray::new(out.freeze(), Validity::from(array.dtype().nullability()))
                .into_array(),
        ))
    }
}
impl ValidityVTable<Packed> for Packed {
    fn validity(array: ArrayView<'_, Self>) -> VortexResult<Validity> {
        Ok(Validity::from(array.dtype().nullability()))
    }
}
impl OperationsVTable<Packed> for Packed {
    type ProbeState = ();
    fn scalar_at(
        array: ArrayView<'_, Self>,
        index: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Scalar> {
        array
            .array()
            .clone()
            .execute::<vortex_array::Canonical>(ctx)?
            .into_array()
            .execute_scalar(index, ctx)
    }
}

/// A listing can make a required column nullable without adding nulls.
impl CastReduce for Packed {
    fn cast(array: ArrayView<'_, Self>, dtype: &DType) -> VortexResult<Option<ArrayRef>> {
        if array.dtype().is_nullable() || array.dtype().as_nullable() != *dtype {
            return Ok(None);
        }
        let parts = ArrayParts::new(
            Self,
            dtype.clone(),
            array.len(),
            array.data().clone(),
            array.slots().iter().cloned().collect(),
        );
        Ok(Some(Array::try_from_parts(parts)?.into_array()))
    }
}
