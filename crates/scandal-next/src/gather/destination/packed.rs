//! Vortex encoding of selected dictionary runs.
use super::{Destination, EncodedPage, IndexStream};
use std::fmt::{Debug, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use smallvec::smallvec;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{
    Decimal, DecimalArray, DictArray, Extension, ExtensionArray, Primitive, PrimitiveArray,
    VarBinView, VarBinViewArray,
};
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
use vortex_array::{match_each_decimal_value_type, match_each_native_ptype};
use vortex_buffer::Buffer;
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

#[derive(Clone, Debug)]
pub struct PackedData {
    decoder: Arc<dyn IndexStream>,
    pages: Arc<[EncodedPage]>,
}
impl PackedData {
    fn gather<T: Copy + 'static>(
        &self,
        values: &[T],
        len: usize,
        ctx: &ExecutionCtx,
    ) -> VortexResult<Buffer<T>> {
        let mut out = ctx.allocator().with_capacity(len);
        self.append(&mut out, |index| values.get(index as usize).copied())?;
        Ok(out.freeze())
    }

    fn materialize(
        &self,
        values: &ArrayRef,
        dtype: &DType,
        len: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let validity = Validity::from(dtype.nullability());
        if let Some(ext) = values.as_opt::<Extension>()
            && let DType::Extension(t) = dtype
        {
            let storage = self.materialize(ext.storage_array(), t.storage_dtype(), len, ctx)?;
            return Ok(ExtensionArray::try_new(t.clone(), storage)?.into_array());
        }
        if let Some(primitive) = values.as_opt::<Primitive>() {
            return match_each_native_ptype!(primitive.ptype(), |T| {
                Ok(
                    PrimitiveArray::new(
                        self.gather(primitive.as_slice::<T>(), len, ctx)?,
                        validity,
                    )
                    .into_array(),
                )
            });
        }
        if let Some(decimal) = values.as_opt::<Decimal>() {
            let width = decimal.values_type();
            let bytes = match_each_decimal_value_type!(width, |T| {
                self.gather(decimal.buffer::<T>().as_slice(), len, ctx)?
                    .into_byte_buffer()
            });
            // Every selected value belongs to the same validated decimal domain.
            return Ok(DecimalArray::try_new_handle_from_trusted_values(
                BufferHandle::new_host(bytes),
                width,
                decimal.decimal_dtype(),
                validity,
            )?
            .into_array());
        }
        let views = values
            .as_opt::<VarBinView>()
            .ok_or_else(|| vortex_err!("unsupported dictionary entries"))?;
        let out = self.gather(views.views(), len, ctx)?;
        // SAFETY: every view is copied from a valid entry, with the same backing buffers.
        Ok(unsafe {
            VarBinViewArray::new_handle_unchecked(
                BufferHandle::new_host(out.into_byte_buffer()),
                views.data_buffers().clone(),
                dtype.clone(),
                validity,
            )
        }
        .into_array())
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
                && len
                    == data
                        .pages
                        .iter()
                        .map(|p| p.selection.true_count())
                        .sum::<usize>(),
            "invalid packed indices"
        );
        Ok(())
    }
    fn nbuffers(array: ArrayView<'_, Self>) -> usize {
        let pages = &array.data().pages;
        pages.len()
            + pages
                .iter()
                .filter(|p| p.selection.values().is_some())
                .count()
    }
    fn buffer(array: ArrayView<'_, Self>, idx: usize) -> BufferHandle {
        let pages = &array.data().pages;
        if let Some(p) = pages.get(idx) {
            return BufferHandle::new_host(p.bytes.clone());
        }
        let mask = pages
            .iter()
            .filter_map(|p| p.selection.values())
            .nth(idx - pages.len())
            .expect("selection buffer");
        BufferHandle::new_host(mask.bit_buffer().inner().clone())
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
        if let [Some(values)] = array.slots() {
            return Ok(ExecutionResult::done(array.data().materialize(
                values,
                array.dtype(),
                array.len(),
                ctx,
            )?));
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
