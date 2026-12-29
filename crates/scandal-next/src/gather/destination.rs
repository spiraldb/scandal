//! Append decoded values in selection order. Each column owns its cursor.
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
use vortex_array::dtype::DecimalType;
use vortex_array::dtype::{DType, PType};
use vortex_array::match_each_native_ptype;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::vtable::{ArrayVTable, OperationsVTable, ValidityVTable};
use vortex_array::{
    Array, ArrayEq, ArrayHash, ArrayId, ArrayParts, ArrayRef, ArrayView, EqMode, ExecutionCtx,
    ExecutionResult, IntoArray,
};
use vortex_buffer::Buffer;
use vortex_buffer::{BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

/// An ordered stream of indices. The format supplies runs or unpacked
/// blocks. The destination decides the width, conversion and selection.
pub trait IndexSink {
    fn repeat(&mut self, index: u32, count: usize) -> VortexResult<()>;
    fn indices(&mut self, indices: &[u32]) -> VortexResult<()>;
}

pub trait IndexStream: Debug + Send + Sync + 'static {
    fn write(&self, page: &[u8], count: usize, sink: &mut dyn IndexSink) -> VortexResult<()>;
}

#[derive(Clone, Debug)]
pub struct EncodedPage {
    pub bytes: ByteBuffer,
    pub selection: Mask,
}

/// Append selected rows of a page at the current end of a typed column.
/// The cursor counts source rows, independently of the output position.
pub struct Destination<'a, T> {
    out: &'a mut BufferMut<T>,
    selection: &'a Mask,
    row: usize,
}

impl<'a, T: Copy + 'static> Destination<'a, T> {
    pub fn new(out: &'a mut BufferMut<T>, selection: &'a Mask) -> Self {
        out.reserve(selection.true_count());
        Self {
            out,
            selection,
            row: 0,
        }
    }

    #[inline]
    pub fn append<U: Copy>(
        &mut self,
        input: &[U],
        convert: impl Fn(U) -> Option<T>,
    ) -> VortexResult<()> {
        vortex_ensure!(
            input.len() <= self.selection.len() - self.row,
            "too many input rows"
        );
        let start = self.row;
        self.row += input.len();
        let out = &mut *self.out;
        let len = out.len();
        let error = || vortex_err!("invalid selected value or dictionary index");
        let mut written = 0;
        let slots = out.spare_capacity_mut();
        if let Some(mask) = self.selection.values() {
            let bits = mask.bit_buffer();
            if bits.count_range(start, self.row) != input.len() {
                bits.slice(start..self.row).try_for_each_set_index(|i| {
                    slots[written].write(convert(input[i]).ok_or_else(error)?);
                    written += 1;
                    Ok::<_, vortex_error::VortexError>(())
                })?;
                // SAFETY: each selected index initialized exactly one consecutive slot.
                unsafe {
                    out.set_len(len + written);
                }
                return Ok(());
            }
        } else if !self.selection.all_true() {
            return Ok(());
        }
        for (slot, &v) in slots[..input.len()].iter_mut().zip(input) {
            slot.write(convert(v).ok_or_else(error)?);
        }
        // SAFETY: the loop filled exactly input.len() spare slots.
        unsafe {
            out.set_len(len + input.len());
        }
        Ok(())
    }

    pub fn indexed(
        self,
        lookup: impl Fn(u32) -> Option<T> + Copy,
        write: impl FnOnce(&mut dyn IndexSink) -> VortexResult<()>,
    ) -> VortexResult<()> {
        let mut indexed = Indexed { dest: self, lookup };
        write(&mut indexed)?;
        vortex_ensure!(
            indexed.dest.row == indexed.dest.selection.len(),
            "wrong decoded page length"
        );
        Ok(())
    }
}

struct Indexed<'a, T, F> {
    dest: Destination<'a, T>,
    lookup: F,
}

impl<T: Copy + 'static, F: Fn(u32) -> Option<T> + Copy> IndexSink for Indexed<'_, T, F> {
    fn repeat(&mut self, index: u32, count: usize) -> VortexResult<()> {
        let dest = &mut self.dest;
        vortex_ensure!(
            count <= dest.selection.len() - dest.row,
            "too many dictionary indices"
        );
        let n = if dest.selection.all_true() {
            count
        } else {
            dest.selection.values().map_or(0, |v| {
                v.bit_buffer().count_range(dest.row, dest.row + count)
            })
        };
        dest.row += count;
        if n > 0 {
            let value = (self.lookup)(index)
                .ok_or_else(|| vortex_err!("dictionary index {index} out of bounds"))?;
            dest.out.push_n(value, n);
        }
        Ok(())
    }

    fn indices(&mut self, indices: &[u32]) -> VortexResult<()> {
        self.dest.append(indices, self.lookup)
    }
}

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
            vortex_ensure!(
                decimal.values_type() == DecimalType::I64,
                "invalid decimal dictionary"
            );
            let ty = decimal.decimal_dtype();
            let buffer = self.gather(decimal.buffer::<i64>().as_slice(), len, ctx)?;
            return Ok(DecimalArray::try_new(buffer, ty, validity, ctx)?.into_array());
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
            || storage.as_opt::<Decimal>().is_some_and(|d| {
                d.values_type() == DecimalType::I64
                    && d.buffer_handle().is_on_host()
                    && !values.is::<Extension>()
            })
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
