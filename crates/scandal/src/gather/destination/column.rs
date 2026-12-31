//! One output allocation for adjacent plain and dictionary fragments.
use super::Destination;
use crate::plan::reads_pages;
use smallvec::{SmallVec, smallvec};
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{
    Chunked, Decimal, DecimalArray, Dict, Extension, ExtensionArray, Filter, Primitive,
    PrimitiveArray,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, NativeDecimalType, NativePType, PType};
use vortex_array::validity::Validity;
use vortex_array::{
    ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_decimal_value_type,
    match_each_native_ptype,
};
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

enum Source<'a, T> {
    Plain(Buffer<T>),
    Codes(Buffer<T>, Buffer<u32>, Mask),
    Pages(&'a ArrayRef),
}

/// A destination is sized by the surviving rows, independently of chunk boundaries.
pub(crate) struct Column<'a>(pub &'a ArrayRef, pub &'a ExecutionCtx);

impl<'a> Column<'a> {
    pub fn primitive<T: NativePType>(&self) -> Option<VortexResult<Buffer<T>>> {
        let buffer = |a: &ArrayRef| {
            let ext = a.as_opt::<Extension>();
            let p = ext
                .as_ref()
                .map_or(a, |e| e.storage_array())
                .as_opt::<Primitive>()?;
            (p.ptype() == T::PTYPE && p.buffer_handle().is_on_host()).then(|| p.to_buffer::<T>())
        };
        if all_valid(self.0)
            && let Some(values) = self.single()
        {
            return values.map(|a| buffer(&a)).transpose();
        }
        self.collect(buffer, std::convert::identity)
    }

    pub fn decimal<T: NativeDecimalType, U: Copy + 'static>(
        &self,
        convert: impl Fn(T) -> U + Copy,
    ) -> Option<VortexResult<Buffer<U>>> {
        self.collect(
            |a| {
                let d = a.as_opt::<Decimal>()?;
                (d.values_type() == T::DECIMAL_TYPE && d.buffer_handle().is_on_host())
                    .then(|| d.buffer::<T>())
            },
            convert,
        )
    }

    fn collect<T: Copy, U: Copy + 'static>(
        &self,
        buffer: impl Fn(&ArrayRef) -> Option<Buffer<T>>,
        convert: impl Fn(T) -> U + Copy,
    ) -> Option<VortexResult<Buffer<U>>> {
        let Self(array, ctx) = *self;
        fn page<'a, T>(
            part: &'a ArrayRef,
            buffer: &impl Fn(&ArrayRef) -> Option<Buffer<T>>,
            ctx: &ExecutionCtx,
        ) -> Option<Source<'a, T>> {
            if let Some(d) = part.as_opt::<Dict>() {
                if reads_pages(part, ctx) {
                    buffer(d.values())?;
                    return all_valid(part).then_some(Source::Pages(part));
                }
                let codes = d.codes();
                let (source, selection) = match (codes.as_opt::<Filter>(), codes.slots()) {
                    (Some(filter), [Some(child)]) => (child, filter.data().filter_mask().clone()),
                    _ => (codes, Mask::AllTrue(codes.len())),
                };
                let codes = source.as_opt::<Primitive>()?;
                if codes.ptype() != PType::U32
                    || !codes.buffer_handle().is_on_host()
                    || !all_valid(source)
                    || !all_valid(d.values())
                {
                    return None;
                }
                return Some(Source::Codes(
                    buffer(d.values())?,
                    codes.to_buffer::<u32>(),
                    selection,
                ));
            }
            all_valid(part).then_some(Source::Plain(buffer(part)?))
        }
        let parts = array.as_opt::<Chunked>();
        // Finish checking before decoding any page. A late cast or
        // null must not force the consumer to decode a prefix a second time.
        let pages: SmallVec<[_; 2]> = if let Some(parts) = &parts {
            parts
                .iter_chunks()
                .map(|p| page(p, &buffer, ctx))
                .collect::<Option<_>>()?
        } else {
            smallvec![page(array, &buffer, ctx)?]
        };
        let mut out = ctx.allocator().with_capacity(array.len());
        let mut append = |source| -> VortexResult<()> {
            let values = match source {
                Source::Plain(values) => values,
                Source::Pages(part) => {
                    let values = part.clone().execute::<Canonical>(&mut ctx.clone())?;
                    buffer(&values.into_array())
                        .ok_or_else(|| vortex_err!("a lookup changed the type of its entries"))?
                }
                Source::Codes(entries, codes, selection) => {
                    // Own the slice, so that writing a value cannot make its address stale.
                    let entries = entries.as_slice();
                    let mut out = Destination::new(&mut out, &selection);
                    out.append(&codes, |i| entries.get(i as usize).copied().map(convert))?;
                    return out.finish();
                }
            };
            Destination::new(&mut out, &Mask::AllTrue(values.len()))
                .append(&values, |v| Some(convert(v)))
        };
        if let Err(e) = pages.into_iter().try_for_each(&mut append) {
            return Some(Err(e));
        }
        Some(Ok(out.freeze()))
    }

    /// The kernel of a page writes the output, so there is nothing to join.
    fn single(&self) -> Option<VortexResult<ArrayRef>> {
        let Self(array, ctx) = *self;
        (array.is::<Dict>() && reads_pages(array, ctx)).then(|| {
            let values = array.clone().execute::<Canonical>(&mut ctx.clone())?;
            Ok(values.into_array())
        })
    }

    /// Use the input's validated type, including extension storage and view encoding.
    pub fn native(&self) -> Option<VortexResult<ArrayRef>> {
        self.single().or_else(|| self.storage(self.0.dtype()))
    }

    fn storage(&self, dtype: &DType) -> Option<VortexResult<ArrayRef>> {
        let validity = Validity::from(dtype.nullability());
        match dtype {
            DType::Extension(t) => Some(
                self.storage(t.storage_dtype())?
                    .and_then(|a| Ok(ExtensionArray::try_new(t.clone(), a)?.into_array())),
            ),
            DType::Primitive(p, _) => match_each_native_ptype!(*p, |T| {
                Some(
                    self.primitive::<T>()?
                        .map(|b| PrimitiveArray::new(b, validity).into_array()),
                )
            }),
            DType::Decimal(d, _) => {
                let width = d.canonical_values_type();
                let out = match_each_decimal_value_type!(width, |T| {
                    self.decimal::<T, _>(std::convert::identity)?
                        .map(Buffer::into_byte_buffer)
                });
                Some(out.and_then(|bytes| {
                    Ok(DecimalArray::try_new_handle_from_trusted_values(
                        BufferHandle::new_host(bytes),
                        width,
                        *d,
                        validity,
                    )?
                    .into_array())
                }))
            }
            _ => None,
        }
    }
}

fn all_valid(array: &ArrayRef) -> bool {
    matches!(
        array.validity(),
        Ok(Validity::NonNullable | Validity::AllValid)
    )
}
