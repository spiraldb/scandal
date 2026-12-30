//! One output allocation for adjacent plain and dictionary fragments.
use super::{Destination, Packed, PackedData};
use smallvec::{SmallVec, smallvec};
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{
    Chunked, Decimal, DecimalArray, Dict, Extension, ExtensionArray, Filter, Primitive,
    PrimitiveArray, VarBinView, VarBinViewArray,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, NativeDecimalType, NativePType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, match_each_decimal_value_type, match_each_native_ptype};
use vortex_buffer::{Buffer, BufferAllocatorRef};
use vortex_error::VortexResult;
use vortex_mask::Mask;

enum Source<'a> {
    Plain,
    Expanded(Buffer<u32>, Mask),
    Packed(&'a PackedData),
}

/// A destination is sized by the surviving rows, independently of chunk boundaries.
pub(crate) struct Column<'a>(pub &'a ArrayRef, pub &'a BufferAllocatorRef);

impl<'a> Column<'a> {
    pub fn primitive<T: NativePType>(&self) -> Option<VortexResult<Buffer<T>>> {
        self.collect(
            |a| {
                let ext = a.as_opt::<Extension>();
                let p = ext
                    .as_ref()
                    .map_or(a, |e| e.storage_array())
                    .as_opt::<Primitive>()?;
                (p.ptype() == T::PTYPE && p.buffer_handle().is_on_host())
                    .then(|| p.to_buffer::<T>())
            },
            std::convert::identity,
        )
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
        let Self(array, alloc) = *self;
        fn page<'a, T>(
            part: &'a ArrayRef,
            buffer: &impl Fn(&ArrayRef) -> Option<Buffer<T>>,
        ) -> Option<(Buffer<T>, Source<'a>)> {
            if let Some(packed) = part.as_opt::<Packed>()
                && let [Some(entries)] = part.slots()
            {
                return Some((buffer(entries)?, Source::Packed(packed.data())));
            }
            if let Some(d) = part.as_opt::<Dict>() {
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
                return Some((
                    buffer(d.values())?,
                    Source::Expanded(codes.to_buffer::<u32>(), selection),
                ));
            }
            all_valid(part).then_some((buffer(part)?, Source::Plain))
        }
        let parts = array.as_opt::<Chunked>();
        // Finish checking before executing any index stream. A late cast or
        // null must not force the consumer to decode a prefix a second time.
        let pages: SmallVec<[_; 2]> = if let Some(parts) = &parts {
            parts
                .iter_chunks()
                .map(|p| page(p, &buffer))
                .collect::<Option<_>>()?
        } else {
            smallvec![page(array, &buffer)?]
        };
        let mut out = alloc.with_capacity(array.len());
        for (values, source) in pages {
            // Own the slice, so that writing a value cannot make its address stale.
            let entries = values.as_slice();
            let lookup = move |idx: u32| entries.get(idx as usize).copied().map(convert);
            let written = match source {
                Source::Packed(data) => data.append(&mut out, lookup),
                Source::Expanded(codes, selection) => Destination::new(&mut out, &selection)
                    .indexed(lookup, |sink| sink.indices(&codes)),
                Source::Plain => Destination::new(&mut out, &Mask::AllTrue(values.len()))
                    .append(&values, |v| Some(convert(v))),
            };
            if let Err(e) = written {
                return Some(Err(e));
            }
        }
        Some(Ok(out.freeze()))
    }

    /// Use the input's validated type, including extension storage and view encoding.
    pub fn native(&self) -> Option<VortexResult<ArrayRef>> {
        self.storage(self.0.dtype())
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
            _ => {
                let packed = self.0.as_opt::<Packed>()?;
                let [Some(values)] = self.0.slots() else {
                    return None;
                };
                let views = values.as_opt::<VarBinView>()?;
                let mut out = self.1.with_capacity(self.0.len());
                let entries = views.views();
                let written = packed
                    .data()
                    .append(&mut out, move |i| entries.get(i as usize).copied());
                // SAFETY: every selected view points into the retained entry buffers.
                Some(written.map(|_| unsafe {
                    VarBinViewArray::new_handle_unchecked(
                        BufferHandle::new_host(out.freeze().into_byte_buffer()),
                        views.data_buffers().clone(),
                        dtype.clone(),
                        validity,
                    )
                    .into_array()
                }))
            }
        }
    }
}

fn all_valid(array: &ArrayRef) -> bool {
    matches!(
        array.validity(),
        Ok(Validity::NonNullable | Validity::AllValid)
    )
}
