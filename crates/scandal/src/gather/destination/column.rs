//! One output allocation for adjacent plain and dictionary fragments.
use super::{Destination, Packed, PackedData};
use smallvec::{SmallVec, smallvec};
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::decimal::DecimalArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::arrays::{
    Chunked, Decimal, DecimalArray, Dict, Extension, ExtensionArray, Primitive, PrimitiveArray,
    VarBinView, VarBinViewArray,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, NativeDecimalType, NativePType, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, match_each_decimal_value_type, match_each_native_ptype};
use vortex_buffer::{Buffer, BufferAllocatorRef};
use vortex_error::VortexResult;
use vortex_mask::Mask;

enum Indices<'a> {
    Expanded(Buffer<u32>),
    Packed(&'a PackedData),
}

/// A destination is sized by the surviving rows, independently of chunk boundaries.
pub(crate) struct Column<'a>(pub &'a ArrayRef, pub &'a BufferAllocatorRef);

impl<'a> Column<'a> {
    pub fn primitive<T: NativePType>(&self) -> Option<VortexResult<Buffer<T>>> {
        self.collect(
            |a| {
                let p = a.as_opt::<Primitive>()?;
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
        ) -> Option<(Buffer<T>, Option<Indices<'a>>)> {
            if let Some(packed) = part.as_opt::<Packed>()
                && let [Some(entries)] = part.slots()
            {
                let values = if let Some(ext) = entries.as_opt::<Extension>() {
                    buffer(ext.storage_array())?
                } else {
                    buffer(entries)?
                };
                return Some((values, Some(Indices::Packed(packed.data()))));
            }
            if let Some(d) = part.as_opt::<Dict>() {
                let codes = d.codes().as_opt::<Primitive>()?;
                if codes.ptype() != PType::U32
                    || !codes.buffer_handle().is_on_host()
                    || !all_valid(d.codes())
                    || !all_valid(d.values())
                {
                    return None;
                }
                return Some((
                    buffer(d.values())?,
                    Some(Indices::Expanded(codes.to_buffer::<u32>())),
                ));
            }
            all_valid(part).then_some((buffer(part)?, None))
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
            let lookup = |idx: u32| values.get(idx as usize).copied().map(convert);
            let written = match source {
                Some(Indices::Packed(data)) => data.append(&mut out, lookup),
                Some(Indices::Expanded(codes)) => {
                    Destination::new(&mut out, &Mask::AllTrue(codes.len())).append(&codes, lookup)
                }
                None => Destination::new(&mut out, &Mask::AllTrue(values.len()))
                    .append(&values, |v| Some(convert(v))),
            };
            if let Err(e) = written {
                return Some(Err(e));
            }
        }
        Some(Ok(out.freeze()))
    }

    /// Write either the native storage or a typed Arrow buffer, never a
    /// temporary value array for the dictionary prefix of a mixed column.
    pub fn native(&self, dtype: &DType) -> Option<VortexResult<ArrayRef>> {
        let validity = Validity::from(dtype.nullability());
        match dtype {
            DType::Extension(t) => Some(
                self.native(t.storage_dtype())?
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
                let ext = values.as_opt::<Extension>();
                let views = ext
                    .as_ref()
                    .map_or(values, |e| e.storage_array())
                    .as_opt::<VarBinView>()?;
                let mut out = self.1.with_capacity(self.0.len());
                let entries = views.views();
                Some(
                    packed
                        .data()
                        .append(&mut out, |i| entries.get(i as usize).copied())
                        .map(|_| {
                            // SAFETY: every selected view points into the retained entry buffers.
                            unsafe {
                                VarBinViewArray::new_handle_unchecked(
                                    BufferHandle::new_host(out.freeze().into_byte_buffer()),
                                    views.data_buffers().clone(),
                                    dtype.clone(),
                                    validity,
                                )
                                .into_array()
                            }
                        }),
                )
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
