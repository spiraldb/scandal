//! Collect kernel results in the session's buffers, including their validity.

use vortex_array::arrays::{BoolArray, DecimalArray, PrimitiveArray};
use vortex_array::builders::{ArrayBuilder, BoolBuilder, DecimalBuilder, PrimitiveBuilder};
use vortex_array::dtype::{DecimalDType, NativeDecimalType, NativePType, Nullability};
use vortex_array::validity::Validity;
use vortex_buffer::{Buffer, BufferAllocatorRef};

pub(crate) fn buffer<T: Copy + 'static>(
    alloc: &BufferAllocatorRef,
    values: impl IntoIterator<Item = T>,
) -> Buffer<T> {
    let values = values.into_iter();
    let mut out = alloc.with_capacity(values.size_hint().0);
    out.extend(values);
    out.freeze()
}

pub(crate) fn primitive<T: NativePType>(
    alloc: &BufferAllocatorRef,
    values: impl IntoIterator<Item = T>,
) -> PrimitiveArray {
    PrimitiveArray::new(buffer(alloc, values), Validity::NonNullable)
}

pub(crate) fn nullable<T: NativePType>(
    alloc: &BufferAllocatorRef,
    values: impl IntoIterator<Item = Option<T>>,
) -> PrimitiveArray {
    let values = values.into_iter();
    let mut out =
        PrimitiveBuilder::with_capacity_in(Nullability::Nullable, values.size_hint().0, alloc);
    append(&mut out, values, PrimitiveBuilder::append_value);
    out.finish_into_primitive()
}

pub(crate) fn decimal<T: NativeDecimalType>(
    alloc: &BufferAllocatorRef,
    values: impl IntoIterator<Item = Option<T>>,
    dtype: DecimalDType,
    nullability: Nullability,
) -> DecimalArray {
    let values = values.into_iter();
    let mut out = DecimalBuilder::with_capacity_in(values.size_hint().0, dtype, nullability, alloc);
    append(&mut out, values, DecimalBuilder::append_value);
    out.finish_into_decimal()
}

pub(crate) fn booleans(
    alloc: &BufferAllocatorRef,
    values: impl IntoIterator<Item = Option<bool>>,
    nullability: Nullability,
) -> BoolArray {
    let values = values.into_iter();
    let mut out = BoolBuilder::with_capacity_in(nullability, values.size_hint().0, alloc);
    append(&mut out, values, BoolBuilder::append_value);
    out.finish_into_bool()
}

pub(crate) fn append<B: ArrayBuilder, T>(
    out: &mut B,
    values: impl Iterator<Item = Option<T>>,
    push: impl Fn(&mut B, T),
) {
    for value in values {
        match value {
            Some(v) => push(out, v),
            None => out.append_null(),
        }
    }
}
