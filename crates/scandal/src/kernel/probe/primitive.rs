//! Integer, temporal and floating-point conversions for probe keys.

use std::cmp::Ordering;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, NativePType, PType};
use vortex_array::match_each_integer_ptype;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};

use super::{KeyEncode, ProbeKey, SortOrder};
#[cfg(feature = "probe")]
use crate::kernel::ordered_rows::merge_scalar;
use crate::kernel::sorted_array::is_temporal;

macro_rules! impl_int_probe_key {
    ($t:ty, $wide:ty, $extract:expr) => {
        impl ProbeKey for $t {
            #[cfg(feature = "probe")]
            fn merge_indices<'a>(
                columns: impl ExactSizeIterator<Item = &'a ArrayRef>,
                order: SortOrder,
                ctx: &mut ExecutionCtx,
            ) -> VortexResult<Vec<u64>> {
                merge_scalar::<$wide>(columns, order, ctx)
            }

            fn encode_batch<'a>(
                keys: impl Iterator<Item = &'a Self>,
                dtype: &DType,
                out: &mut Vec<u8>,
            ) -> VortexResult<usize>
            where
                Self: 'a,
            {
                let dtype = match dtype {
                    DType::Extension(ext) if is_temporal(dtype) => ext.storage_dtype(),
                    other => other,
                };
                let DType::Primitive(ptype, _) = dtype else {
                    return Err(vortex_err!(
                        "expected an integer probe column, found {dtype}"
                    ));
                };
                if !ptype.is_int() || ptype.is_signed_int() != Self::PTYPE.is_signed_int() {
                    return Err(vortex_err!("incompatible integer probe key for {dtype}"));
                }
                match_each_integer_ptype!(*ptype, |T| {
                    Ok(keys
                        .filter_map(|&key| T::try_from(key).ok())
                        .inspect(|key| key.encode_le(out))
                        .count())
                })
            }

            #[inline]
            fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
                order.cmp_ord(self, other)
            }

            fn from_scalar(s: &Scalar) -> Option<Self> {
                let storage;
                let value = if is_temporal(s.dtype()) {
                    storage = s.as_extension_opt()?.to_storage_scalar();
                    &storage
                } else {
                    s
                };
                let pv = value.as_primitive_opt()?.pvalue()?;
                let f: fn(PValue) -> Option<$t> = $extract;
                f(pv)
            }

            fn from_column(
                column: &ArrayRef,
                ctx: &mut ExecutionCtx,
            ) -> VortexResult<Vec<Option<Self>>> {
                match native_column::<$t>(column, ctx)? {
                    Some(values) => Ok(values),
                    None => (0..column.len())
                        .map(|idx| Ok(Self::from_scalar(&column.execute_scalar(idx, ctx)?)))
                        .collect(),
                }
            }
        }
    };
}

impl_int_probe_key!(i32, i64, |pv| match pv {
    PValue::I8(v) => Some(i32::from(v)),
    PValue::I16(v) => Some(i32::from(v)),
    PValue::I32(v) => Some(v),
    PValue::I64(v) => i32::try_from(v).ok(),
    _ => None,
});

impl_int_probe_key!(i64, i64, |pv| match pv {
    PValue::I8(v) => Some(i64::from(v)),
    PValue::I16(v) => Some(i64::from(v)),
    PValue::I32(v) => Some(i64::from(v)),
    PValue::I64(v) => Some(v),
    _ => None,
});

impl_int_probe_key!(u32, u64, |pv| match pv {
    PValue::U8(v) => Some(u32::from(v)),
    PValue::U16(v) => Some(u32::from(v)),
    PValue::U32(v) => Some(v),
    PValue::U64(v) => u32::try_from(v).ok(),
    _ => None,
});

impl_int_probe_key!(u64, u64, |pv| match pv {
    PValue::U8(v) => Some(u64::from(v)),
    PValue::U16(v) => Some(u64::from(v)),
    PValue::U32(v) => Some(u64::from(v)),
    PValue::U64(v) => Some(v),
    _ => None,
});

fn encode_floats(
    keys: impl Iterator<Item = f64>,
    dtype: &DType,
    out: &mut Vec<u8>,
) -> VortexResult<usize> {
    match dtype {
        DType::Primitive(PType::F64, _) => Ok(keys.inspect(|k| k.encode_le(out)).count()),
        DType::Primitive(PType::F32, _) => Ok(keys
            .filter_map(|key| {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "only exact conversions survive"
                )]
                let narrow = key as f32;
                (key.is_nan() || f64::from(narrow) == key).then_some(narrow)
            })
            .inspect(|k| k.encode_le(out))
            .count()),
        _ => Err(vortex_err!(
            "incompatible floating point probe key for {dtype}"
        )),
    }
}

impl ProbeKey for f32 {
    #[cfg(feature = "probe")]
    fn merge_indices<'a>(
        columns: impl ExactSizeIterator<Item = &'a ArrayRef>,
        order: SortOrder,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<u64>> {
        merge_scalar::<f64>(columns, order, ctx)
    }

    fn encode_batch<'a>(
        keys: impl Iterator<Item = &'a Self>,
        dtype: &DType,
        out: &mut Vec<u8>,
    ) -> VortexResult<usize>
    where
        Self: 'a,
    {
        encode_floats(keys.map(|&key| f64::from(key)), dtype, out)
    }

    #[inline]
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
        order.cmp_f64_order(f64::from(*self), f64::from(*other))
    }

    fn from_scalar(s: &Scalar) -> Option<Self> {
        match s.as_primitive_opt()?.pvalue()? {
            PValue::F32(v) => Some(v),
            #[expect(clippy::cast_possible_truncation, reason = "explicit f64->f32 bound")]
            PValue::F64(v) => Some(v as f32),
            _ => None,
        }
    }

    fn from_column(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        match native_column::<Self>(column, ctx)? {
            Some(values) => Ok(values),
            None => (0..column.len())
                .map(|idx| Ok(Self::from_scalar(&column.execute_scalar(idx, ctx)?)))
                .collect(),
        }
    }
}

impl ProbeKey for f64 {
    fn encode_batch<'a>(
        keys: impl Iterator<Item = &'a Self>,
        dtype: &DType,
        out: &mut Vec<u8>,
    ) -> VortexResult<usize>
    where
        Self: 'a,
    {
        encode_floats(keys.copied(), dtype, out)
    }

    #[inline]
    fn cmp_order(&self, other: &Self, order: SortOrder) -> Ordering {
        order.cmp_f64_order(*self, *other)
    }

    fn from_scalar(s: &Scalar) -> Option<Self> {
        match s.as_primitive_opt()?.pvalue()? {
            PValue::F32(v) => Some(f64::from(v)),
            PValue::F64(v) => Some(v),
            _ => None,
        }
    }

    fn from_column(column: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<Self>>> {
        match native_column::<Self>(column, ctx)? {
            Some(values) => Ok(values),
            None => (0..column.len())
                .map(|idx| Ok(Self::from_scalar(&column.execute_scalar(idx, ctx)?)))
                .collect(),
        }
    }
}

/// `column`'s values as `T`, or `None` when it is not a primitive array of exactly `T`.
fn native_column<T: NativePType>(
    column: &ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<Vec<Option<T>>>> {
    if !matches!(column.dtype(), DType::Primitive(ptype, _) if *ptype == T::PTYPE) {
        return Ok(None);
    }
    let mask = column.validity()?.execute_mask(column.len(), ctx)?;
    let values = column.clone().execute::<PrimitiveArray>(ctx)?;
    Ok(Some(
        values
            .as_slice::<T>()
            .iter()
            .enumerate()
            .map(|(idx, &v)| mask.value(idx).then_some(v))
            .collect(),
    ))
}
