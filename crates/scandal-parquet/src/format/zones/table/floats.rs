//! Float bounds sanitized as `ZoneStats::from_raw_bounds` does, a column at a time.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::ArrowPrimitiveType;
use arrow_array::{Array, ArrayRef as ArrowArrayRef, PrimitiveArray as ArrowPrimitive};
use arrow_buffer::NullBuffer;
use vortex_array::dtype::half::f16;

/// A float element type whose bounds `ZoneStats::from_raw_bounds` sanitizes.
pub(super) trait FloatBound: Copy {
    const POSITIVE_ZERO: Self;
    const NEGATIVE_ZERO: Self;
    fn is_nan(self) -> bool;
    fn is_zero(self) -> bool;
    fn is_sign_positive(self) -> bool;
}

macro_rules! float_bound {
    ($ty:ty, $pos:expr, $neg:expr, $zero:expr) => {
        impl FloatBound for $ty {
            const POSITIVE_ZERO: Self = $pos;
            const NEGATIVE_ZERO: Self = $neg;
            fn is_nan(self) -> bool {
                <$ty>::is_nan(self)
            }
            fn is_zero(self) -> bool {
                self == $zero
            }
            fn is_sign_positive(self) -> bool {
                <$ty>::is_sign_positive(self)
            }
        }
    };
}

float_bound!(f32, 0.0, -0.0, 0.0);
float_bound!(f64, 0.0, -0.0, 0.0);
float_bound!(f16, f16::ZERO, f16::NEG_ZERO, f16::ZERO);

/// Float bounds with `NaN`s dropped (both bounds of the zone) and zeros widened (a `+0.0` min to
/// `-0.0`, a `-0.0` max to `+0.0`, losing exactness), as `ZoneStats::from_raw_bounds` does.
pub(super) fn sanitize_floats<T>(
    mins: &ArrowArrayRef,
    maxes: &ArrowArrayRef,
    valid: &mut [bool],
    exact: &mut [bool],
) -> (ArrowArrayRef, ArrowArrayRef)
where
    T: ArrowPrimitiveType,
    T::Native: FloatBound,
{
    let (mins, maxes) = (mins.as_primitive::<T>(), maxes.as_primitive::<T>());
    let mut lower: Vec<T::Native> = mins.values().to_vec();
    let mut upper: Vec<T::Native> = maxes.values().to_vec();
    for z in 0..valid.len() {
        if !valid[z] {
            continue;
        }
        let (lo, hi) = (lower[z], upper[z]);
        if lo.is_nan() || hi.is_nan() {
            valid[z] = false;
            continue;
        }
        if lo.is_zero() && lo.is_sign_positive() {
            lower[z] = T::Native::NEGATIVE_ZERO;
            exact[z] = false;
        }
        if hi.is_zero() && !hi.is_sign_positive() {
            upper[z] = T::Native::POSITIVE_ZERO;
            exact[z] = false;
        }
    }
    let nulls = Some(NullBuffer::from(valid.to_vec()));
    let lower = ArrowPrimitive::<T>::new(lower.into(), nulls.clone())
        .with_data_type(mins.data_type().clone());
    let upper =
        ArrowPrimitive::<T>::new(upper.into(), nulls).with_data_type(maxes.data_type().clone());
    (Arc::new(lower), Arc::new(upper))
}
