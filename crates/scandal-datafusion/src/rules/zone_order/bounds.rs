//! A file's per-zone `[min, max]` answer columns as typed native slices, so the zone-order rules
//! compare whole columns without materializing a scalar per zone.

use std::cmp::Ordering;
use std::ops::Deref;
use std::sync::Arc;

use vortex_array::arrays::extension::ExtensionArrayExt as _;
use vortex_array::arrays::{DecimalArray, VarBinViewArray};
use vortex_array::dtype::{DType, DecimalType, half};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, match_each_native_ptype};
use vortex_buffer::{BitBuffer, ByteBuffer};
use vortex_error::VortexResult;

use crate::expr::DynamicValue;

/// Which bound of a zone.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum Side {
    Min,
    Max,
}

/// How each zone's bounds relate to the next value zone's: the order holds strictly, holds with
/// equal boundary values, or is violated. Ordered by how much it gives up.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Relation {
    #[default]
    Strict,
    Ties,
    Violated,
}

impl Relation {
    /// The relation `prev` before `next` holds in, where `strict` is the ordering that holds
    /// strictly (`Less` for `prev.max` vs `next.min`, `Greater` for `prev.min` vs `next.max`).
    pub(super) fn of(ordering: Option<Ordering>, strict: Ordering) -> Self {
        match ordering {
            Some(o) if o == strict => Self::Strict,
            Some(Ordering::Equal) => Self::Ties,
            _ => Self::Violated,
        }
    }
}

/// What one pass over a file's value zones proves about their bounds.
#[derive(Debug, Default)]
pub(super) struct BoundScan {
    /// Value zones whose `min` equals their `max`.
    pub(super) constant: Vec<bool>,
    /// Some value zone's `min` is not `<=` its `max`.
    pub(super) inverted: bool,
    /// Some float value zone has `min <= 0 <= max`.
    pub(super) straddles_zero: bool,
    /// Numeric equality at this boundary cannot prove signed-zero order.
    pub(super) zero_endpoint: bool,
    /// Each value zone's `max` against the next value zone's `min` (ascending runs).
    pub(super) max_to_next_min: Relation,
    /// Each value zone's `min` against the next value zone's `max` (descending runs).
    pub(super) min_to_next_max: Relation,
}

/// A file's typed `[min, max]` columns, one row per zone. Only value zones (those with both
/// bounds) are ever read.
pub(super) trait ZoneBounds: Send + Sync {
    /// Compares the bounds of every zone set in `value`, in zone order.
    fn scan(&self, value: &BitBuffer) -> BoundScan;

    /// Zone `zone`'s bound on `side` as a [`DynamicValue`].
    fn dynamic(&self, side: Side, zone: usize) -> DynamicValue;

    /// The first two value zones by their `side` bound, ordered so `want` puts the better first
    /// (`Less`: smallest first), ties broken by zone order.
    fn best_two(&self, side: Side, value: &BitBuffer, want: Ordering) -> [Option<usize>; 2];

    /// Value zones whose `side` bound compares `want` to `pivot`.
    fn count(&self, side: Side, value: &BitBuffer, pivot: &DynamicValue, want: Ordering) -> usize;
}

/// The typed bound columns of `min` / `max`, `None` when their type has no native comparison
/// matching [`DynamicValue`]'s.
pub(super) fn zone_bounds(
    min: &ArrayRef,
    max: &ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<Box<dyn ZoneBounds>>> {
    let (min, max) = (storage(min, ctx)?, storage(max, ctx)?);
    Ok(match (min, max) {
        (Canonical::Primitive(min), Canonical::Primitive(max)) if min.ptype() == max.ptype() => {
            match_each_native_ptype!(min.ptype(), |T| {
                Some(Box::new(Columns {
                    min: min.into_buffer::<T>(),
                    max: max.into_buffer::<T>(),
                }) as Box<dyn ZoneBounds>)
            })
        }
        (Canonical::Decimal(min), Canonical::Decimal(max)) => {
            match (decimals(&min), decimals(&max)) {
                (Some(min), Some(max)) => Some(Box::new(Columns { min, max })),
                _ => None,
            }
        }
        (Canonical::VarBinView(min), Canonical::VarBinView(max)) => match min.dtype() {
            DType::Utf8(_) => Some(Box::new(Columns {
                min: bytes(&min, Utf8Bound),
                max: bytes(&max, Utf8Bound),
            })),
            DType::Binary(_) => Some(Box::new(Columns {
                min: bytes(&min, BinaryBound),
                max: bytes(&max, BinaryBound),
            })),
            _ => None,
        },
        _ => None,
    })
}

/// `array` canonical, with extension types unwrapped to their storage.
fn storage(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Canonical> {
    let mut canonical = array.clone().execute::<Canonical>(ctx)?;
    while let Canonical::Extension(ext) = canonical {
        canonical = ext.storage_array().clone().execute::<Canonical>(ctx)?;
    }
    Ok(canonical)
}

/// A decimal column's unscaled values, `None` for 256-bit ones `DynamicValue` can't hold.
fn decimals(array: &DecimalArray) -> Option<Vec<i128>> {
    fn widen<T: Copy + Into<i128>>(values: &[T]) -> Vec<i128> {
        values.iter().map(|&v| v.into()).collect()
    }
    Some(match array.values_type() {
        DecimalType::I8 => widen(&array.buffer::<i8>()),
        DecimalType::I16 => widen(&array.buffer::<i16>()),
        DecimalType::I32 => widen(&array.buffer::<i32>()),
        DecimalType::I64 => widen(&array.buffer::<i64>()),
        DecimalType::I128 => array.buffer::<i128>().to_vec(),
        DecimalType::I256 => return None,
    })
}

/// Every zone's bytes of a string or binary column, without copying them.
fn bytes<B>(array: &VarBinViewArray, wrap: fn(ByteBuffer) -> B) -> Vec<B> {
    (0..array.len()).map(|i| wrap(array.bytes_at(i))).collect()
}

/// A bound value compared natively, in the same order [`DynamicValue`] gives it.
pub(super) trait Bound: PartialOrd + Send + Sync {
    fn dynamic(&self) -> DynamicValue;

    fn cmp_dynamic(&self, other: &DynamicValue) -> Option<Ordering> {
        self.dynamic().partial_cmp_value(other)
    }

    /// `lo <= 0 <= hi`, for floats only (where a zone's signed zeros can't be ordered).
    fn straddles_zero(_lo: &Self, _hi: &Self) -> bool {
        false
    }
}

macro_rules! bound_as {
    ($variant:ident, $wide:ty: $($t:ty),*) => {
        $(impl Bound for $t {
            fn dynamic(&self) -> DynamicValue {
                DynamicValue::$variant(<$wide>::from(*self))
            }
        })*
    };
}

bound_as!(I64, i64: i8, i16, i32, i64);
bound_as!(U64, u64: u8, u16, u32, u64);
bound_as!(I128, i128: i128);

macro_rules! float_bound {
    ($($t:ty),*) => {
        $(impl Bound for $t {
            fn dynamic(&self) -> DynamicValue {
                DynamicValue::F64(f64::from(*self))
            }

            fn straddles_zero(lo: &Self, hi: &Self) -> bool {
                f64::from(*lo) <= 0.0 && f64::from(*hi) >= 0.0
            }
        })*
    };
}

float_bound!(half::f16, f32, f64);

/// A string bound, compared bytewise as `str` is.
pub(super) struct Utf8Bound(ByteBuffer);

impl PartialEq for Utf8Bound {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_slice() == other.0.as_slice()
    }
}

impl PartialOrd for Utf8Bound {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.0.as_slice().partial_cmp(other.0.as_slice())
    }
}

impl Bound for Utf8Bound {
    fn dynamic(&self) -> DynamicValue {
        DynamicValue::Utf8(Arc::from(String::from_utf8_lossy(self.0.as_slice())))
    }

    fn cmp_dynamic(&self, other: &DynamicValue) -> Option<Ordering> {
        match other {
            DynamicValue::Utf8(s) => self.0.as_slice().partial_cmp(s.as_bytes()),
            _ => None,
        }
    }
}

/// A binary bound, compared bytewise.
pub(super) struct BinaryBound(ByteBuffer);

impl PartialEq for BinaryBound {
    fn eq(&self, other: &Self) -> bool {
        self.0.as_slice() == other.0.as_slice()
    }
}

impl PartialOrd for BinaryBound {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.0.as_slice().partial_cmp(other.0.as_slice())
    }
}

impl Bound for BinaryBound {
    fn dynamic(&self) -> DynamicValue {
        DynamicValue::Bytes(bytes::Bytes::copy_from_slice(self.0.as_slice()))
    }

    fn cmp_dynamic(&self, other: &DynamicValue) -> Option<Ordering> {
        match other {
            DynamicValue::Bytes(b) => self.0.as_slice().partial_cmp(b.as_ref()),
            _ => None,
        }
    }
}

/// `min` / `max` columns of one bound type.
struct Columns<S> {
    min: S,
    max: S,
}

impl<S> Columns<S> {
    fn side(&self, side: Side) -> &S {
        match side {
            Side::Min => &self.min,
            Side::Max => &self.max,
        }
    }
}

impl<T: Bound, S: Deref<Target = [T]> + Send + Sync> ZoneBounds for Columns<S> {
    fn scan(&self, value: &BitBuffer) -> BoundScan {
        let (min, max) = (&*self.min, &*self.max);
        let mut scan = BoundScan {
            constant: vec![false; min.len()],
            ..BoundScan::default()
        };
        let mut prev: Option<usize> = None;
        for z in value.set_indices() {
            let (lo, hi) = (&min[z], &max[z]);
            match lo.partial_cmp(hi) {
                Some(Ordering::Equal) => scan.constant[z] = true,
                Some(Ordering::Less) => {}
                _ => scan.inverted = true,
            }
            if T::straddles_zero(lo, hi) {
                scan.straddles_zero = true;
                scan.zero_endpoint |= T::straddles_zero(lo, lo) || T::straddles_zero(hi, hi);
            }
            if let Some(p) = prev {
                scan.max_to_next_min = scan
                    .max_to_next_min
                    .max(Relation::of(max[p].partial_cmp(lo), Ordering::Less));
                scan.min_to_next_max = scan
                    .min_to_next_max
                    .max(Relation::of(min[p].partial_cmp(hi), Ordering::Greater));
            }
            prev = Some(z);
        }
        scan
    }

    fn dynamic(&self, side: Side, zone: usize) -> DynamicValue {
        self.side(side)[zone].dynamic()
    }

    fn best_two(&self, side: Side, value: &BitBuffer, want: Ordering) -> [Option<usize>; 2] {
        let column = &**self.side(side);
        let mut best: [Option<usize>; 2] = [None, None];
        for z in value.set_indices() {
            let beats = |b: Option<usize>| {
                b.is_none_or(|b| column[z].partial_cmp(&column[b]) == Some(want))
            };
            if beats(best[0]) {
                best = [Some(z), best[0]];
            } else if beats(best[1]) {
                best[1] = Some(z);
            }
        }
        best
    }

    fn count(&self, side: Side, value: &BitBuffer, pivot: &DynamicValue, want: Ordering) -> usize {
        let column = &**self.side(side);
        value
            .set_indices()
            .filter(|&z| column[z].cmp_dynamic(pivot) == Some(want))
            .count()
    }
}
