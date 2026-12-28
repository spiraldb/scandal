//! Comparable coordinates for one input field. Dates retain their storage
//! unit and decimals their unscaled coefficient. Never compare across units.

use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_temporal::datetime::{Date, Timestamp};

#[derive(Clone, Copy, Debug, Default)]
/// Resident facts about live rows. Nulls and endpoints can be known independently.
pub struct ColumnFacts {
    pub(crate) nulls: Option<u64>,
    pub(crate) bounds: Option<(i128, i128)>,
    pub(crate) exact_extrema: bool,
}

impl ColumnFacts {
    /// Conservative bounds from every non-empty, non-all-null zone. A missing
    /// endpoint invalidates the whole range, independently of the null count.
    #[must_use]
    pub fn from_zones(
        dtype: &DType,
        nulls: Option<u64>,
        zones: impl IntoIterator<Item = Option<(Scalar, Scalar)>>,
    ) -> Self {
        let bounds = || {
            let mut lo = i128::MAX;
            let mut hi = i128::MIN;
            for pair in zones {
                let (a, b) = pair?;
                let a = Self::coordinate(dtype, &a)?;
                let b = Self::coordinate(dtype, &b)?;
                if a > b {
                    return None;
                }
                lo = lo.min(a);
                hi = hi.max(b);
            }
            (lo <= hi).then_some((lo, hi))
        };
        Self {
            nulls: if dtype.is_nullable() { nulls } else { Some(0) },
            bounds: Self::supports(dtype).then(bounds).flatten(),
            exact_extrema: false,
        }
    }

    /// Combine the same column from disjoint inputs. Missing facts in one
    /// input must never be filled in from a different input.
    #[must_use]
    pub fn concat(self, other: Self) -> Self {
        Self {
            nulls: self
                .nulls
                .zip(other.nulls)
                .and_then(|(a, b)| a.checked_add(b)),
            bounds: self
                .bounds
                .zip(other.bounds)
                .map(|((a, b), (c, d))| (a.min(c), b.max(d))),
            exact_extrema: self.exact_extrema && other.exact_extrema,
        }
    }

    /// The number of nulls, if known across the entire input.
    #[must_use]
    pub fn null_count(self) -> Option<u64> {
        self.nulls
    }

    /// Inclusive bounds for a host that represents the field as a signed integer.
    #[must_use]
    pub fn integer_bounds(self) -> Option<(i64, i64)> {
        let (lo, hi) = self.bounds?;
        Some((i64::try_from(lo).ok()?, i64::try_from(hi).ok()?))
    }

    /// Estimate distinct integer keys by the population of a contiguous
    /// domain. This also covers the dimension side of a join, where there
    /// can be one row per key. If the range cannot be populated, leave the
    /// estimate unknown. Clamping a sparse range to the number of rows
    /// would suggest uniqueness. This estimate never proves uniqueness.
    #[must_use]
    pub fn estimated_integer_distinct(self, rows: u64) -> Option<u64> {
        let (lo, hi) = self.integer_bounds()?;
        let span = u64::try_from(i128::from(hi) - i128::from(lo) + 1).ok()?;
        let values = rows.checked_sub(self.nulls.unwrap_or(0))?;
        (span != 0 && span <= values).then_some(span)
    }

    /// Distinct keys visible to a join. Validate the domain and its null
    /// count against the input, then cap the estimate by surviving rows.
    /// The input null count need not describe the survivors.
    #[must_use]
    pub fn estimated_integer_distinct_after(
        self,
        rows: u64,
        output: super::Cardinality,
    ) -> Option<u64> {
        Some(self.estimated_integer_distinct(rows)?.min(output.rows()))
    }

    /// Only exact extrema on a non-null column can supply both host extrema
    /// and proof of zero nulls.
    #[must_use]
    pub fn non_null_extrema(self) -> Option<(i64, i64)> {
        if self.exact_extrema && self.nulls == Some(0) {
            self.integer_bounds()
        } else {
            None
        }
    }

    pub(crate) fn supports(dtype: &DType) -> bool {
        matches!(dtype, DType::Primitive(p,_) if p.is_int())
            || matches!(dtype, DType::Decimal(..))
            || dtype
                .as_extension_opt()
                .is_some_and(|ext| ext.is::<Date>() || ext.is::<Timestamp>())
    }

    pub(crate) fn coordinate(dtype: &DType, value: &Scalar) -> Option<i128> {
        if value.dtype().as_nullable() != dtype.as_nullable() {
            return None;
        }
        match dtype {
            DType::Primitive(p, _) if p.is_int() => integer(value),
            DType::Extension(ext) if ext.is::<Date>() || ext.is::<Timestamp>() => {
                integer(&value.as_extension_opt()?.to_storage_scalar())
            }
            DType::Decimal(..) => value.as_decimal_opt()?.decimal_value()?.cast::<i128>(),
            _ => None,
        }
    }
}

fn integer(value: &Scalar) -> Option<i128> {
    let p = value.as_primitive_opt()?;
    if p.ptype().is_signed_int() {
        p.as_opt::<i64>()?.map(i128::from)
    } else {
        p.as_opt::<u64>()?.map(i128::from)
    }
}
