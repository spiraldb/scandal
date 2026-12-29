//! Comparable coordinates for one input field. Dates retain their storage
//! unit and decimals their unscaled coefficient. Never compare across units.

use super::Cardinality;
use std::sync::Arc;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_temporal::datetime::{Date, Timestamp};

#[derive(Clone, Debug, Default)]
/// Resident facts about live rows. Nulls and endpoints can be known independently.
pub struct ColumnFacts {
    pub(crate) distinct: Option<Cardinality>,
    pub(crate) nulls: Option<u64>,
    pub(crate) bounds: Option<(i128, i128)>,
    // Only for interpolation. Never a bound on unseen files.
    pub(crate) sampled_range: Option<(i128, i128)>,
    pub(crate) exact_extrema: bool,
    pub(crate) strings: Option<Arc<(String, String)>>,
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
        let nulls = if dtype.is_nullable() { nulls } else { Some(0) };
        if matches!(dtype, DType::Utf8(_)) {
            let mut bounds: Option<(String, String)> = None;
            let strings = (|| {
                for pair in zones {
                    let (low, high) = pair?;
                    let low = low.as_utf8_opt()?.value()?;
                    let high = high.as_utf8_opt()?.value()?;
                    if low.as_str() > high.as_str() {
                        return None;
                    }
                    match &mut bounds {
                        Some((lo, hi)) => {
                            if low.as_str() < lo.as_str() {
                                low.as_str().clone_into(lo);
                            }
                            if high.as_str() > hi.as_str() {
                                high.as_str().clone_into(hi);
                            }
                        }
                        None => bounds = Some((low.to_string(), high.to_string())),
                    }
                }
                bounds.map(Arc::new)
            })();
            return Self {
                nulls,
                strings,
                ..Self::default()
            };
        }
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
            nulls,
            sampled_range: None,
            distinct: None,
            strings: None,
            bounds: Self::supports(dtype).then(bounds).flatten(),
            exact_extrema: false,
        }
    }

    pub(super) fn disjoint(&self, other: &Self) -> bool {
        self.bounds
            .zip(other.bounds)
            .is_some_and(|((a, b), (c, d))| b < c || d < a)
            || self
                .string_bounds()
                .zip(other.string_bounds())
                .is_some_and(|((a, b), (c, d))| b < c || d < a)
    }

    /// Combine the same column from disjoint inputs. Missing facts in one
    /// input must never be filled in from a different input.
    #[must_use]
    pub fn concat(self, other: Self) -> Self {
        let disjoint = self.disjoint(&other);
        Self {
            distinct: self.distinct.zip(other.distinct).map(|(a, b)| {
                if disjoint {
                    a.concat(b)
                } else {
                    // At most one shared key per coordinate in the intersection.
                    // With no discrete bounds the smaller set could be contained.
                    let shared = self
                        .bounds
                        .zip(other.bounds)
                        .and_then(|((lo, hi), (start, end))| {
                            Self::span((lo.max(start), hi.min(end)))
                        })
                        .unwrap_or(u64::MAX)
                        .min(a.rows())
                        .min(b.rows());
                    Cardinality::Estimate(a.rows().saturating_add(b.rows() - shared))
                }
            }),
            nulls: self
                .nulls
                .zip(other.nulls)
                .and_then(|(a, b)| a.checked_add(b)),
            bounds: self
                .bounds
                .zip(other.bounds)
                .map(|((a, b), (c, d))| (a.min(c), b.max(d))),
            strings: self.strings.zip(other.strings).map(|(a, b)| {
                Arc::new((
                    std::cmp::min(&a.0, &b.0).clone(),
                    std::cmp::max(&a.1, &b.1).clone(),
                ))
            }),
            sampled_range: None,
            exact_extrema: self.exact_extrema && other.exact_extrema,
        }
    }

    /// Inclusive UTF-8 bounds across all populated zones, possibly rounded outwards.
    #[must_use]
    pub fn string_bounds(&self) -> Option<(&str, &str)> {
        self.strings
            .as_deref()
            .map(|(a, b)| (a.as_str(), b.as_str()))
    }

    /// The number of nulls, if known across the entire input.
    #[must_use]
    pub fn null_count(&self) -> Option<u64> {
        self.nulls
    }

    /// Inclusive bounds for a host that represents the field as a signed integer.
    #[must_use]
    pub fn integer_bounds(&self) -> Option<(i64, i64)> {
        let (lo, hi) = self.bounds?;
        Some((i64::try_from(lo).ok()?, i64::try_from(hi).ok()?))
    }

    /// Only exact extrema on a non-null column can supply both host extrema
    /// and proof of zero nulls.
    #[must_use]
    pub fn non_null_extrema(&self) -> Option<(i64, i64)> {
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
