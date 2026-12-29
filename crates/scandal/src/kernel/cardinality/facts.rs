//! Comparable coordinates for one input field. Dates retain their storage
//! unit and decimals their unscaled coefficient. Never compare across units.

use super::Cardinality;
use crate::condition::{Domain, Zone};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_temporal::datetime::{Date, Timestamp};

#[derive(Clone, Debug, Default)]
/// Resident facts about live rows. Nulls and endpoints can be known independently.
pub struct ColumnFacts {
    pub(crate) distinct: Option<Cardinality>,
    pub(crate) nulls: Option<u64>,
    pub(crate) domain: Domain,
    // Only for interpolation. Never a bound on unseen files.
    pub(crate) sampled_range: Option<(i128, i128)>,
}

impl ColumnFacts {
    pub(crate) fn zone(zone: Zone, rows: u64) -> Self {
        let nulls = zone.null_count;
        let values = rows.saturating_sub(nulls.unwrap_or(0));
        let count = zone.distinct_count.or_else(|| (values == 0).then_some(0));
        let hint = zone.estimated_distinct;
        let mut facts = Self {
            domain: Domain::zone(zone, rows),
            nulls,
            ..Self::default()
        };
        facts.distinct = count.map(Cardinality::Exact).or_else(|| {
            let n = hint.filter(|&n| n > 0)?;
            let capacity = facts.bounds().and_then(Self::span).unwrap_or(u64::MAX);
            Some(Cardinality::Estimate(n.min(values).min(capacity)))
        });
        facts
    }

    /// Conservative endpoints for a relation. Missing pairs contribute no bound.
    #[must_use]
    pub fn from_zones(
        dtype: &DType,
        nulls: Option<u64>,
        zones: impl IntoIterator<Item = Option<(Scalar, Scalar)>>,
    ) -> Self {
        let domain = zones
            .into_iter()
            .map(|pair| {
                let mut d = Domain::default();
                if let Some((lo, hi)) = pair
                    && lo.dtype().eq_ignore_nullability(dtype)
                    && hi.dtype().eq_ignore_nullability(dtype)
                    && !lo.is_null()
                    && !hi.is_null()
                    && lo <= hi
                    && !crate::condition::is_float(dtype)
                {
                    d.lo = Some(lo);
                    d.hi = Some(hi);
                }
                d
            })
            .reduce(Domain::union)
            .unwrap_or_default();
        Self {
            domain,
            nulls: if dtype.is_nullable() { nulls } else { Some(0) },
            ..Self::default()
        }
    }

    pub(super) fn bounds(&self) -> Option<(i128, i128)> {
        let (lo, hi) = (self.domain.lo.as_ref()?, self.domain.hi.as_ref()?);
        Some((
            Self::coordinate(lo.dtype(), lo)?,
            Self::coordinate(lo.dtype(), hi)?,
        ))
    }

    pub(super) fn disjoint(&self, other: &Self) -> bool {
        self.bounds()
            .zip(other.bounds())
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
                if disjoint || a == Cardinality::Exact(0) || b == Cardinality::Exact(0) {
                    a.concat(b)
                } else {
                    // At most one shared key per coordinate in the intersection.
                    // With no discrete bounds the smaller set could be contained.
                    let shared = self
                        .bounds()
                        .zip(other.bounds())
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
            domain: self.domain.union(other.domain),
            sampled_range: None,
        }
    }

    /// Inclusive UTF-8 bounds across all populated zones, possibly rounded outwards.
    #[must_use]
    pub fn string_bounds(&self) -> Option<(&str, &str)> {
        self.domain.string_bounds()
    }

    /// Inclusive directional bounds on every non-null value, only when
    /// NaNs are excluded. Neither endpoint is necessarily attained.
    #[must_use]
    pub fn scalar_bounds(&self) -> Option<(&Scalar, &Scalar)> {
        self.domain.scalar_bounds()
    }

    /// The number of nulls, if known across the entire input.
    #[must_use]
    pub fn null_count(&self) -> Option<u64> {
        self.nulls
    }

    /// Inclusive bounds for a host that represents the field as a signed integer.
    #[must_use]
    pub fn integer_bounds(&self) -> Option<(i64, i64)> {
        let (lo, hi) = self.bounds()?;
        Some((i64::try_from(lo).ok()?, i64::try_from(hi).ok()?))
    }

    /// For estimating key domains only. This cannot justify skipping any rows.
    pub fn estimated_range(&self) -> Option<(i128, i128)> {
        self.bounds().or(self.sampled_range)
    }

    pub(crate) fn coordinate(dtype: &DType, value: &Scalar) -> Option<i128> {
        if !value.dtype().eq_ignore_nullability(dtype) {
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
    value.as_primitive_opt()?.pvalue()?.as_i128()
}
