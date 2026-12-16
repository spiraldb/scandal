use crate::plan::Plan;
use std::ops::Range;
use std::sync::Arc;
use vortex_array::scalar::Scalar;

/// Zone row-range boundaries for `ZoneSource`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZoneBounds {
    /// Fixed-width zones (e.g. Vortex `ZonedLayout`), avoiding O(Z) allocation.
    Fixed { rows_per_zone: u64, row_count: u64 },
    /// Ragged per-zone row ranges (e.g. Parquet `ColumnIndex` page spans).
    Ragged(Arc<[Range<u64>]>),
}

impl ZoneBounds {
    /// Only a complete partition of known physical positions can prove rows absent.
    #[must_use]
    pub fn covers_plan(&self, data: &Plan) -> bool {
        data.row_domain()
            .exact_rows()
            .is_some_and(|rows| self.covers(rows))
    }

    /// Whether the zones form a disjoint partition of exactly this domain.
    /// Reject invalid metadata before using it to discard or fold rows.
    #[must_use]
    pub fn covers(&self, row_count: u64) -> bool {
        match self {
            Self::Fixed {
                rows_per_zone,
                row_count: rows,
            } => {
                *rows_per_zone > 0
                    && *rows == row_count
                    && usize::try_from(row_count.div_ceil(*rows_per_zone)).is_ok()
            }
            Self::Ragged(ranges) => {
                let mut cursor = 0;
                for range in ranges.iter() {
                    if range.start != cursor || range.is_empty() {
                        return false;
                    }
                    cursor = range.end;
                }
                cursor == row_count
            }
        }
    }

    /// Returns the number of zones.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Fixed {
                rows_per_zone,
                row_count,
            } => {
                if *rows_per_zone == 0 || *row_count == 0 {
                    0
                } else {
                    usize::try_from(row_count.div_ceil(*rows_per_zone)).unwrap_or(usize::MAX)
                }
            }
            Self::Ragged(zones) => zones.len(),
        }
    }

    /// Returns `true` if there are no zones.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the row range `[start..end)` for zone `idx`, if in bounds.
    #[must_use]
    pub fn zone_row_range(&self, idx: usize) -> Option<Range<u64>> {
        match self {
            Self::Fixed {
                rows_per_zone,
                row_count,
            } => {
                if *rows_per_zone == 0 {
                    return None;
                }
                let start = u64::try_from(idx).ok()?.checked_mul(*rows_per_zone)?;
                if start >= *row_count {
                    return None;
                }
                let end = start.saturating_add(*rows_per_zone).min(*row_count);
                Some(start..end)
            }
            Self::Ragged(zones) => zones.get(idx).cloned(),
        }
    }
}

/// Directional lower-bound statistic for a zone (`min <= all non-null, non-NaN values`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LowerBound {
    /// Exact minimum non-null, non-NaN value present in the zone.
    Exact(Scalar),
    /// Conservative inclusive lower bound (`bound <= min`), e.g. from prefix-truncated UTF-8/Binary stats.
    InclusiveLower(Scalar),
}

impl LowerBound {
    /// Returns the underlying [`Scalar`] bound.
    #[inline]
    #[must_use]
    pub const fn scalar(&self) -> &Scalar {
        match self {
            Self::Exact(s) | Self::InclusiveLower(s) => s,
        }
    }

    /// Consumes `self` and returns the underlying [`Scalar`].
    #[inline]
    #[must_use]
    pub fn into_scalar(self) -> Scalar {
        match self {
            Self::Exact(s) | Self::InclusiveLower(s) => s,
        }
    }

    /// Returns `true` iff this lower bound is exact.
    #[inline]
    #[must_use]
    pub const fn is_exact(&self) -> bool {
        matches!(self, Self::Exact(_))
    }
}

/// Directional upper-bound statistic for a zone (`all non-null, non-NaN values <= max`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpperBound {
    /// Exact maximum non-null, non-NaN value present in the zone.
    Exact(Scalar),
    /// Conservative inclusive upper bound (`max <= bound`), e.g. from incremented truncated UTF-8/Binary stats.
    InclusiveUpper(Scalar),
}

impl UpperBound {
    /// Returns the underlying [`Scalar`] bound.
    #[inline]
    #[must_use]
    pub const fn scalar(&self) -> &Scalar {
        match self {
            Self::Exact(s) | Self::InclusiveUpper(s) => s,
        }
    }

    /// Consumes `self` and returns the underlying [`Scalar`].
    #[inline]
    #[must_use]
    pub fn into_scalar(self) -> Scalar {
        match self {
            Self::Exact(s) | Self::InclusiveUpper(s) => s,
        }
    }

    /// Returns `true` iff this upper bound is exact.
    #[inline]
    #[must_use]
    pub const fn is_exact(&self) -> bool {
        matches!(self, Self::Exact(_))
    }
}
