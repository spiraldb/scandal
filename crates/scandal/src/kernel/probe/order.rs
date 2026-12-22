//! Ordering, equality and contiguous null ranges for sorted chunks.

use std::cmp::Ordering;
use std::ops::Range;

/// Physical sort direction of a column.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum SortDirection {
    Ascending,
    Descending,
}

/// Physical placement of `NULL`s in a sorted column.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum NullsOrder {
    First,
    Last,
}

/// Explicit sort & equality contract for `SortedProbe`, `CompressedProbe`, and `LoserTree` (`R10`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct SortOrder {
    pub direction: SortDirection,
    pub nulls: NullsOrder,
    /// `true` for `IS NOT DISTINCT FROM` (`NULL == NULL`), `false` for SQL `=` (`NULL != NULL`).
    pub null_eq: bool,
    /// `true` for total-order `NaN == NaN` (DuckDB/Postgres), `false` for IEEE-754 `NaN != NaN`.
    pub nan_eq: bool,
}

impl SortOrder {
    /// Standard SQL ascending `NULLS LAST` with strict `=` (`null_eq: false`, `nan_eq: false`).
    #[must_use]
    pub const fn ascending_sql() -> Self {
        Self {
            direction: SortDirection::Ascending,
            nulls: NullsOrder::Last,
            null_eq: false,
            nan_eq: false,
        }
    }

    /// Standard total-order ascending `NULLS FIRST` (`null_eq: true`, `nan_eq: true`).
    #[must_use]
    pub const fn ascending_total() -> Self {
        Self {
            direction: SortDirection::Ascending,
            nulls: NullsOrder::First,
            null_eq: true,
            nan_eq: true,
        }
    }

    /// Compares two non-null ordered values respecting `self.direction`.
    #[must_use]
    #[inline]
    pub fn cmp_ord<T: Ord + ?Sized>(&self, a: &T, b: &T) -> Ordering {
        match self.direction {
            SortDirection::Ascending => a.cmp(b),
            SortDirection::Descending => b.cmp(a),
        }
    }

    /// Compares two `f64` values in physical sort order (`±0.0` equal in value order, `NaN` high
    /// in ascending order).
    #[must_use]
    #[inline]
    pub fn cmp_f64_order(&self, a: f64, b: f64) -> Ordering {
        let asc = match (a.is_nan(), b.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            (false, false) => {
                if a == 0.0 && b == 0.0 {
                    Ordering::Equal
                } else {
                    a.total_cmp(&b)
                }
            }
        };
        match self.direction {
            SortDirection::Ascending => asc,
            SortDirection::Descending => asc.reverse(),
        }
    }

    /// Tests float equality under `self.nan_eq` (with IEEE `-0.0 == +0.0` always true).
    #[must_use]
    #[inline]
    pub fn float_eq(self, a: f64, b: f64) -> bool {
        if a.is_nan() || b.is_nan() {
            self.nan_eq && a.is_nan() && b.is_nan()
        } else {
            a == b
        }
    }
}

/// Optional null-span descriptor within a sorted leaf chunk of length `row_count`.
///
/// Because the leaf is sorted according to `SortOrder`, all `null_count` nulls sit contiguously
/// at `[0 .. null_count)` when `NullsOrder::First` or `[row_count - null_count .. row_count)`
/// when `NullsOrder::Last`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct SortedNullSpan {
    pub row_count: usize,
    pub null_count: usize,
}

impl SortedNullSpan {
    /// Non-nullable / zero-null chunk of `row_count` rows.
    #[must_use]
    pub const fn non_null(row_count: usize) -> Self {
        Self {
            row_count,
            null_count: 0,
        }
    }

    /// Null-only chunk where `null_count == row_count`.
    #[must_use]
    pub const fn null_only(row_count: usize) -> Self {
        Self {
            row_count,
            null_count: row_count,
        }
    }

    /// Returns `(null_range, valid_range)` within `[0..row_count)` for `nulls_order`.
    #[must_use]
    #[inline]
    pub fn split_ranges(self, nulls: NullsOrder) -> (Range<usize>, Range<usize>) {
        let n = self.row_count;
        let k = self.null_count.min(n);
        match nulls {
            NullsOrder::First => (0..k, k..n),
            NullsOrder::Last => (n - k..n, 0..n - k),
        }
    }
}
