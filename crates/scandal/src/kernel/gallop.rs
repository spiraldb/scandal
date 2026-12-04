//! Exponential galloping search (`ZoneGallop`) over monotonic zone bounds (`O(log Δ)`).
//!
//! Advances a persistent zone cursor monotonically across sorted probe keys without ever
//! resetting back to zone `0`. Handles null-only zones cleanly under explicit `SortOrder`.

use std::cmp::Ordering;
use std::ops::Range;

/// Inclusive `[min, max]` key bounds for a physical zone (or `NullOnly` when `null_count == rows`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZoneKeySpan<K> {
    /// Every row in this zone is `NULL`.
    NullOnly,
    /// Zone contains non-null keys bounded inclusively by `min..=max`, optionally alongside nulls.
    Bounded { min: K, max: K, has_nulls: bool },
}

/// Exponential galloping cursor over sorted `ZoneKeySpan<K>` zones.
#[derive(Clone, Debug)]
pub struct ZoneGallop {
    cursor: usize,
}

impl Default for ZoneGallop {
    fn default() -> Self {
        Self::new()
    }
}

impl ZoneGallop {
    /// Creates a new galloping cursor positioned at zone `0`.
    #[must_use]
    pub const fn new() -> Self {
        Self { cursor: 0 }
    }

    /// Creates a galloping cursor starting at `start_zone`.
    #[must_use]
    pub const fn with_cursor(start_zone: usize) -> Self {
        Self { cursor: start_zone }
    }

    /// Current lower-bound zone index.
    #[must_use]
    #[inline]
    pub const fn cursor(&self) -> usize {
        self.cursor
    }

    /// Exponentially gallops from `start` over `[start..len)` to find the first index `i` where
    /// `pred(i)` returns `false` (equivalent to `slice[start..].partition_point(pred) + start`,
    /// but in $O(\log(i - \text{start} + 1))$ evaluations!).
    #[must_use]
    pub fn partition_point_from<F>(start: usize, len: usize, mut pred: F) -> usize
    where
        F: FnMut(usize) -> bool,
    {
        if start >= len || !pred(start) {
            return start.min(len);
        }

        let mut lo = start;
        let mut step = 1usize;
        let mut hi = lo.saturating_add(step);

        while hi < len && pred(hi) {
            lo = hi;
            step = step.saturating_mul(2);
            hi = lo.saturating_add(step);
        }
        hi = hi.min(len);

        // Binary search in `(lo..hi]`: `pred(lo)` is true, `pred(hi)` is false (or `hi == len`).
        let mut left = lo + 1;
        let mut right = hi;
        while left < right {
            let mid = left + (right - left) / 2;
            if pred(mid) {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        left
    }

    /// Probes sorted `zones` for a non-null `key` ordered by `cmp` (which defines the sort
    /// direction: `cmp(a, b) == Ordering::Less` means `a` precedes `b` in zone order),
    /// advancing `self.cursor` monotonically and returning the half-open zone range `[lo..hi)`
    /// whose `[min..=max]` spans overlap `key`.
    ///
    /// `nulls_first` specifies where `NullOnly` zones sit in physical zone order:
    /// - When `nulls_first == true`, `NullOnly` zones precede all non-null keys (`< key`).
    /// - When `nulls_first == false`, `NullOnly` zones follow all non-null keys (`> key`).
    pub fn probe_key<K, F>(
        &mut self,
        zones: &[ZoneKeySpan<K>],
        key: &K,
        nulls_first: bool,
        mut cmp: F,
    ) -> Range<usize>
    where
        F: FnMut(&K, &K) -> Ordering,
    {
        let n = zones.len();
        if self.cursor >= n {
            return n..n;
        }

        // 1. Gallop forward past zones strictly before `key`:
        //    - `NullOnly` is strictly before `key` iff `nulls_first == true`.
        //    - `Bounded { max, .. }` is strictly before `key` iff `cmp(max, key) == Less`.
        let first_candidate = Self::partition_point_from(self.cursor, n, |idx| match &zones[idx] {
            ZoneKeySpan::NullOnly => nulls_first,
            ZoneKeySpan::Bounded { max, .. } => cmp(max, key) == Ordering::Less,
        });

        // Advance cursor monotonically to `first_candidate`: any subsequent monotonic probe key
        // `key' >= key` (in `cmp` order) will also lie at or after `first_candidate`!
        self.cursor = first_candidate;
        if first_candidate >= n {
            return n..n;
        }

        // 2. Gallop from `first_candidate` to find the first zone strictly after `key`:
        //    - `NullOnly` is strictly after `key` iff `!nulls_first`.
        //    - `Bounded { min, .. }` is `<= key` iff `cmp(min, key) != Greater`.
        let end_candidate =
            Self::partition_point_from(first_candidate, n, |idx| match &zones[idx] {
                ZoneKeySpan::NullOnly => nulls_first,
                ZoneKeySpan::Bounded { min, .. } => cmp(min, key) != Ordering::Greater,
            });

        first_candidate..end_candidate
    }

    /// Probes sorted `zones` for `NULL` when `null_eq == true`, returning matching zone indices.
    #[must_use]
    pub fn probe_null<K>(zones: &[ZoneKeySpan<K>], nulls_first: bool) -> Vec<usize> {
        let mut out = Vec::new();
        if nulls_first {
            for (idx, z) in zones.iter().enumerate() {
                match z {
                    ZoneKeySpan::NullOnly => out.push(idx),
                    ZoneKeySpan::Bounded {
                        has_nulls: true, ..
                    } => out.push(idx),
                    ZoneKeySpan::Bounded {
                        has_nulls: false, ..
                    } => {
                        // In a sorted stream with NULLS FIRST, once a zone has zero nulls,
                        // later zones cannot contain leading nulls unless zones overlap.
                    }
                }
            }
        } else {
            for (idx, z) in zones.iter().enumerate() {
                if matches!(
                    z,
                    ZoneKeySpan::NullOnly
                        | ZoneKeySpan::Bounded {
                            has_nulls: true,
                            ..
                        }
                ) {
                    out.push(idx);
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gallop_monotonic_with_null_only_zones_asc_and_desc() {
        // Ascending + NULLS FIRST: 2 null-only zones, then 1000 bounded zones [i*10 ..= i*10 + 7].
        let mut zones = Vec::with_capacity(1002);
        zones.push(ZoneKeySpan::NullOnly);
        zones.push(ZoneKeySpan::NullOnly);
        for i in 0..1000i64 {
            zones.push(ZoneKeySpan::Bounded {
                min: i * 10,
                max: i * 10 + 7,
                has_nulls: i == 0,
            });
        }

        let mut gallop = ZoneGallop::new();
        // Key 5 matches zone 2 ([0..=7])
        assert_eq!(gallop.probe_key(&zones, &5, true, i64::cmp), 2..3);
        assert_eq!(gallop.cursor(), 2);
        // Key 8 falls in the gap (7 < 8 < 10): empty range 3..3, cursor advances to 3!
        assert_eq!(gallop.probe_key(&zones, &8, true, i64::cmp), 3..3);
        assert_eq!(gallop.cursor(), 3);
        // Key 7503 matches zone 2 + 750 = 752
        assert_eq!(gallop.probe_key(&zones, &7503, true, i64::cmp), 752..753);
        assert_eq!(gallop.cursor(), 752);

        // Descending + NULLS LAST
        let mut desc_zones = Vec::new();
        for i in (0..100i64).rev() {
            desc_zones.push(ZoneKeySpan::Bounded {
                min: i * 10 + 7, // first in descending order!
                max: i * 10,     // last in descending order!
                has_nulls: false,
            });
        }
        desc_zones.push(ZoneKeySpan::NullOnly);

        let mut desc_gallop = ZoneGallop::new();
        let desc_cmp = |a: &i64, b: &i64| b.cmp(a);
        assert_eq!(
            desc_gallop.probe_key(&desc_zones, &955, false, desc_cmp),
            4..5
        );
        assert_eq!(
            desc_gallop.probe_key(&desc_zones, &12, false, desc_cmp),
            98..99
        );
        // Key -50 is after all bounded zones in descending order, must NOT include trailing NullOnly!
        assert_eq!(
            desc_gallop.probe_key(&desc_zones, &-50, false, desc_cmp),
            100..100
        );
    }
}
