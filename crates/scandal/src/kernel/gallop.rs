//! Exponential galloping search (`ZoneGallop`) over monotonic zone bounds (`O(log Δ)`).
//!
//! Advances a persistent zone cursor monotonically across sorted probe keys without ever
//! resetting back to zone `0`. Handles null-only zones cleanly under explicit `SortOrder`.
mod lookup;
pub use lookup::{Walk, sequence_mask};

#[cfg(feature = "probe")]
use std::ops::Range;

#[cfg(feature = "probe")]
use super::key_span::Endpoint;
#[cfg(feature = "probe")]
use super::{KeyRun, ProbeKey, SortOrder, ZoneKeySpan};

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

    /// Bisect the entire interval when there is no previous search position.
    #[must_use]
    pub fn partition_point(
        mut lo: usize,
        mut hi: usize,
        mut before: impl FnMut(usize) -> bool,
    ) -> usize {
        while lo < hi {
            let mid = lo.midpoint(hi);
            if before(mid) { lo = mid + 1 } else { hi = mid }
        }
        lo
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
        Self::partition_point(lo + 1, hi, pred)
    }

    /// Intersect two sorted streams. Return one contiguous slice of probe
    /// keys per candidate, even when every zone overlaps the entire wave.
    /// Each proof of a cut holds for all earlier rows because the input
    /// is sorted. Missing or imprecise bounds need not be monotone.
    #[cfg(feature = "probe")]
    pub(crate) fn probe_wave<'a, K: ProbeKey + 'a>(
        &mut self,
        zone_count: usize,
        mut span: impl FnMut(usize) -> Option<&'a ZoneKeySpan<K>>,
        wave: &[KeyRun<K>],
        order: SortOrder,
    ) -> Vec<(usize, Range<usize>)> {
        let mut candidates = Vec::new();
        let Some(last) = wave.last() else {
            return candidates;
        };
        let mut zone = self.cursor;
        let mut start = 0;
        while zone < zone_count {
            // Do not leap past an all-null zone on the strength of a
            // non-null bound inherited from a larger domain.
            let next = Self::partition_point_from(zone, zone_count, |i| {
                span(i).is_some_and(|s| {
                    s.upper(order)
                        .before(&Endpoint::Key(&wave[start].key), order)
                })
            });
            if next > zone {
                self.cursor = next;
                zone = next;
                if zone == zone_count {
                    break;
                }
            }
            let Some(bounds) = span(zone) else {
                candidates.push((zone, start..wave.len()));
                zone += 1;
                continue;
            };
            let lower = bounds.lower(order);
            start = Self::partition_point_from(start, wave.len(), |i| {
                Endpoint::Key(&wave[i].key).before(&lower, order)
            });
            if start == wave.len() {
                break;
            }
            // Within this one zone the non-null bounds are sufficient.
            // Null-safe encoded probes include the null prefix in the interval.
            if let ZoneKeySpan::Bounded { min, max, .. } = bounds {
                let lo = Self::partition_point_from(start, wave.len(), |i| {
                    wave[i].key.upper_before(min, order)
                });
                let end = Self::partition_point_from(lo, wave.len(), |i| {
                    !max.upper_before(&wave[i].key, order)
                });
                if lo < end {
                    candidates.push((zone, lo..end));
                }
            }
            zone += 1;
            if bounds.upper(order).before(&Endpoint::Key(&last.key), order) {
                self.cursor = zone;
            }
        }
        // A later upper fence also bounds earlier unknown chunks.
        // Restrict only their local slices. A gap after the last known
        // key remains unbounded until the next wave.
        let mut limit = wave.len();
        for (i, keys) in candidates.iter_mut().rev() {
            if let Some(bounds) = span(*i)
                && let Endpoint::Key(_) = bounds.upper(order)
            {
                limit = limit.min(keys.end);
            }
            keys.end = keys.end.min(limit);
        }
        candidates.retain(|(_, range)| !range.is_empty());
        candidates
    }
}

#[cfg(all(test, feature = "probe"))]
mod tests;
