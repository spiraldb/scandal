//! Exponential search over monotonic bounds.
mod lookup;
pub use lookup::{Walk, sequence_mask};
pub(crate) struct ZoneGallop;
impl ZoneGallop {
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
}
