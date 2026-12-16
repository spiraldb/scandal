use std::ops::Range;
use std::sync::Arc;

/// Seek granularity supported by a `LeafNode`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SeekGranularity {
    Row,
    RowGroup,
}

/// Relative cost of splitting inside an unaligned interior boundary of a leaf or field source.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum SplitCost {
    #[default]
    Cheap,
    Moderate,
    Expensive,
}

/// Format-supplied split alignment and cost hints used by [`crate::split::Splitter`] to snap
/// sub-slices onto natural page, block, or vector boundaries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SplitAdvice {
    pub interior_cost: SplitCost,
    pub alignment_rows: u64,
    pub preferred_cuts: Arc<[u64]>,
    pub estimated_bytes: u64,
}

impl SplitAdvice {
    /// Snaps `target` strictly inside `bounds` (`cut > bounds.start && cut < bounds.end`) to
    /// the nearest cut in `preferred_cuts` within `max_drift`, or if `preferred_cuts` is empty
    /// and `alignment_rows > 0`, to the nearest multiple of `alignment_rows` within `max_drift`
    /// strictly inside `bounds`.
    #[must_use]
    pub fn snap_cut(&self, target: u64, bounds: Range<u64>, max_drift: u64) -> Option<u64> {
        if bounds.start >= bounds.end || bounds.end - bounds.start < 2 {
            return None;
        }
        if !self.preferred_cuts.is_empty() {
            return self
                .preferred_cuts
                .iter()
                .copied()
                .filter(|&c| c > bounds.start && c < bounds.end && c.abs_diff(target) <= max_drift)
                .min_by_key(|&c| (c.abs_diff(target), c));
        }
        if self.alignment_rows == 0 {
            return None;
        }
        let a = self.alignment_rows;
        let q = target / a;
        let down = q.checked_mul(a);
        let up = q.checked_add(1).and_then(|k| k.checked_mul(a));
        let first_in = (bounds.start / a)
            .checked_add(1)
            .and_then(|k| k.checked_mul(a));
        let last_in = ((bounds.end - 1) / a).checked_mul(a);
        [down, up, first_in, last_in]
            .into_iter()
            .flatten()
            .filter(|&c| c > bounds.start && c < bounds.end && c.abs_diff(target) <= max_drift)
            .min_by_key(|&c| (c.abs_diff(target), c))
    }

    /// Selects the highest-priority anchor advice by `(interior_cost, estimated_bytes)`.
    #[must_use]
    pub fn choose_anchor(candidates: impl IntoIterator<Item = Self>) -> Option<Self> {
        candidates
            .into_iter()
            .max_by_key(|c| (c.interior_cost, c.estimated_bytes))
    }
}
