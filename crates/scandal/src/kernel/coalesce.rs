//! Physical read coalescing configuration (`CoalesceConfig`).

use std::ops::Range;

use smallvec::SmallVec;

/// Does the union of required members cover every optional byte?
/// A hint that bridges a gap between two required ranges still adds risk.
/// Only mixed, multi-member ranges need this check.
pub(crate) fn covered_by_demand(members: impl Iterator<Item = (Range<u64>, bool)>) -> bool {
    let mut spans: SmallVec<[_; 8]> = members.collect();
    spans.sort_unstable_by_key(|(span, required)| (span.start, !required));
    let mut covered_end = 0;
    let mut needed_end = 0;
    for (span, required) in spans {
        if span.start > covered_end && (needed_end > covered_end || !required) {
            return false;
        }
        if required {
            covered_end = covered_end.max(span.end);
        } else {
            needed_end = needed_end.max(span.end);
        }
    }
    covered_end >= needed_end
}

/// Byte-distance, total-span, and read-amplification bounds for physical read coalescing.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CoalesceConfig {
    /// Maximum empty byte gap between adjacent merged ranges.
    pub distance: u64,
    /// Maximum total byte span (`end - aligned_start`) of a single coalesced read.
    pub max_size: u64,
    /// Maximum empty byte gap bridged unconditionally regardless of member sizes.
    ///
    /// Gaps in `(unconditional_gap..=distance]` are bridged only when total bridged waste stays
    /// within useful member bytes (`new_span <= 2 * new_useful_bytes`), preventing sparse narrow
    /// projections (e.g. 2 of 16 Parquet columns) from amplifying S3 transfer by `> 2×` across
    /// unprojected columns while still coalescing dense multi-column scans and nearby page clusters.
    pub unconditional_gap: u64,
}

impl CoalesceConfig {
    /// Creates a `CoalesceConfig` with explicit `distance` and `max_size` (`unconditional_gap = distance`).
    #[must_use]
    pub const fn new(distance: u64, max_size: u64) -> Self {
        Self {
            distance,
            max_size,
            unconditional_gap: distance,
        }
    }

    /// Overrides [`Self::unconditional_gap`] (clamped to `self.distance`).
    #[must_use]
    pub const fn with_unconditional_gap(mut self, unconditional_gap: u64) -> Self {
        self.unconditional_gap = if unconditional_gap < self.distance {
            unconditional_gap
        } else {
            self.distance
        };
        self
    }

    /// Preset for in-memory / `mmap` (`distance = 0`, `max_size = 64 KiB`).
    #[must_use]
    pub const fn in_memory() -> Self {
        Self::new(0, 64 * 1024)
    }

    /// Preset for random / point-probe drivers (`distance = 32 KiB`, `max_size = 2 MiB`):
    /// merges adjacent pages within a localized hit cluster without bridging across skipped cold zones!
    #[must_use]
    pub const fn point_probe() -> Self {
        Self::new(32 * 1024, 2 << 20)
    }

    /// Preset for local NVMe SSD (`distance = 16 KiB`, `max_size = 2 MiB`,
    /// `unconditional_gap = 4 KiB` with per-gap read-amplification guard).
    #[must_use]
    pub const fn nvme() -> Self {
        Self::new(16 * 1024, 2 << 20).with_unconditional_gap(4 * 1024)
    }

    /// Preset for high-TTFB cloud object stores (`distance = 1 MiB`, `max_size = 16 MiB`,
    /// `unconditional_gap = 128 KiB` with `<= 2×` read-amplification guard above `128 KiB`).
    #[must_use]
    pub const fn object_store() -> Self {
        Self::new(1 << 20, 16 << 20).with_unconditional_gap(128 * 1024)
    }

    /// Alias matching `object_store()` for callers naming it `object_storage()`.
    #[must_use]
    pub const fn object_storage() -> Self {
        Self::object_store()
    }
}

#[cfg(test)]
mod tests {
    use super::covered_by_demand;

    #[test]
    fn mixed_membership_matches_individual_bytes() {
        let ranges: Vec<_> = (0..6)
            .flat_map(|start| (start + 1..=6).map(move |end| start..end))
            .collect();
        for left in &ranges {
            for right in &ranges {
                for hint in &ranges {
                    let expected = hint
                        .clone()
                        .all(|pos| left.contains(&pos) || right.contains(&pos));
                    let members = [
                        (hint.clone(), false),
                        (left.clone(), true),
                        (right.clone(), true),
                    ];
                    assert_eq!(covered_by_demand(members.into_iter()), expected);
                }
            }
        }
    }
}
