//! Physical ordinals are assigned before predicates, deletes and output ordering.
//! A child span maps those ordinals without renumbering survivors by rank.

use std::ops::Range;

use vortex_error::{VortexResult, vortex_bail};

use super::{Plan, RowSet};

/// Extent of a physical layout. An estimate, even zero, cannot locate a child.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowDomain {
    /// Physical row count and child boundaries are known.
    Exact(u64),
    /// At least one physical boundary still depends on deferred metadata.
    Estimated(u64),
}

impl Plan {
    /// An expansion may prune all rows. Otherwise the caller's ordinals
    /// must still address the same rows after the expansion.
    pub(crate) fn check_extent(&self, expected: u64) -> VortexResult<()> {
        match self.row_domain() {
            RowDomain::Exact(actual) if actual == 0 || actual == expected => Ok(()),
            domain => vortex_bail!(
                "position-dependent scan requires exact extent of {expected} rows, got {domain:?}"
            ),
        }
    }

    /// Resolve trust in the full domain, including concatenation boundaries.
    /// Use [`Self::estimated_physical_rows`] alone for costing to avoid visiting children.
    #[must_use]
    pub fn row_domain(&self) -> RowDomain {
        if self.has_exact_physical_rows() {
            RowDomain::Exact(self.estimated_physical_rows())
        } else {
            RowDomain::Estimated(self.estimated_physical_rows())
        }
    }
}

impl RowDomain {
    /// Count suitable for cost estimates only.
    #[must_use]
    pub const fn estimated_rows(self) -> u64 {
        match self {
            Self::Exact(rows) | Self::Estimated(rows) => rows,
        }
    }

    /// Count suitable for positional operations.
    #[must_use]
    pub const fn exact_rows(self) -> Option<u64> {
        match self {
            Self::Exact(rows) => Some(rows),
            Self::Estimated(_) => None,
        }
    }

    /// The whole layout in its own coordinates, once known.
    #[must_use]
    pub fn exact_row_span(self) -> Option<RowSpan> {
        self.exact_rows().map(|rows| RowSpan::new(0..rows))
    }
}

/// A contiguous child's physical positions in its parent. The child's local
/// coordinates always start at zero, even after multiple levels of slicing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RowSpan {
    start: u64,
    end: u64,
}

impl RowSpan {
    /// A backwards range denotes an empty span at its start.
    #[must_use]
    pub fn new(rows: Range<u64>) -> Self {
        Self {
            start: rows.start,
            end: rows.end.max(rows.start),
        }
    }

    /// Physical positions in the parent.
    #[must_use]
    pub const fn parent_row_range(self) -> Range<u64> {
        self.start..self.end
    }

    /// Physical extent before applying any selection.
    #[must_use]
    pub const fn row_count(self) -> u64 {
        self.end - self.start
    }

    /// Clip parent coordinates to this child and rebase them.
    #[must_use]
    pub fn range_to_local(self, rows: Range<u64>) -> Range<u64> {
        let local = |pos: u64| pos.clamp(self.start, self.end) - self.start;
        local(rows.start)..local(rows.end.max(rows.start))
    }

    /// Clip child coordinates to its extent and translate into its parent.
    #[must_use]
    pub fn range_to_parent(self, local: Range<u64>) -> Range<u64> {
        let parent = |pos: u64| self.start + pos.min(self.row_count());
        parent(local.start)..parent(local.end.max(local.start))
    }

    /// Reflect a child's position in a parent traversed in reverse order.
    /// Empty children retain their reflected boundary.
    #[must_use]
    pub fn reversed(self, total: u64) -> Self {
        Self {
            start: total.saturating_sub(self.end),
            end: total.saturating_sub(self.start),
        }
    }

    /// Restrict a parent selection (including positional deletes) to this child.
    #[must_use]
    pub fn selection_to_local(self, rows: &RowSet) -> RowSet {
        // The bounds of a padded bitmap may require scanning every unset
        // word before its first hit. Slice just the partition's words.
        if !matches!(rows, RowSet::Bitmap { .. })
            && let Some(bounds) = rows.bounds()
            && bounds.start >= self.start
            && bounds.end <= self.end
        {
            return rows.shifted_back(self.start);
        }
        rows.intersect_range(self.parent_row_range())
            .shifted_back(self.start)
    }

    /// Lift selected child ordinals into their parent, dropping out-of-range rows.
    #[must_use]
    pub fn selection_to_parent(self, local: &RowSet) -> RowSet {
        local
            .intersect(&RowSet::from_range(0..self.row_count()))
            .shifted_forward(self.start)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use roaring::RoaringTreemap;
    use vortex_mask::Mask;

    use super::{RowSet, RowSpan};

    #[test]
    fn contained_selections_share_storage_or_trim_only_the_padding() {
        let mut bitmap = RoaringTreemap::new();
        bitmap.insert_range(0..1 << 21);
        bitmap.insert(1 << 23);
        let shared = Arc::new(bitmap);
        let rows = RowSet::Roaring(Arc::clone(&shared));
        let local = RowSpan::new(0..1 << 24).selection_to_local(&rows);
        assert!(matches!(local, RowSet::Roaring(ref b) if Arc::ptr_eq(b, &shared)));

        let padded = RowSet::from_mask(10, Mask::from_indices(20, [6, 7, 9, 11]));
        let child = RowSpan::new(15..22);
        let local = child.selection_to_local(&padded);
        assert!(matches!(local, RowSet::Bitmap { base: 0, .. }));
        assert_eq!(local.to_runs_vec(), [1..3, 4..5, 6..7]);
        assert_eq!(child.selection_to_parent(&local), padded);
    }

    #[test]
    fn nested_slices_and_reverse_match_enumerated_physical_ordinals() {
        for base in [0, u64::MAX - 8] {
            let parent = RowSpan::new(base..base + 8);

            for start in 0..=8 {
                for end in start..=8 {
                    let window = start..end;
                    let child = RowSpan::new(parent.range_to_parent(window.clone()));
                    let expected: Vec<_> = parent
                        .parent_row_range()
                        .filter(|row| window.contains(&(row - base)))
                        .collect();
                    assert_eq!(child.parent_row_range().collect::<Vec<_>>(), expected);
                    assert_eq!(parent.range_to_local(child.parent_row_range()), window);
                    let reversed = RowSpan::new(window).reversed(8);
                    let reflected: Vec<_> = reversed
                        .parent_row_range()
                        .map(|i| base + (7 - i))
                        .collect();
                    assert_eq!(
                        reflected,
                        expected.iter().rev().copied().collect::<Vec<_>>()
                    );
                    for bits in 0..256_u64 {
                        let selected = |row: &u64| bits & (1 << (*row - base)) != 0;
                        let mask = RowSet::from_indices(
                            parent.parent_row_range().filter(selected).collect(),
                        );
                        let local = child.selection_to_local(&mask);
                        let lifted = child.selection_to_parent(&local);
                        let oracle: Vec<_> = expected.iter().copied().filter(selected).collect();
                        assert_eq!(
                            lifted
                                .to_runs_vec()
                                .into_iter()
                                .flatten()
                                .collect::<Vec<_>>(),
                            oracle
                        );
                        assert_eq!(
                            local
                                .to_runs_vec()
                                .into_iter()
                                .flatten()
                                .collect::<Vec<_>>(),
                            oracle
                                .iter()
                                .map(|row| row - (base + start))
                                .collect::<Vec<_>>()
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod properties;
