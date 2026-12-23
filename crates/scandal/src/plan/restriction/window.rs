//! Normalize file-relative selections after clipping to the active window.

use std::ops::Range;

use roaring::RoaringTreemap;

use super::{RowRestriction, RowSet};

/// Whether the supplied physical ordinals identify candidates or exclusions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SelectionPolarity {
    Include,
    Exclude,
}

impl SelectionPolarity {
    fn restrict(self, rows: RowSet) -> RowRestriction {
        match self {
            Self::Include => RowRestriction::Include(rows),
            Self::Exclude => RowRestriction::Exclude(rows),
        }
    }
}

/// Query candidates in the local physical positions of a window.
#[derive(Debug, PartialEq, Eq)]
pub enum WindowSelection {
    All,
    Empty,
    Restricted(RowRestriction),
}

impl WindowSelection {
    #[must_use]
    pub const fn is_all(&self) -> bool {
        matches!(self, Self::All)
    }

    /// Select every row, accounting for empty windows.
    #[must_use]
    pub fn all(window: &Range<u64>) -> Self {
        if window.is_empty() {
            Self::Empty
        } else {
            Self::All
        }
    }

    /// Clip file ordinals and apply their polarity in window-local coordinates.
    ///
    /// `indices` must be strictly increasing. The caller must establish this
    /// once so full or contiguous windows need only two binary searches.
    #[must_use]
    pub fn from_strictly_sorted_indices(
        indices: &[u64],
        window: &Range<u64>,
        polarity: SelectionPolarity,
    ) -> Self {
        polarity
            .restrict(RowSet::strictly_sorted_window(indices, window))
            .normalize(window)
    }

    /// Clip a file-wide bitmap without materializing its complement.
    #[must_use]
    pub fn from_roaring(
        rows: &RoaringTreemap,
        window: &Range<u64>,
        polarity: SelectionPolarity,
    ) -> Self {
        polarity
            .restrict(RowSet::roaring_window(rows, window))
            .normalize(window)
    }
}

impl RowRestriction {
    fn normalize(self, window: &Range<u64>) -> WindowSelection {
        let len = window.end.saturating_sub(window.start);
        let selected = match &self {
            Self::Include(rows) => rows.len(),
            Self::Exclude(rows) => len - rows.len(),
        };
        if selected == 0 {
            WindowSelection::Empty
        } else if selected == len {
            WindowSelection::All
        } else {
            WindowSelection::Restricted(self)
        }
    }
}

#[cfg(test)]
mod tests {
    use roaring::RoaringTreemap;
    use vortex_error::VortexResult;

    use super::{RowRestriction, RowSet, SelectionPolarity, WindowSelection};

    #[test]
    fn local_selection_matches_physical_membership() -> VortexResult<()> {
        for base in [0, (1 << 32) - 501, u64::MAX - 1000] {
            for density in [0, 1, 500, 999, 1000] {
                let indices: Vec<_> = (0..=1000)
                    .filter(|i| i * 7919 % 1000 < density)
                    .map(|i| base + i)
                    .collect();
                let rows: RoaringTreemap = indices.iter().copied().collect();
                for window in [base..base + 1000, base + 17..base + 831, base..base] {
                    let len = window.end - window.start;
                    for (exclude, restrict) in [
                        (false, SelectionPolarity::Include),
                        (true, SelectionPolarity::Exclude),
                    ] {
                        let expected = RowSet::from_indices(
                            (0..len)
                                .filter(|i| indices.contains(&(window.start + i)) != exclude)
                                .collect(),
                        )?;
                        for actual in [
                            WindowSelection::from_strictly_sorted_indices(
                                &indices, &window, restrict,
                            ),
                            WindowSelection::from_roaring(&rows, &window, restrict),
                        ] {
                            if expected.is_empty() {
                                assert_eq!(actual, WindowSelection::Empty);
                            } else if expected.len() == len {
                                assert_eq!(actual, WindowSelection::All);
                            } else {
                                let WindowSelection::Restricted(rule) = actual else {
                                    unreachable!("partial selection")
                                };
                                assert_eq!(rule.apply(&RowSet::from_range(0..len)), expected);
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn sparse_windows_keep_only_local_ordinals_across_large_gaps() {
        let window = 100..u64::MAX;
        let indices = [1, 100, 103, u64::MAX - 1, u64::MAX];
        let rows = indices.into_iter().collect();
        for actual in [
            WindowSelection::from_strictly_sorted_indices(
                &indices,
                &window,
                SelectionPolarity::Exclude,
            ),
            WindowSelection::from_roaring(&rows, &window, SelectionPolarity::Exclude),
        ] {
            let WindowSelection::Restricted(RowRestriction::Exclude(local)) = actual else {
                unreachable!("partial exclusion")
            };
            assert!(matches!(
                local.repr(),
                crate::kernel::row_set::RowSetRepr::Indices(rows) if rows.len() == 3
            ));
            assert!(local.contains(0) && local.contains(3) && local.contains(u64::MAX - 101));
        }
    }
}
