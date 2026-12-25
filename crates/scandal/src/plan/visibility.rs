//! Positive proofs over physical rows. Failure to prove visibility is
//! inconclusive and must leave the ordinary decoding path available.

#[cfg(feature = "merge")]
use std::ops::Range;

use super::{PartitionSequence, Plan};
#[cfg(feature = "merge")]
use super::{PreloadedDeletes, RowRestriction, RowSpan, RowVisibility};

impl Plan {
    /// Cheap whole-input certificate, cached at stored partition boundaries.
    /// This says nothing about predicates, ordering or column identity.
    #[must_use]
    pub fn proves_all_rows_visible(&self) -> bool {
        match self {
            Self::Visibility { .. } => false,
            Self::Lazy(node) => {
                node.proves_all_rows_visible() && node.row_domain().exact_rows().is_some()
            }
            Self::Concat(PartitionSequence::OnDemand(source)) => source.proves_all_rows_visible(),
            Self::Zoned { data, .. } | Self::Indexed { data, .. } => data.proves_all_rows_visible(),
            Self::Concat(PartitionSequence::Stored(children)) => children.proves_all_rows_visible(),
            Self::Struct { .. }
            | Self::Dict { .. }
            | Self::List { .. }
            | Self::AsyncLeaf(_)
            | Self::Leaf(_)
            | Self::Empty { .. } => true,
        }
    }

    /// Prove visibility for a physical reference without opening children.
    /// A single shared budget limits nested fanout. Exhaustion, unknown
    /// positions or nonresident deletes all decline the shortcut.
    #[cfg(feature = "merge")]
    pub(crate) fn proves_visible_range(&self, rows: Range<u64>) -> bool {
        const MAX_NODES: usize = 64;
        let Some(count) = self.row_domain().exact_rows() else {
            return false;
        };
        let mut remaining = MAX_NODES;
        rows.start <= rows.end && rows.end <= count && self.visible_in(rows, count, &mut remaining)
    }

    #[cfg(feature = "merge")]
    fn visible_in(&self, rows: Range<u64>, count: u64, remaining: &mut usize) -> bool {
        if *remaining == 0 {
            return false;
        }
        *remaining -= 1;
        if rows.is_empty() {
            return true;
        }
        match self {
            Self::Concat(PartitionSequence::Stored(children))
                if !children.proves_all_rows_visible() =>
            {
                let mut row = rows.start;
                while row < rows.end {
                    // Seek past arbitrary runs of zero-length partitions.
                    let Some((index, range)) = children.locate(row) else {
                        return false;
                    };
                    let child = &children[index];
                    let span = RowSpan::new(range.clone());
                    if child.dtype() != children.dtype()
                        || !child.visible_in(
                            span.range_to_local(rows.clone()),
                            span.row_count(),
                            remaining,
                        )
                    {
                        return false;
                    }
                    row = range.end;
                }
                true
            }
            Self::Zoned { data, .. } | Self::Indexed { data, .. } => {
                data.visible_in(rows, count, remaining)
            }
            Self::Visibility {
                data,
                visibility: RowVisibility::Preloaded(restriction),
            } => {
                let (RowRestriction::Include(mask) | RowRestriction::Exclude(mask)) = restriction;
                if mask.bounds().is_some_and(|bounds| bounds.end > count) {
                    return false;
                }
                let visible = match restriction {
                    RowRestriction::Include(keep) => keep.covers_range(rows.clone()),
                    RowRestriction::Exclude(deleted) => !deleted.overlaps_range(rows.clone()),
                };
                visible && data.visible_in(rows, count, remaining)
            }
            Self::Visibility {
                data,
                visibility: RowVisibility::Deferred(deletes),
            } => {
                let visible = match deletes.preloaded() {
                    PreloadedDeletes::Excluded(mask) => !mask.overlaps_range(rows.clone()),
                    PreloadedDeletes::Included(keep) => keep.covers_range(rows.clone()),
                    PreloadedDeletes::Lazy => false,
                };
                visible && data.visible_in(rows, count, remaining)
            }
            _ => self.proves_all_rows_visible(),
        }
    }
}

#[cfg(all(test, feature = "merge"))]
mod tests {
    use super::*;
    use crate::plan::{RowIdLeaf, RowSet};
    use std::sync::Arc;

    #[test]
    fn range_proofs_are_local_and_share_a_traversal_budget() {
        let leaf = RowIdLeaf::new(0, 3).into_plan();
        let selected = Arc::new(Plan::selected(
            leaf.clone(),
            RowRestriction::Include(RowSet::from_range(0..2)),
        ));
        let empty = Arc::new(Plan::Empty {
            dtype: leaf.dtype().clone(),
        });
        let mut children = vec![leaf.clone()];
        children.extend(vec![empty; 100]);
        children.push(selected);
        let nested = Plan::from_partitions(leaf.dtype().clone(), children);
        assert!(!nested.proves_all_rows_visible());
        for start in 0..=6 {
            for end in start..=6 {
                assert_eq!(
                    nested.proves_visible_range(start..end),
                    !(start..end).contains(&5)
                );
            }
        }
        let all = Arc::new(Plan::selected(
            leaf.clone(),
            RowRestriction::Exclude(RowSet::empty()),
        ));
        let wide = Plan::from_partitions(leaf.dtype().clone(), vec![all; 100]);
        assert!(!wide.proves_visible_range(0..300));
        assert!(wide.proves_visible_range(297..300));
    }
}
