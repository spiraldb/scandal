//! Decisions made at a physical boundary, before materializing a child or starting I/O.

use crate::plan::{PreloadedDeletes, RowSet};

/// Scope an already available selection to the rows still owned by this expansion.
/// A deferred mask must be fetched even when no filter remains.
pub(in crate::scan) enum DeleteAction {
    Keep(RowSet),
    Fetch,
}

impl DeleteAction {
    pub(in crate::scan) fn choose(mask: PreloadedDeletes<'_>, live: &RowSet) -> Self {
        match mask {
            PreloadedDeletes::Included(keep) => Self::Keep(keep.intersect(live)),
            PreloadedDeletes::Excluded(remove) => Self::Keep(live.difference(remove)),
            PreloadedDeletes::Lazy => Self::Fetch,
        }
    }
}

/// With no predicates left, indexed nodes still participate in aggregate folding.
/// Missing zone metadata instead passes the child through unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum ZoneDemand {
    Prune,
    Descend,
    FoldOnly,
    Evaluate,
}

impl ZoneDemand {
    pub(in crate::scan) fn choose(
        rows: u64,
        zones: usize,
        ordered: bool,
        residual: impl FnOnce() -> bool,
    ) -> Self {
        if rows == 0 && ordered {
            Self::Prune
        } else if zones == 0 || rows == 0 {
            Self::Descend
        } else if !residual() {
            Self::FoldOnly
        } else {
            Self::Evaluate
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DeleteAction, ZoneDemand};
    use crate::plan::{PreloadedDeletes, RowSet};

    #[test]
    fn preloaded_masks_cannot_restore_rows_removed_by_an_ancestor() {
        let live = RowSet::from_range(3..8);
        let keep = RowSet::from_range(0..5);
        let remove = RowSet::from_range(5..10);
        for mask in [
            PreloadedDeletes::Included(&keep),
            PreloadedDeletes::Excluded(&remove),
        ] {
            let DeleteAction::Keep(rows) = DeleteAction::choose(mask, &live) else {
                panic!("preloaded mask scheduled an unnecessary read");
            };
            assert_eq!(rows, RowSet::from_range(3..5));
        }
        assert!(matches!(
            DeleteAction::choose(PreloadedDeletes::Lazy, &live),
            DeleteAction::Fetch
        ));
    }

    #[test]
    fn zone_demand_checks_scope_before_binding() {
        let no_filter = || unreachable!("there are no zones to evaluate");
        assert_eq!(ZoneDemand::choose(0, 1, true, no_filter), ZoneDemand::Prune);
        assert_eq!(
            ZoneDemand::choose(0, 1, false, no_filter),
            ZoneDemand::Descend
        );
        assert_eq!(
            ZoneDemand::choose(8, 0, true, no_filter),
            ZoneDemand::Descend
        );
        assert_eq!(
            ZoneDemand::choose(8, 1, true, || false),
            ZoneDemand::FoldOnly
        );
        assert_eq!(
            ZoneDemand::choose(8, 1, false, || true),
            ZoneDemand::Evaluate
        );
    }
}
