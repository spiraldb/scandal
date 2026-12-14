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
        mask.visible(live).map_or(Self::Fetch, Self::Keep)
    }
}

/// Aggregation, ranking and dynamic rechecks can still need a partition
/// after all current predicates have been satisfied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum EvidenceUse {
    Descend,
    PartitionOnly,
    Evaluate,
}

impl EvidenceUse {
    pub(in crate::scan) fn choose(
        rows: Option<u64>,
        needs_partition: bool,
        residual: impl FnOnce() -> bool,
    ) -> Self {
        if matches!(rows, None | Some(0)) {
            Self::Descend
        } else if residual() {
            Self::Evaluate
        } else if needs_partition {
            Self::PartitionOnly
        } else {
            Self::Descend
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DeleteAction, EvidenceUse};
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
        for rows in [None, Some(0)] {
            assert_eq!(
                EvidenceUse::choose(rows, true, || unreachable!()),
                EvidenceUse::Descend
            );
        }
        assert_eq!(
            EvidenceUse::choose(Some(8), false, || false),
            EvidenceUse::Descend
        );
        assert_eq!(
            EvidenceUse::choose(Some(8), true, || false),
            EvidenceUse::PartitionOnly
        );
        assert_eq!(
            EvidenceUse::choose(Some(8), false, || true),
            EvidenceUse::Evaluate
        );
    }
}
