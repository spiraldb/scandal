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

/// With no predicates left, zones still participate in aggregate planning.
/// Lookups run only when an outstanding predicate needs evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum EvidenceUse {
    Prune,
    Descend,
    AggregatesOnly,
    Evaluate,
}

impl EvidenceUse {
    pub(in crate::scan) fn choose(
        rows: u64,
        available: bool,
        ordered: bool,
        residual: impl FnOnce() -> bool,
    ) -> Self {
        if rows == 0 && ordered {
            Self::Prune
        } else if !available || rows == 0 {
            Self::Descend
        } else if !residual() {
            Self::AggregatesOnly
        } else {
            Self::Evaluate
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
        let no_filter = || unreachable!("there are no zones to evaluate");
        assert_eq!(
            EvidenceUse::choose(0, true, true, no_filter),
            EvidenceUse::Prune
        );
        assert_eq!(
            EvidenceUse::choose(0, true, false, no_filter),
            EvidenceUse::Descend
        );
        assert_eq!(
            EvidenceUse::choose(8, false, true, no_filter),
            EvidenceUse::Descend
        );
        assert_eq!(
            EvidenceUse::choose(8, true, true, || false),
            EvidenceUse::AggregatesOnly
        );
        assert_eq!(
            EvidenceUse::choose(8, true, false, || true),
            EvidenceUse::Evaluate
        );
    }
}
