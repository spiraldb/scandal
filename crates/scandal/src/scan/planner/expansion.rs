//! Decisions made at a physical boundary, before materializing a child or starting I/O.

use crate::plan::{ConjunctSatisfaction, EvidenceCost, PreloadedDeletes, RowSet};

/// A sequence can reuse its format binding only in the original row and predicate scope.
/// Even partial proofs must reach the child, although they cannot drop a whole filter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum ChildQuery {
    Inherit,
    Rebind { restricted: bool },
}

impl ChildQuery {
    pub(in crate::scan) fn choose(
        proofs: &[ConjunctSatisfaction],
        restricted: bool,
        dynamic: impl FnOnce() -> bool,
    ) -> Self {
        if restricted || proofs.iter().any(|proof| !proof.is_none()) || dynamic() {
            Self::Rebind { restricted }
        } else {
            Self::Inherit
        }
    }
}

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
    TryInline,
    Fetch { estimated_bytes: usize },
}

impl ZoneDemand {
    pub(in crate::scan) fn choose(
        rows: u64,
        zones: usize,
        ordered: bool,
        residual: impl FnOnce() -> bool,
        cost: impl FnOnce() -> EvidenceCost,
    ) -> Self {
        if rows == 0 && ordered {
            Self::Prune
        } else if zones == 0 || rows == 0 {
            Self::Descend
        } else if !residual() {
            Self::FoldOnly
        } else {
            match cost() {
                EvidenceCost::InMemory => Self::TryInline,
                EvidenceCost::IoIndex { estimated_bytes } => Self::Fetch { estimated_bytes },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ChildQuery, DeleteAction, ZoneDemand};
    use crate::plan::{ConjunctSatisfaction, EvidenceCost, PreloadedDeletes, RowSet};

    #[test]
    fn child_binding_preserves_row_restrictions_and_partial_proofs() {
        let none = [ConjunctSatisfaction::None];
        let partial = [ConjunctSatisfaction::Partial(RowSet::from_range(1..3))];
        for (proofs, dynamic, restricted, expected) in [
            (&none, false, false, ChildQuery::Inherit),
            (&none, true, false, ChildQuery::Rebind { restricted: false }),
            (
                &partial,
                false,
                false,
                ChildQuery::Rebind { restricted: false },
            ),
            (
                &partial,
                true,
                true,
                ChildQuery::Rebind { restricted: true },
            ),
            (&none, false, true, ChildQuery::Rebind { restricted: true }),
        ] {
            assert_eq!(ChildQuery::choose(proofs, restricted, || dynamic), expected);
        }
    }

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
    fn zone_demand_checks_scope_before_cost() {
        let no_cost = || unreachable!("unneeded evidence must not be priced");
        let no_filter = || unreachable!("there are no zones to evaluate");
        assert_eq!(
            ZoneDemand::choose(0, 1, true, no_filter, no_cost),
            ZoneDemand::Prune
        );
        assert_eq!(
            ZoneDemand::choose(0, 1, false, no_filter, no_cost),
            ZoneDemand::Descend
        );
        assert_eq!(
            ZoneDemand::choose(8, 0, true, no_filter, no_cost),
            ZoneDemand::Descend
        );
        assert_eq!(
            ZoneDemand::choose(8, 1, true, || false, no_cost),
            ZoneDemand::FoldOnly
        );
        assert_eq!(
            ZoneDemand::choose(8, 1, false, || true, || EvidenceCost::InMemory),
            ZoneDemand::TryInline
        );
        assert_eq!(
            ZoneDemand::choose(
                8,
                1,
                true,
                || true,
                || EvidenceCost::IoIndex { estimated_bytes: 7 }
            ),
            ZoneDemand::Fetch { estimated_bytes: 7 }
        );
    }
}
