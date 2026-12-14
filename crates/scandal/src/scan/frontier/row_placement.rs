//! Only an unbroken chain of physical spans can place a row in the root.
//! Local positions still support file evidence after an unplaced directory.

use crate::plan::{Plan, RowDomain, RowSpan};
use std::ops::Range;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum RowPlacement {
    #[default]
    Pending,
    ReversePending,
    Local(RowSpan),
    Root {
        physical_span: RowSpan,
        reverse_root_span: Option<RowSpan>,
    },
}

impl RowPlacement {
    pub(crate) fn root(start: u64, domain: RowDomain, reverse: bool) -> Self {
        let Some(count) = domain.exact_rows() else {
            return if reverse {
                Self::ReversePending
            } else {
                Self::Pending
            };
        };
        let physical_span = RowSpan::new(start..start.saturating_add(count));
        Self::Root {
            physical_span,
            reverse_root_span: reverse.then_some(physical_span),
        }
    }

    fn placed_span(self) -> Option<RowSpan> {
        match self {
            Self::Pending | Self::ReversePending => None,
            Self::Root { physical_span, .. } => Some(physical_span),
            Self::Local(local_span) => Some(local_span),
        }
    }

    pub(crate) fn exact_physical_rows(self) -> Option<u64> {
        self.placed_span().map(RowSpan::row_count)
    }

    /// Local or root coordinates. Only a Root placement can bind a root index.
    pub(crate) fn physical_row_range(self) -> Option<Range<u64>> {
        self.placed_span().map(RowSpan::parent_row_range)
    }

    pub(crate) fn delivery_row_range(self) -> Option<Range<u64>> {
        let physical = self.physical_row_range()?;
        if let Self::Root {
            reverse_root_span: Some(root),
            ..
        } = self
        {
            let local_span = RowSpan::new(root.range_to_local(physical));
            return Some(
                root.range_to_parent(local_span.reversed(root.row_count()).parent_row_range()),
            );
        }
        Some(physical)
    }

    pub(crate) fn require_delivery_row_range(self) -> VortexResult<Range<u64>> {
        self.delivery_row_range()
            .ok_or_else(|| vortex_err!("delivery requires a placed row span"))
    }

    pub(crate) fn require_physical_row_range(self) -> VortexResult<Range<u64>> {
        self.physical_row_range()
            .ok_or_else(|| vortex_err!("physical positions are still unknown"))
    }

    pub(super) fn reversed(self) -> bool {
        matches!(
            self,
            Self::ReversePending
                | Self::Root {
                    reverse_root_span: Some(_),
                    ..
                }
        )
    }

    pub(super) fn child(self, local: Option<RowSpan>) -> VortexResult<Self> {
        let Some(local) = local else {
            return Ok(Self::Pending);
        };
        let parent = self
            .placed_span()
            .ok_or_else(|| vortex_err!("partition has no placed parent"))?;
        if local.parent_row_range().end > parent.row_count() {
            vortex_bail!("partition exceeds the physical row address space");
        }
        let physical_span = RowSpan::new(parent.range_to_parent(local.parent_row_range()));
        Ok(match self {
            Self::Root {
                reverse_root_span, ..
            } => Self::Root {
                physical_span,
                reverse_root_span,
            },
            _ => Self::Local(physical_span),
        })
    }

    /// Request-independent discovery cannot retire rows. A descriptor can
    /// inherit a stronger extent from the directory's validated seams.
    pub(crate) fn check_discovery(self, descriptor: &Plan, opened: RowDomain) -> VortexResult<()> {
        let expected = self
            .exact_physical_rows()
            .or_else(|| descriptor.row_domain().exact_rows());
        if let Some(expected) = expected
            && let Some(actual) = opened.exact_rows()
            && actual != expected
        {
            vortex_bail!("discovery changed physical extent from {expected} to {actual}");
        }
        Ok(())
    }

    /// A pruned child retires its original span. A compacting expansion
    /// without positional demand may instead start a new local domain.
    pub(crate) fn resolve(
        &mut self,
        plan: &Plan,
        domain: RowDomain,
        required: bool,
    ) -> VortexResult<()> {
        let count = domain.exact_rows();
        // A schema projection or window may hide the raw metadata operation.
        // An exact parent still places the lazy child until expansion supplies
        // its own extent. Never manufacture positions for a directory with
        // unknown internal seams.
        if count.is_none()
            && self.exact_physical_rows().is_some()
            && plan.expansion_scope().is_some()
        {
            return Ok(());
        }
        if count == Some(0) {
            // A known seam survives pruning. Without one, only the empty
            // local result is known, never a position in the root.
            if self.placed_span().is_none() {
                *self = Self::Local(RowSpan::new(0..0));
            }
            return Ok(());
        }
        if let Some(physical_span) = self.placed_span() {
            if required {
                return domain.check_extent(physical_span.row_count());
            }
            if count == Some(physical_span.row_count()) {
                return Ok(());
            }
        } else if required {
            vortex_bail!("position-dependent scan requires an exact physical placement");
        }
        *self = count.map_or(Self::Pending, |n| Self::Local(RowSpan::new(0..n)));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::RowIdLeaf;

    #[test]
    fn reverse_reflection_preserves_seams_through_pruning_and_compaction() -> VortexResult<()> {
        let root = RowPlacement::root(40, RowDomain::Exact(100), true);
        let parent = root.child(Some(RowSpan::new(10..60)))?;
        let mut child = parent.child(Some(RowSpan::new(10..20)))?;
        assert_eq!(child.physical_row_range(), Some(60..70));
        assert_eq!(child.delivery_row_range(), Some(110..120));

        let compacted = RowIdLeaf::new(0, 2).into_plan();
        let empty = Plan::Empty {
            dtype: compacted.dtype().clone(),
        };
        child.resolve(&empty, empty.row_domain(), true)?;
        assert_eq!(child.delivery_row_range(), Some(110..120));
        assert!(
            child
                .resolve(&compacted, compacted.row_domain(), true)
                .is_err()
        );
        child.resolve(&compacted, compacted.row_domain(), false)?;
        assert!(matches!(child, RowPlacement::Local(_)));
        assert_eq!(child.physical_row_range(), Some(0..2));
        assert_eq!(child.delivery_row_range(), Some(0..2));

        for reverse in [false, true] {
            let mut pending = RowPlacement::root(40, RowDomain::Estimated(0), reverse);
            assert_eq!(pending.physical_row_range(), None);
            assert_eq!(pending.delivery_row_range(), None);
            assert!(
                pending
                    .resolve(&compacted, compacted.row_domain(), true)
                    .is_err()
            );
            pending.resolve(&empty, empty.row_domain(), false)?;
            assert!(matches!(pending, RowPlacement::Local(_)));
            assert_eq!(pending.physical_row_range(), Some(0..0));
            assert_eq!(pending.delivery_row_range(), Some(0..0));
        }
        Ok(())
    }
}
