//! Only an unbroken chain of physical spans can place a row in the root.
//! Local positions still support file evidence after an unplaced directory.

use crate::plan::{Plan, RowDomain, RowSpan};
use std::ops::Range;
use vortex_error::{VortexResult, vortex_bail};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum Placement {
    #[default]
    Pending,
    ReversePending,
    Local(RowSpan),
    Root {
        span: RowSpan,
        reverse: Option<RowSpan>,
    },
}

impl Placement {
    pub(crate) fn root(start: u64, domain: RowDomain, reverse: bool) -> Self {
        let Some(count) = domain.exact_count() else {
            return if reverse {
                Self::ReversePending
            } else {
                Self::Pending
            };
        };
        let span = RowSpan::new(start..start.saturating_add(count));
        Self::Root {
            span,
            reverse: reverse.then_some(span),
        }
    }

    pub(crate) fn count(self) -> Option<u64> {
        match self {
            Self::Pending | Self::ReversePending => None,
            Self::Root { span, .. } | Self::Local(span) => Some(span.row_count()),
        }
    }

    pub(crate) fn physical(self) -> Range<u64> {
        match self {
            Self::Pending | Self::ReversePending => 0..0,
            Self::Root { span, .. } | Self::Local(span) => span.rows(),
        }
    }

    pub(crate) fn delivery(self) -> Range<u64> {
        if let Self::Root {
            span,
            reverse: Some(root),
        } = self
        {
            let local = RowSpan::new(root.to_local(span.rows()));
            return root.to_parent(local.reversed(root.row_count()).rows());
        }
        self.physical()
    }

    pub(super) fn reversed(self) -> bool {
        matches!(
            self,
            Self::ReversePending
                | Self::Root {
                    reverse: Some(_),
                    ..
                }
        )
    }

    pub(super) fn child(self, local: Option<RowSpan>) -> VortexResult<Self> {
        let Some(local) = local else {
            return Ok(Self::Pending);
        };
        let parent = match self {
            Self::Pending | Self::ReversePending => vortex_bail!("partition has no placed parent"),
            Self::Root { span, .. } | Self::Local(span) => span,
        };
        if local.rows().end > parent.row_count() {
            vortex_bail!("partition exceeds the physical row address space");
        }
        let span = RowSpan::new(parent.to_parent(local.rows()));
        Ok(match self {
            Self::Root { reverse, .. } => Self::Root { span, reverse },
            _ => Self::Local(span),
        })
    }

    /// Query-independent discovery cannot retire rows. A descriptor can
    /// inherit a stronger extent from the directory's validated seams.
    pub(crate) fn check_discovery(self, descriptor: &Plan, opened: &Plan) -> VortexResult<()> {
        let expected = self
            .count()
            .or_else(|| descriptor.row_domain().exact_count());
        if let Some(expected) = expected
            && let Some(actual) = opened.row_domain().exact_count()
            && actual != expected
        {
            vortex_bail!("discovery changed physical extent from {expected} to {actual}");
        }
        Ok(())
    }

    /// A pruned child retires its original span. A compacting expansion
    /// without positional demand may instead start a new local domain.
    pub(crate) fn resolve(&mut self, plan: &Plan, required: bool) -> VortexResult<()> {
        let count = plan.row_domain().exact_count();
        if count.is_none() && self.count().is_some() {
            // Transparent wrappers cannot weaken an exact directory span.
            let mut descriptor = plan;
            while let Plan::Indexed { data, .. } | Plan::Deleted { data, .. } = descriptor {
                descriptor = data.as_ref();
            }
            if matches!(descriptor,Plan::Lazy(node) if node.discovery().is_some()) {
                return Ok(());
            }
        }
        if count == Some(0) {
            return Ok(());
        }
        if let Self::Root { span, .. } | Self::Local(span) = *self {
            if required {
                return plan.check_extent(span.row_count());
            }
            if count == Some(span.row_count()) {
                return Ok(());
            }
        } else if required {
            vortex_bail!("position-dependent scan requires an exact physical placement");
        }
        *self = count.map_or(Self::Pending, |n| Self::Local(RowSpan::new(0..n)));
        Ok(())
    }
}
