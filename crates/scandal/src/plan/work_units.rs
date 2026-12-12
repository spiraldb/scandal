//! How much parallel work a plan offers a scan before the scan expands anything, so a host can
//! size its workers without walking the plan itself.

use super::{Plan, RowSequence};

impl Plan {
    /// Upper bound on the work units a scan of this plan can hand out before expanding any
    /// node, looking through index and delete wrappers so a pruned scan does not look like one
    /// unit: a sequence's partitions, one for an unexpanded node, none for an
    /// empty plan.
    #[must_use]
    pub fn work_units(&self) -> usize {
        match self {
            Self::RowSequence(seq) => seq.region_count(),
            Self::Indexed { data, .. } | Self::Deleted { data, .. } => data.work_units(),
            Self::Empty { .. } => 0,
            Self::Lazy(_) => 1,
            Self::Struct { .. }
            | Self::List { .. }
            | Self::Dict { .. }
            | Self::Nested(_)
            | Self::Leaf(_) => usize::from(self.row_count() > 0),
        }
    }

    /// Whether some node of the plan is unexpanded, so the scan only learns its final work
    /// units once it expands it.
    #[must_use]
    pub fn has_lazy_nodes(&self) -> bool {
        match self {
            Self::Lazy(_) => true,
            Self::Indexed { data, .. } | Self::Deleted { data, .. } => data.has_lazy_nodes(),
            Self::RowSequence(RowSequence::Stored(children)) => children.has_lazy_nodes(),
            // A partition can expose more work without opening another file.
            // For example a Parquet row group can split into page windows.
            Self::RowSequence(RowSequence::OnDemand(_)) => true,
            Self::Struct { .. }
            | Self::List { .. }
            | Self::Dict { .. }
            | Self::Nested(_)
            | Self::Leaf(_)
            | Self::Empty { .. } => false,
        }
    }

    /// Whether a scan places the plan's pieces straight on its frontier, with no root piece to
    /// scout first.
    #[must_use]
    pub fn starts_fanned_out(&self) -> bool {
        match self {
            Self::RowSequence(seq) => seq.region_count() > 1,
            _ => false,
        }
    }
}
