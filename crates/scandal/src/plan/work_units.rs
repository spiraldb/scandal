//! How much parallel work a plan offers a scan before the scan expands anything, so a host can
//! size its workers without walking the plan itself.

use super::{PartitionSequence, Plan};

impl Plan {
    /// Upper bound on the work units a scan of this plan can hand out before expanding any
    /// node, looking through metadata, index and delete wrappers so a pruned scan does not look like one
    /// unit: a sequence's partitions, one for an unexpanded node, none for an
    /// empty plan.
    #[must_use]
    pub fn work_units(&self) -> usize {
        match self {
            Self::Concat(seq) => seq.partition_count(),
            Self::WithFileMetadata { data, .. }
            | Self::Zoned { data, .. }
            | Self::Indexed { data, .. }
            | Self::Selected { data, .. }
            | Self::Deleted { data, .. } => data.work_units(),
            Self::Empty { .. } => 0,
            Self::Lazy(_) => 1,
            Self::Struct { .. }
            | Self::List { .. }
            | Self::Dict { .. }
            | Self::Nested(_)
            | Self::Leaf(_) => usize::from(self.estimated_physical_rows() > 0),
        }
    }

    /// Whether some node of the plan is unexpanded, so the scan only learns its final work
    /// units once it expands it.
    #[must_use]
    pub fn has_lazy_nodes(&self) -> bool {
        match self {
            Self::Lazy(_) => true,
            Self::WithFileMetadata { data, .. }
            | Self::Zoned { data, .. }
            | Self::Indexed { data, .. }
            | Self::Selected { data, .. }
            | Self::Deleted { data, .. } => data.has_lazy_nodes(),
            Self::Concat(PartitionSequence::Stored(children)) => children.has_lazy_nodes(),
            // A partition can expose more work without opening another file.
            // For example a Parquet row group can split into page windows.
            Self::Concat(PartitionSequence::OnDemand(_)) => true,
            Self::Struct { .. }
            | Self::List { .. }
            | Self::Dict { .. }
            | Self::Nested(_)
            | Self::Leaf(_)
            | Self::Empty { .. } => false,
        }
    }
}
