//! Structural identities shared by scan and probe decode caches.
use crate::plan::{FieldMask, NestedNode, PinnedArcKey, RowSet};
use smallvec::{SmallVec, smallvec};

/// Structural step down a [`crate::plan::Plan`] tree within a single input, allowing decode
/// caches (`list_resolved`, `nested_cache`) to hit deterministically even when a synthesizing
/// [`crate::plan::FieldSource`] or [`crate::plan::PartitionSource`] returns fresh `Arc<Plan>` nodes
/// on every `.fields()` / `.partition_plan()` call.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PlanStep {
    Root,
    SubRoot,
    Field(usize),
    Group(usize),
    StructValidity,
    Child(usize),
    DictCodes,
    DictValues,
    ListOffsets,
    ListSizes,
    ListValidity,
    ListElements,
}

/// Compact inline-allocated structural path identifying a sub-plan node within one decode input.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct PlanPath(SmallVec<[PlanStep; 4]>);

impl PlanPath {
    pub(crate) fn in_list(&self) -> bool {
        self.0.iter().any(|step| {
            matches!(
                step,
                PlanStep::ListOffsets
                    | PlanStep::ListSizes
                    | PlanStep::ListValidity
                    | PlanStep::ListElements
            )
        })
    }

    pub(crate) fn in_list_metadata(&self) -> bool {
        self.0.iter().any(|step| {
            matches!(
                step,
                PlanStep::ListOffsets | PlanStep::ListSizes | PlanStep::ListValidity
            )
        })
    }

    pub(crate) fn in_dictionary(&self) -> bool {
        self.0.contains(&PlanStep::DictValues)
    }

    #[inline]
    #[must_use]
    pub(crate) fn root() -> Self {
        Self(smallvec![PlanStep::Root])
    }

    #[inline]
    #[must_use]
    pub(crate) fn sub_root() -> Self {
        Self(smallvec![PlanStep::SubRoot])
    }

    #[inline]
    #[must_use]
    pub(crate) fn root_field(idx: usize) -> Self {
        Self(smallvec![PlanStep::Root, PlanStep::Field(idx),])
    }

    #[inline]
    #[must_use]
    pub(crate) fn root_validity() -> Self {
        Self(smallvec![PlanStep::Root, PlanStep::StructValidity])
    }

    #[inline]
    #[must_use]
    pub(crate) fn push(&self, step: PlanStep) -> Self {
        let mut next = self.0.clone();
        next.push(step);
        Self(next)
    }
}

pub(crate) type NestedCacheKey = (PlanPath, RowSet, Vec<FieldMask>);
pub(crate) type PendingNestedNode = (
    PlanPath,
    RowSet,
    Vec<FieldMask>,
    PinnedArcKey<dyn NestedNode>,
);
