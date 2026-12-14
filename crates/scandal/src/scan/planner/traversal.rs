//! Scope the value of waiting for information to the next pending subtree.
//! No frontier locks, resource probes, or claims here.

use super::Planner;
use crate::plan::Plan;
use crate::scan::SubtreeRanking;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum Feedback {
    None,
    /// An updated predicate can recheck queued subtrees, but the next
    /// partition has no retained evidence with which to eliminate it.
    Predicate,
    /// A pending result can also change which local partition to visit.
    Revisit,
}

/// What the next subtree can do before returning to admission. A local
/// partition and a queued continuation with the same obligation should
/// have the same opportunities.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum SubtreeStep {
    Rows,
    Recheck,
    Expand,
    RetryOpen,
}

impl SubtreeStep {
    pub fn for_plan(plan: &Plan, evidence: bool) -> Self {
        match plan {
            Plan::Zoned { data, zones } if zones.partition(data).is_none() => {
                Self::for_plan(data, evidence)
            }
            Plan::Lazy(_) => Self::Expand,
            Plan::Zoned { .. } | Plan::Indexed { .. } => Self::Recheck,
            _ if evidence => Self::Recheck,
            _ => Self::Rows,
        }
    }
}

impl Feedback {
    pub fn can_skip(self, step: SubtreeStep) -> bool {
        match self {
            Self::None => false,
            Self::Predicate => step != SubtreeStep::Rows,
            Self::Revisit => true,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::scan) struct TraversalConstraints {
    pub prefix: bool,
    pub limited: bool,
    pub feedback: Feedback,
    /// This worker must retire one contribution before starting the next.
    pub ordered_reduction: bool,
}

impl Planner {
    pub(in crate::scan) fn traversal_constraints(
        &self,
        prefix: bool,
        limited: bool,
        priority: Option<&SubtreeRanking>,
    ) -> TraversalConstraints {
        let feedback = if priority.is_some_and(|p| p.external_feedback) {
            Feedback::Revisit
        } else if self.has_any_dynamic_conjunct() {
            Feedback::Predicate
        } else {
            Feedback::None
        };
        TraversalConstraints {
            prefix,
            limited,
            feedback,
            ordered_reduction: self.ordered_reduction,
        }
    }
}
