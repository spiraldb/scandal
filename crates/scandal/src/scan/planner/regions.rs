//! Scope the value of waiting for information to the next physical visit.
//! No frontier locks, resource probes, or claims here.

use super::Planner;
use crate::plan::Plan;
use crate::scan::PriorityOrder;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum Feedback {
    None,
    /// An updated predicate can recheck queued regions, but the next
    /// partition has no retained evidence with which to eliminate it.
    Predicate,
    /// A pending result can also change which local partition to visit.
    Revisit,
}

/// What the next visit can do before returning to admission. A local
/// partition and a queued continuation with the same obligation should
/// have the same opportunities.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum RegionStep {
    Rows,
    Recheck,
    Expand,
    RetryOpen,
}

impl RegionStep {
    pub fn for_plan(plan: &Plan, evidence: bool) -> Self {
        match plan {
            Plan::Lazy(_) => Self::Expand,
            Plan::Indexed { .. } => Self::Recheck,
            _ if evidence => Self::Recheck,
            _ => Self::Rows,
        }
    }
}

impl Feedback {
    pub fn can_skip(self, step: RegionStep) -> bool {
        match self {
            Self::None => false,
            Self::Predicate => step != RegionStep::Rows,
            Self::Revisit => true,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(in crate::scan) struct RegionDemand {
    pub prefix: bool,
    pub limited: bool,
    pub feedback: Feedback,
    /// This worker must retire one contribution before starting the next.
    pub ordered_reduction: bool,
}

impl Planner {
    pub(in crate::scan) fn region_demand(
        &self,
        prefix: bool,
        limited: bool,
        priority: Option<&PriorityOrder>,
    ) -> RegionDemand {
        let feedback = if priority.is_some_and(|p| p.external_feedback) {
            Feedback::Revisit
        } else if self.has_any_dynamic_conjunct() {
            Feedback::Predicate
        } else {
            Feedback::None
        };
        RegionDemand {
            prefix,
            limited,
            feedback,
            ordered_reduction: self.ordered_reduction,
        }
    }
}
