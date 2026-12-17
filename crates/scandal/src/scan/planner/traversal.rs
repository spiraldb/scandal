//! Scope the value of waiting for information to the next pending subtree.
//! No frontier locks, resource probes, or claims here.

use vortex_array::scalar_fn::builtin::literal::Literal;

use super::Planner;
use crate::plan::{Emit, Plan};
use crate::scan::SubtreeRanking;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum Feedback {
    None,
    /// An updated predicate can recheck queued subtrees, but the next
    /// partition has no retained evidence with which to eliminate it.
    BoundPredicate,
    /// At least one predicate still accepts everything and no other
    /// dynamic predicate can rule out work yet.
    AwaitingInitialBound,
    /// Before this worker's first non-aggregate batch, a static filter can
    /// fragment the input ahead of dynamic feedback.
    InitialFilter,
    /// A pending result can also change which local partition to visit.
    Revisit,
}

/// What the next subtree can do before returning to admission. A local
/// partition and a queued continuation with the same obligation should
/// have the same opportunities.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scan) enum SubtreeStep {
    Rows,
    /// A physical chunk of an already expanded input.
    Chunk,
    /// A queued payload with retained zone evidence. Its next action
    /// is to revalidate that evidence before scheduling any reads.
    RecheckRows,
    Recheck,
    Expand,
    RetryOpen,
}

impl SubtreeStep {
    pub fn for_publication(plan: &Plan, evidence: bool) -> Self {
        match plan {
            Plan::Struct { .. } | Plan::Leaf(_) | Plan::Dict { .. } | Plan::List { .. }
                if evidence =>
            {
                Self::RecheckRows
            }
            _ => Self::for_plan(plan, evidence),
        }
    }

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
    pub fn wait_for_update(self, step: SubtreeStep, overlap_chunks: bool) -> bool {
        match self {
            Self::None => false,
            Self::BoundPredicate | Self::AwaitingInitialBound | Self::InitialFilter => match step {
                SubtreeStep::Rows => false,
                SubtreeStep::Chunk => !overlap_chunks,
                SubtreeStep::Expand
                | SubtreeStep::RetryOpen
                | SubtreeStep::Recheck
                | SubtreeStep::RecheckRows => true,
            },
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
        before_first_batch: bool,
        priority: Option<&SubtreeRanking>,
    ) -> TraversalConstraints {
        let feedback = if priority.is_some_and(|p| p.external_feedback) {
            Feedback::Revisit
        } else if !self.has_any_dynamic_conjunct() {
            Feedback::None
        } else if !self.awaiting_initial_bound() {
            Feedback::BoundPredicate
        } else if before_first_batch
            && matches!(self.request.program().emit(), Emit::Project(_))
            && self.updates.iter().any(Option::is_none)
        {
            Feedback::InitialFilter
        } else if self
            .proofs
            .iter()
            .flatten()
            .any(|p| p.falsify_proof.is_some())
        {
            // One join can already prune chunks while another still builds.
            // Keep the initial static filter guard above. Each new chunk
            // rechecks the current bounds before issuing payload reads.
            Feedback::BoundPredicate
        } else {
            Feedback::AwaitingInitialBound
        };
        TraversalConstraints {
            prefix,
            limited,
            feedback,
            ordered_reduction: self.ordered_reduction,
        }
    }

    // An unset dynamic comparison snapshots to TRUE. Reuse the planner's
    // snapshot so a prebound comparison keeps normal lookahead.
    fn awaiting_initial_bound(&self) -> bool {
        self.proofs.iter().flatten().any(|proof| {
            proof
                .snap_eval
                .as_opt::<Literal>()
                .and_then(|literal| literal.as_bool_opt())
                .and_then(|value| value.value())
                == Some(true)
        })
    }
}
