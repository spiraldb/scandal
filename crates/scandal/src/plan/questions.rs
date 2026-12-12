//! Plan-time questions asked of a whole plan: engine rules ask the table's plan, which answers
//! from its nodes' metadata, combining a concatenation's children in plan order.

use std::sync::Arc;

use vortex_array::scalar::Scalar;

use super::{
    AggRequest, EvidenceSource, FieldId, LazyNode, Plan, RowSequence, ValueBound, ZoneSelection,
};
use crate::format::{ZoneAnswers, ZoneGrain};

#[cfg(test)]
mod tests;

/// A borrowed view of the capabilities at this node. Constructing the view
/// never visits children, projects statistics, or starts an acquisition.
/// The source owns the snapshot and mapping. A view cannot outlive either.
#[derive(Clone, Copy)]
pub enum EvidenceView<'a> {
    Footer(&'a dyn LazyNode),
    Indexed {
        data: &'a Plan,
        source: &'a dyn EvidenceSource,
    },
    Partitions(&'a [Arc<Plan>]),
    /// A selection preserves bounds, but changes the inputs of exact aggregates.
    Restricted(&'a Plan),
    Empty,
    Unavailable,
}

impl Plan {
    #[must_use]
    pub fn evidence(&self) -> EvidenceView<'_> {
        match self {
            Self::Lazy(node) => EvidenceView::Footer(node.as_ref()),
            Self::Indexed { data, evidence } => EvidenceView::Indexed {
                data,
                source: evidence.as_ref(),
            },
            Self::RowSequence(RowSequence::Stored(children)) => EvidenceView::Partitions(children),
            Self::Deleted { data, .. } => EvidenceView::Restricted(data),
            Self::Empty { .. } => EvidenceView::Empty,
            _ => EvidenceView::Unavailable,
        }
    }

    /// Answers an aggregate over the plan's live rows as a partial state from its nodes'
    /// metadata, combining a concatenation's children, or `None` when any part cannot answer
    /// exactly. See [`super::LazyNode::summarize`].
    #[must_use]
    pub fn summarize(&self, request: &AggRequest) -> Option<Scalar> {
        self.evidence().summary(request)
    }

    /// Answers `requests` zone by zone at `grain` over the plan's rows, concatenating a
    /// concatenation's children in plan order, fine only if every child's are; `None` when any
    /// part cannot. See [`super::LazyNode::zone_aggregates`].
    #[must_use]
    pub fn zone_aggregates(
        &self,
        requests: &[AggRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        let rows = self.row_domain().exact_count()?;
        match self.evidence() {
            EvidenceView::Footer(node) => node
                .zone_aggregates(requests, grain)
                .filter(|answers| answers.covers(requests, rows)),
            EvidenceView::Partitions(children) => {
                // A short answer and a long answer can sum to the right total while
                // moving the file boundary. Validate recursively before concatenation.
                let parts = children
                    .iter()
                    .filter(|child| !child.is_proven_empty())
                    .map(|child| child.zone_aggregates(requests, grain))
                    .collect::<Option<Vec<_>>>()?;
                ZoneAnswers::concat(parts).ok().flatten()
            }
            _ => None,
        }
    }

    /// Whether any node of the plan keeps a membership index on top-level column `column`. See
    /// [`super::LazyNode::has_membership_index`].
    #[must_use]
    pub fn has_membership_index(&self, column: FieldId) -> bool {
        match self.evidence() {
            EvidenceView::Footer(node) => node.has_membership_index(column),
            EvidenceView::Partitions(children) => children
                .iter()
                .any(|child| child.has_membership_index(column)),
            _ => false,
        }
    }
}

impl EvidenceView<'_> {
    /// Ask only for resident state. A missing partial preserves the fallback
    /// for the entire request, including gaps in physical zone coverage.
    #[must_use]
    pub fn summary(self, request: &AggRequest) -> Option<Scalar> {
        match self {
            Self::Footer(node) => node.summarize(request),
            Self::Restricted(data) if request.func.is::<ValueBound>() => data.summarize(request),
            Self::Indexed { data, source } => {
                if !request.func.is::<ValueBound>() && !data.preserves_physical_rows() {
                    return None;
                }
                let rows = data.row_domain().exact_count()?;
                if request.is_row_count() {
                    return Some(Scalar::from(rows));
                }
                let facts = source.resident_zone_facts(request.input.as_ref()).ok()??;
                let bounds = source.zone_bounds();
                if !facts.covers(&bounds, rows) {
                    return None;
                }
                let all = ZoneSelection::all(bounds.len());
                combine(request, facts.partials(request, &all).into_iter())
            }
            Self::Empty if request.is_row_count() => Some(Scalar::from(0_u64)),
            Self::Partitions(children) => {
                combine(request, children.iter().map(|c| c.summarize(request)))
            }
            _ => None,
        }
    }
}

/// Combines the partial answers `parts` to `request` into one, `None` if any is missing.
fn combine(
    request: &AggRequest,
    mut parts: impl Iterator<Item = Option<Scalar>>,
) -> Option<Scalar> {
    if request.is_row_count() {
        let mut total = 0_u64;
        for part in parts {
            total = total.checked_add(part?.as_primitive_opt()?.as_::<u64>()?)?;
        }
        return Some(Scalar::from(total));
    }
    let first = parts.next()??;
    // Concatenating states is a separate capability from knowing that
    // each individual answer covers all of its rows.
    if !request.permits_concatenated_partials() {
        return parts.next().is_none().then_some(first);
    }
    let mut accumulator = request.func.accumulator(&request.input_dtype()).ok()?;
    accumulator.combine_partials(&first).ok()?;
    for part in parts {
        let part = part?;
        let part = if part.dtype() == first.dtype() {
            part
        } else {
            part.cast(first.dtype()).ok()?
        };
        accumulator.combine_partials(&part).ok()?;
    }
    accumulator.partial_scalar().ok()
}
