//! Plan-time questions asked of a whole plan: engine rules ask the table's plan, which answers
//! from its nodes' metadata, combining a concatenation's children in plan order.

use vortex_array::scalar::Scalar;

use super::{AggRequest, FieldId, Plan};
use crate::format::{ZoneAnswers, ZoneGrain};

impl Plan {
    /// Answers an aggregate over the plan's live rows as a partial state from its nodes'
    /// metadata, combining a concatenation's children, or `None` when any part cannot answer
    /// exactly. See [`super::LazyNode::summarize`].
    #[must_use]
    pub fn summarize(&self, request: &AggRequest) -> Option<Scalar> {
        match self {
            Self::Lazy(node) => node.summarize(request),
            Self::Empty { .. } if request.is_row_count() => Some(Scalar::from(0_u64)),
            Self::Concat { children, .. } => {
                combine(request, children.iter().map(|c| c.summarize(request)))
            }
            _ => None,
        }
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
        match self {
            Self::Lazy(node) => node.zone_aggregates(requests, grain),
            Self::Concat { children, .. } => {
                let parts = children
                    .iter()
                    .filter(|child| {
                        child.row_count() > 0 || matches!(child.as_ref(), Self::Lazy(_))
                    })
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
        match self {
            Self::Lazy(node) => node.has_membership_index(column),
            Self::Concat { children, .. } => children
                .iter()
                .any(|child| child.has_membership_index(column)),
            _ => false,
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
