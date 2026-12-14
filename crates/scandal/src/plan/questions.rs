//! Plan-time questions asked of a whole plan: engine rules ask the table's plan, which answers
//! from its nodes' metadata, combining a concatenation's children in plan order.

use std::sync::Arc;

use vortex_array::scalar::Scalar;

use super::{
    AggRequest, BoundExpression, FieldId, FieldMaskOps, LazyNode, MetadataRequest,
    PartitionSequence, Plan, ValueBound, ZoneBinding, ZoneSelection,
};
use crate::format::{ZoneAnswers, ZoneGrain};

#[cfg(test)]
mod tests;

/// A borrowed view of the capabilities at this node. Constructing the view
/// never visits children, projects statistics, or starts an acquisition.
/// The source owns the snapshot and mapping. A view cannot outlive either.
#[derive(Clone, Copy)]
pub enum EvidenceView<'a> {
    Lazy(&'a dyn LazyNode),
    Indexed {
        data: &'a Plan,
        index: &'a dyn super::SecondaryIndex,
    },
    Zoned {
        data: &'a Arc<Plan>,
        zones: &'a ZoneBinding,
    },
    Partitions(&'a super::PartitionList),
    /// A selection preserves bounds, but changes the inputs of exact aggregates.
    Restricted(&'a Plan),
    Empty,
    Unavailable,
}

impl Plan {
    #[must_use]
    pub fn evidence(&self) -> EvidenceView<'_> {
        match self {
            Self::Lazy(node) => EvidenceView::Lazy(node.as_ref()),
            Self::Indexed { data, index } => EvidenceView::Indexed {
                data,
                index: index.as_ref(),
            },
            Self::Zoned { data, zones } if zones.describes(data) => {
                EvidenceView::Zoned { data, zones }
            }
            Self::Zoned { data, .. } => data.evidence(),
            Self::Concat(PartitionSequence::Stored(children)) => EvidenceView::Partitions(children),
            Self::Selected { data, .. } | Self::Deleted { data, .. } => {
                EvidenceView::Restricted(data)
            }
            Self::Empty { .. } => EvidenceView::Empty,
            _ => EvidenceView::Unavailable,
        }
    }

    /// Answers an aggregate over the plan's live rows as a partial state from its nodes'
    /// metadata, combining a concatenation's children, or `None` when any part cannot answer
    /// exactly. See [`super::LazyNode::exact_summary`].
    #[must_use]
    pub fn exact_summary(&self, request: &AggRequest) -> Option<Scalar> {
        self.evidence().exact_summary(request)
    }

    /// A conservative bound can survive restrictions that invalidate an exact summary.
    #[must_use]
    pub fn value_bound(&self, request: &ValueBound) -> Option<Scalar> {
        self.evidence().value_bound(request)
    }

    /// Only use a field whose physical mapping is already available. Asking
    /// a planning or ranking question must never force child discovery.
    pub(crate) fn resident_column(&self, input: &BoundExpression) -> Option<Arc<Self>> {
        let Self::Struct { fields, row_count } = self else {
            return None;
        };
        let field = FieldMaskOps::physical_field(input, fields.dtype())?;
        let column = fields.resident_field_plan(field)?;
        if column.row_domain().exact_rows() != Some(*row_count)
            || column.dtype() != input.dtype()
            || fields.validity().ok()?.is_some()
        {
            return None;
        }
        Some(column)
    }

    /// Answers `requests` zone by zone at `grain` over the plan's rows, concatenating a
    /// concatenation's children in plan order, fine only if every child's are; `None` when any
    /// part cannot. See [`super::LazyNode::zone_aggregates`].
    #[must_use]
    pub fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        let rows = self.row_domain().exact_rows()?;
        if matches!(self, Self::Struct { .. }) && grain == ZoneGrain::Finest {
            MetadataRequest::shared_physical_field(requests, self.dtype())?;
            let column = self.resident_column(requests.first()?.input()?)?;
            let local = requests
                .iter()
                .map(MetadataRequest::on_field)
                .collect::<Option<Vec<_>>>()?;
            return column.zone_aggregates(&local, grain);
        }
        match self.evidence() {
            EvidenceView::Indexed { data, .. } => data.zone_aggregates(requests, grain),
            EvidenceView::Zoned { data, zones } => {
                MetadataRequest::shared_physical_field(requests, data.dtype())?;
                let answers = zones
                    .zone_aggregates(requests, grain, data)
                    .filter(|table| table.covers(requests, rows));
                // A finer table must refine the same rows. Never splice columns,
                // split a coarse answer, or infer reorderability from zone count.
                match answers {
                    Some(table) if grain == ZoneGrain::Finest && !table.fine => Some(
                        data.zone_aggregates(requests, grain)
                            .filter(|child| child.refines(&table))
                            .unwrap_or(table),
                    ),
                    Some(table) => Some(table),
                    None => data.zone_aggregates(requests, grain),
                }
            }
            EvidenceView::Lazy(node) => node
                .zone_aggregates(requests, grain)
                .filter(|answers| answers.covers(requests, rows)),
            EvidenceView::Partitions(children) => {
                // A short answer and a long answer can sum to the right total while
                // moving the file boundary. Validate recursively before concatenation.
                let mut parts = Vec::with_capacity(children.len());
                let mut start = 0;
                for (child, &end) in children.iter().zip(children.physical_row_ends()?) {
                    if end != start {
                        let answers = child.zone_aggregates(requests, grain)?;
                        if !answers.covers(requests, end - start) {
                            return None;
                        }
                        parts.push(answers);
                    }
                    start = end;
                }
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
            EvidenceView::Indexed { data, index } => {
                index.has_membership_index(column) || data.has_membership_index(column)
            }
            EvidenceView::Zoned { data, zones } => {
                zones.has_membership_index(column) || data.has_membership_index(column)
            }
            EvidenceView::Lazy(node) => node.has_membership_index(column),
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
    pub fn exact_summary(self, request: &AggRequest) -> Option<Scalar> {
        self.metadata_partial(&MetadataRequest::Exact(request.clone()))
    }

    #[must_use]
    pub fn value_bound(self, request: &ValueBound) -> Option<Scalar> {
        self.metadata_partial(&MetadataRequest::Bound(request.clone()))
    }

    fn metadata_partial(self, request: &MetadataRequest) -> Option<Scalar> {
        match self {
            Self::Lazy(node) => match request {
                MetadataRequest::Exact(req) => node.exact_summary(req),
                MetadataRequest::Bound(req) => node.value_bound(req),
            },
            Self::Indexed { data, .. } => data.evidence().metadata_partial(request),
            Self::Restricted(data) => match request {
                MetadataRequest::Bound(_) => data.evidence().metadata_partial(request),
                MetadataRequest::Exact(_) => None,
            },
            Self::Zoned {
                data,
                zones: source,
            } => {
                let Some(source) = source.partition(data) else {
                    return data.evidence().metadata_partial(request);
                };
                if matches!(request, MetadataRequest::Exact(_)) && !data.proves_all_rows_visible() {
                    return None;
                }
                let rows = data.row_domain().exact_rows()?;
                if matches!(request, MetadataRequest::Exact(req) if req.is_row_count()) {
                    return Some(Scalar::from(rows));
                }
                let facts = source.resident_zone_facts(request.input()).ok()??;
                let bounds = source.zone_bounds();
                if !facts.covers(&bounds, rows) {
                    return None;
                }
                let all = ZoneSelection::all(bounds.len());
                let parts = match request {
                    MetadataRequest::Exact(req) => facts.partials(req, &all),
                    MetadataRequest::Bound(req) => facts.value_bounds(req, &all),
                };
                combine(request, parts.into_iter())
            }
            Self::Empty if matches!(request, MetadataRequest::Exact(req) if req.is_row_count()) => {
                Some(Scalar::from(0_u64))
            }
            Self::Partitions(children) => combine(
                request,
                children
                    .iter()
                    .map(|c| c.evidence().metadata_partial(request)),
            ),
            _ => None,
        }
    }
}

/// Combines the partial answers `parts` to `request` into one, `None` if any is missing.
pub(super) fn combine(
    request: &MetadataRequest,
    mut parts: impl Iterator<Item = Option<Scalar>>,
) -> Option<Scalar> {
    if matches!(request, MetadataRequest::Exact(req) if req.is_row_count()) {
        let mut total = 0_u64;
        for part in parts {
            total = total.checked_add(part?.as_primitive_opt()?.as_::<u64>()?)?;
        }
        return Some(Scalar::from(total));
    }
    let first = parts.next()??;
    // Concatenating states is a separate capability from knowing that
    // each individual answer covers all of its rows.
    let mut accumulator = match request {
        MetadataRequest::Exact(req) if !req.permits_concatenated_partials() => {
            return parts.next().is_none().then_some(first);
        }
        MetadataRequest::Exact(req) => req.func.accumulator(&req.input_dtype()).ok()?,
        MetadataRequest::Bound(req) => req.merge_function().accumulator(req.input.dtype()).ok()?,
    };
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
