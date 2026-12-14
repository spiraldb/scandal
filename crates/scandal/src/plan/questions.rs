//! Plan-time questions asked of a whole plan: engine rules ask the table's plan, which answers
//! from its nodes' metadata, combining a concatenation's children in plan order.

use std::sync::Arc;

use vortex_array::scalar::Scalar;

use super::{
    AggRequest, FieldId, LazyNode, MetadataRequest, PartitionSequence, Plan, ValueBound,
    ZoneSelection, ZoneSource,
};
use crate::format::{FileZoneMetadata, ZoneAnswers, ZoneGrain};

#[cfg(test)]
mod tests;

/// A borrowed view of the capabilities at this node. Constructing the view
/// never visits children, projects statistics, or starts an acquisition.
/// The source owns the snapshot and mapping. A view cannot outlive either.
#[derive(Clone, Copy)]
pub enum EvidenceView<'a> {
    Lazy(&'a dyn LazyNode),
    FileMetadata(&'a FileZoneMetadata),
    Indexed {
        data: &'a Plan,
        index: &'a dyn super::SecondaryIndex,
    },
    Zoned {
        data: &'a Plan,
        zones: &'a dyn ZoneSource,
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
            Self::Lazy(node) => EvidenceView::Lazy(node.as_ref()),
            Self::WithFileMetadata { data, metadata } if metadata.describes(data) => {
                EvidenceView::FileMetadata(metadata)
            }
            Self::Indexed { data, index } => EvidenceView::Indexed {
                data,
                index: index.as_ref(),
            },
            Self::Zoned {
                data,
                zones: evidence,
            } => EvidenceView::Zoned {
                data,
                zones: evidence.as_ref(),
            },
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
        match self.evidence() {
            EvidenceView::Indexed { data, .. } | EvidenceView::Zoned { data, .. } => {
                data.zone_aggregates(requests, grain)
            }
            EvidenceView::FileMetadata(metadata) => metadata
                .zone_aggregates(requests, grain)
                .filter(|answers| answers.covers(requests, rows)),
            EvidenceView::Lazy(node) => node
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
            EvidenceView::Indexed { data, .. } | EvidenceView::Zoned { data, .. } => {
                data.has_membership_index(column)
            }
            EvidenceView::FileMetadata(metadata) => metadata.has_membership_index(column),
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
                if matches!(request, MetadataRequest::Exact(_)) && !data.preserves_physical_rows() {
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
