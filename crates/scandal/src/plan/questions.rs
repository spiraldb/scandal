//! Plan-time questions asked of a whole plan: engine rules ask the table's plan, which answers
//! from its nodes' metadata, combining a concatenation's children in plan order.

use std::sync::Arc;

use vortex_array::scalar::Scalar;

use super::{
    AggRequest, FieldOrdinal, LazyNode, MetadataRequest, PartitionSequence, Plan, ValueBound,
    ZoneBinding, ZoneSelection,
};
use crate::RowDomain;
use crate::operator::scan::{Cardinality, ColumnFacts};
use vortex_array::aggregate_fn::fns::{max::Max, min::Min, null_count::NullCount};
use vortex_array::aggregate_fn::{
    AggregateFnRef, AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts,
};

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
            Self::Indexed { data, index } => match index.source(data) {
                Some(source) => EvidenceView::Indexed {
                    data,
                    index: source.as_ref(),
                },
                None => data.evidence(),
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

    /// Whether any node of the plan keeps a membership index on top-level column `column`. See
    /// [`super::LazyNode::has_membership_index`].
    #[must_use]
    pub fn has_membership_index(&self, column: FieldOrdinal) -> bool {
        match self.evidence() {
            EvidenceView::Indexed { data, index } => {
                index.has_membership_index(column) || data.has_membership_index(column)
            }
            EvidenceView::Zoned { data, .. } => data.has_membership_index(column),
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
        MetadataRequest::Exact(req) => req.func().accumulator(&req.input_dtype()).ok()?,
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

impl Cardinality {
    /// Read a whole plan's live count, falling back to its physical extent.
    #[must_use]
    pub fn of(plan: &Plan) -> Self {
        Self::from_count(
            plan.exact_summary(&AggRequest::row_count()),
            plan.row_domain(),
        )
    }

    /// Read a resident node's live count without expanding it.
    #[must_use]
    pub fn of_node(node: &dyn LazyNode) -> Self {
        Self::from_count(
            node.exact_summary(&AggRequest::row_count()),
            node.row_domain(),
        )
    }

    fn from_count(count: Option<Scalar>, domain: RowDomain) -> Self {
        if let Some(count) = count.as_ref().and_then(Scalar::as_primitive_opt)
            && count.ptype().is_int()
            && let Some(Some(rows)) = count.as_opt::<u64>()
        {
            return Self::Exact(rows);
        }
        Self::Estimate(domain.estimated_rows())
    }

    /// Compare live rows with the physical domain of the same input.
    /// Equal estimates are insufficient to establish absence of deletes.
    #[must_use]
    pub fn may_have_deletes(self, physical: RowDomain) -> bool {
        !matches!((self, physical), (Self::Exact(a), RowDomain::Exact(b)) if a == b)
    }
}

impl ColumnFacts {
    /// Prefer exact extrema at registration and preserve the strength of a fallback bound.
    #[must_use]
    pub fn of_node(node: &dyn LazyNode, field: FieldOrdinal) -> Self {
        Self::read(node, field, None).unwrap_or_default()
    }

    /// Estimate from conservative bounds and exact null counts, inspecting at
    /// most the given number of resident summaries per fact.
    #[must_use]
    pub fn with_budget(node: &dyn LazyNode, field: FieldOrdinal, limit: usize) -> Self {
        Self::read(node, field, Some(limit)).unwrap_or_default()
    }

    fn read(node: &dyn LazyNode, field: FieldOrdinal, limit: Option<usize>) -> Option<Self> {
        let root = node.dtype();
        if root.is_nullable() {
            return None;
        }
        let dtype = root.as_struct_fields_opt()?.field_by_index(field.0)?;
        let ask = |func: AggregateFnRef| {
            let req = AggRequest::top_field(root, field, func).ok()?;
            match limit {
                Some(n) => node.exact_summary_with_budget(&req, n),
                None => node.exact_summary(&req),
            }
        };
        let nulls = if dtype.is_nullable() {
            ask(NullCount.bind(EmptyOptions)).and_then(|s| {
                let p = s.as_primitive_opt()?;
                if !p.ptype().is_int() {
                    return None;
                }
                p.as_opt::<u64>()?
            })
        } else {
            Some(0)
        };
        let extrema = |exact: bool| {
            let bound = |upper| {
                let scalar = if exact {
                    if upper {
                        ask(Max.bind(NumericalAggregateOpts::default()))?
                    } else {
                        ask(Min.bind(NumericalAggregateOpts::default()))?
                    }
                } else {
                    let req = ValueBound::top_field(root, field, upper).ok()?;
                    match limit {
                        Some(n) => node.value_bound_with_budget(&req, n)?,
                        None => node.value_bound(&req)?,
                    }
                };
                Self::coordinate(&dtype, &scalar)
            };
            bound(false).zip(bound(true)).filter(|(lo, hi)| lo <= hi)
        };
        let numeric = Self::supports(&dtype);
        let exact = (numeric && limit.is_none())
            .then(|| extrema(true))
            .flatten();
        let bounds = if numeric {
            exact.or_else(|| extrema(false))
        } else {
            None
        };
        Some(Self {
            nulls,
            bounds,
            exact_extrema: exact.is_some(),
        })
    }
}
