//! A zone provider stays bound to one child snapshot. Only a partition
//! supplies executable proofs. A resident catalogue can choose different
//! boundaries per column and grain without inventing a common partition.

use std::sync::{Arc, Weak};

use vortex_array::ExecutionCtx;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::{
    BoundExpression, EvidenceCost, FieldId, LazyNode, MetadataRequest, Plan, SchemaProjection,
    ZoneSource,
};
use crate::compile::evidence::{CompiledProof, ResidentProof, ZoneFacts};
use crate::format::{ZoneAnswers, ZoneGrain};

/// Construct through [Plan::zoned]. Replacing the child, even with an
/// equal-length plan, invalidates both resident facts and execution proofs.
#[derive(Clone, Debug)]
pub struct ZoneBinding {
    owner: Weak<Plan>,
    provider: Provider,
}

#[derive(Clone, Debug)]
enum Provider {
    Partition(Arc<dyn ZoneSource>),
    Resident(Arc<dyn LazyNode>),
    Projected(Arc<Provider>, Arc<SchemaProjection>),
}

impl Plan {
    /// Bind an executable zone partition to this exact physical row mapping.
    /// Consumers must still validate its boundaries before using any proofs.
    #[must_use]
    pub fn zoned(data: Arc<Self>, zones: Arc<dyn ZoneSource>) -> Self {
        Provider::Partition(zones).bind(data)
    }

    /// Find the first executable partition on a field. The caller still
    /// checks coverage against its parent before acting on a result.
    pub(crate) fn zone_partition(&self) -> Option<(&Plan, &Arc<dyn ZoneSource>)> {
        let mut plan = self;
        while let Self::Zoned { data, zones } = plan.without_indexes() {
            if let Some(source) = zones.partition(data) {
                return Some((data, source));
            }
            plan = data;
        }
        None
    }

    /// Only skip resident answers here. Execution still needs to visit
    /// partitions, indexes, visibility changes and real opens.
    pub(crate) fn execution_data(self: &Arc<Self>) -> &Arc<Self> {
        let mut plan = self;
        while let Self::Zoned { data, zones } = plan.as_ref()
            && zones.partition(data).is_none()
        {
            plan = data;
        }
        plan
    }
}

impl ZoneBinding {
    pub(crate) fn resident(data: Arc<Plan>, node: Arc<dyn LazyNode>) -> Arc<Plan> {
        Arc::new(Provider::Resident(node).bind(data))
    }

    pub(super) fn describes(&self, data: &Arc<Plan>) -> bool {
        std::ptr::eq(self.owner.as_ptr(), Arc::as_ptr(data))
    }

    /// An executable partition, if still bound to this child. Resident
    /// answers do not imply a partition suitable for runtime pruning.
    #[must_use]
    pub fn partition(&self, data: &Arc<Plan>) -> Option<&Arc<dyn ZoneSource>> {
        match &self.provider {
            Provider::Partition(source) if self.describes(data) => Some(source),
            _ => None,
        }
    }

    /// A validated schema projection preserves answers on unchanged fields,
    /// but does not translate execution predicates or cached proofs.
    pub(crate) fn project(
        &self,
        data: &Arc<Plan>,
        projected: Arc<Plan>,
        projection: &Arc<SchemaProjection>,
    ) -> Arc<Plan> {
        let domain = projected.row_domain();
        if !self.describes(data) || domain.exact_rows().is_none() || domain != data.row_domain() {
            return projected;
        }
        let provider = Provider::Projected(Arc::new(self.provider.clone()), projection.clone());
        Arc::new(provider.bind(projected))
    }

    pub(super) fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
        data: &Plan,
    ) -> Option<ZoneAnswers> {
        self.provider.answers(requests, grain, data)
    }

    pub(super) fn has_membership_index(&self, column: FieldId) -> bool {
        self.provider.has_membership_index(column)
    }

    pub(crate) fn ranking_hint(&self, request: &MetadataRequest, budget: usize) -> Option<Scalar> {
        self.provider.ranking_hint(request, budget)
    }
}

impl Provider {
    fn bind(self, data: Arc<Plan>) -> Plan {
        Plan::Zoned {
            zones: ZoneBinding {
                owner: Arc::downgrade(&data),
                provider: self,
            },
            data,
        }
    }

    fn answers(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
        data: &Plan,
    ) -> Option<ZoneAnswers> {
        match self {
            // The file provider certifies visibility even when lowering
            // retains lazy descendants. Physical facts alone cannot do so.
            Self::Resident(node) => node.zone_aggregates(requests, grain),
            Self::Partition(source) => {
                if requests
                    .iter()
                    .any(|r| matches!(r, MetadataRequest::Exact(_)))
                    && !data.proves_all_rows_visible()
                {
                    return None;
                }
                source.zone_aggregates(requests, grain)
            }
            Self::Projected(source, projection) => {
                source.answers(&projection.rebind_zones(requests)?, grain, data)
            }
        }
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        match self {
            Self::Resident(node) => node.has_membership_index(column),
            Self::Partition(_) => false,
            Self::Projected(source, projection) => projection
                .unchanged_column(column)
                .is_some_and(|physical| source.has_membership_index(physical)),
        }
    }

    fn ranking_hint(&self, request: &MetadataRequest, budget: usize) -> Option<Scalar> {
        match self {
            Self::Partition(source) => source.zone_ranking_hints(request, &[0])?.pop().flatten(),
            Self::Resident(node) => node.ranking_hint(request, budget),
            Self::Projected(source, projection) => {
                source.ranking_hint(&projection.rebind(request)?, budget)
            }
        }
    }
}

/// Bind the inputs of related proofs once, including misses. A split or
/// acquisition decision only consults resident metadata.
pub(crate) struct FieldProofs<'a> {
    plan: &'a Plan,
    inputs: Vec<(BoundExpression, Option<Arc<ZoneFacts>>)>,
}

impl Plan {
    fn resident_column_facts(
        &self,
        input: &BoundExpression,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(column) = self.resident_column(input) else {
            return Ok(None);
        };
        let Some((_, source)) = column.zone_partition() else {
            return Ok(None);
        };
        if source.zone_stat_cost() != Some(EvidenceCost::InMemory) {
            return Ok(None);
        }
        let root = BoundExpression::new_root(input.dtype().clone());
        let Some(facts) = source.resident_zone_facts(Some(&root))? else {
            return Ok(None);
        };
        if !facts.describes(&root) || !facts.matches_bounds(&source.zone_bounds()) {
            return Ok(None);
        }
        Ok(Some(Arc::new(facts.for_field(input))))
    }

    pub(crate) fn field_proofs(&self) -> FieldProofs<'_> {
        FieldProofs {
            plan: self,
            inputs: Vec::new(),
        }
    }
}

impl FieldProofs<'_> {
    pub(crate) fn evaluate(
        &mut self,
        proof: &CompiledProof,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ResidentProof>> {
        let Plan::Struct { row_count, fields } = self.plan else {
            return Ok(None);
        };
        proof.evaluate_resident(
            *row_count,
            |input| {
                if let Some((_, hit)) = self.inputs.iter().find(|(key, _)| key == input) {
                    return Ok(hit.clone());
                }
                let facts = match fields.resident_field_facts(input)? {
                    Some(facts) => Some(facts),
                    None => self.plan.resident_column_facts(input)?,
                };
                self.inputs.push((input.clone(), facts.clone()));
                Ok(facts)
            },
            ctx,
        )
    }
}
