//! A zone provider stays bound to one child snapshot. Only a partition
//! supplies executable proofs. A resident catalogue can choose different
//! boundaries per column and grain without inventing a common partition.

use std::sync::{Arc, Weak};

use vortex_array::ExecutionCtx;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::{BoundExpression, EvidenceCost, FieldId, MetadataRequest, Plan, ZoneSource};
use crate::compile::evidence::{CompiledProof, ResidentProof, ZoneFacts};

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

    fn has_membership_index(&self, _column: FieldId) -> bool {
        match self {
            Self::Partition(_) => false,
        }
    }

    fn ranking_hint(&self, request: &MetadataRequest, _budget: usize) -> Option<Scalar> {
        match self {
            Self::Partition(source) => source.zone_ranking_hints(request, &[0])?.pop().flatten(),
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
                let facts = if let Some(source) = fields.field_zones(input, *row_count)
                    && source.zone_stat_cost() == Some(EvidenceCost::InMemory)
                {
                    let root = BoundExpression::new_root(input.dtype().clone());
                    source
                        .resident_zone_facts(Some(&root))?
                        .filter(|facts| {
                            facts.describes(&root) && facts.matches_bounds(&source.zone_bounds())
                        })
                        .map(|facts| Arc::new(facts.for_field(input)))
                } else {
                    None
                };
                self.inputs.push((input.clone(), facts.clone()));
                Ok(facts)
            },
            ctx,
        )
    }
}
