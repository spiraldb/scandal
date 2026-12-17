//! A zone provider stays bound to one child snapshot. Only a partition
//! supplies executable proofs. A resident catalogue can choose different
//! boundaries per column and grain without inventing a common partition.

use std::sync::{Arc, Weak};

use vortex_array::ExecutionCtx;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use super::{BoundExpression, EvidenceCost, MetadataRequest, Plan, SecondaryIndex, ZoneSource};
use crate::compile::evidence::{CompiledProof, ProofColumn, ResidentProof};

/// Evidence belongs to an exact child snapshot, even when another child has
/// the same type and row count. Only plan constructors can issue a binding.
#[derive(Clone, Debug)]
pub struct EvidenceBinding<T> {
    owner: Weak<Plan>,
    provider: T,
}

pub type ZoneBinding = EvidenceBinding<Arc<dyn ZoneSource>>;
pub type IndexBinding = EvidenceBinding<Arc<dyn SecondaryIndex>>;

impl<T> EvidenceBinding<T> {
    fn new(data: &Arc<Plan>, provider: T) -> Self {
        Self {
            owner: Arc::downgrade(data),
            provider,
        }
    }

    pub(super) fn describes(&self, data: &Arc<Plan>) -> bool {
        std::ptr::eq(self.owner.as_ptr(), Arc::as_ptr(data))
    }

    /// Return the provider only for its original child.
    pub fn source(&self, data: &Arc<Plan>) -> Option<&T> {
        self.describes(data).then_some(&self.provider)
    }
}

impl IndexBinding {
    /// Only used by visibility rewrites that preserve all physical coordinates.
    pub(super) fn with_visibility(&self, original: &Arc<Plan>, child: Arc<Plan>) -> Arc<Plan> {
        match self.source(original) {
            Some(source) => Arc::new(Plan::indexed(child, source.clone())),
            None => child,
        }
    }
}

impl Plan {
    /// Bind a lookup to this child's physical coordinates and snapshot.
    #[must_use]
    pub fn indexed(data: Arc<Self>, index: Arc<dyn SecondaryIndex>) -> Self {
        Self::Indexed {
            index: IndexBinding::new(&data, index),
            data,
        }
    }

    /// Bind an executable zone partition to this exact physical row mapping.
    /// Consumers must still validate its boundaries before using any proofs.
    #[must_use]
    pub fn zoned(data: Arc<Self>, zones: Arc<dyn ZoneSource>) -> Self {
        Self::Zoned {
            zones: ZoneBinding::new(&data, zones),
            data,
        }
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
    /// An executable partition, if still bound to this child.
    #[must_use]
    pub fn partition(&self, data: &Arc<Plan>) -> Option<&Arc<dyn ZoneSource>> {
        self.source(data)
    }

    pub(crate) fn ranking_hint(&self, request: &MetadataRequest, _budget: usize) -> Option<Scalar> {
        self.provider
            .zone_ranking_hints(request, &[0])?
            .pop()
            .flatten()
    }
}

/// Bind the inputs of related proofs once, including misses. A split or
/// acquisition decision only consults resident metadata.
pub(crate) struct FieldProofs<'a> {
    plan: &'a Plan,
    inputs: Vec<(BoundExpression, Option<ProofColumn>)>,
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
        proof.evaluate_columns(
            *row_count,
            |input| {
                if let Some((_, hit)) = self.inputs.iter().find(|(key, _)| key == input) {
                    return Ok(hit.clone());
                }
                let facts = if let Some(source) = fields.field_zones(input, *row_count)
                    && source.zone_stat_cost() == Some(EvidenceCost::InMemory)
                {
                    let root = BoundExpression::new_root(input.dtype().clone());
                    let bounds = source.zone_bounds();
                    if let Some(table) = source.resident_zone_table(&root)? {
                        Some(ProofColumn::Table {
                            input: input.clone(),
                            bounds,
                            table,
                        })
                    } else {
                        source
                            .resident_zone_facts(Some(&root))?
                            .filter(|facts| facts.describes(&root) && facts.matches_bounds(&bounds))
                            .map(|facts| ProofColumn::Facts(Arc::new(facts.for_field(input))))
                    }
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
