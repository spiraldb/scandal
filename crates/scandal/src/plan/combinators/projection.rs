//! Validate a file schema once, then adapt its expanded partitions on demand.

mod lazy;

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::compile::mask::rebind_bound_expr_to_dtype;
use crate::format::{ExpansionRequest, SubtreeDemand};
use crate::plan::{
    BoundExpression, EvidenceCost, Field, FieldId, FieldMask, FieldMaskOps, IndexEvidence, IoCx,
    MetadataRequest, PartitionRowIndex, PartitionSequence, PartitionSource, Plan, SecondaryIndex,
};

use super::{CastLeaf, FieldMapping, RemapFieldSource};

#[derive(Debug)]
pub(crate) struct SchemaProjection {
    physical: DType,
    table: DType,
    mappings: Option<Arc<[FieldMapping]>>,
}

impl SchemaProjection {
    /// Resolve names and types before any file I/O. Equal schemas keep the
    /// original format's evidence and request pushdown path.
    pub(crate) fn try_new(table: &DType, physical: &DType) -> VortexResult<Option<Arc<Self>>> {
        if table == physical {
            return Ok(None);
        }
        let (DType::Struct(target, _), DType::Struct(source, _)) = (table, physical) else {
            vortex_bail!("expected struct schemas, got file {physical} and table {table}");
        };
        if physical.is_nullable() && !table.is_nullable() {
            vortex_bail!("nullable file rows cannot satisfy a required table struct");
        }
        // StructFields permits repeated names. An ordinal cannot be inferred
        // from a name if more than one file column could satisfy it.
        for (index, name) in source.names().iter().enumerate() {
            if source.find(name) != Some(index) && target.find(name).is_some() {
                vortex_bail!("ambiguous file field {name}");
            }
        }
        let mut mappings = Vec::with_capacity(target.nfields());
        for (ordinal, (name, to)) in target.names().iter().zip(target.fields()).enumerate() {
            if target.find(name) != Some(ordinal) {
                vortex_bail!("ambiguous table field {name}");
            }
            let Some(index) = source.find(name) else {
                if !to.is_nullable() {
                    vortex_bail!("file is missing required table field {name}");
                }
                mappings.push(FieldMapping::Constant(Scalar::null(to)));
                continue;
            };
            let from = source
                .field_by_index(index)
                .ok_or_else(|| vortex_err!("missing file type for field {name}"))?;
            if !Self::compatible(&from, &to) {
                vortex_bail!("cannot project file field {name} from {from} to {to}");
            }
            mappings.push(FieldMapping::Physical(FieldId(index)));
        }
        Ok(Some(Arc::new(Self {
            physical: physical.clone(),
            table: table.clone(),
            mappings: Some(mappings.into()),
        })))
    }

    fn compatible(from: &DType, to: &DType) -> bool {
        if from == to {
            return true;
        }
        if from.is_nested() || to.is_nested() || (from.is_nullable() && !to.is_nullable()) {
            return false;
        }
        if from.as_nullable() == *to {
            return true;
        }
        let (DType::Primitive(src, _), DType::Primitive(dst, _)) = (from, to) else {
            return false;
        };
        src.byte_width() < dst.byte_width()
            && ((src.is_unsigned_int() && dst.is_int())
                || (src.is_signed_int() && dst.is_signed_int())
                || (src.is_float() && dst.is_float()))
    }

    /// Supply the physical inputs, keeping the output and any residual
    /// predicate above the projection. Missing fields are constants.
    pub(crate) fn input_demand(&self, demand: &SubtreeDemand, prune: bool) -> SubtreeDemand {
        let mut masks = demand.field_masks().to_vec();
        if let DType::Struct(fields, _) = &self.physical {
            masks.retain(|mask| match mask {
                FieldMask::All => true,
                FieldMask::Exact(path) | FieldMask::Prefix(path) => match path.parts().first() {
                    Some(Field::Name(name)) => fields.find(name).is_some(),
                    _ => true,
                },
            });
        }
        let predicates = demand
            .row_predicates()
            .iter()
            .filter(|p| {
                prune
                    && FieldMaskOps::unchanged_inputs(&p.expression, &[&self.table, &self.physical])
            })
            .filter_map(|p| {
                rebind_bound_expr_to_dtype(&p.expression, &self.physical)
                    .ok()
                    .map(|expr| p.rebind(expr))
            })
            .collect();
        demand.inputs(masks.into(), predicates)
    }

    pub(crate) const fn table_dtype(&self) -> &DType {
        &self.table
    }

    pub(crate) fn physical_column(&self, table: FieldId) -> Option<FieldId> {
        match self.mappings.as_ref()?.get(table.0)? {
            FieldMapping::Physical(id) => Some(*id),
            _ => None,
        }
    }

    /// Share the traversal for explicit casts and validated table fields.
    pub(super) fn cast(physical: &DType, table: DType) -> Arc<Self> {
        Arc::new(Self {
            physical: physical.clone(),
            table,
            mappings: None,
        })
    }

    pub(crate) fn apply_file(
        self: &Arc<Self>,
        plan: &Arc<Plan>,
        request: &ExpansionRequest,
    ) -> VortexResult<Arc<Plan>> {
        let retain_zones = !request.requirements().finest_zones.is_empty()
            && !request.allows_open_pruning()
            && request.deletes().is_none();
        self.apply_inner(plan, retain_zones)
    }

    pub(crate) fn apply(self: &Arc<Self>, plan: &Arc<Plan>) -> VortexResult<Arc<Plan>> {
        self.apply_inner(plan, false)
    }

    fn apply_inner(
        self: &Arc<Self>,
        plan: &Arc<Plan>,
        retain_zones: bool,
    ) -> VortexResult<Arc<Plan>> {
        if plan.dtype() != &self.physical {
            vortex_bail!(
                "file expanded to {}, expected {}",
                plan.dtype(),
                self.physical
            );
        }
        match plan.as_ref() {
            Plan::Lazy(node) if self.mappings.is_some() => {
                Ok(Arc::new(Plan::Lazy(self.project_node(Arc::clone(node)))))
            }
            Plan::Struct { row_count, fields } => Ok(RemapFieldSource {
                physical_fields: Arc::clone(fields),
                row_count: *row_count,
                table_dtype: self.table.clone(),
                mappings: self
                    .mappings
                    .clone()
                    .ok_or_else(|| vortex_err!("cannot cast struct to {}", self.table))?,
            }
            .into_plan()),
            Plan::Zoned { data, zones } => {
                let projected = self.apply_inner(data, retain_zones)?;
                Ok(if retain_zones {
                    zones.project(data, projected, self)
                } else {
                    projected
                })
            }
            Plan::Indexed {
                data,
                index: evidence,
            } => {
                let data = self.apply_inner(data, retain_zones)?;
                if self.mappings.is_none() || !evidence.supports_projected_index() {
                    return Ok(data);
                }
                Ok(Arc::new(Plan::Indexed {
                    data,
                    index: Arc::new(ProjectedIndex {
                        source: Arc::clone(evidence),
                        projection: Arc::clone(self),
                    }),
                }))
            }
            Plan::Selected { data, restriction } => Ok(Arc::new(Plan::Selected {
                data: self.apply(data)?,
                restriction: restriction.clone(),
            })),
            Plan::Deleted { data, deletes } => Ok(Arc::new(Plan::Deleted {
                data: self.apply(data)?,
                deletes: Arc::clone(deletes),
            })),
            Plan::Empty { .. } => Ok(Arc::new(Plan::Empty {
                dtype: self.table.clone(),
            })),
            Plan::Concat(PartitionSequence::Stored(children)) => {
                let children = children
                    .iter()
                    .map(|child| self.apply_inner(child, retain_zones))
                    .collect::<VortexResult<_>>()?;
                Plan::try_from_partitions(self.table.clone(), children)
            }
            Plan::Concat(PartitionSequence::OnDemand(sequence)) => {
                Ok(Plan::from_partition_source(Arc::new(ProjectedPartitions {
                    source: Arc::clone(sequence),
                    projection: Arc::clone(self),
                })))
            }
            Plan::Dict {
                codes,
                values,
                all_values_referenced,
                share_id,
                ..
            } => {
                // Nullable codes can make the dictionary nullable even when its values are required.
                let values = if values.dtype() == &self.physical {
                    self.apply(values)?
                } else {
                    Arc::new(Self {
                        physical: values.dtype().clone(),
                        table: self.table.clone(),
                        mappings: self.mappings.clone(),
                    })
                    .apply(values)?
                };
                Ok(Arc::new(Plan::dict(
                    Arc::clone(codes),
                    values,
                    *all_values_referenced,
                    *share_id,
                )))
            }
            Plan::Leaf(leaf) if self.mappings.is_none() => Ok(Arc::new(Plan::Leaf(Arc::new(
                CastLeaf::new(Arc::clone(leaf), self.table.clone()),
            )))),
            _ => vortex_bail!(
                "cannot adapt unexpanded or opaque {} to {}",
                plan.dtype(),
                self.table
            ),
        }
    }
}

/// The projection preserves row coordinates. Only direct, unchanged field
/// references can cross the schema boundary in a table-bound predicate.
#[derive(Debug)]
struct ProjectedIndex {
    source: Arc<dyn SecondaryIndex>,
    projection: Arc<SchemaProjection>,
}

impl ProjectedIndex {
    fn compatible(&self, expr: &BoundExpression) -> bool {
        FieldMaskOps::unchanged_inputs(expr, &[&self.projection.table, &self.projection.physical])
    }
}

impl SecondaryIndex for ProjectedIndex {
    fn has_membership_index(&self, column: FieldId) -> bool {
        self.projection
            .unchanged_column(column)
            .is_some_and(|physical| self.source.has_membership_index(physical))
    }

    fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
        if !self.compatible(predicate) {
            return None;
        }
        self.source.index_cost(predicate)
    }

    fn eval_index<'a>(
        &'a self,
        predicate: &'a BoundExpression,
        rows: Range<u64>,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        if !self.compatible(predicate) {
            return Box::pin(async { Ok(IndexEvidence::Unknown) });
        }
        self.source.eval_index(predicate, rows, io)
    }
}

#[derive(Debug)]
struct ProjectedPartitions {
    source: Arc<dyn PartitionSource>,
    projection: Arc<SchemaProjection>,
}

impl PartitionSource for ProjectedPartitions {
    fn is_chunk_sequence(&self) -> bool {
        self.source.is_chunk_sequence()
    }

    fn may_need_expansion_permit(&self) -> bool {
        self.source.may_need_expansion_permit()
    }

    fn partition_count(&self) -> usize {
        self.source.partition_count()
    }

    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        self.source.row_index()
    }

    fn dtype(&self) -> &DType {
        &self.projection.table
    }

    fn partition_ranking_hints(
        &self,
        request: &MetadataRequest,
        ordinals: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        self.source
            .partition_ranking_hints(&self.projection.rebind(request)?, ordinals)
    }

    fn partition_plan(
        &self,
        idx: usize,
        demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        let projection = &self.projection;
        let input = demand
            .filter(|_| projection.mappings.is_some())
            .map(|demand| projection.input_demand(demand, true));
        projection.apply(&self.source.partition_plan(idx, input.as_ref())?)
    }
}

#[cfg(test)]
mod tests;
