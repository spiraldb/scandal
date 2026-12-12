//! Validate a file schema once, then adapt its expanded regions on demand.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::plan::{FieldId, PartitionSource, Plan, RowSequence, ScanQuery};

use super::{CastLeaf, FieldMapping, RemapFieldTable};

#[derive(Debug)]
pub(crate) struct FileProjection {
    physical: DType,
    table: DType,
    mappings: Option<Arc<[FieldMapping]>>,
}

impl FileProjection {
    /// Resolve names and types before any file I/O. Equal schemas keep the
    /// original format's evidence and query pushdown path.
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

    pub(crate) fn apply(self: &Arc<Self>, plan: &Arc<Plan>) -> VortexResult<Arc<Plan>> {
        if plan.dtype() != &self.physical {
            vortex_bail!(
                "file expanded to {}, expected {}",
                plan.dtype(),
                self.physical
            );
        }
        match plan.as_ref() {
            Plan::Struct { row_count, fields } => Ok(RemapFieldTable {
                inner: Arc::clone(fields),
                row_count: *row_count,
                table_dtype: self.table.clone(),
                mappings: self
                    .mappings
                    .clone()
                    .ok_or_else(|| vortex_err!("cannot cast struct to {}", self.table))?,
            }
            .into_plan()),
            // Ordinals, types and even the set of available fields can differ.
            Plan::Indexed { data, .. } => self.apply(data),
            Plan::Deleted { data, deletes } => Ok(Arc::new(Plan::Deleted {
                data: self.apply(data)?,
                deletes: Arc::clone(deletes),
            })),
            Plan::Empty { .. } => Ok(Arc::new(Plan::Empty {
                dtype: self.table.clone(),
            })),
            Plan::RowSequence(RowSequence::Stored(children)) => {
                let children = children
                    .iter()
                    .map(|child| self.apply(child))
                    .collect::<VortexResult<_>>()?;
                Plan::try_from_partitions(self.table.clone(), children)
            }
            Plan::RowSequence(sequence @ RowSequence::OnDemand(_)) => {
                Ok(Plan::from_partition_source(Arc::new(ProjectedPartitions {
                    source: sequence.clone(),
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

#[derive(Debug)]
struct ProjectedPartitions {
    source: RowSequence,
    projection: Arc<FileProjection>,
}

impl PartitionSource for ProjectedPartitions {
    fn may_open_files(&self) -> bool {
        self.source.may_open_files()
    }

    fn region_count(&self) -> usize {
        self.source.region_count()
    }

    fn row_count(&self) -> u64 {
        self.source.row_count()
    }

    fn dtype(&self) -> &DType {
        &self.projection.table
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        self.source.scheduling_range(idx)
    }

    fn child_index_at_row(&self, row: u64) -> Option<usize> {
        self.source.child_index_at_row(row)
    }

    fn materialize(&self, idx: usize, _query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        // A narrowed table predicate has no meaning in the file's coordinate system.
        self.projection.apply(&self.source.materialize(idx, None)?)
    }
}

#[cfg(test)]
mod tests;
