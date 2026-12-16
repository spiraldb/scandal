//! Resolve the same physical fields, masks and cache slots for read collection and decode.

use std::sync::Arc;

use rustc_hash::FxHashSet;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::compile::ScanProgram;
use crate::plan::{
    Field, FieldMask, FieldMaskOps, FieldName, FieldOrdinal, FieldPath, FieldSource, Plan, SlotId,
};

use super::PlanStep;

pub(super) struct ProjectedField<'a> {
    pub index: usize,
    pub name: &'a FieldName,
    pub masks: Vec<FieldMask>,
    pub path: Option<FieldPath>,
    pub slot: Option<SlotId>,
}

impl ProjectedField<'_> {
    pub fn step(&self) -> PlanStep {
        PlanStep::Field(self.index)
    }
}

pub(super) struct ProjectedGroup<'a> {
    pub plan: Arc<Plan>,
    pub fields: Vec<ProjectedField<'a>>,
    pub step: PlanStep,
}

pub(super) struct ProjectedFields<'a> {
    schema: &'a StructFields,
    masks: &'a [FieldMask],
    path: Option<&'a FieldPath>,
    program: Option<&'a ScanProgram>,
    pub groups: Vec<ProjectedGroup<'a>>,
    pub singles: Vec<(usize, Arc<Plan>)>,
}

impl<'a> ProjectedFields<'a> {
    pub fn resolve(
        table: &'a dyn FieldSource,
        row_count: u64,
        masks: &'a [FieldMask],
        path: Option<&'a FieldPath>,
        program: Option<&'a ScanProgram>,
    ) -> VortexResult<Self> {
        let schema = table
            .dtype()
            .as_struct_fields_opt()
            .ok_or_else(|| vortex_err!("FieldSource must have a struct dtype"))?;
        let groups = table.field_groups(masks)?;
        let mut projection = Self {
            schema,
            masks,
            path,
            program,
            groups: Vec::with_capacity(groups.len()),
            singles: Vec::new(),
        };
        if groups.is_empty() {
            // Keep the format's allocation and bind one field at a time on the common path.
            projection.singles = table.field_plans(masks)?;
            if !projection.singles.is_sorted_by_key(|(idx, _)| *idx) {
                projection.singles.sort_unstable_by_key(|(idx, _)| *idx);
            }
            return Ok(projection);
        }

        let mut covered = FxHashSet::default();
        for group in groups {
            // The enclosing table supplies validity. Discarding a nullable wrapper here
            // would silently expose values in rows the group had marked null.
            let DType::Struct(packed, Nullability::NonNullable) = group.leaf.dtype() else {
                vortex_bail!("FieldGroup must produce a non-nullable struct");
            };
            if group.field_indices.is_empty()
                || packed.nfields() != group.field_indices.len()
                || group.leaf.row_count() != row_count
            {
                vortex_bail!("FieldGroup shape does not match its mapping or parent row count");
            }
            let mut fields = Vec::with_capacity(group.field_indices.len());
            for (ordinal, index) in group.field_indices.into_iter().enumerate() {
                let field = projection.field(index)?;
                if !covered.insert(index) {
                    vortex_bail!("Overlapping FieldGroup mappings for field {index}");
                }
                if packed.field_name(ordinal) != Some(field.name)
                    || packed.field_by_index(ordinal) != schema.field_by_index(index)
                {
                    vortex_bail!("FieldGroup column {ordinal} does not match parent field {index}");
                }
                fields.push(field);
            }
            // Key by a member instead of the group's position in this projection.
            let first = fields[0].index;
            projection.groups.push(ProjectedGroup {
                plan: Arc::new(Plan::Leaf(group.leaf)),
                fields,
                step: PlanStep::Group(first),
            });
        }

        let requested = FieldMaskOps::resolve_struct_indices(table.dtype(), masks);
        if requested.iter().any(|idx| !covered.contains(idx)) {
            projection.singles = table.field_plans(masks)?;
            projection.singles.retain(|(idx, _)| !covered.contains(idx));
        }
        if covered.len() + projection.singles.len() != requested.len()
            || projection
                .singles
                .iter()
                .any(|(idx, _)| !covered.insert(*idx))
            || requested.iter().any(|idx| !covered.contains(idx))
        {
            vortex_bail!("FieldGroup and individual fields do not cover the projection exactly");
        }
        Ok(projection)
    }

    pub fn field(&self, index: usize) -> VortexResult<ProjectedField<'a>> {
        let name = self
            .schema
            .field_name(index)
            .ok_or_else(|| vortex_err!("FieldSource index {index} out of bounds"))?;
        let field = Field::Name(name.clone());
        let masks = FieldMaskOps::step(self.masks, &field);
        if masks.is_empty() {
            vortex_bail!("FieldSource returned unrequested field {index}");
        }
        let path = self.path.map(|p| p.clone().push(field));
        let slot = self.program.and_then(|program| {
            if !masks.iter().any(FieldMask::matches_all) {
                None
            } else if self.path.is_some_and(FieldPath::is_root) {
                Some(program.slot_for_field_ordinal(FieldOrdinal(index)))
            } else {
                path.as_ref().and_then(|p| program.slot_for_path(p))
            }
        });
        Ok(ProjectedField {
            index,
            name,
            masks,
            path,
            slot,
        })
    }
}
