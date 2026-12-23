//! Resolve the same physical fields, masks and cache slots for read collection and decode.

use std::sync::Arc;

use vortex_array::dtype::StructFields;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::compile::ScanProgram;
use crate::plan::{
    Field, FieldMask, FieldMaskExt, FieldName, FieldOrdinal, FieldPath, FieldSource, Plan, SlotId,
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

pub(super) struct ProjectedFields<'a> {
    schema: &'a StructFields,
    masks: &'a [FieldMask],
    path: Option<&'a FieldPath>,
    program: Option<&'a ScanProgram>,
    pub singles: Vec<(usize, Arc<Plan>)>,
}

impl<'a> ProjectedFields<'a> {
    pub fn resolve(
        table: &'a dyn FieldSource,
        _row_count: u64,
        masks: &'a [FieldMask],
        path: Option<&'a FieldPath>,
        program: Option<&'a ScanProgram>,
    ) -> VortexResult<Self> {
        let schema = table
            .dtype()
            .as_struct_fields_opt()
            .ok_or_else(|| vortex_err!("FieldSource must have a struct dtype"))?;
        let mut singles = table.field_plans(masks)?;
        if !singles.is_sorted_by_key(|(idx, _)| *idx) {
            singles.sort_unstable_by_key(|(idx, _)| *idx);
        }
        Ok(Self {
            schema,
            masks,
            path,
            program,
            singles,
        })
    }

    pub fn field(&self, index: usize) -> VortexResult<ProjectedField<'a>> {
        let name = self
            .schema
            .field_name(index)
            .ok_or_else(|| vortex_err!("FieldSource index {index} out of bounds"))?;
        let field = Field::Name(name.clone());
        let masks = self.masks.step(&field);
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
