//! Assemble a struct from individually planned fields.

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, StructArray};
use vortex_array::dtype::{FieldName, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;

use super::{DecodeScope, Decoder, PlanStep};
use crate::plan::{FieldMask, FieldSource, Plan};
use crate::scan::compute::fields::{ProjectedField, ProjectedFields};

struct DecodedField {
    name: FieldName,
    array: ArrayRef,
}

impl DecodedField {
    fn new(field: &ProjectedField<'_>, array: ArrayRef) -> Self {
        Self {
            name: field.name.clone(),
            array,
        }
    }
}

impl Decoder<'_> {
    pub(super) fn structure(
        &mut self,
        scope: DecodeScope<'_>,
        fields: &dyn FieldSource,
        row_count: u64,
    ) -> VortexResult<ArrayRef> {
        let projected = ProjectedFields::resolve(
            fields,
            row_count,
            scope.masks,
            scope.field,
            self.bindings.program,
        )?;
        let mut names = Vec::with_capacity(projected.singles.len());
        let mut cols = Vec::with_capacity(projected.singles.len());
        for (index, child) in &projected.singles {
            let field = projected.field(*index)?;
            let decoded = self.single_field(scope, &field, child)?;
            names.push(decoded.name);
            cols.push(decoded.array);
        }
        let len = match cols.first() {
            Some(array) => array.len(),
            None => usize::try_from(scope.rows.len())?,
        };
        let validity = self.struct_validity(scope, fields)?;
        let names: FieldNames = names.into_iter().collect();
        Ok(StructArray::try_new(names, cols, len, validity)?.into_array())
    }

    fn single_field(
        &mut self,
        scope: DecodeScope<'_>,
        field: &ProjectedField<'_>,
        child: &Plan,
    ) -> VortexResult<DecodedField> {
        if let Some(slot) = field.slot
            && let Some(cached) = self.cache.col_cache.get_or_materialize(slot, scope.rows)?
        {
            return Ok(DecodedField::new(field, cached));
        }
        let array = self.decode(
            child,
            DecodeScope {
                masks: &field.masks,
                path: &scope.path.push(field.step()),
                field: field.path.as_ref(),
                ..scope
            },
        )?;
        Ok(self.decoded_field(scope, field, array))
    }

    fn decoded_field(
        &mut self,
        scope: DecodeScope<'_>,
        field: &ProjectedField<'_>,
        array: ArrayRef,
    ) -> DecodedField {
        if self.bindings.cache_root_fields
            && scope.is_root()
            && let Some(slot) = field.slot
        {
            self.cache
                .col_cache
                .insert(slot, scope.rows.clone(), array.clone());
        }
        DecodedField::new(field, array)
    }

    fn struct_validity(
        &mut self,
        scope: DecodeScope<'_>,
        fields: &dyn FieldSource,
    ) -> VortexResult<Validity> {
        if self.bindings.skip_root_validity && scope.path.is_root_struct() {
            return Ok(if fields.dtype().is_nullable() {
                Validity::AllValid
            } else {
                Validity::NonNullable
            });
        }
        if let Some(plan) = fields.validity()? {
            let array = self.decode(
                &plan,
                DecodeScope::physical(
                    scope.rows,
                    &[FieldMask::All],
                    &scope.path.push(PlanStep::StructValidity),
                ),
            )?;
            let valid = array.execute::<BoolArray>(self.ctx)?;
            Ok(Validity::from(valid.to_bit_buffer()))
        } else if fields.dtype().is_nullable() {
            Ok(Validity::AllValid)
        } else {
            Ok(Validity::NonNullable)
        }
    }
}
