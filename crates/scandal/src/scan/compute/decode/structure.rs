//! Assemble a struct from individually planned fields and packed field groups.

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, StructArray};
use vortex_array::dtype::{FieldName, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::{VortexResult, vortex_bail};

use super::{DecodeScope, Decoder, PlanStep};
use crate::plan::{FieldMask, FieldSource, Plan};
use crate::scan::compute::fields::{ProjectedField, ProjectedFields, ProjectedGroup};

struct DecodedField {
    index: usize,
    name: FieldName,
    array: ArrayRef,
}

impl DecodedField {
    fn new(field: &ProjectedField<'_>, array: ArrayRef) -> Self {
        Self {
            index: field.index,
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
        let mut append = |field: DecodedField| {
            names.push(field.name);
            cols.push(field.array);
        };
        // Only a packed projection needs temporary storage to restore schema order.
        let mut packed = Vec::new();
        for group in &projected.groups {
            self.field_group(scope, group, &mut packed)?;
        }
        for (index, child) in &projected.singles {
            let field = projected.field(*index)?;
            let decoded = self.single_field(scope, &field, child)?;
            if projected.groups.is_empty() {
                append(decoded);
            } else {
                packed.push(decoded);
            }
        }
        packed.sort_unstable_by_key(|field| field.index);
        packed.into_iter().for_each(append);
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

    fn field_group(
        &mut self,
        scope: DecodeScope<'_>,
        group: &ProjectedGroup<'_>,
        assembled: &mut Vec<DecodedField>,
    ) -> VortexResult<()> {
        // A partial cache hit still requires decoding the entire packed group.
        let start = assembled.len();
        for field in &group.fields {
            let Some(slot) = field.slot else { break };
            let Some(cached) = self.cache.col_cache.get_or_materialize(slot, scope.rows)? else {
                break;
            };
            assembled.push(DecodedField::new(field, cached));
        }
        if assembled.len() - start == group.fields.len() {
            return Ok(());
        }
        assembled.truncate(start);
        let array = self.decode(
            &group.plan,
            DecodeScope {
                masks: &[FieldMask::All],
                path: &scope.path.push(group.step),
                field: None,
                ..scope
            },
        )?;
        let packed = array.execute::<StructArray>(self.ctx)?;
        // Check the actual order as well as the declared mapping before any cache writes.
        if packed.dtype() != group.plan.dtype() || u64::try_from(packed.len())? != scope.rows.len()
        {
            vortex_bail!("Decoded FieldGroup does not match its declared schema or row count");
        }
        for (field, col) in group.fields.iter().zip(packed.iter_unmasked_fields()) {
            let array = self
                .bindings
                .project_leaf(col.clone(), &field.masks, false, self.ctx)?;
            assembled.push(self.decoded_field(scope, field, array));
        }
        Ok(())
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
