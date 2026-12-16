//! Decode children whose physical row domain differs from the parent.

use std::sync::Arc;

use vortex_array::arrays::{ChunkedArray, DictArray};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{DecodeScope, Decoder, PlanStep};
use crate::morsel::CanonicalSlots;
use crate::plan::{FieldMask, FieldMaskOps, PartitionSequence, Plan, ShareId};
use crate::scan::compute::step_list_element_masks;

impl Decoder<'_> {
    pub(super) fn concat(
        &mut self,
        scope: DecodeScope<'_>,
        seq: &PartitionSequence,
    ) -> VortexResult<ArrayRef> {
        let single = seq.partition_count() == 1;
        // Root slots are keyed by local rows, which can coincide in adjacent partitions.
        let isolate_slots = (scope.is_root() || self.bindings.program.is_none()) && !single;
        let mut chunks = Vec::new();
        for part in seq.selected(scope.rows) {
            let part = part?;
            let child = part.partition_plan(None)?;
            if child.is_proven_empty() {
                vortex_bail!(
                    "cannot decode selected rows of pruned partition {}",
                    part.index
                );
            }
            if isolate_slots {
                self.cache.col_cache.clear();
            }
            let chunk = self.decode(
                &child,
                DecodeScope {
                    rows: &part.local_rows,
                    path: &scope.path.push(PlanStep::Child(part.index)),
                    ..scope
                },
            )?;
            if chunk.len() as u64 != part.local_rows.len() {
                vortex_bail!(
                    "partition {} decoded {} rows for {} selected positions",
                    part.index,
                    chunk.len(),
                    part.local_rows.len()
                );
            }
            if single {
                return Ok(chunk);
            }
            if isolate_slots {
                self.cache.col_cache.clear();
            }
            chunks.push(chunk);
        }
        match chunks.as_slice() {
            [] => {
                let dtype = FieldMaskOps::project_dtype(seq.dtype(), scope.masks);
                Canonical::try_empty(&dtype).map(IntoArray::into_array)
            }
            [_] => Ok(chunks.remove(0)),
            [first, ..] => {
                let dtype = first.dtype().clone();
                Ok(ChunkedArray::try_new(chunks, dtype)?.into_array())
            }
        }
    }

    pub(super) fn dictionary(
        &mut self,
        scope: DecodeScope<'_>,
        codes: &Plan,
        values: &Arc<Plan>,
        share_id: ShareId,
        all_values_referenced: bool,
    ) -> VortexResult<ArrayRef> {
        let codes_arr = self.decode(
            codes,
            DecodeScope::physical(
                scope.rows,
                &[FieldMask::All],
                &scope.path.push(PlanStep::DictCodes),
            ),
        )?;
        let slots = self.bindings.canonical_slots;
        let program = self.bindings.program;
        let full_values = scope.masks.iter().any(FieldMask::matches_all);
        let mut decode_values = || {
            let rows = values.dictionary_value_rows()?;
            self.decode(
                values,
                DecodeScope::physical(&rows, scope.masks, &scope.path.push(PlanStep::DictValues)),
            )
        };
        let mut values_arr = if program.is_some() && full_values {
            slots.get_or_decode_values(share_id, values, decode_values)?
        } else {
            decode_values()?
        };
        let canonicalize = scope.allow_canonicalize
            && scope.field.is_none_or(|path| {
                program.is_some_and(|program| program.should_canonicalize_dict_path(path))
            });
        if canonicalize
            && full_values
            && !values_arr.is_canonical()
            && !CanonicalSlots::should_sparse_take(codes_arr.len(), values_arr.len())
        {
            values_arr = slots.get_or_insert_with(share_id, &values_arr, |v| {
                v.clone()
                    .execute::<Canonical>(self.ctx)
                    .map(IntoArray::into_array)
            })?;
        }
        let mut dict = DictArray::try_new(codes_arr, values_arr)?;
        if all_values_referenced && codes.row_domain().exact_rows() == Some(dict.len() as u64) {
            // SAFETY: `Plan::Dict` guarantees all values are referenced on an unfiltered full read.
            dict = unsafe { dict.set_all_values_referenced(true) };
        }
        Ok(dict.into_array())
    }

    pub(super) fn list(
        &mut self,
        scope: DecodeScope<'_>,
        row_count: u64,
        dtype: &DType,
        elements: &Plan,
    ) -> VortexResult<ArrayRef> {
        if scope
            .rows
            .bounds()
            .is_none_or(|bounds| bounds.start >= row_count)
        {
            let pruned = FieldMaskOps::project_dtype(dtype, scope.masks);
            return Canonical::try_empty(&pruned).map(IntoArray::into_array);
        }
        let resolved = self
            .cache
            .get_resolved_list(scope.path, scope.rows)
            .cloned()
            .ok_or_else(|| {
                vortex_err!("Internal error: unresolved Plan::List in ComputeWork::execute")
            })?;
        let masks = step_list_element_masks(scope.masks);
        let array = if resolved.elem_rows.is_empty() {
            let dtype = dtype
                .as_list_element_opt()
                .map(|d| FieldMaskOps::project_dtype(d.as_ref(), &masks))
                .ok_or_else(|| vortex_err!("expected List DType"))?;
            Canonical::try_empty(&dtype)?.into_array()
        } else {
            self.decode(
                elements,
                DecodeScope {
                    rows: &resolved.elem_rows,
                    masks: &masks,
                    path: &scope.path.push(PlanStep::ListElements),
                    field: None,
                    allow_canonicalize: scope.allow_canonicalize,
                },
            )?
        };
        resolved.assemble(array, self.ctx)
    }
}
