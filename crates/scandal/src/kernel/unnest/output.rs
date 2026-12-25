//! Assemble the virtual row and run post-filter and projection in that order.
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, RunEnd, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Field, FieldNames, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use crate::compile::{ScanProgram, apply_bound_rebound, rebind_bound_expr};
use crate::kernel::project::{apply_bound_with_row_idx, execute_projected_array, expr_contains_row_idx};
use crate::plan::{RowSet, UnnestSpec};
use super::{Evaluation, UnnestFinalPlan};
use super::filter::{filter_virtual_row_preserving_run_end, materialize_gather_take};

impl<B> UnnestFinalPlan<B> {
    pub(crate) fn assemble_elements(
        &self,
        elements: Option<ArrayRef>,
        dtype: &DType,
        spec: &UnnestSpec,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let mut assembled = match (elements, &self.elem_gather_indices) {
            (None, _) => {
                ConstantArray::new(Scalar::null(dtype.as_nullable()), self.total_unnested_rows)
                    .into_array()
            }
            (Some(k_arr), None) => k_arr,
            (Some(k_arr), Some(indices)) => {
                materialize_gather_take(&k_arr, indices.clone(), exec_ctx)?
            }
        };
        if spec.null_handling.preserves_nulls() && !assembled.dtype().is_nullable() {
            assembled = execute_projected_array(
                assembled.cast(assembled.dtype().as_nullable())?,
                exec_ctx,
            )?;
        }
        Ok(assembled)
    }

    pub(crate) fn finish(
        &self,
        parent_struct_opt: Option<ArrayRef>,
        elem_col_opt: Option<ArrayRef>,
        parent_start: u64,
        snapshot: &impl Evaluation,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let spec = snapshot.program()
            .unnest_spec()
            .ok_or_else(|| vortex_err!("Missing UNNEST spec"))?;
        let cu = snapshot.program()
            .compiled_unnest()
            .ok_or_else(|| vortex_err!("Missing compiled UNNEST"))?;
        let virtual_row = VirtualRows {
            ends: &self.ends_arr,
            len: self.total_unnested_rows,
            ancestor_nulls: &self.ancestor_nulls,
        }
        .assemble(
            parent_struct_opt,
            elem_col_opt,
            cu.masks.virtual_input.as_ref(),
            spec.list_path.parts(),
            exec_ctx,
        )?;

        finish_unnest_virtual_row(
            virtual_row,
            &self.ends_arr,
            &self.surviving_parent_rows,
            parent_start,
            spec,
            snapshot,
            exec_ctx,
        )
    }
}

struct VirtualRows<'a> {
    ends: &'a ArrayRef,
    len: usize,
    ancestor_nulls: &'a [(usize, usize)],
}

impl VirtualRows<'_> {
    /// Walk the requested virtual schema in order. Parent decoding may omit the list
    /// entirely (direct path) or retain it alongside extra fields (decoded fallback).
    fn assemble(
        &self,
        parent: Option<ArrayRef>,
        element: Option<ArrayRef>,
        virtual_input: Option<&DType>,
        list_parts: &[Field],
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let ends_arr = self.ends;
        let total_len = self.len;
        if list_parts.is_empty() || virtual_input.is_none() {
            return match element {
                Some(ec) => Ok(ec),
                None => Ok(StructArray::try_new(
                    FieldNames::empty(),
                    Vec::new(),
                    total_len,
                    Validity::NonNullable,
                )?
                .into_array()),
            };
        }

        let Some((Field::Name(target_name), rest)) = list_parts.split_first() else {
            vortex_bail!("UnnestSpec list_path must consist of Field::Name steps");
        };
        let Some(DType::Struct(fields, nullability)) = virtual_input else {
            vortex_bail!("Expected a virtual struct containing '{target_name}'");
        };
        let parent = parent
            .map(|arr| arr.execute::<StructArray>(exec_ctx))
            .transpose()?;
        let validity = match &parent {
            Some(st) => expand_struct_validity_with_run_end(
                st.struct_validity(),
                ends_arr,
                total_len,
                exec_ctx,
            )?,
            None if *nullability == Nullability::Nullable => {
                // Without sibling reads the offset phase is the only owner of
                // ancestor validity. Each synthesized row occupies one run.
                let mut valid = None;
                for &(distance, run) in self.ancestor_nulls {
                    if distance == list_parts.len() {
                        valid
                            .get_or_insert_with(|| BitBufferMut::new_set(ends_arr.len()))
                            .unset(run);
                    }
                }
                match valid {
                    Some(bits) => expand_struct_validity_with_run_end(
                        Validity::from(bits.freeze()),
                        ends_arr,
                        total_len,
                        exec_ctx,
                    )?,
                    None => Validity::AllValid,
                }
            }
            None => Validity::NonNullable,
        };
        let mut columns = Vec::with_capacity(fields.nfields());
        for (idx, name) in fields.names().iter().enumerate() {
            let sibling = parent.as_ref().and_then(|st| {
                st.struct_fields()
                    .find(name)
                    .map(|i| st.unmasked_field(i).clone())
            });
            if name == target_name {
                columns.push(self.assemble(
                    sibling,
                    element.clone(),
                    fields.field_by_index(idx).as_ref(),
                    rest,
                    exec_ctx,
                )?);
            } else {
                let values =
                    sibling.ok_or_else(|| vortex_err!("Missing UNNEST parent field '{name}'"))?;
                columns.push(wrap_in_run_end(ends_arr.clone(), values, total_len));
            }
        }
        Ok(
            StructArray::try_new(fields.names().clone(), columns, total_len, validity)?
                .into_array(),
        )
    }
}

#[inline]
pub(super) fn wrap_in_run_end(ends: ArrayRef, values: ArrayRef, total_len: usize) -> ArrayRef {
    // SAFETY: `ends` is a non-nullable unsigned integer `PrimitiveArray` of strictly increasing
    // positive values whose length equals `values.len()` and whose last value equals `total_len`.
    unsafe { RunEnd::new_unchecked(ends, values, 0, total_len) }.into_array()
}

fn expand_struct_validity_with_run_end(
    parent_validity: Validity,
    ends_arr: &ArrayRef,
    total_len: usize,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Validity> {
    match parent_validity {
        Validity::NonNullable => Ok(Validity::NonNullable),
        Validity::AllValid => Ok(Validity::AllValid),
        Validity::AllInvalid => Ok(Validity::AllInvalid),
        Validity::Array(v_arr) => {
            let re = wrap_in_run_end(ends_arr.clone(), v_arr, total_len);
            let bools = re.execute::<BoolArray>(exec_ctx)?;
            Ok(Validity::from(bools.to_bit_buffer()))
        }
    }
}

fn finish_unnest_virtual_row(
    mut virtual_row: ArrayRef,
    ends_arr: &ArrayRef,
    surviving_parent_rows: &RowSet,
    parent_start: u64,
    spec: &UnnestSpec,
    snapshot: &impl Evaluation,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    // Evaluate both expressions against the same physical parents. The
    // post-filter sees the original runs and projection sees the survivors.
    let mut active_ends = ends_arr.clone();
    let mut post_run_keep: Option<Mask> = None;
    if let Some(post_expr) = &spec.post_filter {
        let live_post = ScanProgram::snapshot_dynamic_expr(post_expr);
        let post = if expr_contains_row_idx(&live_post) {
            let row_ids = wrap_in_run_end(
                ends_arr.clone(),
                snapshot.row_indices(parent_start, surviving_parent_rows)?,
                virtual_row.len(),
            );
            let rebound = rebind_bound_expr(&live_post, virtual_row.dtype())?;
            apply_bound_with_row_idx(&rebound, &virtual_row, &row_ids)?
        } else {
            apply_bound_rebound(virtual_row.clone(), &live_post)?
        };
        let post_mask = post
            .execute::<BoolArray>(exec_ctx)?
            .to_mask_fill_null_false(exec_ctx)?;
        let surv = post_mask.true_count();
        if surv == 0 {
            return Ok(None);
        }
        if surv < virtual_row.len() {
            let (filtered, new_ends, run_keep_mask) = filter_virtual_row_preserving_run_end(
                virtual_row,
                ends_arr,
                &post_mask,
                surv,
                exec_ctx,
            )?;
            virtual_row = filtered;
            active_ends = new_ends;
            post_run_keep = Some(run_keep_mask);
        }
    }

    let proj_expr = &spec.projection;
    let out_arr = if proj_expr.is_root() {
        virtual_row
    } else if expr_contains_row_idx(proj_expr) {
        let selected;
        let parents = if let Some(mask) = post_run_keep {
            selected = surviving_parent_rows.intersect_by_rank(&mask);
            &selected
        } else {
            surviving_parent_rows
        };
        let parent_ids_arr = snapshot.row_indices(parent_start, parents)?;
        let row_ids_arr = if parent_ids_arr.len() == 1 {
            let sc = parent_ids_arr.execute_scalar(0, exec_ctx)?;
            ConstantArray::new(sc, virtual_row.len()).into_array()
        } else {
            wrap_in_run_end(active_ends, parent_ids_arr, virtual_row.len())
        };
        let rebound = rebind_bound_expr(proj_expr, virtual_row.dtype())?;
        let applied = snapshot.project(
            &rebound,
            &virtual_row,
            Some(&row_ids_arr),
            exec_ctx,
        )?;
        execute_projected_array(applied, exec_ctx)?
    } else {
        let rebound = rebind_bound_expr(proj_expr, virtual_row.dtype())?;
        let applied =
            snapshot.project(&rebound, &virtual_row, None, exec_ctx)?;
        execute_projected_array(applied, exec_ctx)?
    };

    if out_arr.is_empty() {
        Ok(None)
    } else {
        Ok(Some(out_arr))
    }
}

