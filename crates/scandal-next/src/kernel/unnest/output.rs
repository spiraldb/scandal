//! Assemble the virtual row and run post-filter and projection in that order.
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, RunEnd, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Field, FieldNames, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use super::Expansion;
use super::filter::{filter_virtual_row_preserving_run_end, materialize_gather_take};
use crate::fields::{apply_bound_rebound, rebind_bound_expr};
use crate::kernel::project::{
    apply_bound_with_row_idx, execute_projected_array, expr_contains_row_idx,
};
use crate::plan::{RowSet, UnnestSpec};
use scandal_next_list::{Kind, Resolved};
use vortex_array::arrays::PrimitiveArray;

pub(super) fn build_ends_array(ends: &[u64], last: u64) -> ArrayRef {
    if last <= i32::MAX as u64 {
        PrimitiveArray::from_iter(ends.iter().map(|&end| end as u32)).into_array()
    } else {
        PrimitiveArray::from_iter(ends.iter().copied()).into_array()
    }
}

fn row_indices(rows: &RowSet) -> ArrayRef {
    let mut ids = BufferMut::<u64>::with_capacity(rows.len() as usize);
    rows.visit_runs(|run| ids.extend(run));
    PrimitiveArray::new(ids.freeze(), Validity::NonNullable).into_array()
}

impl Expansion {
    pub(super) fn assemble(
        &self,
        decoded: ArrayRef,
        map: &Resolved<'_, u64>,
        synthetic: bool,
        selected: Option<ArrayRef>,
        mut counts: Option<&mut Vec<u64>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let spec = &self.spec;
        let input = self.input_dtype(counts.is_some());
        let mut total = 0u64;
        let mut ends = Vec::new();
        let mut parents = Vec::new();
        let mut gather = false;
        let counting = counts.is_some() && spec.post_filter.is_none();
        if !counting {
            ends.reserve(decoded.len());
            parents.reserve(decoded.len());
        }
        for list in map.lists() {
            let n = list.unnest_count(spec.null_handling, synthetic);
            if n > 0 {
                gather |= list.kind() != Kind::Elements || list.elements().start != total;
                total = total
                    .checked_add(n)
                    .ok_or_else(|| vortex_err!("UNNEST row count overflow"))?;
                if !counting {
                    parents.push(list.parent);
                    ends.push(total);
                }
            }
            if let Some(counts) = &mut counts {
                counts.push(total);
            }
        }
        if counting || total == 0 {
            return Ok(None);
        }
        let len = usize::try_from(total)?;
        let ends_arr = build_ends_array(&ends, total);
        let surviving = RowSet::from_indices(parents)?;
        let parent = if !self.masks.project_parent && !synthetic {
            None
        } else if surviving.len() == decoded.len() as u64 {
            Some(decoded)
        } else {
            let mask =
                RowSet::from_range(0..decoded.len() as u64).subset_positional_mask(&surviving);
            Some(super::materialize_filter_preserving_encodings(
                decoded.filter(mask)?,
                ctx,
            )?)
        };
        let element = if input.is_none() || !self.masks.project_element {
            None
        } else {
            let mut array = match selected {
                None => {
                    ConstantArray::new(Scalar::null(self.element.as_nullable()), len).into_array()
                }
                Some(array) if gather => {
                    let indices = if synthetic {
                        PrimitiveArray::from_option_iter(
                            map.unnest(spec.null_handling, true).map(|(_, i)| i),
                        )
                    } else {
                        PrimitiveArray::from_iter(map.lists().flat_map(|list| list.elements()))
                    }
                    .into_array();
                    materialize_gather_take(&array, indices, ctx)?
                }
                Some(array) => array,
            };
            if spec.null_handling.preserves_nulls() && !array.dtype().is_nullable() {
                array = execute_projected_array(array.cast(array.dtype().as_nullable())?, ctx)?;
            }
            Some(array)
        };
        let row = VirtualRows {
            ends: &ends_arr,
            len,
        }
        .assemble(parent, element, input, spec.list_path.parts(), ctx)?;
        finish_unnest_virtual_row(row, &ends_arr, &surviving, spec, counts, ctx)
    }
}

struct VirtualRows<'a> {
    ends: &'a ArrayRef,
    len: usize,
}

impl VirtualRows<'_> {
    /// Repeat siblings along the list path, retaining each enclosing validity.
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
            None if *nullability == Nullability::Nullable => Validity::AllValid,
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
    spec: &UnnestSpec,
    counts: Option<&mut Vec<u64>>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    // Evaluate both expressions against the same physical parents. The
    // post-filter sees the original runs and projection sees the survivors.
    let mut active_ends = ends_arr.clone();
    let mut post_run_keep: Option<Mask> = None;
    if let Some(post_expr) = &spec.post_filter {
        let live_post = crate::condition::snapshot_dynamic_expr(post_expr);
        let post = if expr_contains_row_idx(&live_post) {
            let row_ids = wrap_in_run_end(
                ends_arr.clone(),
                row_indices(surviving_parent_rows),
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
        if let Some(ends) = counts {
            let bits = post_mask.to_bit_buffer();
            let mut selected = bits.set_indices().peekable();
            let mut total = 0;
            for end in ends {
                while selected.next_if(|&index| index < *end as usize).is_some() {
                    total += 1;
                }
                *end = total;
            }
            return Ok(None);
        }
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
            selected = surviving_parent_rows.try_intersect_by_rank(&mask)?;
            &selected
        } else {
            surviving_parent_rows
        };
        let parent_ids_arr = row_indices(parents);
        let row_ids_arr = if parent_ids_arr.len() == 1 {
            let sc = parent_ids_arr.execute_scalar(0, exec_ctx)?;
            ConstantArray::new(sc, virtual_row.len()).into_array()
        } else {
            wrap_in_run_end(active_ends, parent_ids_arr, virtual_row.len())
        };
        let rebound = rebind_bound_expr(proj_expr, virtual_row.dtype())?;
        let applied = apply_bound_with_row_idx(&rebound, &virtual_row, &row_ids_arr)?;
        execute_projected_array(applied, exec_ctx)?
    } else {
        let applied = apply_bound_rebound(virtual_row, proj_expr)?;
        execute_projected_array(applied, exec_ctx)?
    };

    if out_arr.is_empty() {
        Ok(None)
    } else {
        Ok(Some(out_arr))
    }
}
