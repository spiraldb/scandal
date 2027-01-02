//! Assemble the virtual row and run post-filter and projection in that order.
use scandal_vortex_kernels::output;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, RunEnd, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Field, FieldNames, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use super::Expansion;
use super::filter::{filter_virtual_row_preserving_run_end, materialize_gather_take};
use crate::kernel::positions::{apply_bound_with_row_idx, expr_contains_row_idx};
use crate::scan::Batch;
use scandal_list::{Kind, Resolved};
use scandal_vortex_kernels::fields::{apply_bound_rebound, mask::rebind_bound_expr};
use scandal_vortex_kernels::project::execute_projected_array;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::expr::BoundExpression;

pub(super) fn build_ends_array(ends: &[u64], last: u64, alloc: &BufferAllocatorRef) -> ArrayRef {
    if last <= i32::MAX as u64 {
        output::primitive(alloc, ends.iter().map(|&end| end as u32)).into_array()
    } else {
        output::primitive(alloc, ends.iter().copied()).into_array()
    }
}

impl Batch {
    pub(crate) fn apply(
        &self,
        expr: &BoundExpression,
        alloc: &BufferAllocatorRef,
    ) -> VortexResult<ArrayRef> {
        if !expr_contains_row_idx(expr) {
            return apply_bound_rebound(self.array.clone(), expr);
        }
        let mut ids = alloc.with_capacity::<u64>(self.rows.len() as usize);
        self.rows.visit_runs(|run| ids.extend(run));
        let ids = PrimitiveArray::new(ids.freeze(), Validity::NonNullable).into_array();
        let ids = if let Some(ends) = self.rows.ends() {
            wrap_in_run_end(ends.clone(), ids, self.array.len())
        } else {
            ids
        };
        let rebound = rebind_bound_expr(expr, self.array.dtype())?;
        apply_bound_with_row_idx(&rebound, &self.array, &ids)
    }
}

impl Expansion {
    pub(super) fn assemble(
        &self,
        decoded: Batch,
        map: &Resolved<'_, u64>,
        synthetic: bool,
        selected: Option<ArrayRef>,
        mut counts: Option<&mut Vec<u64>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Batch>> {
        let spec = self;
        let input = self.input_dtype(counts.is_some());
        let mut total = 0u64;
        let mut ends = Vec::new();
        let mut parents = Vec::new();
        let mut gather = false;
        let counting = counts.is_some() && spec.post_filter.is_none();
        if !counting {
            ends.reserve(decoded.array.len());
            parents.reserve(decoded.array.len());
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
        let element = if input.is_none() || !self.masks.project_element {
            None
        } else {
            let mut array = match selected {
                None => {
                    ConstantArray::new(Scalar::null(self.element.as_nullable()), len).into_array()
                }
                Some(array) if gather => {
                    let indices = if synthetic {
                        output::nullable(
                            ctx.allocator(),
                            map.unnest(spec.null_handling, true).map(|(_, i)| i),
                        )
                    } else {
                        output::primitive(
                            ctx.allocator(),
                            map.lists().flat_map(|list| list.elements()),
                        )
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
        let target = element.map(|arr| (spec.list_path.parts(), arr));
        self.finish(decoded, parents, ends, target.as_slice(), counts, ctx)
    }

    pub(super) fn finish(
        &self,
        mut decoded: Batch,
        parents: Vec<u64>,
        ends: Vec<u64>,
        elements: &[(&[Field], ArrayRef)],
        counts: Option<&mut Vec<u64>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Batch>> {
        let input = self.input_dtype(counts.is_some());
        let Some(&total) = ends.last() else {
            return Ok(None);
        };
        let len = usize::try_from(total)?;
        let ends_arr = build_ends_array(&ends, total, ctx.allocator());
        let mut parent = (self.masks.project_parent
            || self.null_handling.preserves_nulls()
            || !self.siblings.is_empty())
        .then(|| decoded.array.clone());
        if parents.len() != decoded.array.len() {
            let mask =
                Mask::from_indices(decoded.array.len(), parents.into_iter().map(|i| i as usize));
            decoded.rows.select(&mask, None)?;
            if let Some(array) = parent {
                parent = Some(super::materialize_filter_preserving_encodings(
                    array.filter(mask)?,
                    ctx,
                )?);
            }
        }
        let row = VirtualRows {
            ends: &ends_arr,
            len,
        }
        .assemble(parent, elements, input, ctx)?;
        decoded.array = row;
        finish_unnest_virtual_row(decoded, ends_arr, self, counts, ctx)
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
        elements: &[(&[Field], ArrayRef)],
        virtual_input: Option<&DType>,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let ends_arr = self.ends;
        let total_len = self.len;
        if let Some((_, values)) = elements.iter().find(|(path, _)| path.is_empty()) {
            return Ok(values.clone());
        }
        let Some(virtual_input) = virtual_input else {
            return Ok(StructArray::try_new(
                FieldNames::empty(),
                Vec::new(),
                total_len,
                Validity::NonNullable,
            )?
            .into_array());
        };
        let DType::Struct(fields, nullability) = virtual_input else {
            vortex_bail!("Expected a virtual struct in UNNEST");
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
            let mut children = smallvec::SmallVec::<[(&[Field], ArrayRef); 1]>::new();
            for (path, values) in elements {
                if let Some((Field::Name(first), rest)) = path.split_first()
                    && first == name
                {
                    children.push((rest, values.clone()));
                }
            }
            if !children.is_empty() {
                columns.push(self.assemble(
                    sibling,
                    &children,
                    fields.field_by_index(idx).as_ref(),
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
    mut batch: Batch,
    ends_arr: ArrayRef,
    spec: &Expansion,
    counts: Option<&mut Vec<u64>>,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<Option<Batch>> {
    batch.rows.repeat(ends_arr.clone());
    if let Some(post_expr) = &spec.post_filter {
        let post = batch.apply(
            post_expr.as_ref().map_err(Clone::clone)?,
            exec_ctx.allocator(),
        )?;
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
        if surv < batch.array.len() {
            let (filtered, new_ends, run_keep_mask) = filter_virtual_row_preserving_run_end(
                batch.array,
                &ends_arr,
                &post_mask,
                surv,
                exec_ctx,
            )?;
            batch.array = filtered;
            batch.rows.select(&run_keep_mask, Some(new_ends))?;
        }
    }
    let projection = spec.projection.as_ref().map_err(Clone::clone)?;
    if !projection.is_root() {
        batch.array =
            execute_projected_array(batch.apply(projection, exec_ctx.allocator())?, exec_ctx)?;
    }
    Ok(Some(batch))
}
