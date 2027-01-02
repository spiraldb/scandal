//! Side-by-side expansion aligns lists by logical position within each parent.
//! One run per nonempty parent drives all children, repeated values and row ids.
use scandal_list::Resolved;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{ConstantArray, Dict, DictArray, Primitive, PrimitiveArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::match_each_native_ptype;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;

use super::filter::materialize_gather_take;
use super::{Expansion, ListInput};
use crate::scan::Batch;
use scandal_vortex_kernels::project::execute_projected_array;

impl Expansion {
    pub(super) fn zip(
        &self,
        decoded: Batch,
        mut counts: Option<&mut Vec<u64>>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Batch>> {
        let n = decoded.array.len();
        let inputs = self
            .paths()
            .map(|path| ListInput::read(&decoded.array, path, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        let maps = inputs
            .iter()
            .map(|input| input.resolve(n))
            .collect::<VortexResult<Vec<_>>>()?;
        let mut widths = vec![0; n];
        for map in &maps {
            for (width, list) in widths.iter_mut().zip(map.spans()) {
                *width = (*width).max(list.unnest_count(self.null_handling, true));
            }
        }
        let mut total = 0_u64;
        let mut ends = Vec::new();
        let mut parents = Vec::new();
        let count_only = counts.is_some() && self.post_filter.is_none();
        for (i, &width) in widths.iter().enumerate() {
            if width != 0 {
                total = total
                    .checked_add(width)
                    .ok_or_else(|| vortex_err!("UNNEST row count overflow"))?;
                if !count_only {
                    parents.push(i as u64);
                    ends.push(total);
                }
            }
            if let Some(counts) = &mut counts {
                counts.push(total);
            }
        }
        if count_only || total == 0 {
            return Ok(None);
        }
        let len = usize::try_from(total)?;
        let input = self.input_dtype(counts.is_some());
        let mut elements = Vec::new();
        for ((path, list), map) in self.paths().zip(&inputs).zip(&maps) {
            if input.is_some_and(|dtype| path.resolve(dtype.clone()).is_some()) {
                elements.push((
                    path.parts(),
                    padded(&list.elements, map, &widths, len, ctx)?,
                ));
            }
        }
        self.finish(decoded, parents, ends, &elements, counts, ctx)
    }
}

fn padded(
    elements: &ArrayRef,
    map: &Resolved<'_, u64>,
    widths: &[u64],
    len: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let Some(span) = map.rows().bounds() else {
        return Ok(
            ConstantArray::new(Scalar::null(elements.dtype().as_nullable()), len).into_array(),
        );
    };
    // Equal lengths and contiguous, in-order ranges can borrow even compressed
    // children. List views can overlap or permute equal-size ranges.
    let mut next = span.start;
    let contiguous = map.spans().zip(widths).all(|(list, &width)| {
        if width == 0 {
            return true;
        }
        let matches = list.length() == Some(width) && list.elements().start == next;
        next = list.elements().end;
        matches
    });
    if contiguous {
        let array = elements.slice(usize::try_from(span.start)?..usize::try_from(next)?)?;
        if array.dtype().is_nullable() {
            return Ok(array);
        }
        return execute_projected_array(array.cast(array.dtype().as_nullable())?, ctx);
    }
    // A nullable take would first allocate one index per position and
    // then gather values and combine validity. Copy primitive runs directly,
    // including dictionary codes, leaving the dictionary itself encoded.
    if let Some(dict) = elements.as_opt::<Dict>() {
        let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
        let codes = copy_runs(&codes, map, widths, len, ctx)?;
        return Ok(DictArray::try_new(codes, dict.values().clone())?.into_array());
    }
    if let Some(array) = elements.as_opt::<Primitive>() {
        return copy_runs(&array.into_owned(), map, widths, len, ctx);
    }
    // Each parent contributes a run of consecutive indices and one
    // padding run. Allocate once, and append validity by run rather than
    // building a nullable scalar for every element.
    let mut valid = BitBufferMut::with_capacity_in(len, ctx.allocator().clone());
    let mut indices = ctx.allocator().with_capacity::<u64>(len);
    for (list, &width) in map.spans().zip(widths) {
        let count = list.length().unwrap_or(0);
        let padding = (width - count) as usize;
        if count != 0 {
            indices.extend(list.elements());
            valid.append_n(true, count as usize);
        }
        if padding != 0 {
            indices.push_n(0, padding);
            valid.append_n(false, padding);
        }
    }
    let indices = PrimitiveArray::new(indices.freeze(), Validity::from(valid.freeze()));
    materialize_gather_take(elements, indices.into_array(), ctx)
}

fn copy_runs(
    array: &PrimitiveArray,
    map: &Resolved<'_, u64>,
    widths: &[u64],
    len: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let mask = array.validity()?.execute_mask(array.len(), ctx)?;
    let mut valid = BitBufferMut::with_capacity_in(len, ctx.allocator().clone());
    Ok(match_each_native_ptype!(array.ptype(), |T| {
        let source = array.as_slice::<T>();
        let mut values = ctx.allocator().with_capacity::<T>(len);
        for (list, &width) in map.spans().zip(widths) {
            let count = list.length().unwrap_or(0);
            let padding = (width - count) as usize;
            if count != 0 {
                let r = list.elements();
                let range = r.start as usize..r.end as usize;
                values.extend_from_slice(&source[range.clone()]);
                match &mask {
                    Mask::AllTrue(_) => valid.append_n(true, range.len()),
                    Mask::AllFalse(_) => valid.append_n(false, range.len()),
                    Mask::Values(bits) => {
                        let bits = bits.bit_buffer();
                        for i in range {
                            valid.append(bits.value(i));
                        }
                    }
                }
            }
            if padding != 0 {
                values.push_n(T::default(), padding);
                valid.append_n(false, padding);
            }
        }
        PrimitiveArray::new(values.freeze(), Validity::from(valid.freeze())).into_array()
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::new_scan_session;
    use scandal_list::{Mapping, RowSet};
    use vortex_array::VortexSessionExecute;

    #[test]
    fn padded_runs_match_nullable_take_on_overlapping_dictionary_views() -> VortexResult<()> {
        let mut ctx = new_scan_session().create_execution_ctx();
        let codes = PrimitiveArray::from_option_iter([Some(0u32), None, Some(1), Some(2), Some(0)]);
        let values = PrimitiveArray::from_option_iter([Some(-3i64), Some(7), None]);
        let dict = DictArray::try_new(codes.into_array(), values.into_array())?.into_array();
        let map = Mapping::Views {
            offsets: &[2u64, 0, 0],
            sizes: &[3, 3, 2],
        }
        .resolve_packed(&RowSet::from_range(0..3), Some(&[true, true, false]), 5)
        .unwrap();
        let widths = [4, 3, 1];
        let indices = PrimitiveArray::from_option_iter(
            map.spans()
                .zip(widths)
                .flat_map(|(list, n)| (0..n).map(move |i| list.index(i))),
        );
        let flat = dict
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .into_array();
        let expected = flat.take(indices.into_array())?;
        for input in [dict, flat] {
            let result = padded(&input, &map, &widths, expected.len(), &mut ctx)?;
            assert_eq!(result.is::<Dict>(), input.is::<Dict>());
            for i in 0..expected.len() {
                assert_eq!(
                    result.clone().execute_scalar(i, &mut ctx)?,
                    expected.clone().execute_scalar(i, &mut ctx)?
                );
            }
        }
        Ok(())
    }
}
