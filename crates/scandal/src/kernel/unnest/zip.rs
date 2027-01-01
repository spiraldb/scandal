//! Side-by-side expansion aligns lists by logical position within each parent.
//! One run per nonempty parent drives all children, repeated values and row ids.
use scandal_list::Resolved;
use vortex_array::arrays::ConstantArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::Field;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use super::filter::materialize_gather_take;
use super::{Expansion, ListInput};
use crate::kernel::output;
use crate::kernel::project::execute_projected_array;
use crate::scan::Batch;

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
            if input.is_some_and(|dtype| {
                path.parts()
                    .iter()
                    .try_fold(dtype.clone(), |ty, field| {
                        let Field::Name(name) = field else {
                            return None;
                        };
                        let fields = ty.as_struct_fields_opt()?;
                        fields.field_by_index(fields.find(name)?)
                    })
                    .is_some()
            }) {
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
    let indices = output::nullable(
        ctx.allocator(),
        map.spans()
            .zip(widths)
            .flat_map(|(list, &width)| (0..width).map(move |i| list.index(i))),
    );
    materialize_gather_take(elements, indices.into_array(), ctx)
}
