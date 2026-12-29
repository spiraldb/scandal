use std::ops::Range;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::BitBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::kernel::RowSet;
/// The selected positions of all parent metadata columns, in physical order.
pub(crate) struct ListSelection {
    pub(crate) parents: RowSet,
    pub(crate) offsets: RowSet,
}

impl ListSelection {
    /// Walk the packed metadata exactly once. A missing parent between runs
    /// costs a single trailing boundary, regardless of the gap's width.
    pub(crate) fn for_each_span(
        &self,
        offsets: &ArrayRef,
        sizes: Option<&ArrayRef>,
        valid: Option<&BitBuffer>,
        element_count: u64,
        ctx: &mut ExecutionCtx,
        mut visit: impl FnMut(u64, Option<Range<u64>>),
    ) -> VortexResult<()> {
        let mut indices = |array: &ArrayRef, count: u64| {
            vortex_ensure!(
                array.dtype().is_int()
                    && !array.dtype().is_nullable()
                    && array.len() as u64 == count,
                "Expected {count} non-nullable integer list indices, got {} of type {}",
                array.len(),
                array.dtype()
            );
            array
                .clone()
                .cast(DType::Primitive(PType::U64, Nullability::NonNullable))?
                .execute::<PrimitiveArray>(ctx)
        };
        let offsets = indices(offsets, self.offsets.len())?;
        let offsets = offsets.as_slice::<u64>();
        let sizes = sizes.map(|a| indices(a, self.parents.len())).transpose()?;
        let sizes = sizes.as_ref().map(|s| s.as_slice::<u64>());
        vortex_ensure!(
            valid.is_none_or(|v| v.len() as u64 == self.parents.len()),
            "List validity length mismatch"
        );

        let runs = self.parents.to_runs_vec();
        let extra = if sizes.is_none() { runs.len() } else { 0 };
        vortex_ensure!(
            offsets.len().checked_sub(extra).map(|n| n as u64) == Some(self.parents.len()),
            "List boundary count mismatch"
        );
        let mut pos = 0;
        let mut boundary = 0;
        for run in runs {
            for parent in run {
                if valid.is_some_and(|v| !v.value(pos)) {
                    visit(parent, None);
                } else {
                    let start = offsets[boundary];
                    let (start, end) = match sizes {
                        Some(sizes) => (
                            start,
                            start.checked_add(sizes[pos]).ok_or_else(|| {
                                vortex_err!("List view endpoint overflow at parent {parent}")
                            })?,
                        ),
                        None => (start, offsets[boundary + 1]),
                    };
                    vortex_ensure!(
                        start <= end && end <= element_count,
                        "Invalid list span {start}..{end} at parent {parent} for {element_count} elements"
                    );
                    visit(parent, Some(start..end));
                }
                pos += 1;
                boundary += 1;
            }
            boundary += usize::from(sizes.is_none());
        }
        Ok(())
    }
}
