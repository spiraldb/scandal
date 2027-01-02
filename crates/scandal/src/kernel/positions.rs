//! Give expressions over a batch the root position of each row.
use crate::scan::Batch;
use scandal_vortex_kernels::project::{Evaluated, EvaluationError, Values};
use scandal_vortex_kernels::recipes::{Input, names_position};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::expr::BoundExpression as Expr;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::VortexResult;

use super::unnest::wrap_in_run_end;

impl Batch {
    pub(crate) fn apply(&self, expr: &Expr, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        self.apply_with(expr, ctx, &mut Evaluated::new)
    }

    pub(crate) fn apply_with<E: EvaluationError>(
        &self,
        expr: &Expr,
        ctx: &mut ExecutionCtx,
        values: &mut Values<'_, E>,
    ) -> Result<ArrayRef, E> {
        Input {
            rows: &self.array,
            positions: names_position(expr).then(|| self.position_array(ctx.allocator())),
        }
        .evaluate(expr, ctx, values)
    }

    /// A position per output row, kept as one run per repeated parent.
    fn position_array(&self, alloc: &BufferAllocatorRef) -> ArrayRef {
        let mut ids = alloc.with_capacity::<u64>(self.rows.len() as usize);
        self.rows.visit_runs(|run| ids.extend(run));
        let ids = PrimitiveArray::new(ids.freeze(), Validity::NonNullable).into_array();
        match self.rows.ends() {
            Some(ends) => wrap_in_run_end(ends.clone(), ids, self.array.len()),
            None => ids,
        }
    }
}
