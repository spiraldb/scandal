use vortex_array::aggregate_fn::fns::sum::sum;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_expr::{ArrayExprExt, BoundExpression, bound};
use vortex_session::VortexSession;

/// Evaluate SUM(row_id + 1) with a shared expression and a per-batch execution context.
pub struct Vector {
    session: VortexSession,
    increment: BoundExpression,
}

impl Vector {
    pub fn new() -> Self {
        let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
        Self {
            session: VortexSession::empty(),
            increment: bound::checked_add(bound::root(dtype), bound::lit(1_u64)),
        }
    }

    #[allow(clippy::expect_used, reason = "Vortex errors must fail the test")]
    pub fn checksum(&self, start: u64, rows: usize) -> u64 {
        let ids = PrimitiveArray::from_iter(start..start + rows as u64);
        let values = ids
            .into_array()
            .apply_bound(&self.increment)
            .expect("apply row_id + 1");
        let mut ctx = self.session.create_execution_ctx();
        let total = sum(&values, &mut ctx).expect("sum incremented row IDs");
        u64::try_from(&total).expect("checksum fits in u64")
    }
}

impl Default for Vector {
    fn default() -> Self {
        Self::new()
    }
}
