//! Evaluate a measure predicate with the same column kernels as a filter.
use crate::condition::Conditions;
use scandal_vortex_kernels::fields::mask::rebind_bound_expr_to_dtype;
use vortex_array::{
    ArrayRef, ExecutionCtx,
    arrays::{BoolArray, Struct, bool::BoolArrayExt, struct_::StructArrayExt},
    expr::BoundExpression,
    validity::Validity,
};
use vortex_error::VortexResult;
use vortex_mask::Mask;
pub(crate) fn test(
    batch: &ArrayRef,
    test: &BoundExpression,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Mask> {
    if let Some(fields) = batch.as_opt::<Struct>() {
        let test = rebind_bound_expr_to_dtype(test, batch.dtype())?;
        let conditions = Conditions::compile(batch.dtype(), Some(&test), &[])?;
        if conditions.len() == 1 {
            let condition = conditions.iter().next().unwrap();
            if let [field] = &condition.fields[..]
                && field.path.len() == 1
                && !field.dtype.is_struct()
                && matches!(
                    fields.validity()?,
                    Validity::NonNullable | Validity::AllValid
                )
            {
                return condition.filter_column(fields.unmasked_field(field.path[0].0), None, ctx);
            }
            return condition.filter(batch, ctx);
        }
    }
    scandal_vortex_kernels::recipes::apply(batch, test, ctx)?
        .execute::<BoolArray>(ctx)?
        .to_mask_fill_null_false(ctx)
}
