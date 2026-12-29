//! One mask per distinct measure predicate in the current batch.
use super::*;
use crate::condition::{Conditions, is_dynamic};
use crate::fields::mask::rebind_bound_expr_to_dtype;
use vortex_array::Canonical;
use vortex_array::arrays::{BoolArray, bool::BoolArrayExt};
use vortex_functions::case_when::CaseWhen;

impl AggregateExprCse<'_> {
    pub(crate) fn selected(
        &mut self,
        batch: &ArrayRef,
        req: &AggRequest,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<(Mask, ArrayRef, bool)>> {
        let Some(expr) = req.input() else {
            return Ok(None);
        };
        let Some(case) = expr.as_opt::<CaseWhen>() else {
            return Ok(None);
        };
        if case.num_when_then_pairs != 1 || req.is_floating_sum() || is_dynamic(expr) {
            return Ok(None);
        }
        let zero = if case.has_else {
            let Some(other) = expr.child(2).as_opt::<Literal>() else {
                return Ok(None);
            };
            if !other.is_null() && other.is_zero() != Some(true) {
                return Ok(None);
            }
            !other.is_null()
        } else {
            false
        };
        match req.reduction() {
            Reduction::Count { .. }
            | Reduction::Extremum { .. }
            | Reduction::Sum(SumKind::Mean { .. })
                if zero =>
            {
                return Ok(None);
            }
            Reduction::Sum(_)
            | Reduction::Wrapping
            | Reduction::Count { .. }
            | Reduction::Extremum { .. } => {}
            _ => return Ok(None),
        }
        let test = expr.child(0);
        let value = expr.child(1);
        if !value.dtype().eq_ignore_nullability(expr.dtype()) {
            return Ok(None);
        }
        let mask = if let Some(mask) = self.masks.get(test) {
            mask.clone()
        } else {
            let mask = Self::test(batch, test, ctx)?;
            self.masks.insert(test.clone(), mask.clone());
            mask
        };
        // Keep fallible expressions behind their guard and out of the
        // full-batch expression cache.
        let values = if mask.all_false() {
            Canonical::try_empty(expr.dtype())?.into_array()
        } else if mask.all_true() {
            self.eval(batch, value, ctx)?
        } else if value.pure_field_path().is_some() || value.is::<Literal>() {
            self.eval(batch, value, ctx)?.filter(mask.clone())?
        } else {
            crate::recipes::apply(&batch.filter(mask.clone())?, value, ctx)?
        };
        Ok(Some((mask, values.cast(expr.dtype().clone())?, zero)))
    }

    fn test(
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
                    return condition.filter_column(
                        fields.unmasked_field(field.path[0].0),
                        None,
                        ctx,
                    );
                }
                return condition.filter(batch, ctx);
            }
        }
        crate::recipes::apply(batch, test, ctx)?
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
    }
}
