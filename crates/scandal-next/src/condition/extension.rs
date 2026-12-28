//! A host scalar function can declare how to disprove itself on a range.
//! Bind only the statistics this domain actually guarantees.
use super::{Binding, Condition, Domain, Proofs};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
use vortex_array::arrays::ConstantArray;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::bound::lit;
use vortex_expr::stats::StatsSession;
use vortex_expr::stats::bind::{StatBinder, bind_stats};
use vortex_expr::stats::rewrite::BoundExpressionPruneExt;
use vortex_session::SessionExt;

struct Bounds<'a>(&'a Binding, &'a Domain);

impl StatBinder for Bounds<'_> {
    fn bind_aggregate(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        dtype: &DType,
    ) -> VortexResult<Option<BoundExpression>> {
        if !self.0.matches(input) {
            return Ok(None);
        }
        let value = if agg.is::<Min>() {
            &self.1.lo
        } else if agg.is::<Max>() {
            &self.1.hi
        } else {
            return Ok(None);
        };
        value.as_ref().map(|s| s.cast(dtype).map(lit)).transpose()
    }
}

impl Condition {
    pub(super) fn disjoint(&self, p: &Proofs, d: &Domain, ctx: &mut ExecutionCtx) -> Option<bool> {
        let [field] = &self.fields[..] else {
            return None;
        };
        if !self.is_advice
            || !field.dtype.is_int()
            || d.lo.is_none()
            || d.hi.is_none()
            || p.expr.children().len() != 1
            || !field.matches(p.expr.child(0))
        {
            return None;
        }
        let proof = p
            .range
            .get_or_init(|| {
                ctx.session().get_opt::<StatsSession>()?;
                p.expr.falsify(ctx.session()).ok().flatten()
            })
            .as_ref()?;
        let bound = bind_stats(proof.clone(), &Bounds(field, d)).ok()?;
        let unit = ConstantArray::new(true, 1).into_array();
        crate::recipes::apply(&unit, &bound, ctx)
            .ok()?
            .execute_scalar(0, ctx)
            .ok()?
            .as_bool_opt()?
            .value()
    }
}
