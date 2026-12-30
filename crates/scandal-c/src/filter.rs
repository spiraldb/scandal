//! A preceding predicate can guard a fallible expression. Keep all C
//! entry points in one registration sequence, including dynamic inputs.
use super::{Handle, Literal, cutoff, range};
use scandal::plan::{FieldOrdinal, Plan};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::Expression;

pub(super) enum Filter {
    Expr(Expression),
    Range(usize, range::Range),
    Contains(usize, Literal),
    Nonempty(usize),
    Cutoff(usize),
}

impl Handle {
    pub(super) fn bind_filters(
        &mut self,
        plan: &Plan,
        paths: &[FieldOrdinal],
    ) -> VortexResult<Vec<Expression>> {
        let fields = plan.dtype().as_struct_fields();
        let dtype = |i: usize| {
            fields
                .field_by_index(paths[i].0)
                .ok_or_else(|| vortex_err!("missing column"))
        };
        self.filters
            .drain(..)
            .map(|filter| match filter {
                Filter::Expr(expr) => {
                    if !expr.bind(plan.dtype())?.dtype().is_boolean() {
                        vortex_bail!("expected boolean filter, got {expr}")
                    }
                    Ok(expr)
                }
                Filter::Range(i, range) => range.predicate(&self.names[i], &dtype(i)?),
                Filter::Contains(i, literal) => Ok(literal.predicate(&self.names[i], &dtype(i)?)),
                Filter::Nonempty(i) => cutoff::nonempty(&self.names[i], &dtype(i)?),
                Filter::Cutoff(i) => self
                    .cutoff
                    .as_mut()
                    .ok_or_else(|| vortex_err!("missing cutoff"))?
                    .predicate(&self.names[i], &dtype(i)?),
            })
            .collect()
    }
}
