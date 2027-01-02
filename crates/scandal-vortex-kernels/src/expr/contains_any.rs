//! Compile a maximal disjunction before descending into its children.

use crate::{BoundFieldExt, ContainsAny, ContainsAnyOptions};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::scalar_fn::builtin::{
    boolean::Boolean, literal::Literal, operators::BooleanOperator,
};
use vortex_expr::traversal::{NodeExt, Transformed};
use vortex_functions::like::Like;

pub fn prepare_contains_any(expr: BoundExpression) -> BoundExpression {
    expr.clone()
        .transform_down(|node| {
            Ok(match fuse(&node) {
                Some(fused) => Transformed::yes(fused),
                None => Transformed::no(node),
            })
        })
        .map(Transformed::into_inner)
        .unwrap_or(expr)
}

fn fuse(expr: &BoundExpression) -> Option<BoundExpression> {
    if expr.as_opt::<Boolean>() != Some(&BooleanOperator::Or) {
        return None;
    }
    let mut pending = vec![expr];
    let mut field = None;
    let mut needles = Vec::new();
    while let Some(node) = pending.pop() {
        if node.as_opt::<Boolean>() == Some(&BooleanOperator::Or) {
            pending.extend(node.children().iter().rev());
            continue;
        }
        let options = node.as_opt::<Like>()?;
        if options.negated || options.case_insensitive {
            return None;
        }
        let input = node.child(0);
        if *field.get_or_insert(input) != input {
            return None;
        }
        let pattern = node.child(1).as_opt::<Literal>()?.as_utf8().value()?;
        needles.push(infix(pattern.as_str())?);
    }
    let field = field?;
    field.pure_field_path()?;
    let options = ContainsAnyOptions::try_new(needles).ok()?;
    let fused = BoundExpression::try_new(ContainsAny.bind(options), [field.clone()]).ok()?;
    // A nullable literal can widen the result even when the field is required.
    (fused.dtype() == expr.dtype()).then_some(fused)
}

fn infix(pattern: &str) -> Option<String> {
    let mut chars = pattern.strip_prefix('%')?.strip_suffix('%')?.chars();
    let mut needle = String::new();
    while let Some(ch) = chars.next() {
        needle.push(match ch {
            '%' | '_' => return None,
            '\\' => chars.next()?,
            other => other,
        });
    }
    Some(needle)
}
