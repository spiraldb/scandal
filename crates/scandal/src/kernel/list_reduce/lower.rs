//! Recognize lossless fusions after the host has decided SQL coercions.

use super::{Element, ListReduce, Reduction};
use vortex_array::dtype::{DType, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::{
    cast::Cast, compare::Compare, get_item::GetItem, is_not_null::IsNotNull, literal::Literal,
    operators::CompareOperator,
};
use vortex_error::VortexResult;
use vortex_expr::{Expression, ScalarFnExprExt};
use vortex_functions::{
    list_sum::ListSum,
    list_transform::{ListTransform, ListTransformOptions},
};

impl ListReduce {
    /// Fuse an element cast to double into its consuming sum. Keep any
    /// unrecognized lambda or fallible cast exactly where it was.
    pub fn fuse(expr: &Expression, schema: impl FnOnce() -> Option<DType>) -> Option<Expression> {
        if !expr.contains::<ListSum>().ok()? {
            return None;
        }
        let dtype = schema()?;
        rewrite(expr, &expr.bind(&dtype).ok()?).ok()
    }
}

fn rewrite(expr: &Expression, node: &BoundExpression) -> VortexResult<Expression> {
    if node.is::<ListSum>()
        && node.child(0).is::<Cast>()
        && let DType::List(to, _) = node.child(0).dtype()
        && matches!(to.as_ref(), DType::Primitive(PType::F64, _))
        && let DType::List(from, _) = node.child(0).child(0).dtype()
        && (!from.is_nullable() || to.is_nullable())
        && (!node.child(0).child(0).dtype().is_nullable() || node.child(0).dtype().is_nullable())
    {
        let input = node.child(0).child(0);
        let list = expr.child(0).child(0);
        if integers(input) {
            return Ok(ListReduce.new_expr(Reduction::DoubleSum(Element::Value), [list.clone()]));
        }
        if let Some(ListTransformOptions::Bound(lambda)) = input.as_opt::<ListTransform>()
            && integers(input.child(0))
            && lambda.params().nfields() == 1
            && let Some(op) = predicate(lambda.body())
        {
            return Ok(ListReduce.new_expr(Reduction::DoubleSum(op), [list.child(0).clone()]));
        }
    }
    let children = expr
        .children()
        .iter()
        .zip(node.children())
        .map(|(expr, node)| rewrite(expr, node))
        .collect::<VortexResult<Vec<_>>>()?;
    expr.clone().with_children(children)
}

fn integers(node: &BoundExpression) -> bool {
    matches!(node.dtype(), DType::List(t, _) if t.is_int())
}

fn predicate(body: &BoundExpression) -> Option<Element> {
    let parameter = |e: &BoundExpression| e.is::<GetItem>() && e.child(0).is_root();
    if body.is::<IsNotNull>() && parameter(body.child(0)) {
        return Some(Element::IsValid);
    }
    if body.as_opt::<Compare>()?.operator() != CompareOperator::Eq {
        return None;
    }
    let i = usize::from(parameter(body.child(1)));
    if !parameter(body.child(i)) {
        return None;
    }
    Element::equals(body.child(1 - i).as_opt::<Literal>()?)
}

impl Element {
    pub fn equals(value: &Scalar) -> Option<Self> {
        if !value.dtype().is_int() {
            return None;
        }
        let n = value.as_primitive().pvalue()?;
        let integer = n
            .cast::<i64>()
            .map(i128::from)
            .or_else(|_| n.cast::<u64>().map(i128::from))
            .ok()?;
        Some(Self::Equals(integer))
    }
}
