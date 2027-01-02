//! Invert lossless decimal casts on literals. Floating-point casts are
//! monotone, so their images of zone endpoints bound every row in the zone.
use super::domain::{Domain, NAN};
#[cfg(feature = "arrow")]
use scandal_vortex_kernels::expr::RoundedFloat;
use scandal_vortex_kernels::expr::infallible_cast;
use vortex_array::dtype::i256;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::scalar_fn::builtin::{
    cast::Cast,
    compare::Compare,
    literal::Literal,
    operators::{CompareMode, CompareOperator as Op},
};
use vortex_expr::bound::{and, compare_with_mode, lit};
use vortex_expr::traversal::{NodeExt, Transformed};
use vortex_functions::between::Between;

pub(super) fn lower(expr: BoundExpression) -> BoundExpression {
    if !expr.contains::<Cast>().unwrap_or(false) {
        return expr;
    }
    let result = expr.clone().transform_down(|node| {
        Ok(match comparison(&node) {
            Some(new) => Transformed::yes(new),
            None => Transformed::no(node),
        })
    });
    result.map_or(expr, Transformed::into_inner)
}

fn comparison(expr: &BoundExpression) -> Option<BoundExpression> {
    if let Some(range) = expr.as_opt::<Between>()
        && expr.child(0).is::<Cast>()
        && expr.child(0).dtype().is_decimal()
    {
        let bound = |op, i| {
            compare_with_mode(
                op,
                CompareMode::TOTAL_ORDER,
                expr.child(0).clone(),
                expr.child(i).clone(),
            )
        };
        let lo = bound(range.lower_strict.to_operator().swap(), 1);
        let hi = bound(range.upper_strict.to_operator(), 2);
        return Some(and(comparison(&lo)?, comparison(&hi)?));
    }
    let cmp = expr.as_opt::<Compare>()?;
    let (cast, op, value) = if let Some(v) = expr.child(1).as_opt::<Literal>() {
        (expr.child(0), cmp.operator(), v)
    } else {
        (
            expr.child(1),
            cmp.operator().swap(),
            expr.child(0).as_opt::<Literal>()?,
        )
    };
    if !cast.is::<Cast>()
        || !infallible_cast(cast)
        || !cast.dtype().eq_ignore_nullability(value.dtype())
    {
        return None;
    }
    let mut column = cast.child(0);
    while column.is::<Cast>() && column.child(0).dtype().is_decimal() && infallible_cast(column) {
        column = column.child(0);
    }
    let stored = *column.dtype().as_decimal_opt()?;
    let scale = cast.dtype().as_decimal_opt()?.scale();
    let n = value.as_decimal().decimal_value()?.as_i256();
    let ten = i256::from_i128(10);
    let unit = ten.checked_pow(scale.abs_diff(stored.scale()).into())?;
    let rem = n % unit;
    let floor = n / unit - i256::from_i128(i128::from(rem < i256::ZERO));
    let limit = ten.checked_pow(stored.precision().into())?;
    // A comparison against the minimum can also express always and never,
    // preserving NULL inside arbitrary boolean expressions.
    let constant = |pass| {
        (
            if pass { Op::Gte } else { Op::Lt },
            i256::from_i128(1) - limit,
        )
    };
    let (op, bound) = if floor >= limit {
        constant(matches!(op, Op::Lt | Op::Lte | Op::NotEq))
    } else if floor <= -limit {
        constant(matches!(op, Op::Gt | Op::Gte | Op::NotEq))
    } else if rem == i256::ZERO {
        (op, floor)
    } else {
        match op {
            Op::Lt | Op::Lte => (Op::Lte, floor),
            Op::Gt | Op::Gte => (Op::Gt, floor),
            Op::Eq | Op::NotEq => constant(op == Op::NotEq),
        }
    };
    let v = Scalar::try_decimal(
        DecimalValue::I256(bound),
        stored,
        expr.dtype().nullability(),
    )
    .ok()?;
    Some(compare_with_mode(
        op,
        cmp.compare_mode(),
        column.clone(),
        lit(v),
    ))
}

impl Domain {
    pub(super) fn decimal_image(&self, expr: &BoundExpression) -> Self {
        let endpoint = |v: &Scalar| {
            #[cfg(feature = "arrow")]
            if let Some(to) = expr.as_opt::<RoundedFloat>() {
                return RoundedFloat::endpoint(v, *to);
            }
            v.cast(expr.dtype()).ok()
        };
        let mut image = Self::any();
        image.kinds = self.kinds & !NAN;
        image.lo = self.lo.as_ref().and_then(endpoint);
        image.hi = self.hi.as_ref().and_then(endpoint);
        image
    }
}
