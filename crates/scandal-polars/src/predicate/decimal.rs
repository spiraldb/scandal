//! Compare in the stored decimal domain. Never round a threshold to fit.
use serde_json::Value;
use vortex_array::dtype::{DType, DecimalDType, Nullability};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::scalar_fn::builtin::operators::CompareOperator as Op;
use vortex_expr::{Expression, col, lit};

use super::compare;

fn target(cast: &Value) -> Option<DecimalDType> {
    let [p, s] = cast
        .pointer("/dtype/Literal/Decimal")?
        .as_array()?
        .as_slice()
    else {
        return None;
    };
    DecimalDType::try_new(p.as_u64()?.try_into().ok()?, s.as_i64()?.try_into().ok()?).ok()
}

fn column<'a>(v: &'a Value, dtype: &DType) -> Option<(&'a str, DecimalDType)> {
    let cast = v.get("Cast");
    let name = cast.map_or(v, |c| &c["expr"]).get("Column")?.as_str()?;
    let ty = dtype.as_struct_fields_opt()?.field(name)?;
    let stored = *ty.as_decimal_opt()?;
    if let Some(cast) = cast {
        let to = target(cast)?;
        let extra = to.scale().checked_sub(stored.scale())?;
        if stored.precision().checked_add(u8::try_from(extra).ok()?)? > to.precision() {
            return None;
        }
    }
    Some((name, stored))
}

pub(super) fn unscaled(n: &Value) -> Option<i128> {
    if let Some(text) = n.as_str() {
        text.parse().ok()
    } else {
        n.as_number()?.as_i128()
    }
}

fn literal(v: &Value) -> Option<(i128, i8)> {
    if let Some(cast) = v.get("Cast") {
        let to = target(cast)?;
        let (n, scale) = literal(cast.get("expr")?)?;
        let (n, exact) = rescale(n, scale, to.scale())?;
        if !exact || n.unsigned_abs() >= 10u128.checked_pow(to.precision().into())? {
            return None;
        }
        return Some((n, to.scale()));
    }
    let value = v.get("Literal")?;
    if let Some(n) = value.pointer("/Dyn/Int") {
        return Some((n.as_i64()?.into(), 0));
    }
    let (kind, v) = super::variant(value.get("Scalar")?)?;
    match kind {
        "Decimal" => {
            let [n, _, s] = v.as_array()?.as_slice() else {
                return None;
            };
            Some((unscaled(n)?, s.as_i64()?.try_into().ok()?))
        }
        "Int8" | "Int16" | "Int32" | "Int64" => Some((v.as_i64()?.into(), 0)),
        _ => None,
    }
}

fn rescale(n: i128, from: i8, to: i8) -> Option<(i128, bool)> {
    let factor = 10i128.checked_pow(from.abs_diff(to).into())?;
    if from <= to {
        Some((n.checked_mul(factor)?, true))
    } else {
        Some((n.div_euclid(factor), n % factor == 0))
    }
}

pub(super) fn comparison(dtype: &DType, op: Op, a: &Value, b: &Value) -> Option<Expression> {
    let ((name, ty), (n, scale), op) = if let Some(c) = column(a, dtype) {
        (c, literal(b)?, op)
    } else {
        (column(b, dtype)?, literal(a)?, op.swap())
    };
    let (n, exact) = rescale(n, scale, ty.scale())?;
    let x = col(name.to_owned());
    let op = if exact {
        op
    } else {
        match op {
            Op::Lt | Op::Lte => Op::Lte,
            Op::Gt | Op::Gte => Op::Gt,
            // Preserve nulls under NOT and OR.
            Op::Eq => return Some(compare(Op::NotEq, x.clone(), x)),
            Op::NotEq => return Some(compare(Op::Eq, x.clone(), x)),
        }
    };
    let value = Scalar::try_decimal(DecimalValue::I128(n), ty, Nullability::NonNullable).ok()?;
    Some(compare(op, x, lit(value)))
}
