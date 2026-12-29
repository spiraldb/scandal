//! Accept only complete, typed expressions. Polars retains the original Expr
//! for any unknown serialization, coercion, literal or function.
use serde_json::Value;
use vortex_array::dtype::{DType, DecimalDType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator as Op, FloatOrder};
use vortex_expr::{Expression, and, col, compare_with_mode, is_not_null, lit, not, or};
use vortex_functions::expr::{is_nan, is_null, like};
use vortex_temporal::datetime::{Date, TimeUnit, Timestamp, TimestampOptions};

pub fn bind(json: &str, dtype: &DType) -> Option<BoundExpression> {
    let root = serde_json::from_str(json).ok()?;
    lower(&root)?.bind(dtype).ok()
}

fn variant(value: &Value) -> Option<(&str, &Value)> {
    let object = value.as_object()?;
    if object.len() != 1 {
        return None;
    }
    object
        .iter()
        .next()
        .map(|(key, value)| (key.as_str(), value))
}

fn scalar(value: &Value) -> Option<Scalar> {
    let (kind, v) = variant(value.get("Scalar")?)?;
    Some(match kind {
        "String" => Scalar::from(v.as_str()?.to_string()),
        "Boolean" => Scalar::from(v.as_bool()?),
        "Int8" => Scalar::from(i8::try_from(v.as_i64()?).ok()?),
        "Int16" => Scalar::from(i16::try_from(v.as_i64()?).ok()?),
        "Int32" => Scalar::from(i32::try_from(v.as_i64()?).ok()?),
        "Int64" => Scalar::from(v.as_i64()?),
        "UInt8" => Scalar::from(u8::try_from(v.as_u64()?).ok()?),
        "UInt16" => Scalar::from(u16::try_from(v.as_u64()?).ok()?),
        "UInt32" => Scalar::from(u32::try_from(v.as_u64()?).ok()?),
        "UInt64" => Scalar::from(v.as_u64()?),
        "Float32" => Scalar::from(v.as_f64()? as f32),
        "Float64" => Scalar::from(v.as_f64()?),
        "Date" => Scalar::extension::<Date>(
            TimeUnit::Days,
            Scalar::from(i32::try_from(v.as_i64()?).ok()?),
        ),
        "Datetime" => {
            let [n, unit, timezone] = v.as_array()?.as_slice() else {
                return None;
            };
            let unit = match unit.as_str()? {
                "Milliseconds" => TimeUnit::Milliseconds,
                "Microseconds" => TimeUnit::Microseconds,
                "Nanoseconds" => TimeUnit::Nanoseconds,
                _ => return None,
            };
            if !timezone.is_null() {
                return None;
            }
            Scalar::extension::<Timestamp>(
                TimestampOptions { unit, tz: None },
                Scalar::from(n.as_i64()?),
            )
        }
        "Decimal" => {
            let [n, p, s] = v.as_array()?.as_slice() else {
                return None;
            };
            let ty =
                DecimalDType::try_new(p.as_u64()?.try_into().ok()?, s.as_i64()?.try_into().ok()?)
                    .ok()?;
            Scalar::try_decimal(
                DecimalValue::I128(n.as_i64()?.into()),
                ty,
                Nullability::NonNullable,
            )
            .ok()?
        }
        _ => return None,
    })
}

fn compare(op: Op, a: Expression, b: Expression) -> Expression {
    compare_with_mode(op, CompareMode::new(FloatOrder::Canonical), a, b)
}

fn lower(value: &Value) -> Option<Expression> {
    let (kind, v) = variant(value)?;
    match kind {
        "Column" => Some(col(v.as_str()?.to_owned())),
        "Literal" => Some(lit(scalar(v)?)),
        "BinaryExpr" => {
            let a = lower(v.get("left")?)?;
            let b = lower(v.get("right")?)?;
            let op = match v.get("op")?.as_str()? {
                "And" => return Some(and(a, b)),
                "Or" => return Some(or(a, b)),
                "Eq" => Op::Eq,
                "NotEq" => Op::NotEq,
                "Lt" => Op::Lt,
                "Gt" => Op::Gt,
                "LtEq" => Op::Lte,
                "GtEq" => Op::Gte,
                _ => return None,
            };
            Some(compare(op, a, b))
        }
        "Function" => function(v.get("function")?, v.get("input")?.as_array()?),
        _ => None,
    }
}

fn function(f: &Value, args: &[Value]) -> Option<Expression> {
    let (kind, fun) = variant(f)?;
    let x = lower(args.first()?)?;
    match (kind, args) {
        ("Boolean", [_]) => Some(match fun.as_str()? {
            "IsNull" => is_null(x),
            "IsNotNull" => is_not_null(x),
            "IsNan" => is_nan(x),
            "IsNotNan" => not(is_nan(x)),
            "Not" => not(x),
            _ => return None,
        }),
        ("Boolean", [_, lo, hi]) => {
            let (left, right) = match fun.get("IsBetween")?.get("closed")?.as_str()? {
                "Both" => (Op::Gte, Op::Lte),
                "Left" => (Op::Gte, Op::Lt),
                "Right" => (Op::Gt, Op::Lte),
                "None" => (Op::Gt, Op::Lt),
                _ => return None,
            };
            Some(and(
                compare(left, x.clone(), lower(lo)?),
                compare(right, x, lower(hi)?),
            ))
        }
        ("StringExpr", [_, pattern]) => {
            let s = pattern
                .get("Literal")?
                .get("Scalar")?
                .get("String")?
                .as_str()?;
            if s.contains(['%', '_', '\\']) {
                return None;
            }
            let pattern = match fun.as_str() {
                Some("StartsWith") => format!("{s}%"),
                Some("EndsWith") => format!("%{s}"),
                None if fun.get("Contains")?.get("literal")?.as_bool()? => format!("%{s}%"),
                _ => return None,
            };
            Some(like(x, lit(pattern)))
        }
        _ => None,
    }
}
