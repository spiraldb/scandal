//! Bind row-local conjuncts independently. Nested OR and NOT stay atomic.
mod decimal;
mod pattern;

use crate::DecodeList;
use scandal::kernel::wrapping_math::rewrite_wrapping_int_math;
use scandal::plan::{NumericOperator, numeric};
use serde_json::Value;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, DecimalDType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator as Op, FloatOrder};
use vortex_arrow::ArrowSessionExt;
use vortex_expr::{Expression, and, bound, col, compare_with_mode, is_not_null, lit, not, or};
use vortex_functions::expr::{in_list_of_with_mode, is_nan, is_null, like};
use vortex_session::VortexSession;
use vortex_temporal::datetime::{Date, TimeUnit, Timestamp, TimestampOptions};

pub fn bind(
    terms: &[Option<String>],
    dtype: &DType,
    session: &VortexSession,
    decode_list: DecodeList,
) -> (Option<BoundExpression>, Vec<usize>) {
    let binder = Binder {
        dtype,
        session,
        decode_list,
    };
    let mut residual = Vec::new();
    let mut filters = Vec::new();
    for (i, term) in terms.iter().enumerate() {
        let root = term.as_deref().and_then(|s| serde_json::from_str(s).ok());
        let filter = root
            .as_ref()
            .and_then(|v| binder.lower(v))
            .and_then(|x| x.bind(dtype).ok());
        if let Some(expr) = filter.filter(|x| x.dtype().is_boolean()) {
            filters.push(expr);
        } else {
            // Filtering first can suppress an error in a strict operation.
            if root.as_ref().is_none_or(may_fail) {
                return (None, (0..terms.len()).collect());
            }
            residual.push(i);
        }
    }
    (bound::and_collect(filters), residual)
}

fn may_fail(v: &Value) -> bool {
    match v {
        Value::Array(a) => a.iter().any(may_fail),
        Value::Object(o) => {
            if let Some(fun) = v.get("Function")
                && fun.pointer("/function/StringExpr/Contains").is_some()
                && let Some(pattern) = fun
                    .pointer("/input/1/Literal/Scalar/String")
                    .and_then(Value::as_str)
                && regex_syntax::parse(pattern).is_ok()
            {
                return may_fail(&fun["input"]);
            }
            v.pointer("/Cast/options").and_then(Value::as_str) == Some("Strict")
                || v.get("strict").and_then(Value::as_bool) == Some(true)
                || o.values().any(may_fail)
        }
        _ => false,
    }
}

struct Binder<'a> {
    dtype: &'a DType,
    session: &'a VortexSession,
    decode_list: DecodeList,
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
        "Float32" => Scalar::from(serde_json::from_value::<f32>(v.clone()).ok()?),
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

impl Binder<'_> {
    fn output(&self, value: &Value) -> Option<Expression> {
        if let Some(binary) = value.get("BinaryExpr") {
            let op = match binary.get("op")?.as_str()? {
                "Plus" => NumericOperator::Add,
                "Minus" => NumericOperator::Sub,
                "Multiply" => NumericOperator::Mul,
                _ => return self.lower(value),
            };
            let left = self.output(binary.get("left")?)?;
            let right = self.output(binary.get("right")?)?;
            let ty = left.return_dtype(self.dtype).ok()?;
            if !(ty.is_int() || ty.is_float())
                || !ty.eq_ignore_nullability(&right.return_dtype(self.dtype).ok()?)
            {
                return None;
            }
            return Some(numeric(op, left, right));
        }
        self.lower(value)
    }

    fn comparison(&self, op: Op, a: &Value, b: &Value) -> Option<Expression> {
        decimal::comparison(self.dtype, op, a, b)
            .or_else(|| Some(compare(op, self.lower(a)?, self.lower(b)?)))
    }

    fn lower(&self, value: &Value) -> Option<Expression> {
        let (kind, v) = variant(value)?;
        match kind {
            "Column" => Some(col(v.as_str()?.to_owned())),
            "Literal" => Some(lit(scalar(v)?)),
            "BinaryExpr" => {
                let a = v.get("left")?;
                let b = v.get("right")?;
                let op = match v.get("op")?.as_str()? {
                    "And" => return Some(and(self.lower(a)?, self.lower(b)?)),
                    "Or" => return Some(or(self.lower(a)?, self.lower(b)?)),
                    "Eq" => Op::Eq,
                    "NotEq" => Op::NotEq,
                    "Lt" => Op::Lt,
                    "Gt" => Op::Gt,
                    "LtEq" => Op::Lte,
                    "GtEq" => Op::Gte,
                    _ => return None,
                };
                self.comparison(op, a, b)
            }
            "Function" => self.function(v.get("function")?, v.get("input")?.as_array()?),
            _ => None,
        }
    }

    fn function(&self, f: &Value, args: &[Value]) -> Option<Expression> {
        let (kind, fun) = variant(f)?;

        match (kind, args) {
            ("Boolean", [arg]) => {
                let x = self.lower(arg)?;
                Some(match fun.as_str()? {
                    "IsNull" => is_null(x),
                    "IsNotNull" => is_not_null(x),
                    "IsNan" => is_nan(x),
                    "IsNotNan" => not(is_nan(x)),
                    "Not" => not(x),
                    _ => return None,
                })
            }
            ("Boolean", [arg, lo, hi]) => {
                let (left, right) = match fun.get("IsBetween")?.get("closed")?.as_str()? {
                    "Both" => (Op::Gte, Op::Lte),
                    "Left" => (Op::Gte, Op::Lt),
                    "Right" => (Op::Gt, Op::Lte),
                    "None" => (Op::Gt, Op::Lt),
                    _ => return None,
                };
                Some(and(
                    self.comparison(left, arg, lo)?,
                    self.comparison(right, arg, hi)?,
                ))
            }
            ("Boolean", [arg, list]) => {
                let equal = fun.pointer("/IsIn/nulls_equal")?.as_bool()?;
                self.membership(
                    self.lower(arg)?,
                    list.pointer("/Literal/Scalar/List")?,
                    equal,
                )
            }
            ("StringExpr", [arg, literal]) => {
                let s = literal.pointer("/Literal/Scalar/String")?.as_str()?;
                Some(like(self.lower(arg)?, lit(pattern::pattern(fun, s)?)))
            }
            _ => None,
        }
    }

    // Polars serializes a list scalar as a one-column Arrow IPC stream.
    // Null elements never make a non-match unknown, even under negation.
    fn membership(&self, x: Expression, bytes: &Value, nulls_equal: bool) -> Option<Expression> {
        let ty = x.return_dtype(self.dtype).ok()?;
        let bytes = bytes
            .as_array()?
            .iter()
            .map(|v| u8::try_from(v.as_u64()?).ok())
            .collect::<Option<Vec<_>>>()?;
        let arrays = (self.decode_list)(&bytes)?;
        let mut values = Vec::new();
        let mut has_null = false;
        let mut ctx = ExecutionCtx::new(self.session.clone());
        for array in arrays {
            let array = self.session.arrow().from_arrow_array(array, true).ok()?;
            for i in 0..array.len() {
                let value = array.execute_scalar(i, &mut ctx).ok()?;
                if value.is_null() {
                    has_null = true;
                } else {
                    values.push(value);
                }
            }
        }
        if values.is_empty() {
            return Some(if nulls_equal {
                if has_null { is_null(x) } else { lit(false) }
            } else {
                and(
                    is_null(x),
                    lit(Scalar::null(DType::Bool(Nullability::Nullable))),
                )
            });
        }
        let test = in_list_of_with_mode(
            x.clone(),
            ty,
            values,
            CompareMode::new(FloatOrder::Canonical),
        )
        .ok()?;
        Some(if !nulls_equal {
            test
        } else if has_null {
            or(is_null(x), test)
        } else {
            and(is_not_null(x), test)
        })
    }
}

impl crate::Table {
    pub(crate) fn output(&self, value: &Value) -> Option<Expression> {
        let dtype = self.bound.dtype();
        let binder = Binder {
            dtype,
            session: &self.host.session,
            decode_list: self.host.decode_list,
        };
        rewrite_wrapping_int_math(binder.output(value)?, dtype)
    }
}
