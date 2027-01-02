//! Bind row-local conjuncts independently. Nested OR and NOT stay atomic.
mod decimal;
mod pattern;
mod search;
mod temporal;

use crate::DecodeList;
use arrow_array::Array;
use arrow_array::cast::AsArray;
use scandal::plan::{NumericOperator, numeric};
use scandal_vortex_kernels::wrapping_math::rewrite_wrapping_int_math;
use serde_json::Value;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::scalar_fn::builtin::cast::cast_is_infallible_for_values;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator as Op, FloatOrder};
use vortex_arrow::ArrowSessionExt;
use vortex_expr::{
    Expression, and, bound, cast, col, compare_with_mode, get_item, is_not_null, lit, not, or,
};
use vortex_functions::expr::{in_list_of_with_mode, is_nan, is_null, like};
use vortex_session::VortexSession;
use vortex_temporal::datetime::{Date, TimeUnit, Timestamp};

pub fn bind(
    terms: &[Option<String>],
    dtype: &DType,
    session: &VortexSession,
    decode_list: DecodeList,
) -> (Option<BoundExpression>, Vec<usize>) {
    let (filter, residual, guard) = bind_split(terms, dtype, session, decode_list);
    if guard {
        (None, (0..terms.len()).collect())
    } else {
        (filter, residual)
    }
}

/// A fallible residual must see all input rows. In that case expose the
/// bound part as a projected mask and let Polars apply both together.
pub fn bind_split(
    terms: &[Option<String>],
    dtype: &DType,
    session: &VortexSession,
    decode_list: DecodeList,
) -> (Option<BoundExpression>, Vec<usize>, bool) {
    let mut guard = false;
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
            .and_then(|x| rewrite_wrapping_int_math(x, dtype))
            .and_then(|x| x.bind(dtype).ok());
        if let Some(expr) = filter.filter(|x| x.dtype().is_boolean()) {
            filters.push(expr);
        } else {
            guard |= root.as_ref().is_none_or(may_fail);
            residual.push(i);
        }
    }
    let filter = bound::and_collect(filters);
    guard &= filter.is_some();
    (filter, residual, guard)
}

fn is_non_negative_int_or_null(v: &Value) -> bool {
    let Some(lit) = v.get("Literal") else {
        return false;
    };
    if let Some(dyn_val) = lit.get("Dyn") {
        return dyn_val
            .get("Int")
            .and_then(Value::as_i64)
            .is_some_and(|n| n >= 0);
    }
    let Some(scalar) = lit.get("Scalar") else {
        return false;
    };
    if scalar.as_str() == Some("Null") {
        return true;
    }
    let Some((kind, val)) = variant(scalar) else {
        return false;
    };
    match kind {
        "Null" => true,
        "Int8" | "Int16" | "Int32" | "Int64" => val.as_i64().is_some_and(|n| n >= 0),
        "UInt8" | "UInt16" | "UInt32" | "UInt64" => val.as_u64().is_some(),
        _ => false,
    }
}

// Require a positive proof before suppressing rows under a residual.
fn may_fail(v: &Value) -> bool {
    match variant(v) {
        Some(("Column" | "Literal", _)) => false,
        Some(("BinaryExpr", e))
            if matches!(
                e["op"].as_str(),
                Some("And" | "Or" | "Eq" | "NotEq" | "Lt" | "LtEq" | "Gt" | "GtEq")
            ) =>
        {
            may_fail(&e["left"]) || may_fail(&e["right"])
        }
        Some(("Function", f)) => {
            let Some(args) = f.get("input").and_then(Value::as_array) else {
                return true;
            };
            if args.iter().any(may_fail) {
                return true;
            }
            let Some((kind, fun)) = f.get("function").and_then(variant) else {
                return true;
            };
            !match kind {
                "Boolean" => {
                    matches!(
                        fun.as_str(),
                        Some("IsNull" | "IsNotNull" | "IsNan" | "IsNotNan" | "Not")
                    ) || fun.get("IsIn").is_some()
                        || fun.get("IsBetween").is_some()
                }
                "StringExpr" => {
                    matches!(
                        fun.as_str(),
                        Some(
                            "LenBytes"
                                | "LenChars"
                                | "ToLowercase"
                                | "ToUppercase"
                                | "StartsWith"
                                | "EndsWith"
                        )
                    ) || (fun.as_str() == Some("Slice")
                        && (args.len() == 2
                            || (args.len() == 3 && is_non_negative_int_or_null(&args[2]))))
                        || fun.pointer("/Contains/literal").and_then(Value::as_bool) == Some(true)
                }
                _ => false,
            }
        }
        _ => true,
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
            let timezone = if timezone.is_null() {
                None
            } else {
                Some(timezone.get("inner")?.as_str()?.into())
            };
            let ty = Timestamp::try_new_with_tz(
                temporal::unit(unit)?,
                timezone,
                Nullability::NonNullable,
            )
            .ok()?;
            Scalar::extension_ref(ty.erased(), Scalar::from(n.as_i64()?))
        }
        "Decimal" => {
            let [n, p, s] = v.as_array()?.as_slice() else {
                return None;
            };
            let ty =
                DecimalDType::try_new(p.as_u64()?.try_into().ok()?, s.as_i64()?.try_into().ok()?)
                    .ok()?;
            Scalar::try_decimal(
                DecimalValue::I128(decimal::unscaled(n)?),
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
    fn cast(&self, v: &Value) -> Option<Expression> {
        let x = self.lower(v.get("expr")?)?;
        let ty = x.return_dtype(self.dtype).ok()?;
        let target = v.pointer("/dtype/Literal")?;
        if ty.is_extension() {
            return temporal::cast_to(x, &ty, target);
        }
        let ptype = match target.as_str()? {
            "Int8" => PType::I8,
            "Int16" => PType::I16,
            "Int32" => PType::I32,
            "Int64" => PType::I64,
            "UInt8" => PType::U8,
            "UInt16" => PType::U16,
            "UInt32" => PType::U32,
            "UInt64" => PType::U64,
            "Float32" => PType::F32,
            "Float64" => PType::F64,
            _ => return None,
        };
        let to = DType::Primitive(ptype, ty.nullability());
        // All three Polars cast modes agree where conversion is total.
        // Polars divides by the rounded integer power of ten. Vortex
        // computes the power in f64. Up to 10^22 the factor is exact.
        let decimal = ty
            .as_decimal_opt()
            .is_some_and(|d| (0..=22).contains(&d.scale()));
        if !(ty.is_boolean() || ty.is_int() || ty.is_float() || decimal)
            || !cast_is_infallible_for_values(&ty, &to)
        {
            return None;
        }
        Some(cast(x, to))
    }

    fn numeric(&self, op: NumericOperator, a: &Value, b: &Value) -> Option<Expression> {
        let left = self.lower(a)?;
        let right = self.lower(b)?;
        let ty = left.return_dtype(self.dtype).ok()?;
        if !(ty.is_int() || ty.is_float())
            || !ty.eq_ignore_nullability(&right.return_dtype(self.dtype).ok()?)
        {
            return None;
        }
        Some(numeric(op, left, right))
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
            "Cast" => self.cast(v),
            "BinaryExpr" => {
                let a = v.get("left")?;
                let b = v.get("right")?;
                let op = match v.get("op")?.as_str()? {
                    "Plus" => return self.numeric(NumericOperator::Add, a, b),
                    "Minus" => return self.numeric(NumericOperator::Sub, a, b),
                    "Multiply" => return self.numeric(NumericOperator::Mul, a, b),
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
            ("StructExpr", [arg]) => {
                let name = fun.get("FieldByName")?.as_str()?;
                Some(get_item(name.to_owned(), self.lower(arg)?))
            }
            ("TemporalExpr", [arg]) => {
                let x = self.lower(arg)?;
                let ty = x.return_dtype(self.dtype).ok()?;
                temporal::lower(x, &ty, fun)
            }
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
                let list = list.pointer("/Alias/0").unwrap_or(list);
                self.membership(self.lower(arg)?, list.get("Literal")?, equal)
            }
            ("StringExpr", [arg, literal]) => {
                let s = literal.pointer("/Literal/Scalar/String")?.as_str()?;
                let input = self.lower(arg)?;
                if let Some(contains) = fun.get("Contains") {
                    // Polars caches its configured limit. Let it own both
                    // strict errors and non-strict nulls under a custom limit.
                    if std::env::var_os("POLARS_REGEX_SIZE_LIMIT").is_some() {
                        return None;
                    }
                    if contains.get("literal")?.as_bool()? {
                        regex::Regex::new(&regex::escape(s)).ok()?;
                    } else {
                        let regex = regex::Regex::new(s).ok()?;
                        if let Some(pattern) = pattern::pattern(fun, s) {
                            return Some(like(input, lit(pattern)));
                        }
                        return search::contains(input, regex);
                    }
                }
                Some(like(input, lit(pattern::pattern(fun, s)?)))
            }
            _ => None,
        }
    }

    // Polars serializes a list scalar as a one-column Arrow IPC stream.
    // Null elements never make a non-match unknown, even under negation.
    fn membership(&self, x: Expression, list: &Value, nulls_equal: bool) -> Option<Expression> {
        let ty = x.return_dtype(self.dtype).ok()?;
        if ty.is_list() {
            return None;
        }
        let series = list.get("Series");
        let bytes = series
            .or_else(|| list.pointer("/Scalar/List"))?
            .as_array()?
            .iter()
            .map(|v| u8::try_from(v.as_u64()?).ok())
            .collect::<Option<Vec<_>>>()?;
        let mut arrays = (self.decode_list)(&bytes)?;
        // Series.implode() produces a single list. Longer list series vary by row.
        if series.is_some()
            && let [array] = arrays.as_slice()
            && let Some(list) = array.as_list_opt::<i64>()
        {
            if list.len() != 1 || list.is_null(0) {
                return None;
            }
            arrays = vec![list.value(0)];
        }
        let mut values = Vec::new();
        let mut has_null = false;
        let mut ctx = ExecutionCtx::new(self.session.clone());
        for array in arrays {
            let array = self.session.arrow().from_arrow_array(array, true).ok()?;
            if array.dtype() != &DType::Null && !ty.eq_ignore_nullability(array.dtype()) {
                return None;
            }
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
        rewrite_wrapping_int_math(binder.lower(value)?, dtype)
    }
}
