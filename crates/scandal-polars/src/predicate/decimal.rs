//! Decode Polars' explicit decimal casts and the common scale of a comparison.
use serde_json::Value;
use vortex_array::dtype::{DType, DecimalDType, Nullability};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::scalar_fn::builtin::cast::cast_is_infallible_for_values;
use vortex_array::scalar_fn::builtin::operators::CompareOperator as Op;
use vortex_expr::{Expression, cast, col, lit};

use super::compare;

fn target(cast: &Value, nullability: Nullability) -> Option<DType> {
    let [p, s] = cast
        .pointer("/dtype/Literal/Decimal")?
        .as_array()?
        .as_slice()
    else {
        return None;
    };
    Some(DType::Decimal(
        DecimalDType::try_new(p.as_u64()?.try_into().ok()?, s.as_i64()?.try_into().ok()?).ok()?,
        nullability,
    ))
}

fn column(v: &Value, dtype: &DType) -> Option<(Expression, DType)> {
    let c = v.get("Cast");
    let name = c.map_or(v, |c| &c["expr"]).get("Column")?.as_str()?;
    let ty = dtype.as_struct_fields_opt()?.field(name)?;
    ty.as_decimal_opt()?;
    let x = col(name.to_owned());
    let Some(c) = c else { return Some((x, ty)) };
    let to = target(c, ty.nullability())?;
    cast_is_infallible_for_values(&ty, &to).then(|| (cast(x, to.clone()), to))
}

pub(super) fn unscaled(n: &Value) -> Option<i128> {
    if let Some(text) = n.as_str() {
        text.parse().ok()
    } else {
        n.as_number()?.as_i128()
    }
}

fn literal(v: &Value) -> Option<Scalar> {
    if let Some(c) = v.get("Cast") {
        return literal(c.get("expr")?)?
            .cast(&target(c, Nullability::NonNullable)?)
            .ok();
    }
    let value = v.get("Literal")?;
    let (n, scale) = if let Some(n) = value.pointer("/Dyn/Int") {
        (n.as_i64()?.into(), 0)
    } else {
        let (kind, v) = super::variant(value.get("Scalar")?)?;
        match kind {
            "Decimal" => {
                let [n, _, s] = v.as_array()?.as_slice() else {
                    return None;
                };
                (unscaled(n)?, s.as_i64()?.try_into().ok()?)
            }
            "Int8" | "Int16" | "Int32" | "Int64" => (v.as_i64()?.into(), 0),
            _ => return None,
        }
    };
    Scalar::try_decimal(
        DecimalValue::I128(n),
        DecimalDType::try_new(38, scale).ok()?,
        Nullability::NonNullable,
    )
    .ok()
}

pub(super) fn comparison(dtype: &DType, op: Op, a: &Value, b: &Value) -> Option<Expression> {
    let ((mut x, ty), v, op) = if let Some(c) = column(a, dtype) {
        (c, literal(b)?, op)
    } else {
        (column(b, dtype)?, literal(a)?, op.swap())
    };
    let source = ty.as_decimal_opt()?;
    let scale = source.scale().max(v.dtype().as_decimal_opt()?.scale());
    let precision = source
        .precision()
        .checked_add(scale.abs_diff(source.scale()))?;
    let common = DecimalDType::try_new(precision.max(38), scale).ok()?;
    if *source != common {
        x = cast(x, DType::Decimal(common, ty.nullability()));
    }
    let value = v
        .cast(&DType::Decimal(common, Nullability::NonNullable))
        .ok()?;
    Some(compare(op, x, lit(value)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::predicate::bind;
    use scandal::FieldOrdinal;
    use scandal::condition::{Conditions, InclusiveUpper, Zone, ZoneTable};
    use scandal::session::new_scan_session;
    use vortex_array::ExecutionCtx;

    #[test]
    fn doubles_past_exact_integers_stay_with_polars() {
        let term = r#"{"BinaryExpr":{"left":{"Cast":{"expr":{"Column":"x"},"dtype":{"Literal":"Float64"}}},"op":"Eq","right":{"Literal":{"Scalar":{"Float64":90071992547409.94}}}}}"#;
        let session = new_scan_session();
        for (precision, kept) in [(15, 0), (16, 1)] {
            let ty = DType::Decimal(DecimalDType::new(precision, 2), Nullability::Nullable);
            let root = DType::struct_([("x", ty)], Nullability::NonNullable);
            let (_, residual) = bind(&[Some(term.into())], &root, &session, |_| None);
            assert_eq!(residual.len(), kept);
        }
    }

    #[test]
    fn decimal_filter_keeps_fractional_threshold_and_nulls()
    -> Result<(), Box<dyn std::error::Error>> {
        let term = r#"{"Function":{"function":{"Boolean":"Not"},"input":[{"BinaryExpr":{"left":{"Cast":{"expr":{"Column":"x"},"dtype":{"Literal":{"Decimal":[12,3]}}}},"op":"GtEq","right":{"Literal":{"Scalar":{"Decimal":["-1221",38,3]}}}}}]}}"#;
        let session = new_scan_session();
        let stored = DecimalDType::new(9, 2);
        let ty = DType::Decimal(stored, Nullability::Nullable);
        let root = DType::struct_(
            [("x", ty.clone()), ("s", DType::Utf8(Nullability::Nullable))],
            Nullability::NonNullable,
        );
        let float = r#"{"Function":{"function":{"Boolean":"Not"},"input":[{"BinaryExpr":{"left":{"Cast":{"expr":{"Column":"x"},"dtype":{"Literal":"Float64"}}},"op":"GtEq","right":{"Literal":{"Scalar":{"Float64":-1.221}}}}}]}}"#;
        let lex = r#"{"BinaryExpr":{
            "left":{"BinaryExpr":{"left":{"Column":"x"},"op":"Lt","right":{"Literal":{"Scalar":{"Decimal":["-122",9,2]}}}}},
            "op":"Or",
            "right":{"BinaryExpr":{
                "left":{"BinaryExpr":{"left":{"Column":"x"},"op":"Eq","right":{"Literal":{"Scalar":{"Decimal":["-122",9,2]}}}}},
                "op":"And",
                "right":{"Function":{"function":{"StringExpr":"StartsWith"},"input":[{"Column":"s"},{"Literal":{"Scalar":{"String":"ab"}}}]}}
            }}
        }}"#;
        for (term, possible) in [(term, 2), (float, 2), (lex, 4)] {
            let (filter, residual) = bind(&[Some(term.into())], &root, &session, |_| None);
            assert!(residual.is_empty());
            let tests = Conditions::compile(&root, filter.as_ref(), &[])?;
            let mut ctx = ExecutionCtx::new(session.clone());
            let zones = [-123, -122, 0].map(|v| {
                let x = Scalar::decimal(DecimalValue::I32(v), stored, Nullability::Nullable);
                Zone {
                    min: Some(x.clone()),
                    upper: Some(InclusiveUpper(x)),
                    null_count: Some(if v == 0 { 2 } else { 0 }),
                    ..Zone::default()
                }
            });
            let table = ZoneTable::from_zones(ty.clone(), [2, 4, 6].into(), &zones, &mut ctx)?;
            let proof = tests
                .iter()
                .next()
                .ok_or("missing decimal condition")?
                .prove(0..6, &[(&FieldOrdinal(0).into(), &table)], &mut ctx)?;
            for row in 0..6 {
                assert_eq!(proof.permits(row, true), row < possible);
                assert_eq!(proof.permits(row, false), row >= 2);
            }
        }
        Ok(())
    }
}
