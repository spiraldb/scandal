//! Direct Vortex `DType`-typed parser and binder for `filter := '...'` table function predicates.

use std::fmt::Display;
use std::str::FromStr;

use scandal::plan::{
    BoundExpression, CompareOperator, FloatOrder, ScalarCompareMode, bound,
};
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

/// Parsed comparison conjunct ready to bind against a scan plan's root struct `DType`.
#[derive(Clone, Debug)]
pub(crate) struct ParsedFilterClause {
    col_name: String,
    op: CompareOperator,
    raw_lit: Scalar,
    float_order: FloatOrder,
}

impl ParsedFilterClause {
    /// Parses an `AND`-delimited filter string directly against a Vortex struct `DType`.
    pub(crate) fn parse_all(s: &str, root_dtype: &DType) -> VortexResult<Vec<Self>> {
        let DType::Struct(struct_fields, _) = root_dtype else {
            vortex_bail!("expected Struct root DType for filter parsing, got {root_dtype:?}");
        };

        let mut parts = Vec::new();
        for raw in s.split(" AND ") {
            let clause = raw.trim();
            if clause.is_empty() {
                continue;
            }
            let (op_str, op) = parse_operator(clause)?;
            let (col_name, val_str) = clause
                .split_once(op_str)
                .ok_or_else(|| vortex_err!("invalid filter clause: {clause}"))?;
            let col_name = col_name.trim();
            let val_str = val_str.trim().trim_matches('\'');

            let field_dtype = struct_fields
                .field(col_name)
                .ok_or_else(|| vortex_err!("unknown filter column: {col_name}"))?;
            let (raw_lit, float_order) = parse_literal_for_dtype(val_str, &field_dtype)?;

            parts.push(Self {
                col_name: col_name.to_owned(),
                op,
                raw_lit,
                float_order,
            });
        }
        Ok(parts)
    }

    /// Binds parsed filter clauses into a conjunction [`BoundExpression`] over `root_dtype`.
    pub(crate) fn bind_all(
        clauses: &[Self],
        root_dtype: &DType,
    ) -> VortexResult<Option<BoundExpression>> {
        if clauses.is_empty() {
            return Ok(None);
        }
        let mut exprs = Vec::with_capacity(clauses.len());
        for clause in clauses {
            let col_expr = bound::col(clause.col_name.as_str(), root_dtype.clone());
            let col_nonnull = col_expr.dtype().as_nonnullable();
            let aligned_lit = match &col_nonnull {
                DType::Extension(ext_dt) => {
                    let storage_target = ext_dt.storage_dtype().as_nonnullable();
                    let storage_val = if clause.raw_lit.dtype() == &storage_target {
                        clause.raw_lit.clone()
                    } else {
                        clause.raw_lit.cast(&storage_target)?
                    };
                    Scalar::extension_ref(ext_dt.clone(), storage_val)
                }
                target if clause.raw_lit.dtype() == target => clause.raw_lit.clone(),
                target => clause.raw_lit.cast(target)?,
            };
            exprs.push(bound::compare_with_mode(
                clause.op,
                ScalarCompareMode::new(clause.float_order),
                col_expr,
                bound::lit(aligned_lit),
            ));
        }
        Ok(bound::and_collect(exprs))
    }
}

fn parse_operator(clause: &str) -> VortexResult<(&'static str, CompareOperator)> {
    if clause.contains(">=") {
        Ok((">=", CompareOperator::Gte))
    } else if clause.contains("<=") {
        Ok(("<=", CompareOperator::Lte))
    } else if clause.contains("!=") {
        Ok(("!=", CompareOperator::NotEq))
    } else if clause.contains('>') {
        Ok((">", CompareOperator::Gt))
    } else if clause.contains('<') {
        Ok(("<", CompareOperator::Lt))
    } else if clause.contains('=') {
        Ok(("=", CompareOperator::Eq))
    } else {
        vortex_bail!("unsupported filter clause: {clause}")
    }
}

fn parse_literal_for_dtype(val_str: &str, dtype: &DType) -> VortexResult<(Scalar, FloatOrder)> {
    match dtype {
        DType::Bool(_) => Ok((
            Scalar::from(parse_num::<bool>(val_str, "bool")?),
            FloatOrder::TotalOrder,
        )),
        DType::Primitive(ptype, _) => parse_primitive_literal(val_str, *ptype),
        DType::Utf8(_) => Ok((Scalar::from(val_str), FloatOrder::TotalOrder)),
        DType::Decimal(dec_dt, _) => {
            let scaled = parse_decimal_i128(val_str, dec_dt.scale())?;
            let dv = decimal_value_for_precision(scaled, *dec_dt)?;
            Ok((
                Scalar::decimal(dv, *dec_dt, Nullability::NonNullable),
                FloatOrder::TotalOrder,
            ))
        }
        DType::Extension(ext_dt) => parse_literal_for_dtype(val_str, ext_dt.storage_dtype()),
        other => vortex_bail!("unsupported filter column type {other:?}"),
    }
}

fn parse_primitive_literal(val_str: &str, ptype: PType) -> VortexResult<(Scalar, FloatOrder)> {
    let pair = match ptype {
        PType::I8 => (
            Scalar::from(parse_num::<i8>(val_str, "i8")?),
            FloatOrder::TotalOrder,
        ),
        PType::I16 => (
            Scalar::from(parse_num::<i16>(val_str, "i16")?),
            FloatOrder::TotalOrder,
        ),
        PType::I32 => (
            Scalar::from(parse_num::<i32>(val_str, "i32")?),
            FloatOrder::TotalOrder,
        ),
        PType::I64 => (
            Scalar::from(parse_num::<i64>(val_str, "i64")?),
            FloatOrder::TotalOrder,
        ),
        PType::U8 => (
            Scalar::from(parse_num::<u8>(val_str, "u8")?),
            FloatOrder::TotalOrder,
        ),
        PType::U16 => (
            Scalar::from(parse_num::<u16>(val_str, "u16")?),
            FloatOrder::TotalOrder,
        ),
        PType::U32 => (
            Scalar::from(parse_num::<u32>(val_str, "u32")?),
            FloatOrder::TotalOrder,
        ),
        PType::U64 => (
            Scalar::from(parse_num::<u64>(val_str, "u64")?),
            FloatOrder::TotalOrder,
        ),
        PType::F32 => (
            Scalar::from(parse_num::<f32>(val_str, "f32")?),
            FloatOrder::Canonical,
        ),
        PType::F64 => (
            Scalar::from(parse_num::<f64>(val_str, "f64")?),
            FloatOrder::Canonical,
        ),
        other => vortex_bail!("unsupported primitive filter type {other:?}"),
    };
    Ok(pair)
}

fn parse_num<T: FromStr>(s: &str, label: &str) -> VortexResult<T>
where
    T::Err: Display,
{
    s.parse::<T>()
        .map_err(|e| vortex_err!("invalid {label} filter literal '{s}': {e}"))
}

fn parse_decimal_i128(s: &str, scale: i8) -> VortexResult<i128> {
    if scale < 0 {
        vortex_bail!("negative decimal scale {scale} is not supported in filter literals");
    }
    let scale_u = usize::try_from(scale).unwrap_or(0);
    let trimmed = s.trim();
    let (neg, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r)
    } else {
        (false, trimmed)
    };
    let (int_part, frac_part) = rest.split_once('.').unwrap_or((rest, ""));
    if frac_part.len() > scale_u {
        vortex_bail!("decimal literal '{s}' has more fractional digits than scale {scale}");
    }
    let mut digits = String::with_capacity(int_part.len() + scale_u);
    digits.push_str(int_part);
    digits.push_str(frac_part);
    for _ in frac_part.len()..scale_u {
        digits.push('0');
    }
    if digits.is_empty() {
        vortex_bail!("empty decimal literal '{s}'");
    }
    let mag = digits
        .parse::<i128>()
        .map_err(|e| vortex_err!("invalid decimal literal '{s}': {e}"))?;
    Ok(if neg { -mag } else { mag })
}

fn decimal_value_for_precision(val: i128, dec_dt: DecimalDType) -> VortexResult<DecimalValue> {
    let err = || vortex_err!("decimal value {val} out of range for {dec_dt:?}");
    Ok(match dec_dt.precision() {
        0..=2 => DecimalValue::I8(i8::try_from(val).map_err(|_| err())?),
        3..=4 => DecimalValue::I16(i16::try_from(val).map_err(|_| err())?),
        5..=9 => DecimalValue::I32(i32::try_from(val).map_err(|_| err())?),
        10..=18 => DecimalValue::I64(i64::try_from(val).map_err(|_| err())?),
        _ => DecimalValue::I128(val),
    })
}
