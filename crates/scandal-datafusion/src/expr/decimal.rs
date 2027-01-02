use crate::convert::ExpressionConverter;
use arrow_schema::{DataType, Schema};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CastExpr, Column as PhysicalColumn,
    Literal as PhysicalLiteral, TryCastExpr,
};
use std::sync::Arc;
use vortex_array::dtype::DType;

use super::{PushedPredicate, TranslatedFilter, expr_any, extract_physical_lit, flip_operator};

#[inline]
fn step_f64_down(mut v: f64, steps: usize) -> f64 {
    for _ in 0..steps {
        v = v.next_down();
    }
    v
}

#[inline]
fn step_f64_up(mut v: f64, steps: usize) -> f64 {
    for _ in 0..steps {
        v = v.next_up();
    }
    v
}

#[inline]
fn step_f32_down(mut v: f32, steps: usize) -> f32 {
    for _ in 0..steps {
        v = v.next_down();
    }
    v
}

#[inline]
fn step_f32_up(mut v: f32, steps: usize) -> f32 {
    for _ in 0..steps {
        v = v.next_up();
    }
    v
}

/// Translates `CAST(dec_col AS Float64 | Float32 | Decimal128) <op> lit` (emitted by DataFusion SQL
/// when comparing a `DECIMAL(p, s)` column against float literals like `l_discount BETWEEN 0.05 AND 0.07`
/// or wider `DECIMAL` scales) into a ULP-widened sound `TranslatedFilter::Inexact` over `dec_col` so
/// RowGroups/zones are pruned in 0 I/O while DataFusion retains exact residual filtering.
pub(super) fn try_translate_decimal_cast_comparison(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    converter: &ExpressionConverter,
) -> Option<TranslatedFilter> {
    let bin = expr_any(remapped).downcast_ref::<PhysicalBinaryExpr>()?;
    let (cast_side, op, lit_val) = if let Some(sv) = extract_physical_lit(bin.right()) {
        (bin.left(), *bin.op(), sv)
    } else {
        let sv = extract_physical_lit(bin.left())?;
        (bin.right(), flip_operator(*bin.op())?, sv)
    };

    if !matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::Lt
            | Operator::LtEq
    ) {
        return None;
    }

    let (inner_expr, cast_dt) = if let Some(c) = expr_any(cast_side).downcast_ref::<CastExpr>() {
        (c.expr(), c.cast_type())
    } else {
        let c = expr_any(cast_side).downcast_ref::<TryCastExpr>()?;
        (c.expr(), c.cast_type())
    };

    let phys_col = expr_any(inner_expr).downcast_ref::<PhysicalColumn>()?;
    let col_idx = phys_col.index();
    let col_field = table_schema.fields().get(col_idx)?;
    #[derive(Clone, Copy)]
    enum DecimalKind {
        D32,
        D64,
        D128,
    }
    let (dec_kind, col_p, col_s, max_p) = match *col_field.data_type() {
        DataType::Decimal32(p, s) => (DecimalKind::D32, p, s, 9_u8),
        DataType::Decimal64(p, s) => (DecimalKind::D64, p, s, 18_u8),
        DataType::Decimal128(p, s) => (DecimalKind::D128, p, s, 38_u8),
        _ => return None,
    };
    if !(1..=max_p).contains(&col_p) || !(0..=max_p as i8).contains(&col_s) {
        return None;
    }
    let max_k = 10_i128.checked_pow(u32::from(col_p))?.saturating_sub(1);
    let min_k = -max_k;

    let (k_lo_opt, k_hi_opt, dec_widening_infallible, is_float_cast): (
        Option<i128>,
        Option<i128>,
        bool,
        bool,
    ) = match (cast_dt, lit_val) {
        (DataType::Float64, ScalarValue::Float64(Some(v))) if v.is_finite() => {
            let (lo, hi) = decimal_float_outer_bounds(
                step_f64_down(*v, 4),
                step_f64_up(*v, 4),
                col_s,
                min_k,
                max_k,
            )?;
            (lo, hi, false, true)
        }
        (DataType::Float32, ScalarValue::Float32(Some(v))) if v.is_finite() => {
            let (lo, hi) = decimal_float_outer_bounds(
                f64::from(step_f32_down(*v, 4)),
                f64::from(step_f32_up(*v, 4)),
                col_s,
                min_k,
                max_k,
            )?;
            (lo, hi, false, true)
        }
        other => {
            let (target_p, target_s, v2, lit_s) = match other {
                (
                    &DataType::Decimal32(tp, ts),
                    &ScalarValue::Decimal32(Some(v2), _, ls),
                ) => (tp, ts, i128::from(v2), ls),
                (
                    &DataType::Decimal64(tp, ts),
                    &ScalarValue::Decimal64(Some(v2), _, ls),
                ) => (tp, ts, i128::from(v2), ls),
                (
                    &DataType::Decimal128(tp, ts),
                    &ScalarValue::Decimal128(Some(v2), _, ls),
                ) => (tp, ts, v2, ls),
                _ => return None,
            };
            if target_s != lit_s || target_s < col_s || (target_s - col_s) > 38 {
                return None;
            }
            let scale_diff = u32::try_from(i32::from(target_s) - i32::from(col_s)).ok()?;
            let mul = 10_i128.checked_pow(scale_diff)?;
            // `CAST(Decimal(col_p, col_s) AS Decimal(target_p, target_s))` cannot
            // overflow iff integer digits are preserved: `target_p - target_s >= col_p - col_s`.
            let infallible =
                i32::from(target_p) - i32::from(target_s) >= i32::from(col_p) - i32::from(col_s);
            let lo = match op {
                Operator::Gt => div_floor_i128(v2, mul).checked_add(1)?,
                _ => div_ceil_i128(v2, mul),
            };
            let hi = match op {
                Operator::Lt => div_ceil_i128(v2, mul).checked_sub(1)?,
                _ => div_floor_i128(v2, mul),
            };
            (Some(lo), Some(hi), infallible, false)
        }
    };

    let col_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new(col_field.name(), col_idx));
    let mk_dec_lit = |k: i128| -> Option<Arc<dyn PhysicalExpr>> {
        let sv = match dec_kind {
            DecimalKind::D32 => ScalarValue::Decimal32(Some(i32::try_from(k).ok()?), col_p, col_s),
            DecimalKind::D64 => ScalarValue::Decimal64(Some(i64::try_from(k).ok()?), col_p, col_s),
            DecimalKind::D128 => ScalarValue::Decimal128(Some(k), col_p, col_s),
        };
        Some(Arc::new(PhysicalLiteral::new(sv)))
    };

    let mut is_exact = false;
    let rewritten_phys: Arc<dyn PhysicalExpr> = match (cast_dt, lit_val) {
        (DataType::Float64, ScalarValue::Float64(Some(v)))
            if v.is_finite() && col_p <= 15 && col_s <= 22 =>
        {
            let pow10 = 10_f64.powi(i32::from(col_s));
            #[expect(clippy::cast_precision_loss)]
            let cast_f64 = |k: i128| -> f64 { (k as f64) / pow10 };
            let satisfies = |k: i128| -> bool {
                let lhs = cast_f64(k);
                match op {
                    Operator::Gt => lhs > *v,
                    Operator::GtEq => lhs >= *v,
                    Operator::Lt => lhs < *v,
                    Operator::LtEq => lhs <= *v,
                    Operator::Eq | Operator::NotEq => lhs == *v,
                    _ => false,
                }
            };
            match op {
                Operator::Gt | Operator::GtEq => {
                    let mut k = k_lo_opt?;
                    for _ in 0..=8 {
                        if k > max_k || satisfies(k) {
                            break;
                        }
                        k += 1;
                    }
                    if k <= min_k || k > max_k {
                        return None;
                    }
                    is_exact = satisfies(k) && !satisfies(k - 1);
                    Arc::new(PhysicalBinaryExpr::new(
                        col_expr,
                        Operator::GtEq,
                        mk_dec_lit(k)?,
                    ))
                }
                Operator::Lt | Operator::LtEq => {
                    let mut k = k_hi_opt?;
                    for _ in 0..=8 {
                        if k < min_k || satisfies(k) {
                            break;
                        }
                        k -= 1;
                    }
                    if k < min_k || k >= max_k {
                        return None;
                    }
                    is_exact = satisfies(k) && !satisfies(k + 1);
                    Arc::new(PhysicalBinaryExpr::new(
                        col_expr,
                        Operator::LtEq,
                        mk_dec_lit(k)?,
                    ))
                }
                Operator::Eq | Operator::NotEq => {
                    let lo = k_lo_opt?.max(min_k);
                    let hi = k_hi_opt?.min(max_k);
                    if lo > hi || (lo == min_k && hi == max_k) {
                        return None;
                    }
                    let exact_k = (hi - lo <= 16)
                        .then(|| {
                            let mut found = None;
                            for k in lo..=hi {
                                if satisfies(k) {
                                    if found.is_some() {
                                        return None;
                                    }
                                    found = Some(k);
                                }
                            }
                            found.filter(|&k| {
                                (k == min_k || !satisfies(k - 1))
                                    && (k == max_k || !satisfies(k + 1))
                            })
                        })
                        .flatten();
                    if let Some(k) = exact_k {
                        is_exact = true;
                        Arc::new(PhysicalBinaryExpr::new(col_expr, op, mk_dec_lit(k)?))
                    } else if op == Operator::NotEq {
                        return None;
                    } else if lo == hi {
                        Arc::new(PhysicalBinaryExpr::new(
                            col_expr,
                            Operator::Eq,
                            mk_dec_lit(lo)?,
                        ))
                    } else {
                        let ge: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                            Arc::clone(&col_expr),
                            Operator::GtEq,
                            mk_dec_lit(lo)?,
                        ));
                        let le: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                            col_expr,
                            Operator::LtEq,
                            mk_dec_lit(hi)?,
                        ));
                        Arc::new(PhysicalBinaryExpr::new(ge, Operator::And, le))
                    }
                }
                _ => return None,
            }
        }
        _ => match op {
            Operator::Gt | Operator::GtEq => {
                let k_lo = k_lo_opt?;
                if k_lo <= min_k || k_lo > max_k {
                    return None;
                }
                is_exact = dec_widening_infallible;
                Arc::new(PhysicalBinaryExpr::new(
                    col_expr,
                    Operator::GtEq,
                    mk_dec_lit(k_lo)?,
                ))
            }
            Operator::Lt | Operator::LtEq => {
                let k_hi = k_hi_opt?;
                if k_hi < min_k || k_hi >= max_k {
                    return None;
                }
                is_exact = dec_widening_infallible;
                Arc::new(PhysicalBinaryExpr::new(
                    col_expr,
                    Operator::LtEq,
                    mk_dec_lit(k_hi)?,
                ))
            }
            Operator::Eq | Operator::NotEq => {
                // Float ±4 ULP outer bounds can over-exclude under `!=`; only exact
                // decimal-to-decimal casts may emit `NotEq` in the fallback branch.
                if op == Operator::NotEq && is_float_cast {
                    return None;
                }
                let (k_lo, k_hi) = (k_lo_opt?, k_hi_opt?);
                let lo_clamped = k_lo.max(min_k);
                let hi_clamped = k_hi.min(max_k);
                if lo_clamped > hi_clamped || (lo_clamped == min_k && hi_clamped == max_k) {
                    return None;
                }
                if lo_clamped == hi_clamped {
                    if op == Operator::NotEq && k_lo != k_hi {
                        return None;
                    }
                    is_exact = dec_widening_infallible && k_lo == k_hi;
                    Arc::new(PhysicalBinaryExpr::new(
                        col_expr,
                        op,
                        mk_dec_lit(lo_clamped)?,
                    ))
                } else if op == Operator::NotEq {
                    return None;
                } else {
                    let ge: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                        Arc::clone(&col_expr),
                        Operator::GtEq,
                        mk_dec_lit(lo_clamped)?,
                    ));
                    let le: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                        col_expr,
                        Operator::LtEq,
                        mk_dec_lit(hi_clamped)?,
                    ));
                    Arc::new(PhysicalBinaryExpr::new(ge, Operator::And, le))
                }
            }
            _ => return None,
        },
    };

    let vx_expr = converter
        .try_convert(&rewritten_phys, table_schema)
        .ok()??;
    let bound = vx_expr.bind(table_dtype).ok()?;
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return None;
    }
    let pred = PushedPredicate::new(vx_expr);
    Some(if is_exact {
        TranslatedFilter::Exact(pred)
    } else {
        TranslatedFilter::Inexact(pred)
    })
}

fn decimal_float_outer_bounds(
    v_lo: f64,
    v_hi: f64,
    col_s: i8,
    min_k: i128,
    max_k: i128,
) -> Option<(Option<i128>, Option<i128>)> {
    let pow10 = 10_f64.powi(i32::from(col_s));
    if !pow10.is_finite() {
        return None;
    }
    let raw_lo = step_f64_down(
        if v_lo >= 0.0 {
            v_lo * step_f64_down(pow10, 2)
        } else {
            v_lo * step_f64_up(pow10, 2)
        },
        2,
    );
    let raw_hi = step_f64_up(
        if v_hi >= 0.0 {
            v_hi * step_f64_up(pow10, 2)
        } else {
            v_hi * step_f64_down(pow10, 2)
        },
        2,
    );
    if !raw_lo.is_finite() || !raw_hi.is_finite() {
        return None;
    }

    #[expect(clippy::cast_precision_loss)]
    let (min_f, max_f) = (min_k as f64, max_k as f64);
    let lo_c = raw_lo.ceil();
    let hi_f = raw_hi.floor();
    #[expect(clippy::cast_possible_truncation)]
    let k_lo = if lo_c >= min_f && lo_c <= max_f && lo_c.abs() < (i128::MAX as f64) {
        Some(lo_c as i128)
    } else {
        None
    };
    #[expect(clippy::cast_possible_truncation)]
    let k_hi = if hi_f >= min_f && hi_f <= max_f && hi_f.abs() < (i128::MAX as f64) {
        Some(hi_f as i128)
    } else {
        None
    };
    Some((k_lo, k_hi))
}

#[inline]
const fn div_floor_i128(a: i128, b: i128) -> i128 {
    let d = a / b;
    let r = a % b;
    if r < 0 { d - 1 } else { d }
}

#[inline]
const fn div_ceil_i128(a: i128, b: i128) -> i128 {
    let d = a / b;
    let r = a % b;
    if r > 0 { d + 1 } else { d }
}
