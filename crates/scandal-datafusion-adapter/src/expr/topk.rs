use arrow_schema::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CastExpr, Column as PhysicalColumn, IsNullExpr, TryCastExpr,
};
use datafusion::physical_expr::{PhysicalExpr, split_conjunction as split_physical_conjunction};
use scandal::plan::FieldOrdinal;
use std::sync::Arc;

use super::{expr_any, extract_physical_lit, flip_operator, is_lossless_string_view_cast};

fn extract_physical_proj_idx(expr: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    expr_any(expr)
        .downcast_ref::<PhysicalColumn>()
        .map(PhysicalColumn::index)
}

fn extract_physical_col<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &'a Schema,
) -> Option<(FieldOrdinal, &'a Field)> {
    let any = expr_any(expr);
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        let &table_idx = projection.get(col.index())?;
        let field = table_schema.fields().get(table_idx)?;
        return Some((FieldOrdinal(table_idx), field.as_ref()));
    }
    if let Some(cast) = any.downcast_ref::<CastExpr>()
        && is_lossless_string_view_cast(cast.cast_type())
    {
        let (id, field) = extract_physical_col(cast.expr(), projection, table_schema)?;
        return matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
        .then_some((id, field));
    }
    if let Some(cast) = any.downcast_ref::<TryCastExpr>()
        && is_lossless_string_view_cast(cast.cast_type())
    {
        let (id, field) = extract_physical_col(cast.expr(), projection, table_schema)?;
        return matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
        .then_some((id, field));
    }
    None
}

fn is_non_nullable_is_null(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
) -> bool {
    let Some(is_null) = expr_any(expr).downcast_ref::<IsNullExpr>() else {
        return false;
    };
    extract_physical_col(is_null.arg(), projection, table_schema)
        .is_some_and(|(_, field)| !field.is_nullable())
}

fn unwrap_non_nullable_is_null_or(
    bin: &PhysicalBinaryExpr,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    if is_non_nullable_is_null(bin.left(), projection, table_schema) {
        return Some(Arc::clone(bin.right()));
    }
    if is_non_nullable_is_null(bin.right(), projection, table_schema) {
        return Some(Arc::clone(bin.left()));
    }
    None
}

fn extract_simple_col_cmp(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<(FieldOrdinal, usize, Operator, ScalarValue)> {
    let mut cur = Arc::clone(expr);
    while let Some(b) = expr_any(&cur).downcast_ref::<PhysicalBinaryExpr>() {
        if *b.op() != Operator::Or {
            break;
        }
        let Some(next) = unwrap_non_nullable_is_null_or(b, projection, table_schema) else {
            break;
        };
        cur = next;
    }
    let b = expr_any(&cur).downcast_ref::<PhysicalBinaryExpr>()?;
    if let (Some((col, _)), Some(proj_idx), Some(sv)) = (
        extract_physical_col(b.left(), projection, table_schema),
        extract_physical_proj_idx(b.left()),
        extract_physical_lit(b.right()),
    ) {
        return Some((col, proj_idx, *b.op(), sv.clone()));
    }
    if let (Some(sv), Some((col, _)), Some(proj_idx), Some(flipped)) = (
        extract_physical_lit(b.left()),
        extract_physical_col(b.right(), projection, table_schema),
        extract_physical_proj_idx(b.right()),
        flip_operator(*b.op()),
    ) {
        return Some((col, proj_idx, flipped, sv.clone()));
    }
    None
}

pub(super) fn extract_topk_lex_prefix_bound(
    or_bin: &PhysicalBinaryExpr,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<(FieldOrdinal, usize, Operator, ScalarValue)> {
    let (col, proj_idx, strict_op, sv) =
        extract_simple_col_cmp(or_bin.left(), projection, table_schema)?;
    let relaxed_op = match strict_op {
        Operator::Gt | Operator::GtEq => Operator::GtEq,
        Operator::Lt | Operator::LtEq => Operator::LtEq,
        _ => return None,
    };
    let right_conjuncts = split_physical_conjunction(or_bin.right());
    let has_matching_eq = right_conjuncts.iter().any(|c| {
        extract_simple_col_cmp(c, projection, table_schema).is_some_and(|(r_col, _, r_op, r_sv)| {
            r_col == col && r_op == Operator::Eq && r_sv == sv
        })
    });
    has_matching_eq.then_some((col, proj_idx, relaxed_op, sv))
}
