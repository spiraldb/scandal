//! DataFusion 56 logical `Expr`, physical `PhysicalExpr`, and runtime `DynamicFilterPhysicalExpr`
//! translation into `scandal::compile::PredicateExpr` and `scandal::host::DynamicFilter`.

use std::any::Any;
use std::cmp::Ordering as CmpOrdering;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{
    Array as ArrowArray, ArrayRef as ArrowArrayRef, BooleanArray, Date32Array, Int8Array,
    Int16Array, Int32Array, Int64Array, RecordBatch, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array, new_null_array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::ColumnarValue;
use datafusion::logical_expr::expr::InList as LogicalInList;
use datafusion::logical_expr::{Between, BinaryExpr as LogicalBinaryExpr, Expr, Like, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CaseExpr, CastExpr, Column as PhysicalColumn,
    DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr,
    Literal as PhysicalLiteral, NotExpr, TryCastExpr,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    DynamicFilterTracking, PhysicalExpr, split_conjunction as split_physical_conjunction,
};
use datafusion::physical_expr_common::physical_expr::{
    snapshot_generation, snapshot_physical_expr,
};
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::compile::{CompareMode, CompareOp, PredicateExpr};
use scandal::host::{DynamicFilter, DynamicFilterSyncHook, DynamicValue};
use scandal::plan::FieldId;
use vortex_array::VortexSessionExecute;
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

#[inline]
fn expr_any(expr: &Arc<dyn PhysicalExpr>) -> &dyn Any {
    expr.as_ref()
}

/// Outcome of translating a DataFusion logical or physical filter into `scandal`.
#[derive(Clone, Debug, PartialEq)]
pub enum TranslatedFilter {
    /// `scandal` evaluates this predicate with 100% SQL parity; DataFusion may drop `FilterExec`.
    Exact(PredicateExpr),
    /// `scandal` evaluates this predicate as a sound superset / zone pruner; DataFusion retains
    /// a residual filter for exact row semantics.
    Inexact(PredicateExpr),
    /// Predicate cannot be pushed down into `scandal`.
    Unsupported,
}

impl TranslatedFilter {
    /// Extracts the underlying `PredicateExpr`, if any.
    #[must_use]
    pub fn into_predicate(self) -> Option<PredicateExpr> {
        match self {
            Self::Exact(p) | Self::Inexact(p) => Some(p),
            Self::Unsupported => None,
        }
    }

    /// Returns `true` iff the filter is evaluated with exact DataFusion semantics.
    #[must_use]
    pub const fn is_exact(&self) -> bool {
        matches!(self, Self::Exact(_))
    }
}

/// Translates a DataFusion logical [`Expr`] over `table_schema` into a [`TranslatedFilter`].
#[must_use]
pub fn translate_logical_expr(
    expr: &Expr,
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    match expr {
        Expr::Alias(alias) => translate_logical_expr(&alias.expr, table_schema, session),
        Expr::Literal(sv, _) => match sv {
            ScalarValue::Boolean(Some(b)) => TranslatedFilter::Exact(PredicateExpr::Literal(*b)),
            ScalarValue::Boolean(None) => TranslatedFilter::Exact(PredicateExpr::Literal(false)),
            _ => TranslatedFilter::Unsupported,
        },
        Expr::Column(col) => {
            let Some((idx, field)) = column_by_name(table_schema, col.name()) else {
                return TranslatedFilter::Unsupported;
            };
            if field.data_type() == &DataType::Boolean {
                TranslatedFilter::Exact(PredicateExpr::Column(FieldId(idx)))
            } else {
                TranslatedFilter::Unsupported
            }
        }
        Expr::IsNull(inner) => match extract_logical_col(inner, table_schema) {
            Some((col, _)) => TranslatedFilter::Exact(PredicateExpr::IsNull(col)),
            None => TranslatedFilter::Unsupported,
        },
        Expr::IsNotNull(inner) => match extract_logical_col(inner, table_schema) {
            Some((col, _)) => TranslatedFilter::Exact(PredicateExpr::IsNotNull(col)),
            None => TranslatedFilter::Unsupported,
        },
        Expr::Not(inner) => translate_logical_not(inner, table_schema, session),
        Expr::BinaryExpr(LogicalBinaryExpr { left, op, right }) => {
            translate_logical_binary(left, *op, right, table_schema, session)
        }
        Expr::Between(Between {
            expr: target,
            negated,
            low,
            high,
        }) => {
            let Some((col, field)) = extract_logical_col(target, table_schema) else {
                return TranslatedFilter::Unsupported;
            };
            let (Some(lo_sv), Some(hi_sv)) = (extract_logical_lit(low), extract_logical_lit(high))
            else {
                return TranslatedFilter::Unsupported;
            };
            build_between_filter(col, field, lo_sv, hi_sv, *negated, session)
        }
        Expr::InList(LogicalInList {
            expr: target,
            list,
            negated,
        }) => {
            let Some((col, field)) = extract_logical_col(target, table_schema) else {
                return TranslatedFilter::Unsupported;
            };
            let mut scalars = Vec::with_capacity(list.len());
            for item in list {
                let Some(sv) = extract_logical_lit(item) else {
                    return TranslatedFilter::Unsupported;
                };
                scalars.push(sv);
            }
            build_in_list_filter(col, field, &scalars, *negated, session)
        }
        Expr::Like(Like {
            negated,
            expr: target,
            pattern,
            escape_char,
            case_insensitive,
        }) => {
            if *case_insensitive || escape_char.is_some() {
                return TranslatedFilter::Unsupported;
            }
            let Some((col, field)) = extract_logical_col(target, table_schema) else {
                return TranslatedFilter::Unsupported;
            };
            let Some(pat_sv) = extract_logical_lit(pattern) else {
                return TranslatedFilter::Unsupported;
            };
            let Some(pat_str) = scalar_as_str(pat_sv) else {
                return TranslatedFilter::Unsupported;
            };
            build_like_filter(col, field, pat_str, *negated)
        }
        _ => TranslatedFilter::Unsupported,
    }
}

/// Translates a DataFusion physical [`PhysicalExpr`] (whose column indices refer to `projection`
/// into `table_schema`) into a [`TranslatedFilter`] with table-level [`FieldId`]s.
#[must_use]
pub fn translate_physical_expr(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    let any = expr_any(expr);
    if let Some(lit) = any.downcast_ref::<PhysicalLiteral>() {
        return match lit.value() {
            ScalarValue::Boolean(Some(b)) => TranslatedFilter::Exact(PredicateExpr::Literal(*b)),
            ScalarValue::Boolean(None) => TranslatedFilter::Exact(PredicateExpr::Literal(false)),
            _ => TranslatedFilter::Unsupported,
        };
    }
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        let Some(&table_idx) = projection.get(col.index()) else {
            return TranslatedFilter::Unsupported;
        };
        let Some(field) = table_schema.fields().get(table_idx) else {
            return TranslatedFilter::Unsupported;
        };
        return if field.data_type() == &DataType::Boolean {
            TranslatedFilter::Exact(PredicateExpr::Column(FieldId(table_idx)))
        } else {
            TranslatedFilter::Unsupported
        };
    }
    if let Some(is_null) = any.downcast_ref::<IsNullExpr>() {
        return match extract_physical_col(is_null.arg(), projection, table_schema) {
            Some((col, _)) => TranslatedFilter::Exact(PredicateExpr::IsNull(col)),
            None => TranslatedFilter::Unsupported,
        };
    }
    if let Some(is_not_null) = any.downcast_ref::<IsNotNullExpr>() {
        return match extract_physical_col(is_not_null.arg(), projection, table_schema) {
            Some((col, _)) => TranslatedFilter::Exact(PredicateExpr::IsNotNull(col)),
            None => TranslatedFilter::Unsupported,
        };
    }
    if let Some(not_expr) = any.downcast_ref::<NotExpr>() {
        return translate_physical_not(not_expr.arg(), projection, table_schema, session);
    }
    if let Some(bin) = any.downcast_ref::<PhysicalBinaryExpr>() {
        return translate_physical_binary(
            bin.left(),
            *bin.op(),
            bin.right(),
            projection,
            table_schema,
            session,
        );
    }
    if let Some(in_list) = any.downcast_ref::<InListExpr>() {
        let Some((col, field)) = extract_physical_col(in_list.expr(), projection, table_schema)
        else {
            return TranslatedFilter::Unsupported;
        };
        let mut scalars = Vec::with_capacity(in_list.list().len());
        for item in in_list.list() {
            let Some(sv) = extract_physical_lit(item) else {
                return TranslatedFilter::Unsupported;
            };
            scalars.push(sv);
        }
        return build_in_list_filter(col, field, &scalars, in_list.negated(), session);
    }
    if let Some(like) = any.downcast_ref::<LikeExpr>() {
        if like.case_insensitive() {
            return TranslatedFilter::Unsupported;
        }
        let Some((col, field)) = extract_physical_col(like.expr(), projection, table_schema) else {
            return TranslatedFilter::Unsupported;
        };
        let Some(pat_sv) = extract_physical_lit(like.pattern()) else {
            return TranslatedFilter::Unsupported;
        };
        let Some(pat_str) = scalar_as_str(pat_sv) else {
            return TranslatedFilter::Unsupported;
        };
        return build_like_filter(col, field, pat_str, like.negated());
    }
    TranslatedFilter::Unsupported
}

/// Rewrites `PhysicalColumn` indices in `expr` from `projection` (projected output positions)
/// to `table_schema` positions so `DynamicFilterPhysicalExpr` snapshots reference table [`FieldId`]s.
#[must_use]
pub fn remap_physical_expr_to_table(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut valid = true;
    let transformed = Arc::clone(expr)
        .transform_down(|node| {
            if let Some(col) = expr_any(&node).downcast_ref::<PhysicalColumn>() {
                let Some(&table_idx) = projection.get(col.index()) else {
                    valid = false;
                    return Ok(Transformed::no(node));
                };
                let Some(field) = table_schema.fields().get(table_idx) else {
                    valid = false;
                    return Ok(Transformed::no(node));
                };
                let remapped: Arc<dyn PhysicalExpr> =
                    Arc::new(PhysicalColumn::new(field.name(), table_idx));
                return Ok(Transformed::yes(remapped));
            }
            Ok(Transformed::no(node))
        })
        .ok()?;
    valid.then_some(transformed.data)
}

/// Returns `true` iff `expr` contains a DataFusion runtime `DynamicFilterPhysicalExpr`.
#[must_use]
pub fn contains_dynamic_filter(expr: &Arc<dyn PhysicalExpr>) -> bool {
    DynamicFilterTracking::classify(expr).contains_dynamic_filter()
}

/// Returns `true` iff every top-level conjunct in `expr` is purely a DataFusion runtime
/// `DynamicFilterPhysicalExpr` (with zero residual static filter conjuncts).
#[must_use]
pub fn is_pure_dynamic_filter(expr: &Arc<dyn PhysicalExpr>) -> bool {
    let conjuncts = split_physical_conjunction(expr);
    !conjuncts.is_empty()
        && conjuncts
            .into_iter()
            .all(|c| expr_any(c).is::<DynamicFilterPhysicalExpr>())
}

/// Extracts sorted, deduplicated table [`FieldId`]s referenced by `dynamic_exprs` (whose column
/// indices refer to `projection` into `table_schema`).
#[must_use]
pub fn extract_dynamic_field_ids(
    dynamic_exprs: &[Arc<dyn PhysicalExpr>],
    projection: &[usize],
    table_schema: &Schema,
) -> Vec<FieldId> {
    let mut ids = Vec::new();
    for expr in dynamic_exprs {
        for col in collect_columns(expr) {
            if let Some(&table_idx) = projection.get(col.index())
                && table_idx < table_schema.fields().len()
            {
                ids.push(FieldId(table_idx));
            }
        }
    }
    ids.sort_unstable_by_key(|f| f.0);
    ids.dedup();
    ids
}

/// Builds a lock-free [`DynamicFilterSyncHook`] that synchronizes DataFusion 56's
/// `DynamicFilterPhysicalExpr` generations into `scandal`'s [`DynamicFilter`] on `poll_next`.
///
/// Note: `dynamic_exprs` MUST be the original un-remapped `DynamicFilterPhysicalExpr` handles
/// shared with `HashJoinExec` / `SortExec` (whose runtime snapshots emit `PhysicalColumn` indices
/// relative to `projection`), which are mapped through `projection` to table [`FieldId`]s!
#[must_use]
pub fn build_dynamic_filter_hook(
    dynamic_exprs: Vec<Arc<dyn PhysicalExpr>>,
    projection: Arc<[usize]>,
    table_schema: SchemaRef,
) -> DynamicFilterSyncHook {
    build_dynamic_filter_hook_with_bounds(
        dynamic_exprs,
        projection,
        table_schema,
        Arc::new(FxHashMap::default()),
    )
}

/// Builds a lock-free [`DynamicFilterSyncHook`] with exact per-column non-null `[file_min, file_max]`
/// bounds so 100%-tautological join bounds (e.g. `l_suppkey >= 1 AND l_suppkey <= 10000`) are elided
/// without paying an extra runtime `DynamicFilter` pass.
#[must_use]
pub fn build_dynamic_filter_hook_with_bounds(
    dynamic_exprs: Vec<Arc<dyn PhysicalExpr>>,
    projection: Arc<[usize]>,
    table_schema: SchemaRef,
    file_int_bounds: Arc<FxHashMap<FieldId, (i64, i64)>>,
) -> DynamicFilterSyncHook {
    let seen_gens: Vec<AtomicU64> = dynamic_exprs.iter().map(|_| AtomicU64::new(0)).collect();
    let single_proj_cols: Vec<Option<usize>> = dynamic_exprs
        .iter()
        .map(|e| {
            let cols = collect_columns(e);
            if e.children().len() == 1 && cols.len() == 1 {
                cols.into_iter().next().map(|c| c.index())
            } else {
                None
            }
        })
        .collect();
    Arc::new(move |runtime_filter: &DynamicFilter| {
        for (idx, expr) in dynamic_exprs.iter().enumerate() {
            let cur_gen = snapshot_generation(expr);
            if cur_gen == 0 {
                continue;
            }
            let prev = seen_gens[idx].load(Ordering::Acquire);
            if cur_gen <= prev {
                continue;
            }
            if seen_gens[idx]
                .compare_exchange(prev, cur_gen, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                continue;
            }
            if let Ok(snapshot) = snapshot_physical_expr(Arc::clone(expr)) {
                apply_dynamic_snapshot(
                    &snapshot,
                    single_proj_cols[idx],
                    &projection,
                    table_schema.as_ref(),
                    &file_int_bounds,
                    runtime_filter,
                );
            }
        }
    })
}

fn translate_logical_not(
    inner: &Expr,
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    match inner {
        Expr::IsNull(arg) => match extract_logical_col(arg, table_schema) {
            Some((col, _)) => TranslatedFilter::Exact(PredicateExpr::IsNotNull(col)),
            None => TranslatedFilter::Unsupported,
        },
        Expr::IsNotNull(arg) => match extract_logical_col(arg, table_schema) {
            Some((col, _)) => TranslatedFilter::Exact(PredicateExpr::IsNull(col)),
            None => TranslatedFilter::Unsupported,
        },
        Expr::Like(like) if !like.case_insensitive && like.escape_char.is_none() => {
            let Some((col, field)) = extract_logical_col(&like.expr, table_schema) else {
                return TranslatedFilter::Unsupported;
            };
            let Some(pat_sv) = extract_logical_lit(&like.pattern) else {
                return TranslatedFilter::Unsupported;
            };
            let Some(pat_str) = scalar_as_str(pat_sv) else {
                return TranslatedFilter::Unsupported;
            };
            build_like_filter(col, field, pat_str, !like.negated)
        }
        other => match translate_logical_expr(other, table_schema, session) {
            TranslatedFilter::Exact(pred) if !predicate_can_yield_null(&pred, table_schema) => {
                TranslatedFilter::Exact(PredicateExpr::Not(Box::new(pred)))
            }
            _ => TranslatedFilter::Unsupported,
        },
    }
}

fn translate_physical_not(
    inner: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    let any = expr_any(inner);
    if let Some(is_null) = any.downcast_ref::<IsNullExpr>() {
        return match extract_physical_col(is_null.arg(), projection, table_schema) {
            Some((col, _)) => TranslatedFilter::Exact(PredicateExpr::IsNotNull(col)),
            None => TranslatedFilter::Unsupported,
        };
    }
    if let Some(is_not_null) = any.downcast_ref::<IsNotNullExpr>() {
        return match extract_physical_col(is_not_null.arg(), projection, table_schema) {
            Some((col, _)) => TranslatedFilter::Exact(PredicateExpr::IsNull(col)),
            None => TranslatedFilter::Unsupported,
        };
    }
    if let Some(like) = any.downcast_ref::<LikeExpr>()
        && !like.case_insensitive()
        && let Some((col, field)) = extract_physical_col(like.expr(), projection, table_schema)
        && let Some(pat_sv) = extract_physical_lit(like.pattern())
        && let Some(pat_str) = scalar_as_str(pat_sv)
    {
        return build_like_filter(col, field, pat_str, !like.negated());
    }
    match translate_physical_expr(inner, projection, table_schema, session) {
        TranslatedFilter::Exact(pred) if !predicate_can_yield_null(&pred, table_schema) => {
            TranslatedFilter::Exact(PredicateExpr::Not(Box::new(pred)))
        }
        _ => TranslatedFilter::Unsupported,
    }
}

fn translate_logical_binary(
    left: &Expr,
    op: Operator,
    right: &Expr,
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    match op {
        Operator::And => combine_and(
            translate_logical_expr(left, table_schema, session),
            translate_logical_expr(right, table_schema, session),
        ),
        Operator::Or => combine_or(
            translate_logical_expr(left, table_schema, session),
            translate_logical_expr(right, table_schema, session),
        ),
        Operator::Eq
        | Operator::NotEq
        | Operator::Lt
        | Operator::LtEq
        | Operator::Gt
        | Operator::GtEq => {
            if let (Some((col, field)), Some(sv)) = (
                extract_logical_col(left, table_schema),
                extract_logical_lit(right),
            ) {
                return build_compare_filter(col, field, op, sv, session);
            }
            if let (Some(sv), Some((col, field))) = (
                extract_logical_lit(left),
                extract_logical_col(right, table_schema),
            ) && let Some(flipped) = flip_operator(op)
            {
                return build_compare_filter(col, field, flipped, sv, session);
            }
            TranslatedFilter::Unsupported
        }
        _ => TranslatedFilter::Unsupported,
    }
}

fn translate_physical_binary(
    left: &Arc<dyn PhysicalExpr>,
    op: Operator,
    right: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    match op {
        Operator::And => combine_and(
            translate_physical_expr(left, projection, table_schema, session),
            translate_physical_expr(right, projection, table_schema, session),
        ),
        Operator::Or => combine_or(
            translate_physical_expr(left, projection, table_schema, session),
            translate_physical_expr(right, projection, table_schema, session),
        ),
        Operator::Eq
        | Operator::NotEq
        | Operator::Lt
        | Operator::LtEq
        | Operator::Gt
        | Operator::GtEq => {
            if let (Some((col, field)), Some(sv)) = (
                extract_physical_col(left, projection, table_schema),
                extract_physical_lit(right),
            ) {
                return build_compare_filter(col, field, op, sv, session);
            }
            if let (Some(sv), Some((col, field))) = (
                extract_physical_lit(left),
                extract_physical_col(right, projection, table_schema),
            ) && let Some(flipped) = flip_operator(op)
            {
                return build_compare_filter(col, field, flipped, sv, session);
            }
            TranslatedFilter::Unsupported
        }
        _ => TranslatedFilter::Unsupported,
    }
}

fn combine_and(lhs: TranslatedFilter, rhs: TranslatedFilter) -> TranslatedFilter {
    match (lhs, rhs) {
        (TranslatedFilter::Exact(a), TranslatedFilter::Exact(b)) => {
            TranslatedFilter::Exact(and_predicates(a, b))
        }
        (
            TranslatedFilter::Exact(a) | TranslatedFilter::Inexact(a),
            TranslatedFilter::Exact(b) | TranslatedFilter::Inexact(b),
        ) => TranslatedFilter::Inexact(and_predicates(a, b)),
        (
            TranslatedFilter::Exact(p) | TranslatedFilter::Inexact(p),
            TranslatedFilter::Unsupported,
        )
        | (
            TranslatedFilter::Unsupported,
            TranslatedFilter::Exact(p) | TranslatedFilter::Inexact(p),
        ) => TranslatedFilter::Inexact(p),
        (TranslatedFilter::Unsupported, TranslatedFilter::Unsupported) => {
            TranslatedFilter::Unsupported
        }
    }
}

fn combine_or(lhs: TranslatedFilter, rhs: TranslatedFilter) -> TranslatedFilter {
    match (lhs, rhs) {
        (TranslatedFilter::Exact(a), TranslatedFilter::Exact(b)) => {
            TranslatedFilter::Exact(PredicateExpr::Or(Box::new(a), Box::new(b)))
        }
        (
            TranslatedFilter::Exact(a) | TranslatedFilter::Inexact(a),
            TranslatedFilter::Exact(b) | TranslatedFilter::Inexact(b),
        ) => TranslatedFilter::Inexact(PredicateExpr::Or(Box::new(a), Box::new(b))),
        _ => TranslatedFilter::Unsupported,
    }
}

fn and_predicates(lhs: PredicateExpr, rhs: PredicateExpr) -> PredicateExpr {
    let mut parts = Vec::new();
    match lhs {
        PredicateExpr::And(v) => parts.extend(v),
        other => parts.push(other),
    }
    match rhs {
        PredicateExpr::And(v) => parts.extend(v),
        other => parts.push(other),
    }
    PredicateExpr::And(parts)
}

fn build_compare_filter(
    col: FieldId,
    field: &Field,
    op: Operator,
    sv: &ScalarValue,
    session: &VortexSession,
) -> TranslatedFilter {
    if sv.is_null() {
        return TranslatedFilter::Exact(PredicateExpr::Literal(false));
    }
    let cmp_op = match op {
        Operator::Eq => CompareOp::Eq,
        Operator::NotEq => CompareOp::NotEq,
        Operator::Lt => CompareOp::Lt,
        Operator::LtEq => CompareOp::Lte,
        Operator::Gt => CompareOp::Gt,
        Operator::GtEq => CompareOp::Gte,
        _ => return TranslatedFilter::Unsupported,
    };

    let is_float = matches!(
        field.data_type(),
        DataType::Float16 | DataType::Float32 | DataType::Float64
    );
    if is_float && scalar_is_float_zero(sv) && cmp_op != CompareOp::Eq {
        return TranslatedFilter::Unsupported;
    }

    let Some(lit) = df_scalar_to_vortex(sv, field, session) else {
        return TranslatedFilter::Unsupported;
    };

    if is_float && cmp_op == CompareOp::Eq && !scalar_is_float_nan(sv) {
        return TranslatedFilter::Exact(PredicateExpr::Compare {
            op: CompareOp::Eq,
            mode: CompareMode::Float,
            col,
            lit,
        });
    }

    TranslatedFilter::Exact(PredicateExpr::Compare {
        op: cmp_op,
        mode: CompareMode::TotalOrder,
        col,
        lit,
    })
}

fn build_between_filter(
    col: FieldId,
    field: &Field,
    low: &ScalarValue,
    high: &ScalarValue,
    negated: bool,
    session: &VortexSession,
) -> TranslatedFilter {
    if negated {
        let lt_lo = build_compare_filter(col, field, Operator::Lt, low, session);
        let gt_hi = build_compare_filter(col, field, Operator::Gt, high, session);
        combine_or(lt_lo, gt_hi)
    } else {
        let gte_lo = build_compare_filter(col, field, Operator::GtEq, low, session);
        let lte_hi = build_compare_filter(col, field, Operator::LtEq, high, session);
        combine_and(gte_lo, lte_hi)
    }
}

fn build_in_list_filter(
    col: FieldId,
    field: &Field,
    scalars: &[&ScalarValue],
    negated: bool,
    session: &VortexSession,
) -> TranslatedFilter {
    if scalars.is_empty() {
        return TranslatedFilter::Exact(PredicateExpr::Literal(negated));
    }
    let has_null = scalars.iter().any(|s| s.is_null());
    if negated && has_null {
        return TranslatedFilter::Exact(PredicateExpr::Literal(false));
    }

    let mut acc: Option<TranslatedFilter> = None;
    for &sv in scalars {
        if sv.is_null() {
            continue;
        }
        let op = if negated {
            Operator::NotEq
        } else {
            Operator::Eq
        };
        let next = build_compare_filter(col, field, op, sv, session);
        if matches!(next, TranslatedFilter::Unsupported) {
            return TranslatedFilter::Unsupported;
        }
        acc = Some(match acc {
            None => next,
            Some(prev) => {
                if negated {
                    combine_and(prev, next)
                } else {
                    combine_or(prev, next)
                }
            }
        });
    }
    acc.unwrap_or(TranslatedFilter::Exact(PredicateExpr::Literal(false)))
}

fn build_like_filter(
    col: FieldId,
    field: &Field,
    pattern: &str,
    negated: bool,
) -> TranslatedFilter {
    if !matches!(
        field.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) {
        return TranslatedFilter::Unsupported;
    }

    if let Some(middle) = pattern.strip_prefix('%').and_then(|s| s.strip_suffix('%'))
        && !middle.contains('%')
        && !middle.contains('_')
    {
        if middle.is_empty() {
            return if negated {
                TranslatedFilter::Exact(PredicateExpr::Literal(false))
            } else {
                TranslatedFilter::Exact(PredicateExpr::IsNotNull(col))
            };
        }
        let contains = PredicateExpr::Contains {
            col,
            needle: Arc::from(middle),
        };
        return if !negated {
            TranslatedFilter::Exact(contains)
        } else if !field.is_nullable() {
            TranslatedFilter::Exact(PredicateExpr::Not(Box::new(contains)))
        } else {
            TranslatedFilter::Exact(PredicateExpr::And(vec![
                PredicateExpr::IsNotNull(col),
                PredicateExpr::Not(Box::new(contains)),
            ]))
        };
    }

    if !negated
        && let Some(longest_literal) = pattern
            .split(['%', '_'])
            .filter(|seg| !seg.is_empty())
            .max_by_key(|seg| seg.len())
    {
        return TranslatedFilter::Inexact(PredicateExpr::Contains {
            col,
            needle: Arc::from(longest_literal),
        });
    }

    TranslatedFilter::Unsupported
}

fn apply_dynamic_snapshot(
    snapshot: &Arc<dyn PhysicalExpr>,
    single_proj_idx: Option<usize>,
    projection: &[usize],
    table_schema: &Schema,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
    runtime_filter: &DynamicFilter,
) {
    if let Some(lit) = expr_any(snapshot).downcast_ref::<PhysicalLiteral>() {
        if matches!(lit.value(), ScalarValue::Boolean(Some(false) | None)) {
            let _ = runtime_filter.publish_empty(FieldId(0));
        }
        return;
    }

    if let Some(case_expr) = expr_any(snapshot).downcast_ref::<CaseExpr>() {
        let else_is_false = case_expr
            .else_expr()
            .and_then(|e| expr_any(e).downcast_ref::<PhysicalLiteral>())
            .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(false) | None)));
        if else_is_false {
            publish_unioned_case_bounds(case_expr, projection, table_schema, runtime_filter);
        }
        return;
    }

    let mut all_bound_cols: FxHashSet<FieldId> = FxHashSet::default();
    let mut int_bounds: FxHashMap<FieldId, (usize, Option<i64>, Option<i64>)> =
        FxHashMap::default();
    let mut opaque_conjuncts: Vec<Arc<dyn PhysicalExpr>> = Vec::new();
    for conjunct in split_physical_conjunction(snapshot) {
        for phys_col in collect_columns(conjunct) {
            if let Some(&tbl_idx) = projection.get(phys_col.index()) {
                all_bound_cols.insert(FieldId(tbl_idx));
            }
        }
        if !apply_dynamic_conjunct(
            conjunct,
            projection,
            table_schema,
            file_int_bounds,
            runtime_filter,
            &mut all_bound_cols,
            &mut int_bounds,
        ) {
            opaque_conjuncts.push(Arc::clone(conjunct));
        }
    }

    for conj in &opaque_conjuncts {
        try_extract_opaque_lookup_filter(
            conj,
            single_proj_idx,
            projection,
            table_schema,
            &all_bound_cols,
            &int_bounds,
            file_int_bounds,
            runtime_filter,
        );
    }
}

fn apply_dynamic_conjunct(
    conjunct: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
    runtime_filter: &DynamicFilter,
    all_bound_cols: &mut FxHashSet<FieldId>,
    int_bounds: &mut FxHashMap<FieldId, (usize, Option<i64>, Option<i64>)>,
) -> bool {
    let any = expr_any(conjunct);
    if let Some(lit) = any.downcast_ref::<PhysicalLiteral>() {
        if matches!(lit.value(), ScalarValue::Boolean(Some(false) | None)) {
            let _ = runtime_filter.publish_empty(FieldId(0));
        }
        return true;
    }
    if let Some(bin) = any.downcast_ref::<PhysicalBinaryExpr>() {
        // DataFusion 56 TopK `nulls_first: true` emits `(col IS NULL) OR (col > threshold)`
        // (and multi-column TopK emits `primary_cmp OR (col = threshold AND ...)`).
        // When `col` is non-nullable in `table_schema`, `col IS NULL` is statically FALSE!
        if *bin.op() == Operator::Or {
            if let Some(unwrapped) = unwrap_non_nullable_is_null_or(bin, projection, table_schema) {
                return apply_dynamic_conjunct(
                    &unwrapped,
                    projection,
                    table_schema,
                    file_int_bounds,
                    runtime_filter,
                    all_bound_cols,
                    int_bounds,
                );
            }
            if let Some((col, proj_idx, relaxed_op, sv)) =
                extract_topk_lex_prefix_bound(bin, projection, table_schema)
            {
                all_bound_cols.insert(col);
                record_int_bound(col, proj_idx, relaxed_op, &sv, int_bounds);
                if !is_tautological_int_bound(col, relaxed_op, &sv, file_int_bounds) {
                    apply_dynamic_bound(col, relaxed_op, &sv, runtime_filter);
                }
                return true;
            }
        }
        if let (Some((col, _)), Some(sv)) = (
            extract_physical_col(bin.left(), projection, table_schema),
            extract_physical_lit(bin.right()),
        ) {
            all_bound_cols.insert(col);
            if let Some(proj_idx) = extract_physical_proj_idx(bin.left()) {
                record_int_bound(col, proj_idx, *bin.op(), sv, int_bounds);
            }
            if !is_tautological_int_bound(col, *bin.op(), sv, file_int_bounds) {
                apply_dynamic_bound(col, *bin.op(), sv, runtime_filter);
            }
            return true;
        }
        if let (Some(sv), Some((col, _))) = (
            extract_physical_lit(bin.left()),
            extract_physical_col(bin.right(), projection, table_schema),
        ) && let Some(flipped) = flip_operator(*bin.op())
        {
            all_bound_cols.insert(col);
            if let Some(proj_idx) = extract_physical_proj_idx(bin.right()) {
                record_int_bound(col, proj_idx, flipped, sv, int_bounds);
            }
            if !is_tautological_int_bound(col, flipped, sv, file_int_bounds) {
                apply_dynamic_bound(col, flipped, sv, runtime_filter);
            }
            return true;
        }
        return false;
    }
    if let Some(in_list) = any.downcast_ref::<InListExpr>()
        && !in_list.negated()
    {
        let Some((col, _)) = extract_physical_col(in_list.expr(), projection, table_schema) else {
            return true;
        };
        all_bound_cols.insert(col);
        if in_list.is_empty() {
            let _ = runtime_filter.publish_empty(col);
            return true;
        }
        let mut values = Vec::with_capacity(in_list.list().len());
        for item in in_list.list() {
            let Some(sv) = extract_physical_lit(item) else {
                return true;
            };
            if sv.is_null() {
                continue;
            }
            let Some(dv) = df_scalar_to_dynamic_value(sv) else {
                return true;
            };
            values.push(dv);
        }
        if values.is_empty() {
            let _ = runtime_filter.publish_empty(col);
        } else if values.len() <= 256 {
            let _ = runtime_filter.publish_in_set(col, values);
        } else {
            let min_bits = values.len().saturating_mul(10).max(256);
            let _ = runtime_filter.publish_bloom(col, min_bits, values);
        }
        return true;
    }
    false
}

fn extract_physical_proj_idx(expr: &Arc<dyn PhysicalExpr>) -> Option<usize> {
    let any = expr_any(expr);
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        return Some(col.index());
    }
    if let Some(cast) = any.downcast_ref::<CastExpr>() {
        return extract_physical_proj_idx(cast.expr());
    }
    if let Some(cast) = any.downcast_ref::<TryCastExpr>() {
        return extract_physical_proj_idx(cast.expr());
    }
    None
}

fn scalar_to_i64(sv: &ScalarValue) -> Option<i64> {
    match sv {
        ScalarValue::Int8(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int16(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => Some(i64::from(*v)),
        ScalarValue::Int64(Some(v)) | ScalarValue::Date64(Some(v)) => Some(*v),
        ScalarValue::UInt8(Some(v)) => Some(i64::from(*v)),
        ScalarValue::UInt16(Some(v)) => Some(i64::from(*v)),
        ScalarValue::UInt32(Some(v)) => Some(i64::from(*v)),
        ScalarValue::UInt64(Some(v)) => i64::try_from(*v).ok(),
        _ => None,
    }
}

fn is_tautological_int_bound(
    col: FieldId,
    op: Operator,
    sv: &ScalarValue,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
) -> bool {
    let Some(&(file_lo, file_hi)) = file_int_bounds.get(&col) else {
        return false;
    };
    let Some(val) = scalar_to_i64(sv) else {
        return false;
    };
    match op {
        Operator::GtEq => val <= file_lo,
        Operator::Gt => val < file_lo,
        Operator::LtEq => val >= file_hi,
        Operator::Lt => val > file_hi,
        _ => false,
    }
}

fn record_int_bound(
    col: FieldId,
    proj_idx: usize,
    op: Operator,
    sv: &ScalarValue,
    int_bounds: &mut FxHashMap<FieldId, (usize, Option<i64>, Option<i64>)>,
) {
    let Some(val) = scalar_to_i64(sv) else {
        return;
    };
    let entry = int_bounds.entry(col).or_insert((proj_idx, None, None));
    entry.0 = proj_idx;
    match op {
        Operator::Eq => {
            entry.1 = Some(entry.1.map_or(val, |lo| lo.max(val)));
            entry.2 = Some(entry.2.map_or(val, |hi| hi.min(val)));
        }
        Operator::GtEq => {
            entry.1 = Some(entry.1.map_or(val, |lo| lo.max(val)));
        }
        Operator::Gt => {
            let next = val.saturating_add(1);
            entry.1 = Some(entry.1.map_or(next, |lo| lo.max(next)));
        }
        Operator::LtEq => {
            entry.2 = Some(entry.2.map_or(val, |hi| hi.min(val)));
        }
        Operator::Lt => {
            let prev = val.saturating_sub(1);
            entry.2 = Some(entry.2.map_or(prev, |hi| hi.min(prev)));
        }
        _ => {}
    }
}

/// Evaluates an opaque single-column DataFusion runtime filter conjunct (e.g. `HashJoinExec`'s
/// `HashTableLookupExpr`, whose `children()` is empty so `collect_columns` returns `{}`) **once**
/// over a bounded integer key domain `[lo..=hi]` (`<= 1,000,000` keys) when the snapshot generation
/// advances, publishing an L1-resident Bloom filter / `InSet` into `scandal`'s `DynamicFilter`!
#[expect(clippy::too_many_arguments)]
fn try_extract_opaque_lookup_filter(
    conj: &Arc<dyn PhysicalExpr>,
    single_proj_idx: Option<usize>,
    projection: &[usize],
    table_schema: &Schema,
    all_bound_cols: &FxHashSet<FieldId>,
    int_bounds: &FxHashMap<FieldId, (usize, Option<i64>, Option<i64>)>,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
    runtime_filter: &DynamicFilter,
) {
    let cols = collect_columns(conj);
    let resolved_target: Option<(FieldId, usize, i64, i64)> = if cols.len() == 1 {
        cols.into_iter().next().and_then(|phys_col| {
            let proj_idx = phys_col.index();
            if let Some(expected_idx) = single_proj_idx
                && expected_idx != proj_idx
            {
                return None;
            }
            let &table_idx = projection.get(proj_idx)?;
            let col = FieldId(table_idx);
            let &(_, lo_opt, hi_opt) = int_bounds.get(&col)?;
            Some((col, proj_idx, lo_opt?, hi_opt?))
        })
    } else if cols.is_empty()
        && let Some(expected_proj_idx) = single_proj_idx
        && all_bound_cols.len() == 1
        && int_bounds.len() == 1
        && format!("{conj}") == "hash_lookup"
    {
        int_bounds
            .iter()
            .next()
            .and_then(|(&col, &(proj_idx, lo_opt, hi_opt))| {
                if proj_idx != expected_proj_idx || !all_bound_cols.contains(&col) {
                    return None;
                }
                Some((col, proj_idx, lo_opt?, hi_opt?))
            })
    } else {
        None
    };

    let Some((col, proj_idx, lo, hi)) = resolved_target else {
        return;
    };
    let Some(field) = table_schema.fields().get(col.0) else {
        return;
    };
    if lo > hi {
        return;
    }
    let Some(span) = hi.checked_sub(lo).and_then(|d| usize::try_from(d).ok()) else {
        return;
    };
    if span >= 256_000 {
        return;
    }
    if let Some(&(file_lo, file_hi)) = file_int_bounds.get(&col)
        && let Some(file_span) = file_hi
            .checked_sub(file_lo)
            .and_then(|d| usize::try_from(d).ok())
        && file_span > 500_000
        && span.saturating_mul(4) <= file_span
    {
        return;
    }
    let domain_len = span + 1;
    let is_unsigned = matches!(
        field.data_type(),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
    );
    if proj_idx >= projection.len()
        || !matches!(
            field.data_type(),
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Date32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
    {
        return;
    }

    const PROBE_CHUNK: usize = 8192;
    let base_chunk = domain_len.min(PROBE_CHUNK);
    let mut proj_fields = Vec::with_capacity(projection.len());
    let mut template_null_cols: Vec<ArrowArrayRef> = Vec::with_capacity(projection.len());
    for (slot, &tbl_idx) in projection.iter().enumerate() {
        let Some(f) = table_schema.fields().get(tbl_idx) else {
            return;
        };
        if slot == proj_idx {
            proj_fields.push(Arc::clone(f));
        } else {
            proj_fields.push(Arc::new(f.as_ref().clone().with_nullable(true)));
        }
        template_null_cols.push(new_null_array(f.data_type(), base_chunk));
    }
    let probe_schema = Arc::new(Schema::new(proj_fields));

    let mut values: Vec<DynamicValue> = Vec::new();
    let mut offset = 0_usize;
    while offset < domain_len {
        let chunk_len = (domain_len - offset).min(PROBE_CHUNK);
        let chunk_lo = lo + i64::try_from(offset).unwrap_or(0);
        let chunk_hi = chunk_lo + i64::try_from(chunk_len - 1).unwrap_or(0);

        let Some(key_arr) = build_domain_chunk_array(field.data_type(), chunk_lo, chunk_hi) else {
            return;
        };
        let mut batch_cols = Vec::with_capacity(projection.len());
        for (slot, null_col) in template_null_cols.iter().enumerate() {
            if slot == proj_idx {
                batch_cols.push(Arc::clone(&key_arr));
            } else if chunk_len == null_col.len() {
                batch_cols.push(Arc::clone(null_col));
            } else {
                batch_cols.push(null_col.slice(0, chunk_len));
            }
        }
        let Ok(probe_batch) = RecordBatch::try_new(Arc::clone(&probe_schema), batch_cols) else {
            return;
        };
        match conj.evaluate(&probe_batch) {
            Ok(ColumnarValue::Array(res_arr)) => {
                let Some(bool_arr) = res_arr.as_any().downcast_ref::<BooleanArray>() else {
                    return;
                };
                if bool_arr.len() != chunk_len {
                    return;
                }
                if bool_arr.true_count() > 0 {
                    if bool_arr.null_count() == 0 {
                        for i in bool_arr.values().set_indices() {
                            let v_i64 = chunk_lo + i64::try_from(i).unwrap_or(0);
                            if is_unsigned {
                                if let Ok(u) = u64::try_from(v_i64) {
                                    values.push(DynamicValue::U64(u));
                                }
                            } else {
                                values.push(DynamicValue::I64(v_i64));
                            }
                        }
                    } else {
                        for i in 0..chunk_len {
                            if bool_arr.is_valid(i) && bool_arr.value(i) {
                                let v_i64 = chunk_lo + i64::try_from(i).unwrap_or(0);
                                if is_unsigned {
                                    if let Ok(u) = u64::try_from(v_i64) {
                                        values.push(DynamicValue::U64(u));
                                    }
                                } else {
                                    values.push(DynamicValue::I64(v_i64));
                                }
                            }
                        }
                    }
                }
            }
            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true)))) => {
                for i in 0..chunk_len {
                    let v_i64 = chunk_lo + i64::try_from(i).unwrap_or(0);
                    if is_unsigned {
                        if let Ok(u) = u64::try_from(v_i64) {
                            values.push(DynamicValue::U64(u));
                        }
                    } else {
                        values.push(DynamicValue::I64(v_i64));
                    }
                }
            }
            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(false) | None))) => {}
            _ => return,
        }
        offset += chunk_len;
    }

    if values.is_empty() {
        return;
    }
    if values.len().saturating_mul(2) >= domain_len {
        return;
    }
    if values.len() <= 256 {
        let _ = runtime_filter.publish_in_set(col, values);
    } else {
        let min_bits = values.len().saturating_mul(16).max(256);
        let _ = runtime_filter.publish_bloom(col, min_bits, values);
    }
}

fn build_domain_chunk_array(dt: &DataType, lo: i64, hi: i64) -> Option<ArrowArrayRef> {
    match dt {
        DataType::Int8 => {
            let (lo8, hi8) = (i8::try_from(lo).ok()?, i8::try_from(hi).ok()?);
            Some(Arc::new(Int8Array::from_iter_values(lo8..=hi8)))
        }
        DataType::Int16 => {
            let (lo16, hi16) = (i16::try_from(lo).ok()?, i16::try_from(hi).ok()?);
            Some(Arc::new(Int16Array::from_iter_values(lo16..=hi16)))
        }
        DataType::Int32 => {
            let (lo32, hi32) = (i32::try_from(lo).ok()?, i32::try_from(hi).ok()?);
            Some(Arc::new(Int32Array::from_iter_values(lo32..=hi32)))
        }
        DataType::Date32 => {
            let (lo32, hi32) = (i32::try_from(lo).ok()?, i32::try_from(hi).ok()?);
            Some(Arc::new(Date32Array::from_iter_values(lo32..=hi32)))
        }
        DataType::Int64 => Some(Arc::new(Int64Array::from_iter_values(lo..=hi))),
        DataType::UInt8 => {
            let (lo8, hi8) = (u8::try_from(lo).ok()?, u8::try_from(hi).ok()?);
            Some(Arc::new(UInt8Array::from_iter_values(lo8..=hi8)))
        }
        DataType::UInt16 => {
            let (lo16, hi16) = (u16::try_from(lo).ok()?, u16::try_from(hi).ok()?);
            Some(Arc::new(UInt16Array::from_iter_values(lo16..=hi16)))
        }
        DataType::UInt32 => {
            let (lo32, hi32) = (u32::try_from(lo).ok()?, u32::try_from(hi).ok()?);
            Some(Arc::new(UInt32Array::from_iter_values(lo32..=hi32)))
        }
        DataType::UInt64 => {
            let (lo64, hi64) = (u64::try_from(lo).ok()?, u64::try_from(hi).ok()?);
            Some(Arc::new(UInt64Array::from_iter_values(lo64..=hi64)))
        }
        _ => None,
    }
}

fn publish_unioned_case_bounds(
    case_expr: &CaseExpr,
    projection: &[usize],
    table_schema: &Schema,
    runtime_filter: &DynamicFilter,
) {
    let mut non_false_branches = 0usize;
    let mut branch_bounds: FxHashMap<FieldId, (Option<DynamicValue>, Option<DynamicValue>, usize)> =
        FxHashMap::default();

    for (_, then_expr) in case_expr.when_then_expr() {
        if expr_any(then_expr)
            .downcast_ref::<PhysicalLiteral>()
            .is_some_and(|l| matches!(l.value(), ScalarValue::Boolean(Some(false) | None)))
        {
            continue;
        }
        non_false_branches += 1;
        let mut local: FxHashMap<FieldId, (Option<DynamicValue>, Option<DynamicValue>)> =
            FxHashMap::default();
        for conjunct in split_physical_conjunction(then_expr) {
            let Some(bin) = expr_any(conjunct).downcast_ref::<PhysicalBinaryExpr>() else {
                continue;
            };
            let resolved = if let (Some((col, _)), Some(sv)) = (
                extract_physical_col(bin.left(), projection, table_schema),
                extract_physical_lit(bin.right()),
            ) {
                Some((col, *bin.op(), sv))
            } else if let (Some(sv), Some((col, _))) = (
                extract_physical_lit(bin.left()),
                extract_physical_col(bin.right(), projection, table_schema),
            ) && let Some(flipped) = flip_operator(*bin.op())
            {
                Some((col, flipped, sv))
            } else {
                None
            };
            if let Some((col, op, sv)) = resolved
                && let Some(dv) = df_scalar_to_dynamic_value(sv)
            {
                let entry = local.entry(col).or_insert((None, None));
                match op {
                    Operator::GtEq | Operator::Gt | Operator::Eq => entry.0 = Some(dv.clone()),
                    _ => {}
                }
                match op {
                    Operator::LtEq | Operator::Lt | Operator::Eq => entry.1 = Some(dv),
                    _ => {}
                }
            }
        }
        for (col, (lo_opt, hi_opt)) in local {
            let acc = branch_bounds.entry(col).or_insert((None, None, 0));
            if let (Some(lo), Some(hi)) = (lo_opt, hi_opt) {
                acc.0 = Some(match acc.0.take() {
                    Some(cur)
                        if lo
                            .partial_cmp_value(&cur)
                            .is_none_or(|o| o != CmpOrdering::Less) =>
                    {
                        cur
                    }
                    _ => lo,
                });
                acc.1 = Some(match acc.1.take() {
                    Some(cur)
                        if hi
                            .partial_cmp_value(&cur)
                            .is_none_or(|o| o != CmpOrdering::Greater) =>
                    {
                        cur
                    }
                    _ => hi,
                });
                acc.2 += 1;
            }
        }
    }

    if non_false_branches == 0 {
        let _ = runtime_filter.publish_empty(FieldId(0));
        return;
    }

    for (col, (lo_opt, hi_opt, count)) in branch_bounds {
        if count == non_false_branches
            && let (Some(lo), Some(hi)) = (lo_opt, hi_opt)
        {
            let _ = runtime_filter.publish_bounds(col, lo, hi);
        }
    }
}

fn apply_dynamic_bound(
    col: FieldId,
    op: Operator,
    sv: &ScalarValue,
    runtime_filter: &DynamicFilter,
) {
    if sv.is_null() {
        let _ = runtime_filter.publish_empty(col);
        return;
    }
    let Some(dv) = df_scalar_to_dynamic_value(sv) else {
        return;
    };
    match op {
        Operator::Eq => {
            let _ = runtime_filter.publish_bounds(col, dv.clone(), dv);
        }
        Operator::GtEq | Operator::Gt => {
            let _ = runtime_filter.publish_min(col, dv);
        }
        Operator::LtEq | Operator::Lt => {
            let _ = runtime_filter.publish_max(col, dv);
        }
        _ => {}
    }
}

fn df_scalar_to_vortex(sv: &ScalarValue, field: &Field, session: &VortexSession) -> Option<Scalar> {
    if sv.is_null() {
        return None;
    }
    let arr = sv.to_array().ok()?;
    let casted = if arr.data_type() == field.data_type() {
        arr
    } else {
        let c = arrow_cast::cast(arr.as_ref(), field.data_type()).ok()?;
        if c.is_null(0) {
            return None;
        }
        c
    };
    let vx_arr = session.arrow().from_arrow_array(casted, field).ok()?;
    let mut exec_ctx = session.create_execution_ctx();
    vx_arr.execute_scalar(0, &mut exec_ctx).ok()
}

fn df_scalar_to_dynamic_value(sv: &ScalarValue) -> Option<DynamicValue> {
    match sv {
        ScalarValue::Int8(Some(v)) => Some(DynamicValue::I64(i64::from(*v))),
        ScalarValue::Int16(Some(v)) => Some(DynamicValue::I64(i64::from(*v))),
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => {
            Some(DynamicValue::I64(i64::from(*v)))
        }
        ScalarValue::Int64(Some(v)) | ScalarValue::Date64(Some(v)) => Some(DynamicValue::I64(*v)),
        ScalarValue::UInt8(Some(v)) => Some(DynamicValue::U64(u64::from(*v))),
        ScalarValue::UInt16(Some(v)) => Some(DynamicValue::U64(u64::from(*v))),
        ScalarValue::UInt32(Some(v)) => Some(DynamicValue::U64(u64::from(*v))),
        ScalarValue::UInt64(Some(v)) => Some(DynamicValue::U64(*v)),
        ScalarValue::Float32(Some(v)) if !v.is_nan() => Some(DynamicValue::F64(f64::from(*v))),
        ScalarValue::Float64(Some(v)) if !v.is_nan() => Some(DynamicValue::F64(*v)),
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(DynamicValue::Utf8(Arc::from(s.as_str()))),
        ScalarValue::Binary(Some(b))
        | ScalarValue::LargeBinary(Some(b))
        | ScalarValue::BinaryView(Some(b))
        | ScalarValue::FixedSizeBinary(_, Some(b)) => {
            Some(DynamicValue::Bytes(Bytes::copy_from_slice(b)))
        }
        ScalarValue::Dictionary(_, inner) => df_scalar_to_dynamic_value(inner),
        _ => None,
    }
}

fn column_by_name<'a>(schema: &'a Schema, name: &str) -> Option<(usize, &'a Field)> {
    schema
        .index_of(name)
        .ok()
        .map(|idx| (idx, schema.field(idx)))
}

fn extract_logical_col<'a>(expr: &Expr, schema: &'a Schema) -> Option<(FieldId, &'a Field)> {
    match expr {
        Expr::Alias(alias) => extract_logical_col(&alias.expr, schema),
        Expr::Column(col) => column_by_name(schema, col.name()).map(|(i, f)| (FieldId(i), f)),
        Expr::Cast(cast) if is_lossless_string_view_cast(cast.field.data_type()) => {
            let (id, field) = extract_logical_col(&cast.expr, schema)?;
            matches!(
                field.data_type(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
            .then_some((id, field))
        }
        _ => None,
    }
}

fn extract_logical_lit(expr: &Expr) -> Option<&ScalarValue> {
    match expr {
        Expr::Alias(alias) => extract_logical_lit(&alias.expr),
        Expr::Literal(sv, _) => Some(sv),
        _ => None,
    }
}

fn extract_physical_col<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &'a Schema,
) -> Option<(FieldId, &'a Field)> {
    let any = expr_any(expr);
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        let &table_idx = projection.get(col.index())?;
        let field = table_schema.fields().get(table_idx)?;
        return Some((FieldId(table_idx), field.as_ref()));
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

fn extract_physical_lit(expr: &Arc<dyn PhysicalExpr>) -> Option<&ScalarValue> {
    expr_any(expr)
        .downcast_ref::<PhysicalLiteral>()
        .map(PhysicalLiteral::value)
}

const fn is_lossless_string_view_cast(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

fn scalar_as_str(sv: &ScalarValue) -> Option<&str> {
    match sv {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.as_str()),
        ScalarValue::Dictionary(_, inner) => scalar_as_str(inner),
        _ => None,
    }
}

fn scalar_is_float_nan(sv: &ScalarValue) -> bool {
    match sv {
        ScalarValue::Float16(Some(v)) => v.is_nan(),
        ScalarValue::Float32(Some(v)) => v.is_nan(),
        ScalarValue::Float64(Some(v)) => v.is_nan(),
        _ => false,
    }
}

fn scalar_is_float_zero(sv: &ScalarValue) -> bool {
    match sv {
        ScalarValue::Float16(Some(v)) => v.to_f32() == 0.0,
        ScalarValue::Float32(Some(v)) => *v == 0.0,
        ScalarValue::Float64(Some(v)) => *v == 0.0,
        _ => false,
    }
}

const fn flip_operator(op: Operator) -> Option<Operator> {
    match op {
        Operator::Eq => Some(Operator::Eq),
        Operator::NotEq => Some(Operator::NotEq),
        Operator::Lt => Some(Operator::Gt),
        Operator::LtEq => Some(Operator::GtEq),
        Operator::Gt => Some(Operator::Lt),
        Operator::GtEq => Some(Operator::LtEq),
        _ => None,
    }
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
) -> Option<(FieldId, usize, Operator, ScalarValue)> {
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

fn extract_topk_lex_prefix_bound(
    or_bin: &PhysicalBinaryExpr,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<(FieldId, usize, Operator, ScalarValue)> {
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

fn predicate_can_yield_null(pred: &PredicateExpr, schema: &Schema) -> bool {
    match pred {
        PredicateExpr::Literal(_)
        | PredicateExpr::Exists
        | PredicateExpr::IsNull(_)
        | PredicateExpr::IsNotNull(_) => false,
        PredicateExpr::Column(col)
        | PredicateExpr::Compare { col, .. }
        | PredicateExpr::Contains { col, .. }
        | PredicateExpr::Fallible { col, .. } => {
            schema.fields().get(col.0).is_none_or(|f| f.is_nullable())
        }
        PredicateExpr::Not(inner) => predicate_can_yield_null(inner, schema),
        PredicateExpr::And(children) => {
            children.iter().any(|c| predicate_can_yield_null(c, schema))
        }
        PredicateExpr::Or(a, b) => {
            predicate_can_yield_null(a, schema) || predicate_can_yield_null(b, schema)
        }
        PredicateExpr::CustomScalar { cols, .. } => cols
            .iter()
            .any(|col| schema.fields().get(col.0).is_none_or(|f| f.is_nullable())),
        _ => true,
    }
}
