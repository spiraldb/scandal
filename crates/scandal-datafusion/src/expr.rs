//! DataFusion 56 logical `Expr`, physical `PhysicalExpr`, and runtime `DynamicFilterPhysicalExpr`
//! translation into open `vortex_expr::Expression`s and `scandal::host::DynamicFilter`.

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
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{ColumnarValue, Expr, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CaseExpr, CastExpr, Column as PhysicalColumn,
    DynamicFilterPhysicalExpr, InListExpr, IsNullExpr, Literal as PhysicalLiteral, TryCastExpr,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    DynamicFilterTracking, PhysicalExpr, create_physical_expr,
    split_conjunction as split_physical_conjunction,
};
use datafusion::physical_expr_common::physical_expr::{
    snapshot_generation, snapshot_physical_expr,
};
use rustc_hash::{FxHashMap, FxHashSet};
use scandal::host::{DynamicFilter, DynamicFilterSyncHook, DynamicRowPredicate, DynamicValue};
use scandal::plan::FieldId;
use vortex::mask::Mask;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_buffer::{BitBuffer, BitBufferMut, ByteBuffer};
use vortex_datafusion::convert::{DefaultExpressionConverter, ExpressionConverter};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::{Expression, and_collect};
use vortex_session::VortexSession;

#[inline]
fn expr_any(expr: &Arc<dyn PhysicalExpr>) -> &dyn Any {
    expr.as_ref()
}

/// An open Vortex [`Expression`] pushed down from DataFusion along with its referenced top-level
/// table [`FieldId`]s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushedPredicate {
    expr: Expression,
    cols: Arc<[FieldId]>,
}

impl PushedPredicate {
    /// Creates a new [`PushedPredicate`] from an open Vortex `expr` and referenced table `cols`.
    #[must_use]
    pub fn new(expr: Expression, mut cols: Vec<FieldId>) -> Self {
        cols.sort_unstable();
        cols.dedup();
        Self {
            expr,
            cols: Arc::from(cols),
        }
    }

    /// Underlying open [`Expression`].
    #[inline]
    #[must_use]
    pub const fn expr(&self) -> &Expression {
        &self.expr
    }

    /// Sorted, deduplicated top-level table [`FieldId`]s referenced by this predicate.
    #[inline]
    #[must_use]
    pub fn referenced_cols(&self) -> &[FieldId] {
        &self.cols
    }

    /// Binds this predicate against `root_dtype`, validating that its result is `DType::Bool(_)`.
    pub fn bind(&self, root_dtype: &DType) -> VortexResult<BoundExpression> {
        let bound = self.expr.bind(root_dtype)?;
        if !matches!(bound.dtype(), DType::Bool(_)) {
            vortex_bail!(
                "PushedPredicate bound to non-boolean DType {:?}",
                bound.dtype()
            );
        }
        Ok(bound)
    }

    /// Binds a slice of [`PushedPredicate`]s as a conjunctive `Option<BoundExpression>` against `root_dtype`.
    pub fn bind_conjunction(
        preds: &[Self],
        root_dtype: &DType,
    ) -> VortexResult<Option<BoundExpression>> {
        let Some(combined) = and_collect(preds.iter().map(|p| p.expr.clone())) else {
            return Ok(None);
        };
        let bound = combined.bind(root_dtype)?;
        if !matches!(bound.dtype(), DType::Bool(_)) {
            vortex_bail!(
                "Combined PushedPredicate bound to non-boolean DType {:?}",
                bound.dtype()
            );
        }
        Ok(Some(bound))
    }
}

/// Outcome of translating a DataFusion logical or physical filter into `scandal`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TranslatedFilter {
    /// `scandal` evaluates this predicate with 100% SQL parity; DataFusion may drop `FilterExec`.
    Exact(PushedPredicate),
    /// `scandal` evaluates this predicate as a sound superset / zone pruner; DataFusion retains
    /// a residual filter for exact row semantics.
    Inexact(PushedPredicate),
    /// Predicate cannot be pushed down into `scandal`.
    Unsupported,
}

impl TranslatedFilter {
    /// Extracts the underlying [`PushedPredicate`], if any.
    #[must_use]
    pub fn into_predicate(self) -> Option<PushedPredicate> {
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

/// Translates a DataFusion logical [`Expr`] over `table_schema` into a [`TranslatedFilter`] via
/// `create_physical_expr` + [`DefaultExpressionConverter`].
#[must_use]
pub fn translate_logical_expr(
    expr: &Expr,
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    let Ok(df_schema) = DFSchema::try_from(table_schema.clone()) else {
        return TranslatedFilter::Unsupported;
    };
    let props = ExecutionProps::new();
    let planning_ctx = PhysicalPlanningContext::default();
    let Ok(phys) = create_physical_expr(expr, &df_schema, &props, &planning_ctx) else {
        return TranslatedFilter::Unsupported;
    };
    translate_remapped_physical_expr(&phys, table_schema, session)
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
    let Some(remapped) = remap_physical_expr_to_table(expr, projection, table_schema) else {
        return TranslatedFilter::Unsupported;
    };
    translate_remapped_physical_expr(&remapped, table_schema, session)
}

fn translate_remapped_physical_expr(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    session: &VortexSession,
) -> TranslatedFilter {
    if contains_dynamic_filter(remapped) {
        return TranslatedFilter::Unsupported;
    }

    if let Some(bin) = expr_any(remapped).downcast_ref::<PhysicalBinaryExpr>()
        && *bin.op() == Operator::And
    {
        return combine_and(
            translate_remapped_physical_expr(bin.left(), table_schema, session),
            translate_remapped_physical_expr(bin.right(), table_schema, session),
        );
    }

    let Ok(table_dtype) = session.arrow().from_arrow_schema(table_schema) else {
        return TranslatedFilter::Unsupported;
    };
    let converter = DefaultExpressionConverter::new(session.clone());
    let Ok(Some(vx_expr)) = converter.try_convert(remapped, table_schema) else {
        return try_translate_decimal_cast_comparison(
            remapped,
            table_schema,
            &table_dtype,
            &converter,
        )
        .unwrap_or(TranslatedFilter::Unsupported);
    };
    let Ok(bound) = vx_expr.bind(&table_dtype) else {
        return TranslatedFilter::Unsupported;
    };
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return TranslatedFilter::Unsupported;
    }

    let mut cols: Vec<FieldId> = collect_columns(remapped)
        .into_iter()
        .filter_map(|c| {
            let idx = c.index();
            (idx < table_schema.fields().len()).then_some(FieldId(idx))
        })
        .collect();
    cols.sort_unstable();
    cols.dedup();

    TranslatedFilter::Exact(PushedPredicate::new(vx_expr, cols))
}

fn combine_and(lhs: TranslatedFilter, rhs: TranslatedFilter) -> TranslatedFilter {
    match (lhs, rhs) {
        (TranslatedFilter::Exact(a), TranslatedFilter::Exact(b)) => {
            TranslatedFilter::Exact(and_pushed_predicates(a, b))
        }
        (
            TranslatedFilter::Exact(a) | TranslatedFilter::Inexact(a),
            TranslatedFilter::Exact(b) | TranslatedFilter::Inexact(b),
        ) => TranslatedFilter::Inexact(and_pushed_predicates(a, b)),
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

fn and_pushed_predicates(lhs: PushedPredicate, rhs: PushedPredicate) -> PushedPredicate {
    let mut cols = lhs.cols.to_vec();
    cols.extend_from_slice(&rhs.cols);
    let expr = vortex_expr::and(lhs.expr, rhs.expr);
    PushedPredicate::new(expr, cols)
}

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
fn try_translate_decimal_cast_comparison(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    converter: &DefaultExpressionConverter,
) -> Option<TranslatedFilter> {
    let bin = expr_any(remapped).downcast_ref::<PhysicalBinaryExpr>()?;
    let (cast_side, op, lit_val) = if let Some(sv) = extract_physical_lit(bin.right()) {
        (bin.left(), *bin.op(), sv)
    } else if let Some(sv) = extract_physical_lit(bin.left()) {
        (bin.right(), flip_operator(*bin.op())?, sv)
    } else {
        return None;
    };

    if !matches!(
        op,
        Operator::Eq | Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq
    ) {
        return None;
    }

    let (inner_expr, cast_dt) = if let Some(c) = expr_any(cast_side).downcast_ref::<CastExpr>() {
        (c.expr(), c.cast_type())
    } else if let Some(c) = expr_any(cast_side).downcast_ref::<TryCastExpr>() {
        (c.expr(), c.cast_type())
    } else {
        return None;
    };

    let phys_col = expr_any(inner_expr).downcast_ref::<PhysicalColumn>()?;
    let col_idx = phys_col.index();
    let col_field = table_schema.fields().get(col_idx)?;
    let &DataType::Decimal128(col_p, col_s) = col_field.data_type() else {
        return None;
    };
    if !(1..=38).contains(&col_p) || !(0..=38).contains(&col_s) {
        return None;
    }
    let max_k = 10_i128.checked_pow(u32::from(col_p))?.saturating_sub(1);
    let min_k = -max_k;

    let (k_lo_opt, k_hi_opt): (Option<i128>, Option<i128>) = match (cast_dt, lit_val) {
        (DataType::Float64, ScalarValue::Float64(Some(v))) if v.is_finite() => {
            decimal_float_outer_bounds(
                step_f64_down(*v, 4),
                step_f64_up(*v, 4),
                col_s,
                min_k,
                max_k,
            )?
        }
        (DataType::Float32, ScalarValue::Float32(Some(v))) if v.is_finite() => {
            decimal_float_outer_bounds(
                f64::from(step_f32_down(*v, 4)),
                f64::from(step_f32_up(*v, 4)),
                col_s,
                min_k,
                max_k,
            )?
        }
        (&DataType::Decimal128(_, target_s), &ScalarValue::Decimal128(Some(v2), _, lit_s))
            if target_s == lit_s && target_s >= col_s && (target_s - col_s) <= 38 =>
        {
            let scale_diff = u32::try_from(i32::from(target_s) - i32::from(col_s)).ok()?;
            let mul = 10_i128.checked_pow(scale_diff)?;
            let lo = div_ceil_i128(v2, mul);
            let hi = div_floor_i128(v2, mul);
            (Some(lo), Some(hi))
        }
        _ => return None,
    };

    let col_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new(col_field.name(), col_idx));
    let mk_dec_lit = |k: i128| -> Arc<dyn PhysicalExpr> {
        Arc::new(PhysicalLiteral::new(ScalarValue::Decimal128(
            Some(k),
            col_p,
            col_s,
        )))
    };

    let rewritten_phys: Arc<dyn PhysicalExpr> = match op {
        Operator::Gt | Operator::GtEq => {
            let k_lo = k_lo_opt?;
            if k_lo <= min_k || k_lo > max_k {
                return None;
            }
            Arc::new(PhysicalBinaryExpr::new(
                col_expr,
                Operator::GtEq,
                mk_dec_lit(k_lo),
            ))
        }
        Operator::Lt | Operator::LtEq => {
            let k_hi = k_hi_opt?;
            if k_hi < min_k || k_hi >= max_k {
                return None;
            }
            Arc::new(PhysicalBinaryExpr::new(
                col_expr,
                Operator::LtEq,
                mk_dec_lit(k_hi),
            ))
        }
        Operator::Eq => {
            let (k_lo, k_hi) = (k_lo_opt?, k_hi_opt?);
            let lo_clamped = k_lo.max(min_k);
            let hi_clamped = k_hi.min(max_k);
            if lo_clamped > hi_clamped || (lo_clamped == min_k && hi_clamped == max_k) {
                return None;
            }
            if lo_clamped == hi_clamped {
                Arc::new(PhysicalBinaryExpr::new(
                    col_expr,
                    Operator::Eq,
                    mk_dec_lit(lo_clamped),
                ))
            } else {
                let ge: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                    Arc::clone(&col_expr),
                    Operator::GtEq,
                    mk_dec_lit(lo_clamped),
                ));
                let le: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                    col_expr,
                    Operator::LtEq,
                    mk_dec_lit(hi_clamped),
                ));
                Arc::new(PhysicalBinaryExpr::new(ge, Operator::And, le))
            }
        }
        _ => return None,
    };

    let vx_expr = converter
        .try_convert(&rewritten_phys, table_schema)
        .ok()??;
    let bound = vx_expr.bind(table_dtype).ok()?;
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return None;
    }
    Some(TranslatedFilter::Inexact(PushedPredicate::new(
        vx_expr,
        vec![FieldId(col_idx)],
    )))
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

/// Rewrites `PhysicalColumn` indices in `expr` from `projection` (projected output positions)
/// to `table_schema` positions so `DynamicFilterPhysicalExpr` snapshots and pushed physical
/// expressions reference table [`FieldId`]s.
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

/// Snapshot of already-resolved runtime dynamic filter bounds available when lazy scan initialization runs.
#[derive(Clone, Debug, Default)]
pub(crate) struct OpenTimeDynamicPruning {
    pub predicates: Vec<PushedPredicate>,
    pub always_false: bool,
    pub has_unresolved: bool,
}

/// Extracts any already-populated bounds from `dynamic_exprs` at lazy `init_shared_state()` time
/// (after `HashJoinExec` has finished building its hash table and before the probe scan begins)
/// so RowGroups, `ColumnIndex` pages, and Vortex zones outside `[min, max]` are pruned upfront in 0 I/O.
#[must_use]
pub(crate) fn extract_open_time_dynamic_pruning(
    dynamic_exprs: &[Arc<dyn PhysicalExpr>],
    projection: &[usize],
    table_schema: &Schema,
    file_int_bounds: &FxHashMap<FieldId, (i64, i64)>,
    session: &VortexSession,
) -> OpenTimeDynamicPruning {
    let mut out = OpenTimeDynamicPruning::default();
    for expr in dynamic_exprs {
        if snapshot_generation(expr) == 0 {
            out.has_unresolved = true;
            continue;
        }
        let Ok(snapshot) = snapshot_physical_expr(Arc::clone(expr)) else {
            out.has_unresolved = true;
            continue;
        };
        if let Some(lit) = expr_any(&snapshot).downcast_ref::<PhysicalLiteral>()
            && matches!(lit.value(), ScalarValue::Boolean(Some(false) | None))
        {
            out.always_false = true;
            return out;
        }
        for conj in split_physical_conjunction(&snapshot) {
            if contains_dynamic_filter(conj) {
                out.has_unresolved = true;
                continue;
            }
            if let Some(bin) = expr_any(conj).downcast_ref::<PhysicalBinaryExpr>() {
                if let (Some((col, _)), Some(sv)) = (
                    extract_physical_col(bin.left(), projection, table_schema),
                    extract_physical_lit(bin.right()),
                ) && is_tautological_int_bound(col, *bin.op(), sv, file_int_bounds)
                {
                    continue;
                }
                if let (Some(sv), Some((col, _))) = (
                    extract_physical_lit(bin.left()),
                    extract_physical_col(bin.right(), projection, table_schema),
                ) && let Some(flipped) = flip_operator(*bin.op())
                    && is_tautological_int_bound(col, flipped, sv, file_int_bounds)
                {
                    continue;
                }
            }
            match translate_physical_expr(conj, projection, table_schema, session) {
                TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) => {
                    if !out.predicates.contains(&pred) {
                        out.predicates.push(pred);
                    }
                }
                TranslatedFilter::Unsupported => {}
            }
        }
    }
    out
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
/// over a bounded integer key domain `[lo..=hi]` (`<= 256,000` keys) when the snapshot generation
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
    let resolved_col: Option<(FieldId, usize)> = if cols.len() == 1 {
        cols.into_iter().next().and_then(|phys_col| {
            let proj_idx = phys_col.index();
            if let Some(expected_idx) = single_proj_idx
                && expected_idx != proj_idx
            {
                return None;
            }
            let &table_idx = projection.get(proj_idx)?;
            Some((FieldId(table_idx), proj_idx))
        })
    } else if cols.is_empty()
        && let Some(expected_proj_idx) = single_proj_idx
        && all_bound_cols.len() <= 1
        && format!("{conj}") == "hash_lookup"
    {
        projection.get(expected_proj_idx).and_then(|&table_idx| {
            let col = FieldId(table_idx);
            if !all_bound_cols.is_empty() && !all_bound_cols.contains(&col) {
                return None;
            }
            Some((col, expected_proj_idx))
        })
    } else {
        None
    };

    let Some((col, proj_idx)) = resolved_col else {
        return;
    };
    if proj_idx >= projection.len() {
        return;
    }
    let Some(field) = table_schema.fields().get(col.0) else {
        return;
    };

    // Fast path for bounded small-span integer keys: pre-probe `[lo..=hi]` once into an L1
    // `InSet` (`<= 256` keys) or split-block `DynamicBloom` (`< 50%` density) so worker scan
    // loops evaluate pure primitive slices without per-morsel Arrow conversion.
    // Whenever `span >= 256_000`, `file_span > 500_000`, density `>= 50%`, bounds are absent,
    // or the key type is non-integer (`Utf8`, `Decimal128`, etc.), attach `conj` directly via
    // `publish_opaque_row_predicate` (`O(N)` per surviving morsel, zero domain enumeration!).
    if let Some(&(_, Some(lo), Some(hi))) = int_bounds.get(&col) {
        if lo > hi {
            return;
        }
        let is_small_probe_int = matches!(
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
        );
        let skip_for_large_file = file_int_bounds
            .get(&col)
            .and_then(|&(file_lo, file_hi)| {
                let file_span = usize::try_from(file_hi.checked_sub(file_lo)?).ok()?;
                let span = usize::try_from(hi.checked_sub(lo)?).ok()?;
                Some(file_span > 500_000 && span.saturating_mul(4) <= file_span)
            })
            .unwrap_or(false);
        if is_small_probe_int
            && !skip_for_large_file
            && let Some(span) = hi.checked_sub(lo).and_then(|d| usize::try_from(d).ok())
            && span < 256_000
            && try_preprobe_small_int_domain(
                conj,
                col,
                proj_idx,
                lo,
                span + 1,
                field.data_type(),
                projection,
                table_schema,
                runtime_filter,
            )
        {
            return;
        }
    }

    publish_opaque_row_predicate(
        conj,
        col,
        proj_idx,
        projection,
        table_schema,
        runtime_filter,
    );
}

#[expect(clippy::too_many_arguments)]
fn try_preprobe_small_int_domain(
    conj: &Arc<dyn PhysicalExpr>,
    col: FieldId,
    proj_idx: usize,
    lo: i64,
    domain_len: usize,
    dt: &DataType,
    projection: &[usize],
    table_schema: &Schema,
    runtime_filter: &DynamicFilter,
) -> bool {
    let is_unsigned = matches!(
        dt,
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
    );
    const PROBE_CHUNK: usize = 8192;
    let base_chunk = domain_len.min(PROBE_CHUNK);
    let mut proj_fields = Vec::with_capacity(projection.len());
    let mut template_null_cols: Vec<ArrowArrayRef> = Vec::with_capacity(projection.len());
    for (slot, &tbl_idx) in projection.iter().enumerate() {
        let Some(f) = table_schema.fields().get(tbl_idx) else {
            return false;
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

        let Some(key_arr) = build_domain_chunk_array(dt, chunk_lo, chunk_hi) else {
            return false;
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
            return false;
        };
        match conj.evaluate(&probe_batch) {
            Ok(ColumnarValue::Array(res_arr)) => {
                let Some(bool_arr) = res_arr.as_any().downcast_ref::<BooleanArray>() else {
                    return false;
                };
                if bool_arr.len() != chunk_len {
                    return false;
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
            _ => return false,
        }
        offset += chunk_len;
    }

    if values.is_empty() {
        let _ = runtime_filter.publish_empty(col);
        return true;
    }
    if values.len().saturating_mul(2) >= domain_len {
        // `>= 50%` of `[lo..=hi]` matched: probing `HashTableLookupExpr` at scan time costs more
        // than letting upstream `HashJoinExec` probe once.
        return true;
    }
    if values.len() <= 256 {
        let _ = runtime_filter.publish_in_set(col, values);
    } else {
        let min_bits = values.len().saturating_mul(16).max(256);
        let _ = runtime_filter.publish_bloom(col, min_bits, values);
    }
    true
}

fn publish_opaque_row_predicate(
    conj: &Arc<dyn PhysicalExpr>,
    col: FieldId,
    proj_idx: usize,
    projection: &[usize],
    table_schema: &Schema,
    runtime_filter: &DynamicFilter,
) {
    const TEMPLATE_LEN: usize = 8192;
    let mut proj_fields = Vec::with_capacity(projection.len());
    let mut template_null_cols: Vec<ArrowArrayRef> = Vec::with_capacity(projection.len());
    for &tbl_idx in projection {
        let Some(f) = table_schema.fields().get(tbl_idx) else {
            return;
        };
        proj_fields.push(Arc::new(f.as_ref().clone().with_nullable(true)));
        template_null_cols.push(new_null_array(f.data_type(), TEMPLATE_LEN));
    }
    let probe_schema: SchemaRef = Arc::new(Schema::new(proj_fields));
    let template_null_cols: Arc<[ArrowArrayRef]> = Arc::from(template_null_cols);
    let expr = Arc::clone(conj);
    let source_id = Arc::as_ptr(&expr) as *const () as usize;

    let row_pred = DynamicRowPredicate::with_source_id(
        source_id,
        move |arr: &ArrayRef, len: usize, ctx: &mut ExecutionCtx| -> VortexResult<Mask> {
            if len == 0 {
                return Ok(Mask::new_false(0));
            }
            let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
            let arrow_col = arr.clone().execute_arrow_with_options(
                Some(probe_schema.field(proj_idx)),
                &export_opts,
                ctx,
            )?;
            let mut batch_cols = Vec::with_capacity(template_null_cols.len());
            for (slot, null_col) in template_null_cols.iter().enumerate() {
                if slot == proj_idx {
                    batch_cols.push(Arc::clone(&arrow_col));
                } else if len == null_col.len() {
                    batch_cols.push(Arc::clone(null_col));
                } else if len < null_col.len() {
                    batch_cols.push(null_col.slice(0, len));
                } else {
                    batch_cols.push(new_null_array(null_col.data_type(), len));
                }
            }
            let probe_batch = RecordBatch::try_new(Arc::clone(&probe_schema), batch_cols)
                .map_err(|e| vortex_err!("DynamicRowPredicate RecordBatch build failed: {e}"))?;
            let eval_res = expr
                .evaluate(&probe_batch)
                .map_err(|e| vortex_err!("DynamicRowPredicate evaluate failed: {e}"))?;
            match eval_res {
                ColumnarValue::Array(res_arr) => {
                    let Some(bool_arr) = res_arr.as_any().downcast_ref::<BooleanArray>() else {
                        return Ok(Mask::new_true(len));
                    };
                    Ok(arrow_boolean_array_to_mask(bool_arr, len))
                }
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))) => Ok(Mask::new_true(len)),
                ColumnarValue::Scalar(ScalarValue::Boolean(Some(false) | None)) => {
                    Ok(Mask::new_false(len))
                }
                _ => Ok(Mask::new_true(len)),
            }
        },
    );
    let _ = runtime_filter.publish_row_predicate(col, row_pred);
}

fn arrow_boolean_array_to_mask(bool_arr: &BooleanArray, len: usize) -> Mask {
    let n = len.min(bool_arr.len());
    if n == 0 || bool_arr.true_count() == 0 {
        return Mask::new_false(len);
    }
    let combined = match bool_arr.nulls() {
        Some(nulls) => bool_arr.values() & nulls.inner(),
        None => bool_arr.values().clone(),
    };
    if combined.offset() == 0 && n == len {
        let byte_len = len.div_ceil(8);
        return Mask::from_buffer(BitBuffer::new(
            ByteBuffer::copy_from(&combined.values()[..byte_len]),
            len,
        ));
    }
    let mut bits = BitBufferMut::with_capacity(len);
    for i in 0..n {
        bits.append(combined.value(i));
    }
    for _ in n..len {
        bits.append(false);
    }
    Mask::from_buffer(bits.freeze())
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

#[cfg(test)]
mod tests {
    use super::*;
    use vortex::VortexSessionDefault;
    use vortex_array::arrays::bool::BoolArrayExt;
    use vortex_array::arrays::{BoolArray, StructArray};
    use vortex_array::builders::DecimalBuilder;
    use vortex_array::dtype::{DecimalDType, FieldNames, Nullability};
    use vortex_array::validity::Validity;
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_buffer::BufferAllocatorRef;
    use vortex_expr::ArrayExprExt;

    fn eval_decimal4_2_filter(
        pred: &PushedPredicate,
        schema: &Schema,
        session: &VortexSession,
        values: &[i16],
    ) -> VortexResult<Vec<bool>> {
        let root_dt = session.arrow().from_arrow_schema(schema)?;
        let bound = pred.bind(&root_dt)?;
        let dec_dt = DecimalDType::try_new(4, 2)?;
        let mut builder = DecimalBuilder::with_capacity_in(
            values.len(),
            dec_dt,
            Nullability::NonNullable,
            BufferAllocatorRef::static_ref(),
        );
        for &v in values {
            builder.append_value(v);
        }
        let col_arr = builder.finish_into_decimal().into_array();
        let batch = StructArray::try_new(
            FieldNames::from(["d"]),
            vec![col_arr],
            values.len(),
            Validity::NonNullable,
        )?
        .into_array();
        let mut ctx = session.create_execution_ctx();
        let mask = batch
            .apply_bound(&bound)?
            .execute::<BoolArray>(&mut ctx)?
            .to_mask_fill_null_false(&mut ctx)?;
        Ok((0..values.len()).map(|i| mask.value(i)).collect())
    }

    #[test]
    fn decimal_cast_comparison_pushdown_edge_cases() -> VortexResult<()> {
        let session = VortexSession::default();
        let schema = Schema::new(vec![Field::new("d", DataType::Decimal128(4, 2), false)]);
        let col_expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("d", 0));
        let proj = [0_usize];

        let mk_cast_cmp = |cast_dt: DataType, op: Operator, sv: ScalarValue| {
            let cast: Arc<dyn PhysicalExpr> =
                Arc::new(CastExpr::new(Arc::clone(&col_expr), cast_dt, None));
            let lit: Arc<dyn PhysicalExpr> = Arc::new(PhysicalLiteral::new(sv));
            Arc::new(PhysicalBinaryExpr::new(cast, op, lit)) as Arc<dyn PhysicalExpr>
        };

        // 1. NaN and ±inf are rejected.
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let e = mk_cast_cmp(
                DataType::Float64,
                Operator::GtEq,
                ScalarValue::Float64(Some(bad)),
            );
            assert_eq!(
                translate_physical_expr(&e, &proj, &schema, &session),
                TranslatedFilter::Unsupported
            );
        }

        // 2. NotEq is rejected.
        let neq = mk_cast_cmp(
            DataType::Float64,
            Operator::NotEq,
            ScalarValue::Float64(Some(0.06)),
        );
        assert_eq!(
            translate_physical_expr(&neq, &proj, &schema, &session),
            TranslatedFilter::Unsupported
        );

        // 3. Halfway non-representable equality (`= 0.065` on scale 2: `k_lo=7 > k_hi=6`) is rejected.
        let halfway_eq = mk_cast_cmp(
            DataType::Float64,
            Operator::Eq,
            ScalarValue::Float64(Some(0.065)),
        );
        assert_eq!(
            translate_physical_expr(&halfway_eq, &proj, &schema, &session),
            TranslatedFilter::Unsupported
        );

        // 4. Negative decimal `CAST(d AS Float64) <= -0.06`: `-0.07` & `-0.06` match, `-0.05` & `0.06` falsify.
        let neg_le = mk_cast_cmp(
            DataType::Float64,
            Operator::LtEq,
            ScalarValue::Float64(Some(-0.06)),
        );
        let TranslatedFilter::Inexact(neg_pred) =
            translate_physical_expr(&neg_le, &proj, &schema, &session)
        else {
            vortex_bail!("Expected Inexact pushdown for negative Float64 cast");
        };
        assert_eq!(
            eval_decimal4_2_filter(&neg_pred, &schema, &session, &[-7, -6, -5, 0, 6])?,
            vec![true, true, false, false, false]
        );

        // 5. Float32 cast `CAST(d AS Float32) >= 0.06_f32`: `0.05` falsifies, `0.06` & `0.07` match.
        let f32_ge = mk_cast_cmp(
            DataType::Float32,
            Operator::GtEq,
            ScalarValue::Float32(Some(0.06_f32)),
        );
        let TranslatedFilter::Inexact(f32_pred) =
            translate_physical_expr(&f32_ge, &proj, &schema, &session)
        else {
            vortex_bail!("Expected Inexact pushdown for Float32 cast");
        };
        assert_eq!(
            eval_decimal4_2_filter(&f32_pred, &schema, &session, &[5, 6, 7])?,
            vec![false, true, true]
        );

        // 6. Decimal128 scale widening `CAST(d AS Decimal128(15, 4)) >= 0.0625` (`625` -> `k >= 7`).
        let dec_wide = mk_cast_cmp(
            DataType::Decimal128(15, 4),
            Operator::GtEq,
            ScalarValue::Decimal128(Some(625), 15, 4),
        );
        let TranslatedFilter::Inexact(wide_pred) =
            translate_physical_expr(&dec_wide, &proj, &schema, &session)
        else {
            vortex_bail!("Expected Inexact pushdown for Decimal128 scale widening");
        };
        assert_eq!(
            eval_decimal4_2_filter(&wide_pred, &schema, &session, &[6, 7, 8])?,
            vec![false, true, true]
        );

        Ok(())
    }
}
