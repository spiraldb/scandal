//! DataFusion 56 logical `Expr`, physical `PhysicalExpr`, and runtime `DynamicFilterPhysicalExpr`
//! translation into Vortex expressions and dynamic expression sources.

mod hash_lookup;

use std::any::Any;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result as DFResult, ScalarValue};
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Operator};
use datafusion::physical_expr::expressions::{
    BinaryExpr as PhysicalBinaryExpr, CastExpr, Column as PhysicalColumn,
    DynamicFilterPhysicalExpr, InListExpr as PhysicalInListExpr, IsNullExpr,
    Literal as PhysicalLiteral, TryCastExpr,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    DynamicFilterTracking, PhysicalExpr, create_physical_expr,
    split_conjunction as split_physical_conjunction,
};
use datafusion::physical_expr_common::physical_expr::{
    is_volatile, snapshot_generation, snapshot_physical_expr,
};
use datafusion::physical_plan::joins::HashTableLookupExpr;
use scandal::compile::membership::prepare_membership;
use scandal::plan::FieldOrdinal;

use crate::convert::ExpressionConverter;
use scandal::plan::{
    Arity, ChildName, ExecutionArgs, FloatOrder, ScalarCompareMode, ScalarFnExprExt, ScalarFnId,
    ScalarFnVTable,
};
use vortex::expr::dynamic_expression;
use vortex::functions::between::find_between;
use vortex::functions::dynamic_expression::{DynamicExpressionSource, input_field_name};
use vortex::functions::expr::in_list_of_with_mode;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::expr::BoundExpression;
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::{ArrayRef, ExecutionCtx, VortexSessionExecute};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::traversal::{NodeExt, Transformed as VortexTransformed};
use vortex_expr::{Expression, and_collect, get_item, lit, root};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

#[inline]
fn expr_any(expr: &Arc<dyn PhysicalExpr>) -> &dyn Any {
    expr.as_ref()
}

/// An open Vortex [`Expression`] pushed down from DataFusion along with its referenced top-level
/// table [`FieldOrdinal`]s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushedPredicate {
    expr: Expression,
    cols: Arc<[FieldOrdinal]>,
    // DataFusion retains a FilterExec for this predicate and costs it there.
    residual: bool,
}

impl PushedPredicate {
    /// Creates a new [`PushedPredicate`] from an open Vortex `expr` and referenced table `cols`.
    #[must_use]
    pub fn new(expr: Expression, mut cols: Vec<FieldOrdinal>) -> Self {
        cols.sort_unstable();
        cols.dedup();
        Self {
            expr,
            cols: Arc::from(cols),
            residual: false,
        }
    }

    pub(crate) fn with_residual(mut self) -> Self {
        self.residual = true;
        self
    }

    pub(crate) fn has_residual(&self) -> bool {
        self.residual
    }

    /// Underlying open [`Expression`].
    #[inline]
    #[must_use]
    pub const fn expr(&self) -> &Expression {
        &self.expr
    }

    /// Sorted, deduplicated top-level table [`FieldOrdinal`]s referenced by this predicate.
    #[inline]
    #[must_use]
    pub fn referenced_cols(&self) -> &[FieldOrdinal] {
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
            Self::Exact(p) => Some(p),
            Self::Inexact(p) => Some(p.with_residual()),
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
/// `create_physical_expr` + the session’s expression converter.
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
/// into `table_schema`) into a [`TranslatedFilter`] with table-level [`FieldOrdinal`]s.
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

    let Ok(table_dtype) = session.arrow().from_arrow_schema(table_schema) else {
        return TranslatedFilter::Unsupported;
    };
    split_physical_conjunction(remapped)
        .into_iter()
        .map(|leaf| translate_leaf(leaf, table_schema, &table_dtype, session))
        .reduce(combine_and)
        .unwrap_or(TranslatedFilter::Unsupported)
}

fn translate_leaf(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    session: &VortexSession,
) -> TranslatedFilter {
    if let Some(in_list_filter) =
        try_translate_pure_col_in_list(remapped, table_schema, table_dtype, session)
    {
        return in_list_filter;
    }
    let Ok(Some(vx_expr)) = convert_table_expr(remapped, table_schema, session) else {
        return try_translate_decimal_cast_comparison(
            remapped,
            table_schema,
            table_dtype,
            &ExpressionConverter::new(session.clone()),
        )
        .unwrap_or(TranslatedFilter::Unsupported);
    };
    let Ok(bound) = vx_expr.bind(table_dtype) else {
        return TranslatedFilter::Unsupported;
    };
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return TranslatedFilter::Unsupported;
    }

    let mut cols: Vec<FieldOrdinal> = collect_columns(remapped)
        .into_iter()
        .filter_map(|c| {
            let idx = c.index();
            (idx < table_schema.fields().len()).then_some(FieldOrdinal(idx))
        })
        .collect();
    cols.sort_unstable();
    cols.dedup();

    TranslatedFilter::Exact(PushedPredicate::new(vx_expr, cols))
}

/// Translates `col IN (lit_1, ..., lit_k)` (including `FixedSizeBinary(16)` UUID columns and
/// lossless `Utf8`/`Utf8View` or `Binary`/`BinaryView` cast wrappers) directly into a pure-column
/// Vortex `InList` predicate so `ParquetBloomStore` SBBF and Vortex secondary indexes recognize
/// the top-level column `FieldOrdinal` without cast indirection.
fn try_translate_pure_col_in_list(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    session: &VortexSession,
) -> Option<TranslatedFilter> {
    let in_list = expr_any(remapped).downcast_ref::<PhysicalInListExpr>()?;
    if in_list.negated() || in_list.list().is_empty() {
        return None;
    }
    let (col_id, field) = try_unwrap_lossless_col(in_list.expr(), table_schema)?;
    let col_dtype = table_dtype
        .as_struct_fields_opt()?
        .field_by_index(col_id.0)?;

    // Build and coerce the set once. A null (including a failed Arrow
    // cast) requires the original SQL three-valued IN semantics.
    let values = in_list
        .list()
        .iter()
        .map(extract_physical_lit)
        .collect::<Option<Vec<_>>>()?;
    if values.iter().any(|v| v.is_null()) {
        return None;
    }
    let elem_dt = col_dtype.try_as_nonnullable()?;
    let mut exec_ctx = session.create_execution_ctx();
    let non_null_scalars = if matches!(field.data_type(), DataType::FixedSizeBinary(_))
        && matches!(col_dtype, DType::Binary(_))
    {
        values
            .into_iter()
            .map(|v| df_scalar_to_vortex_for_field(v, field, &elem_dt, session, &mut exec_ctx))
            .collect::<Option<Vec<_>>>()?
    } else {
        let array = ScalarValue::iter_to_array(values.into_iter().cloned()).ok()?;
        let array = arrow_cast::cast(&array, field.data_type()).ok()?;
        if array.null_count() != 0 {
            return None;
        }
        let set = session
            .arrow()
            .from_arrow_array(array, &field.clone().with_nullable(false))
            .ok()?;
        (0..set.len())
            .map(|i| set.execute_scalar(i, &mut exec_ctx).ok())
            .collect::<Option<Vec<_>>>()?
    };
    let needle = get_item(field.name().as_str(), root());
    let vx_expr = in_list_of_with_mode(
        needle,
        elem_dt,
        non_null_scalars,
        ScalarCompareMode::new(FloatOrder::ZerosEqual),
    )
    .ok()?;
    let bound = vx_expr.bind(table_dtype).ok()?;
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return None;
    }
    Some(TranslatedFilter::Exact(PushedPredicate::new(
        vx_expr,
        vec![col_id],
    )))
}

fn try_unwrap_lossless_col<'a>(
    expr: &Arc<dyn PhysicalExpr>,
    table_schema: &'a Schema,
) -> Option<(FieldOrdinal, &'a Field)> {
    let any = expr_any(expr);
    if let Some(col) = any.downcast_ref::<PhysicalColumn>() {
        let idx = col.index();
        let field = table_schema.fields().get(idx)?;
        return Some((FieldOrdinal(idx), field.as_ref()));
    }
    let (inner, target_dt) = if let Some(c) = any.downcast_ref::<CastExpr>() {
        (c.expr(), c.cast_type())
    } else {
        let c = any.downcast_ref::<TryCastExpr>()?;
        (c.expr(), c.cast_type())
    };
    let (id, field) = try_unwrap_lossless_col(inner, table_schema)?;
    let src_dt = field.data_type();
    let lossless_str =
        is_lossless_string_view_cast(src_dt) && is_lossless_string_view_cast(target_dt);
    let lossless_bin = matches!(
        src_dt,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    ) && matches!(
        target_dt,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    );
    (lossless_str || lossless_bin).then_some((id, field))
}

pub(crate) fn df_scalar_to_vortex_for_field(
    sv: &ScalarValue,
    field: &Field,
    col_dtype: &DType,
    session: &VortexSession,
    exec_ctx: &mut ExecutionCtx,
) -> Option<vortex_array::scalar::Scalar> {
    if let (ScalarValue::FixedSizeBinary(_, Some(bytes)), DataType::FixedSizeBinary(w)) =
        (sv, field.data_type())
        && usize::try_from(*w).ok() == Some(bytes.len())
        && field.extension_type_name().is_none()
        && matches!(col_dtype, DType::Binary(_))
    {
        return Some(vortex_array::scalar::Scalar::binary(
            vortex_buffer::ByteBuffer::copy_from(bytes.as_slice()),
            col_dtype.nullability(),
        ));
    }
    let arr = sv.to_array_of_size(1).ok()?;
    let casted = if arr.data_type() == field.data_type() {
        arr
    } else {
        arrow_cast::cast(arr.as_ref(), field.data_type()).ok()?
    };
    let vx_arr = session.arrow().from_arrow_array(casted, field).ok()?;
    vx_arr.execute_scalar(0, exec_ctx).ok()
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
        Operator::Eq | Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq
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
                    Operator::Eq => lhs == *v,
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
                        mk_dec_lit(k),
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
                        mk_dec_lit(k),
                    ))
                }
                Operator::Eq => {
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
                        Arc::new(PhysicalBinaryExpr::new(
                            col_expr,
                            Operator::Eq,
                            mk_dec_lit(k),
                        ))
                    } else if lo == hi {
                        Arc::new(PhysicalBinaryExpr::new(
                            col_expr,
                            Operator::Eq,
                            mk_dec_lit(lo),
                        ))
                    } else {
                        let ge: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                            Arc::clone(&col_expr),
                            Operator::GtEq,
                            mk_dec_lit(lo),
                        ));
                        let le: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                            col_expr,
                            Operator::LtEq,
                            mk_dec_lit(hi),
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
        },
    };

    let vx_expr = converter
        .try_convert(&rewritten_phys, table_schema)
        .ok()??;
    let bound = vx_expr.bind(table_dtype).ok()?;
    if !matches!(bound.dtype(), DType::Bool(_)) {
        return None;
    }
    let pred = PushedPredicate::new(vx_expr, vec![FieldOrdinal(col_idx)]);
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

/// Rewrites `PhysicalColumn` indices in `expr` from `projection` (projected output positions)
/// to `table_schema` positions so `DynamicFilterPhysicalExpr` snapshots and pushed physical
/// expressions reference table [`FieldOrdinal`]s.
#[must_use]
pub fn remap_physical_expr_to_table(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
) -> Option<Arc<dyn PhysicalExpr>> {
    rebind_columns(expr, table_schema, |slot| projection.get(slot).copied()).ok()
}

/// Rewrite the input slots of a physical expression, retaining live
/// subscriptions through DataFusion's `with_new_children` implementation.
pub(crate) fn rebind_columns(
    expr: &Arc<dyn PhysicalExpr>,
    target: &Schema,
    slot: impl Fn(usize) -> Option<usize>,
) -> datafusion::common::Result<Arc<dyn PhysicalExpr>> {
    Arc::clone(expr)
        .transform_down(|node| {
            let Some(col) = expr_any(&node).downcast_ref::<PhysicalColumn>() else {
                return Ok(Transformed::no(node));
            };
            let index = slot(col.index())
                .filter(|&i| i < target.fields().len())
                .ok_or_else(|| {
                    datafusion::common::DataFusionError::Plan(format!(
                        "Missing input for physical column {col}"
                    ))
                })?;
            let remapped: Arc<dyn PhysicalExpr> =
                Arc::new(PhysicalColumn::new(target.field(index).name(), index));
            Ok(Transformed::yes(remapped))
        })
        .map(|t| t.data)
}

/// Whether evaluating `expr` can never fail, so the scan may evaluate it on rows the host would
/// skip (e.g. element filters hoisted ahead of an `UNNEST`, or advisory dynamic filters).
pub(crate) fn is_infallible(expr: &Expression) -> bool {
    expr.as_scalar()
        .is_none_or(|scalar_fn| scalar_fn.signature().is_infallible())
        && expr.children().iter().all(is_infallible)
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

/// Only independent live leaves are advisory. DataFusion retains the
/// complete parent expression and evaluates static and volatile siblings.
pub(crate) fn dynamic_conjuncts(
    expr: &Arc<dyn PhysicalExpr>,
) -> impl Iterator<Item = &Arc<dyn PhysicalExpr>> {
    split_physical_conjunction(expr)
        .into_iter()
        .filter(|leaf| expr_any(leaf).is::<DynamicFilterPhysicalExpr>() && !is_volatile(leaf))
}

/// Extracts sorted, deduplicated table [`FieldOrdinal`]s referenced by `dynamic_exprs` (whose column
/// indices refer to `projection` into `table_schema`).
#[must_use]
pub fn extract_dynamic_field_ordinals(
    dynamic_exprs: &[Arc<dyn PhysicalExpr>],
    projection: &[usize],
    table_schema: &Schema,
) -> Vec<FieldOrdinal> {
    let mut ids = Vec::new();
    for expr in dynamic_exprs {
        for col in collect_columns(expr) {
            if let Some(&table_idx) = projection.get(col.index())
                && table_idx < table_schema.fields().len()
            {
                ids.push(FieldOrdinal(table_idx));
            }
        }
    }
    ids.sort_unstable_by_key(|f| f.0);
    ids.dedup();
    ids
}

/// Host decisions that can be made before opening any files. The compiled
/// query supplies all filter snapshots used by formats and workers.
#[derive(Clone, Debug, Default)]
pub(crate) struct OpenTimeDynamicPruning {
    pub always_false: bool,
}

#[must_use]
pub(crate) fn extract_open_time_dynamic_pruning(
    dynamic_exprs: &[Arc<dyn PhysicalExpr>],
) -> OpenTimeDynamicPruning {
    let mut out = OpenTimeDynamicPruning::default();
    for expr in dynamic_exprs {
        if snapshot_generation(expr) == 0 {
            continue;
        }
        let Ok(snapshot) = snapshot_physical_expr(Arc::clone(expr)) else {
            continue;
        };
        if let Some(lit) = expr_any(&snapshot).downcast_ref::<PhysicalLiteral>()
            && matches!(lit.value(), ScalarValue::Boolean(Some(false) | None))
        {
            out.always_false = true;
            return out;
        }
    }
    out
}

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

fn extract_topk_lex_prefix_bound(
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

pub(crate) fn convert_table_expr(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    session: &VortexSession,
) -> DFResult<Option<Expression>> {
    ExpressionConverter::new(session.clone()).try_convert(expr, schema)
}

pub(crate) fn opaque_expr(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    session: &VortexSession,
) -> DFResult<Option<Expression>> {
    if is_volatile(expr) {
        return Ok(None);
    }
    let indices = input_indices(expr);
    let compact = Arc::new(schema.project(&indices)?);
    let field = expr.return_field(schema)?;
    let Ok(dtype) = session.arrow().from_arrow_field(field.as_ref()) else {
        return Ok(None);
    };
    let Some(options) = physical_expr_options(expr, &compact, &indices.into(), field, dtype) else {
        return Ok(None);
    };
    let inputs = compact
        .fields()
        .iter()
        .map(|field| get_item(field.name().as_str(), root()))
        .collect::<Vec<_>>();
    Ok(Some(DataFusionExprFn.new_expr(options, inputs)))
}

fn input_indices(expr: &Arc<dyn PhysicalExpr>) -> Vec<usize> {
    let mut indices = collect_columns(expr)
        .into_iter()
        .map(|col| col.index())
        .collect::<Vec<_>>();
    indices.sort_unstable();
    indices.dedup();
    indices
}

#[derive(Clone)]
struct PhysicalExprOptions {
    /// Remapped `PhysicalExpr` whose `Column` indices point directly into `0..eval_schema.fields().len()`.
    expr: Arc<dyn PhysicalExpr>,
    /// Compact schema containing only the referenced columns.
    eval_schema: SchemaRef,
    field: FieldRef,
    dtype: DType,
    /// Only a positive dynamic join filter may discard hash collisions.
    dynamic_hash_lookup: bool,
    /// Original `PhysicalExpr` retained alive for ABA-safe `Arc::ptr_eq` / `Hash` identity.
    orig_expr: Arc<dyn PhysicalExpr>,
    input_proj_indices: Arc<[usize]>,
}

impl fmt::Debug for PhysicalExprOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PhysicalExprOptions")
            .field("expr", &format_args!("{}", self.expr))
            .field("input_proj_indices", &self.input_proj_indices)
            .finish()
    }
}

impl fmt::Display for PhysicalExprOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.expr, f)
    }
}

impl PartialEq for PhysicalExprOptions {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.orig_expr, &other.orig_expr)
            && self.dynamic_hash_lookup == other.dynamic_hash_lookup
            && self.input_proj_indices == other.input_proj_indices
            && self.eval_schema == other.eval_schema
            && self.field == other.field
            && self.dtype == other.dtype
    }
}

impl Eq for PhysicalExprOptions {}

impl Hash for PhysicalExprOptions {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (Arc::as_ptr(&self.orig_expr) as *const () as usize).hash(state);
        self.input_proj_indices.hash(state);
        self.dynamic_hash_lookup.hash(state);
    }
}

fn physical_expr_options(
    conj: &Arc<dyn PhysicalExpr>,
    eval_schema: &SchemaRef,
    input_proj_indices: &Arc<[usize]>,
    field: FieldRef,
    dtype: DType,
) -> Option<PhysicalExprOptions> {
    let mut valid = true;
    let remapped = Arc::clone(conj)
        .transform_down(|node| {
            if let Some(col) = expr_any(&node).downcast_ref::<PhysicalColumn>() {
                let Some(compact_idx) = input_proj_indices.iter().position(|&p| p == col.index())
                else {
                    valid = false;
                    return Ok(Transformed::no(node));
                };
                let new_col: Arc<dyn PhysicalExpr> =
                    Arc::new(PhysicalColumn::new(col.name(), compact_idx));
                return Ok(Transformed::yes(new_col));
            }
            Ok(Transformed::no(node))
        })
        .ok()?;
    valid.then(|| PhysicalExprOptions {
        expr: remapped.data,
        dynamic_hash_lookup: false,
        eval_schema: Arc::clone(eval_schema),
        field,
        dtype,
        orig_expr: Arc::clone(conj),
        input_proj_indices: Arc::clone(input_proj_indices),
    })
}

#[derive(Clone, Debug)]
struct DataFusionExprFn;

impl ScalarFnVTable for DataFusionExprFn {
    type Options = PhysicalExprOptions;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.df.physical_expr");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        vortex_bail!("DataFusionExprFn is an in-memory host function")
    }

    fn arity(&self, options: &Self::Options) -> Arity {
        Arity::Exact(options.eval_schema.fields().len())
    }

    fn child_name(&self, _options: &Self::Options, child_idx: usize) -> ChildName {
        ChildName::from(Arc::<str>::from(format!("col_{child_idx}")))
    }

    fn return_dtype(&self, options: &Self::Options, _arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(options.dtype.clone())
    }

    fn supports(&self, _supports: SupportsFn<'_>, options: &Self::Options, args: &[DType]) -> bool {
        args.len() == options.eval_schema.fields().len()
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let len = args.row_count();
        let fields = options.eval_schema.fields();
        let mut columns: Vec<arrow_array::ArrayRef> = Vec::with_capacity(fields.len());
        for (arg_idx, target_field) in fields.iter().enumerate() {
            let vx_arr = args.get(arg_idx)?;
            columns.push(vx_arr.execute_arrow(Some(target_field.as_ref()), ctx)?);
        }
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&options.eval_schema),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(len)),
        )
        .map_err(|e| vortex_err!("DataFusion expression RecordBatch build failed: {e}"))?;
        let result = options
            .expr
            .evaluate(&batch)
            .and_then(|value| value.into_array_of_size(len))
            .map_err(|e| vortex_err!("DataFusion expression evaluation failed: {e}"))?;
        ctx.session()
            .arrow()
            .from_arrow_array(result, options.field.as_ref())
    }
}

struct ScandalDynamicFilterSource {
    expression: Arc<dyn PhysicalExpr>,
    projection: Arc<[usize]>,
    table_schema: SchemaRef,
    projected_schema: SchemaRef,
    /// Table [`FieldOrdinal`]s passed as inputs (`input_0`, `input_1`, ...).
    cols: Arc<[FieldOrdinal]>,

    session: VortexSession,
}

impl ScandalDynamicFilterSource {
    // An opaque snapshot conjunct (e.g. a hash probe) should materialize
    // only its own columns, even if the live source declares more inputs.
    fn opaque_predicate(&self, conj: &Arc<dyn PhysicalExpr>) -> Option<Expression> {
        let indices = input_indices(conj);
        if indices.is_empty() {
            return None;
        }
        let mut fields = Vec::with_capacity(indices.len());
        let mut inputs = Vec::with_capacity(indices.len());
        for &index in &indices {
            let table_index = *self.projection.get(index)?;
            let field = self.projected_schema.fields().get(index)?;
            fields.push(field.as_ref().clone().with_nullable(true));
            inputs.push(get_item(
                self.table_schema.fields().get(table_index)?.name().as_str(),
                root(),
            ));
        }
        let mut options = physical_expr_options(
            conj,
            &Arc::new(Schema::new(fields)),
            &indices.into(),
            Arc::new(Field::new("predicate", DataType::Boolean, true)),
            DType::Bool(Nullability::Nullable),
        )?;
        options.dynamic_hash_lookup = expr_any(conj).is::<HashTableLookupExpr>();
        Some(DataFusionExprFn.new_expr(options, inputs))
    }
}

impl fmt::Debug for ScandalDynamicFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.expression, f)
    }
}

impl fmt::Display for ScandalDynamicFilterSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.expression, f)
    }
}

impl DynamicExpressionSource for ScandalDynamicFilterSource {
    fn generation(&self) -> u64 {
        snapshot_generation(&self.expression)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let Ok(snapshot) = snapshot_physical_expr(Arc::clone(&self.expression)) else {
            return lit(true).bind(scope);
        };
        if let Some(l) = expr_any(&snapshot).downcast_ref::<PhysicalLiteral>()
            && matches!(l.value(), ScalarValue::Boolean(Some(false) | None))
        {
            return lit(false).bind(scope);
        }

        let mut scope_override_schema: Option<Schema> = None;
        if let Some(sf) = scope.as_struct_fields_opt() {
            let mut need_override = false;
            let mut override_fields: Vec<Arc<Field>> = self.table_schema.fields().to_vec();
            for (slot_idx, &col_id) in self.cols.iter().enumerate() {
                if let (Some(actual_dt), Some(orig_f)) =
                    (sf.field_by_index(slot_idx), override_fields.get(col_id.0))
                    && matches!(actual_dt, DType::Binary(_))
                    && matches!(orig_f.data_type(), DataType::FixedSizeBinary(_))
                {
                    override_fields[col_id.0] = Arc::new(Field::new(
                        orig_f.name(),
                        DataType::Binary,
                        orig_f.is_nullable(),
                    ));
                    need_override = true;
                }
            }
            if need_override {
                scope_override_schema = Some(Schema::new_with_metadata(
                    override_fields,
                    self.table_schema.metadata().clone(),
                ));
            }
        }
        let eff_table_schema: &Schema = scope_override_schema
            .as_ref()
            .unwrap_or_else(|| self.table_schema.as_ref());

        let table_dtype = self
            .session
            .arrow()
            .from_arrow_schema(eff_table_schema)
            .ok();
        let mut parts: Vec<Expression> = Vec::new();
        for conj in split_physical_conjunction(&snapshot) {
            if contains_dynamic_filter(conj) || is_volatile(conj) {
                continue;
            }
            if let Some(l) = expr_any(conj).downcast_ref::<PhysicalLiteral>() {
                match l.value() {
                    ScalarValue::Boolean(Some(true)) => continue,
                    ScalarValue::Boolean(Some(false) | None) => return lit(false).bind(scope),
                    _ => {}
                }
            }
            // Preserve join-filter provenance before the generic converter
            // wraps this as an ordinary required DataFusion expression.
            if expr_any(conj)
                .downcast_ref::<HashTableLookupExpr>()
                .is_some_and(|lookup| lookup.pruning_bitmap().is_some())
                && let Some(predicate) = self.opaque_predicate(conj)
            {
                parts.push(predicate);
                continue;
            }
            let translated = table_dtype.as_ref().and_then(|dtype| {
                let remapped =
                    remap_physical_expr_to_table(conj, &self.projection, eff_table_schema)?;
                Some(translate_leaf(
                    &remapped,
                    eff_table_schema,
                    dtype,
                    &self.session,
                ))
            });
            match translated.unwrap_or(TranslatedFilter::Unsupported) {
                TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) => {
                    parts.push(pred.expr().clone());
                    continue;
                }
                TranslatedFilter::Unsupported => {}
            }
            if let Some(or_bin) = expr_any(conj).downcast_ref::<PhysicalBinaryExpr>()
                && *or_bin.op() == Operator::Or
                && let Some((col, proj_idx, relaxed_op, sv)) = extract_topk_lex_prefix_bound(
                    or_bin,
                    &self.projection,
                    self.table_schema.as_ref(),
                )
            {
                let col_name = self.table_schema.field(col.0).name();
                let synthetic: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
                    Arc::new(PhysicalColumn::new(col_name, proj_idx)),
                    relaxed_op,
                    Arc::new(PhysicalLiteral::new(sv)),
                ));
                if let TranslatedFilter::Exact(pred) | TranslatedFilter::Inexact(pred) =
                    translate_physical_expr(
                        &synthetic,
                        &self.projection,
                        self.table_schema.as_ref(),
                        &self.session,
                    )
                {
                    parts.push(pred.expr().clone());
                    continue;
                }
            }

            if let Some(predicate) = self.opaque_predicate(conj) {
                parts.push(predicate);
            }
        }

        // Bind all table names simultaneously. Sequential replacements
        // alias a real column named "0" with the first dynamic input.
        let expr = and_collect(parts)
            .unwrap_or_else(|| lit(true))
            .transform_down(|node| {
                if let Some(name) = node.as_opt::<GetItem>()
                    && node.child(0).is_root()
                    && let Some(slot) = self
                        .cols
                        .iter()
                        .position(|c| self.table_schema.field(c.0).name().as_str() == name.as_ref())
                {
                    return Ok(VortexTransformed::yes(get_item(
                        input_field_name(slot),
                        root(),
                    )));
                }
                Ok(VortexTransformed::no(node))
            })?
            .into_inner();
        find_between(expr.bind(scope)?).map(prepare_membership)
    }
}

/// Bridges a DataFusion runtime [`DynamicFilterPhysicalExpr`] into a Vortex `dynamic_expression`
/// [`PushedPredicate`] supporting live zone pruning (TopK / HashJoin bounds) and row-level
/// evaluation (including opaque `HashTableLookupExpr` runtime probes).
#[must_use]
pub(crate) fn convert_dynamic_filter_to_vortex(
    dyn_expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &SchemaRef,
    projected_schema: &SchemaRef,
    session: &VortexSession,
) -> Option<PushedPredicate> {
    hash_lookup::register(session);
    // Split only the stable physical tree. A live source can replace
    // its snapshot, so its declared inputs must survive every update.
    let projection = Arc::<[usize]>::from(projection);
    dynamic_conjuncts(dyn_expr)
        .filter_map(|leaf| dynamic_leaf(leaf, &projection, table_schema, projected_schema, session))
        .reduce(and_pushed_predicates)
}

fn dynamic_leaf(
    dyn_expr: &Arc<dyn PhysicalExpr>,
    projection: &Arc<[usize]>,
    table_schema: &SchemaRef,
    projected_schema: &SchemaRef,
    session: &VortexSession,
) -> Option<PushedPredicate> {
    let cols = extract_dynamic_field_ordinals(
        std::slice::from_ref(dyn_expr),
        projection,
        table_schema.as_ref(),
    );
    if cols.is_empty() {
        return None;
    }
    let inputs: Vec<Expression> = cols
        .iter()
        .map(|c| get_item(table_schema.field(c.0).name().as_str(), root()))
        .collect();
    let source = ScandalDynamicFilterSource {
        expression: Arc::clone(dyn_expr),
        projection: Arc::clone(projection),
        table_schema: Arc::clone(table_schema),
        projected_schema: Arc::clone(projected_schema),
        cols: Arc::from(cols.as_slice()),
        session: session.clone(),
    };
    let vx_expr = dynamic_expression(Arc::new(source), inputs);
    Some(PushedPredicate::new(vx_expr, cols))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int32Array;
    use scandal::compile::MembershipClause;
    use scandal::operator::scan::ScanRequest;
    use scandal::plan::Emit;

    use vortex::VortexSessionDefault;
    use vortex::functions::dynamic_expression::DynamicExpression;
    use vortex::functions::list_contains::PreparedSet;
    use vortex_array::arrays::bool::BoolArrayExt;
    use vortex_array::arrays::{BoolArray, StructArray};
    use vortex_array::builders::DecimalBuilder;
    use vortex_array::dtype::{DecimalDType, FieldNames, Nullability};
    use vortex_array::validity::Validity;
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_buffer::BufferAllocatorRef;
    use vortex_expr::ArrayExprExt;

    #[test]
    fn numeric_column_name_does_not_alias_a_dynamic_input() -> Result<(), Box<dyn std::error::Error>>
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("0", DataType::Int32, false),
        ]));
        let session = VortexSession::default();
        let dtype = session.arrow().from_arrow_schema(&schema)?;
        let keys: Vec<Arc<dyn PhysicalExpr>> = vec![
            Arc::new(PhysicalColumn::new("a", 0)),
            Arc::new(PhysicalColumn::new("0", 1)),
        ];
        let comparison = |idx: usize, value| -> Arc<dyn PhysicalExpr> {
            Arc::new(PhysicalBinaryExpr::new(
                Arc::clone(&keys[idx]),
                Operator::Eq,
                Arc::new(PhysicalLiteral::new(ScalarValue::Int32(Some(value)))),
            ))
        };
        let current = Arc::new(PhysicalBinaryExpr::new(
            comparison(0, 7),
            Operator::And,
            comparison(1, 9),
        ));
        let dynamic: Arc<dyn PhysicalExpr> =
            Arc::new(DynamicFilterPhysicalExpr::new(keys, current));
        let pred = convert_dynamic_filter_to_vortex(&dynamic, &[0, 1], &schema, &schema, &session)
            .ok_or("missing dynamic expression")?;
        let request = ScanRequest::new_with_session(
            Some(pred.bind(&dtype)?),
            Emit::project_all(&dtype),
            &session,
        );
        let expansion = request.for_expansion(&session);
        let clauses = expansion
            .open_conjuncts()
            .iter()
            .flat_map(|conjunct| MembershipClause::extract_all(&conjunct.eval))
            .collect::<Vec<_>>();
        assert_eq!(clauses.len(), 2);
        assert_eq!(clauses[0].column, FieldOrdinal(0));
        assert_eq!(clauses[1].column, FieldOrdinal(1));
        Ok(())
    }

    #[test]
    fn independent_dynamic_leaves_only_subscribe_to_their_own_fields()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = VortexSession::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]));
        let leaf = |name, idx| -> Arc<dyn PhysicalExpr> {
            let key: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new(name, idx));
            let current = Arc::new(PhysicalBinaryExpr::new(
                Arc::clone(&key),
                Operator::Eq,
                Arc::new(PhysicalLiteral::new(ScalarValue::Int32(Some(7)))),
            ));
            Arc::new(DynamicFilterPhysicalExpr::new(vec![key], current))
        };
        let a = leaf("a", 0);
        let expr: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
            Arc::clone(&a),
            Operator::And,
            leaf("b", 1),
        ));
        let pred = convert_dynamic_filter_to_vortex(&expr, &[0, 1], &schema, &schema, &session)
            .ok_or("missing dynamic filter")?;
        let only_a = session.arrow().from_arrow_schema(&schema.project(&[0])?)?;
        let only_b = session.arrow().from_arrow_schema(&schema.project(&[1])?)?;
        let left = pred.expr().child(0).bind(&only_a)?;
        let right = pred.expr().child(1).bind(&only_b)?;
        let left = left.as_opt::<DynamicExpression>().ok_or("left source")?;
        let right = right.as_opt::<DynamicExpression>().ok_or("right source")?;
        let before = (left.source().generation(), right.source().generation());
        expr_any(&a)
            .downcast_ref::<DynamicFilterPhysicalExpr>()
            .ok_or("physical source")?
            .update(Arc::new(PhysicalLiteral::new(ScalarValue::Boolean(Some(
                false,
            )))))?;
        assert_ne!(left.source().generation(), before.0);
        assert_eq!(right.source().generation(), before.1);

        let mixed: Arc<dyn PhysicalExpr> = Arc::new(PhysicalBinaryExpr::new(
            a,
            Operator::And,
            Arc::new(IsNullExpr::new(Arc::new(PhysicalColumn::new("b", 1)))),
        ));
        let pred = convert_dynamic_filter_to_vortex(&mixed, &[0, 1], &schema, &schema, &session)
            .ok_or("missing dynamic filter")?;
        assert_eq!(pred.referenced_cols(), &[FieldOrdinal(0)]);
        Ok(())
    }

    #[test]
    fn repeated_build_rows_produce_one_probe_per_distinct_key()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = VortexSession::default();
        let schema = Schema::new(vec![Field::new("key", DataType::Int32, false)]);
        let dtype = session.arrow().from_arrow_schema(&schema)?;
        let keys = Int32Array::from_iter_values((0..20_000).map(|i| 2 * (i % 3)));
        let list: Arc<dyn PhysicalExpr> = Arc::new(PhysicalInListExpr::try_new_from_array(
            Arc::new(PhysicalColumn::new("key", 0)),
            Arc::new(keys),
            false,
            &schema,
        )?);
        let Some(TranslatedFilter::Exact(pred)) =
            try_translate_pure_col_in_list(&list, &schema, &dtype, &session)
        else {
            return Err("lost exact IN filter".into());
        };
        let clauses = MembershipClause::extract_all(&pred.bind(&dtype)?);
        assert_eq!(clauses.len(), 1);
        assert_eq!(clauses[0].literals.len(), 3);
        Ok(())
    }

    #[test]
    fn runtime_in_list_is_shared_until_the_build_keys_change()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = VortexSession::default();
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)]));
        let key: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("key", 0));
        let list = |values: Vec<i32>| {
            PhysicalInListExpr::try_new_from_array(
                Arc::clone(&key),
                Arc::new(Int32Array::from(values)),
                false,
                &schema,
            )
        };
        let source = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![Arc::clone(&key)],
            Arc::new(list(vec![2, 4, 6])?),
        ));
        let dynamic = Arc::clone(&source) as Arc<dyn PhysicalExpr>;
        let pred = convert_dynamic_filter_to_vortex(&dynamic, &[0], &schema, &schema, &session)
            .ok_or("missing dynamic filter")?
            .bind(&session.arrow().from_arrow_schema(&schema)?)?;
        let options = pred.as_opt::<DynamicExpression>().ok_or("missing source")?;
        let scope = session
            .arrow()
            .from_arrow_schema(&Schema::new(vec![Field::new("0", DataType::Int32, false)]))?;
        let current = || options.current(&scope);
        let a = current()?;
        let b = current()?;
        let mut ctx = session.create_execution_ctx();
        let set = a.child(1).as_::<PreparedSet>();
        assert!(std::ptr::eq(
            set.elements(&mut ctx)?,
            b.child(1).as_::<PreparedSet>().elements(&mut ctx)?
        ));
        source.update(Arc::new(list(vec![2, 6])?))?;
        let next = current()?;
        let new_set = next.child(1).as_::<PreparedSet>();
        assert_eq!(set.elements(&mut ctx)?.len(), 3);
        assert_eq!(new_set.elements(&mut ctx)?.len(), 2);
        Ok(())
    }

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
        let TranslatedFilter::Exact(neg_pred) =
            translate_physical_expr(&neg_le, &proj, &schema, &session)
        else {
            vortex_bail!("Expected Exact pushdown for negative Float64 cast");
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

    #[test]
    fn decimal_cast_float64_exact_and_inexact_verification() -> VortexResult<()> {
        let session = VortexSession::default();
        let schema_15 = Arc::new(Schema::new(vec![Field::new(
            "l_discount",
            DataType::Decimal128(15, 2),
            false,
        )]));
        let proj = vec![0];
        let mk_cmp = |op: Operator, val: f64| -> Arc<dyn PhysicalExpr> {
            let col: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("l_discount", 0));
            let cast: Arc<dyn PhysicalExpr> = Arc::new(CastExpr::new(col, DataType::Float64, None));
            let lit: Arc<dyn PhysicalExpr> =
                Arc::new(PhysicalLiteral::new(ScalarValue::Float64(Some(val))));
            Arc::new(PhysicalBinaryExpr::new(cast, op, lit))
        };

        for (op, val) in [
            (Operator::GtEq, 0.05),
            (Operator::LtEq, 0.07),
            (Operator::Eq, 0.06),
        ] {
            let expr = mk_cmp(op, val);
            assert!(
                matches!(
                    translate_physical_expr(&expr, &proj, &schema_15, &session),
                    TranslatedFilter::Exact(_)
                ),
                "expected Exact for Decimal128(15, 2) {op} {val}"
            );
        }

        // High-precision Decimal128(38, 2) near 1e20 exceeds f64 exact integer range (p > 15).
        let schema_38 = Arc::new(Schema::new(vec![Field::new(
            "d_hi",
            DataType::Decimal128(38, 2),
            false,
        )]));
        let col_38: Arc<dyn PhysicalExpr> = Arc::new(PhysicalColumn::new("d_hi", 0));
        let cast_38: Arc<dyn PhysicalExpr> =
            Arc::new(CastExpr::new(col_38, DataType::Float64, None));
        let lit_38: Arc<dyn PhysicalExpr> =
            Arc::new(PhysicalLiteral::new(ScalarValue::Float64(Some(1e20))));
        let expr_38: Arc<dyn PhysicalExpr> =
            Arc::new(PhysicalBinaryExpr::new(cast_38, Operator::GtEq, lit_38));
        assert!(matches!(
            translate_physical_expr(&expr_38, &proj, &schema_38, &session),
            TranslatedFilter::Inexact(_)
        ));

        Ok(())
    }
}
