//! DataFusion 56 logical `Expr`, physical `PhysicalExpr`, and runtime `DynamicFilterPhysicalExpr`
//! translation into Vortex expressions and dynamic expression sources.

mod hash_lookup;

mod decimal;
mod dynamic;
mod membership;
mod opaque;
mod string_prefix;
mod topk;

#[cfg(test)]
mod tests;

use crate::convert::ExpressionConverter;
use arrow_schema::{DataType, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result as DFResult, ScalarValue};
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Operator};
use datafusion::physical_expr::expressions::{
    Column as PhysicalColumn, Literal as PhysicalLiteral,
};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{
    PhysicalExpr, create_physical_expr, split_conjunction as split_physical_conjunction,
};
use scandal::plan::FieldOrdinal;
use std::any::Any;
use std::sync::Arc;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::{Expression, and_collect};
use vortex_session::VortexSession;

use decimal::try_translate_decimal_cast_comparison;
pub(crate) use dynamic::{OpenTimeDynamicPruning, extract_open_time_dynamic_pruning};
pub use dynamic::{
    contains_dynamic_filter, convert_dynamic_filter_to_vortex, dynamic_conjuncts,
    extract_dynamic_field_ordinals, is_pure_dynamic_filter,
};
pub(crate) use hash_lookup::register as register_hash_lookup;
pub(crate) use membership::df_scalar_to_vortex_for_field;
use membership::try_translate_pure_col_in_list;
use opaque::DataFusionExprFn;
pub(crate) use opaque::expr_contains_opaque;
#[cfg(feature = "vortex")]
pub(crate) use opaque::opaque_expr;
#[cfg(feature = "vortex")]
pub(crate) use scandal::expr::rewrite_wrapping_int_math;
pub(crate) use scandal::expr::{WrappingIntMath, WrappingIntOp};
use string_prefix::{try_translate_substr_prefix, unwrap_lossless_string_binary_casts};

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

    pub fn has_residual(&self) -> bool {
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
    let Ok(table_dtype) = session.arrow().from_arrow_schema(table_schema) else {
        return TranslatedFilter::Unsupported;
    };
    translate_logical_expr_with_cached(expr, table_schema, &df_schema, &table_dtype, session)
}

/// Translates a DataFusion logical [`Expr`] reusing a pre-built `DFSchema` and Vortex `table_dtype`.
#[must_use]
pub(crate) fn translate_logical_expr_with_cached(
    expr: &Expr,
    table_schema: &Schema,
    df_schema: &DFSchema,
    table_dtype: &DType,
    session: &VortexSession,
) -> TranslatedFilter {
    let props = ExecutionProps::new();
    let planning_ctx = PhysicalPlanningContext::default();
    let Ok(phys) = create_physical_expr(expr, df_schema, &props, &planning_ctx) else {
        return TranslatedFilter::Unsupported;
    };
    translate_remapped_physical_expr_with_dtype(&phys, table_schema, table_dtype, session)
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
    let Ok(table_dtype) = session.arrow().from_arrow_schema(table_schema) else {
        return TranslatedFilter::Unsupported;
    };
    translate_physical_expr_with_dtype(expr, projection, table_schema, &table_dtype, session)
}

/// Translates a DataFusion physical [`PhysicalExpr`] reusing a pre-converted Vortex `table_dtype`.
#[must_use]
pub(crate) fn translate_physical_expr_with_dtype(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
    table_dtype: &DType,
    session: &VortexSession,
) -> TranslatedFilter {
    let Some(remapped) = remap_physical_expr_to_table(expr, projection, table_schema) else {
        return TranslatedFilter::Unsupported;
    };
    translate_remapped_physical_expr_with_dtype(&remapped, table_schema, table_dtype, session)
}

fn translate_remapped_physical_expr_with_dtype(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    session: &VortexSession,
) -> TranslatedFilter {
    if contains_dynamic_filter(remapped) {
        return TranslatedFilter::Unsupported;
    }

    split_physical_conjunction(remapped)
        .into_iter()
        .map(|leaf| translate_leaf(leaf, table_schema, table_dtype, session))
        .reduce(combine_and)
        .unwrap_or(TranslatedFilter::Unsupported)
}

fn translate_leaf(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    session: &VortexSession,
) -> TranslatedFilter {
    let remapped = unwrap_lossless_string_binary_casts(remapped, table_schema);
    if let Some(in_list_filter) =
        try_translate_pure_col_in_list(&remapped, table_schema, table_dtype, session)
    {
        return in_list_filter;
    }
    if let Some(substr_filter) = try_translate_substr_prefix(&remapped, table_schema, table_dtype) {
        return substr_filter;
    }
    let Ok(Some(vx_expr)) = convert_table_expr(&remapped, table_schema, session) else {
        return try_translate_decimal_cast_comparison(
            &remapped,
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

    let mut cols: Vec<FieldOrdinal> = collect_columns(&remapped)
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
pub fn rebind_columns(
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
pub fn is_infallible(expr: &Expression) -> bool {
    expr.as_scalar()
        .is_none_or(|scalar_fn| scalar_fn.signature().is_infallible())
        && expr.children().iter().all(is_infallible)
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

const fn is_lossless_binary_cast(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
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

/// Lower a physical expression whose columns refer to the table schema.
pub fn convert_table_expr(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    session: &VortexSession,
) -> DFResult<Option<Expression>> {
    ExpressionConverter::new(session.clone()).aggregate_input(expr, schema)
}
