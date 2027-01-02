//! DataFusion 56 logical `Expr`, physical `PhysicalExpr`, and runtime `DynamicFilterPhysicalExpr`
//! translation into Vortex expressions and dynamic expression sources.

mod hash_lookup;
pub(crate) use hash_lookup::bitmap;
mod dynamic;
mod membership;
mod opaque;
mod string_prefix;

#[cfg(test)]
mod tests;

use crate::convert::ExpressionConverter;
use arrow_schema::{DataType, Schema};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result as DFResult, ScalarValue};
use datafusion::execution::context::ExecutionProps;
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::physical_expr::expressions::{
    Column as PhysicalColumn, Literal as PhysicalLiteral,
};
use datafusion::physical_expr::{
    PhysicalExpr, create_physical_expr, split_conjunction as split_physical_conjunction,
};
use std::any::Any;
use std::sync::Arc;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::{Expression, and_collect};
use vortex_session::VortexSession;

use dynamic::contains_dynamic_filter;
pub use dynamic::{convert_dynamic_filter_to_vortex, dynamic_conjuncts};
pub(crate) use membership::df_scalar_to_vortex_for_field;
use membership::try_translate_pure_col_in_list;
use opaque::DataFusionExprFn;
pub(crate) use opaque::expr_contains_opaque;
pub(crate) use opaque::opaque_expr;
use scandal_vortex_kernels::expr::is_infallible_expr;
pub(crate) use scandal_vortex_kernels::wrapping_math::{
    WrappingIntMath, WrappingIntOp, rewrite_wrapping_int_math,
};
use string_prefix::{try_translate_substr_prefix, unwrap_lossless_string_binary_casts};

#[inline]
fn expr_any(expr: &Arc<dyn PhysicalExpr>) -> &dyn Any {
    expr.as_ref()
}

/// A condition that ScanDAL evaluates in full, so DataFusion needs no `FilterExec` for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PushedPredicate {
    expr: Expression,
}

impl PushedPredicate {
    #[must_use]
    pub fn new(expr: Expression) -> Self {
        Self { expr }
    }

    /// Underlying open [`Expression`].
    #[inline]
    #[must_use]
    pub const fn expr(&self) -> &Expression {
        &self.expr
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

    /// Whether the scan may evaluate this on rows that DataFusion would skip.
    pub(crate) fn is_infallible(&self, root_dtype: &DType) -> bool {
        self.bind(root_dtype).is_ok_and(|e| is_infallible_expr(&e))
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

/// Translates a DataFusion logical [`Expr`] over `table_schema` into a [`PushedPredicate`] via
/// `create_physical_expr` + the session’s expression converter.
#[must_use]
pub fn translate_logical_expr(
    expr: &Expr,
    table_schema: &Schema,
    session: &VortexSession,
) -> Option<PushedPredicate> {
    let df_schema = DFSchema::try_from(table_schema.clone()).ok()?;
    let table_dtype = session.arrow().from_arrow_schema(table_schema).ok()?;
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
) -> Option<PushedPredicate> {
    let props = ExecutionProps::new();
    let planning_ctx = PhysicalPlanningContext::default();
    let phys = create_physical_expr(expr, df_schema, &props, &planning_ctx).ok()?;
    translate_remapped_physical_expr_with_dtype(&phys, table_schema, table_dtype, session)
}

/// Translates a DataFusion physical [`PhysicalExpr`] (whose column indices refer to `projection`
/// into `table_schema`) into a [`PushedPredicate`] in table coordinates.
#[must_use]
pub fn translate_physical_expr(
    expr: &Arc<dyn PhysicalExpr>,
    projection: &[usize],
    table_schema: &Schema,
    session: &VortexSession,
) -> Option<PushedPredicate> {
    let table_dtype = session.arrow().from_arrow_schema(table_schema).ok()?;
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
) -> Option<PushedPredicate> {
    let remapped = remap_physical_expr_to_table(expr, projection, table_schema)?;
    translate_remapped_physical_expr_with_dtype(&remapped, table_schema, table_dtype, session)
}

fn translate_remapped_physical_expr_with_dtype(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    session: &VortexSession,
) -> Option<PushedPredicate> {
    if contains_dynamic_filter(remapped) {
        return None;
    }

    split_physical_conjunction(remapped)
        .into_iter()
        .map(|leaf| translate_leaf(leaf, table_schema, table_dtype, session))
        .reduce(|a, b| Some(and_pushed_predicates(a?, b?)))?
}

fn translate_leaf(
    remapped: &Arc<dyn PhysicalExpr>,
    table_schema: &Schema,
    table_dtype: &DType,
    session: &VortexSession,
) -> Option<PushedPredicate> {
    let remapped = unwrap_lossless_string_binary_casts(remapped, table_schema);
    if let Some(special) =
        try_translate_pure_col_in_list(&remapped, table_schema, table_dtype, session)
            .or_else(|| try_translate_substr_prefix(&remapped, table_schema, table_dtype))
    {
        return Some(special);
    }
    let vx_expr = convert_table_expr(&remapped, table_schema, session).ok()??;
    let bound = vx_expr.bind(table_dtype).ok()?;
    matches!(bound.dtype(), DType::Bool(_)).then(|| PushedPredicate::new(vx_expr))
}

fn and_pushed_predicates(lhs: PushedPredicate, rhs: PushedPredicate) -> PushedPredicate {
    let expr = vortex_expr::and(lhs.expr, rhs.expr);
    PushedPredicate::new(expr)
}

/// Rewrites `PhysicalColumn` indices in `expr` from `projection` (projected output positions)
/// to `table_schema` positions so `DynamicFilterPhysicalExpr` snapshots and pushed physical
/// expressions reference table columns.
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

/// Lower a physical expression whose columns refer to the table schema.
pub fn convert_table_expr(
    expr: &Arc<dyn PhysicalExpr>,
    schema: &Schema,
    session: &VortexSession,
) -> DFResult<Option<Expression>> {
    ExpressionConverter::new(session.clone()).aggregate_input(expr, schema)
}
