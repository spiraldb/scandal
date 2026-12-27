//! Native expression conversion independent of file readers.
//!
//! When the `vortex` feature is enabled, delegates to `vortex-datafusion`'s
//! `DefaultExpressionConverter` before applying ScanDAL's wrapping integer math
//! policy. Without the `vortex` feature, falls back to the built-in basic
//! comparison, cast, and arithmetic converter. Unsupported expressions remain
//! in DataFusion, including after an unnest.

use std::any::Any;
use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion::common::Result;
#[cfg(feature = "vortex")]
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
#[cfg(feature = "vortex")]
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal};
use datafusion::physical_expr::projection::ProjectionExprs;
#[cfg(not(feature = "vortex"))]
use datafusion::physical_expr::utils::collect_columns;
use datafusion_physical_expr_common::physical_expr::is_volatile;
use scandal::plan::ScalarFnExprExt;
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::DecimalDType;
#[cfg(not(feature = "vortex"))]
use vortex_array::dtype::Nullability;
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_arrow::ArrowSessionExt;
#[cfg(feature = "vortex")]
use vortex_datafusion::convert::{
    DefaultExpressionConverter, ExpressionConverter as VortexExpressionConverter,
};
#[cfg(not(feature = "vortex"))]
use vortex_expr::pack;
use vortex_expr::{Expression, and, col, compare_with_mode, lit, or};
use vortex_session::VortexSession;

use crate::expr::{WrappingIntMath, WrappingIntOp, df_scalar_to_vortex_for_field};
#[cfg(feature = "vortex")]
use crate::expr::{opaque_expr, rewrite_wrapping_int_math};

/// Split native projection work from the projection evaluated by DataFusion.
pub struct ProcessedProjection {
    pub scan_projection: Expression,
    pub scan_reference_schema: Schema,
    pub leftover_projection: ProjectionExprs,
}

#[cfg(feature = "vortex")]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum IntMathMode {
    None,
    AllWrapping,
    AllChecked,
    Mixed,
}

#[cfg(feature = "vortex")]
impl IntMathMode {
    fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::None, x) | (x, Self::None) => x,
            (a, b) if a == b => a,
            _ => Self::Mixed,
        }
    }
}

pub(crate) struct ExpressionConverter(VortexSession);

impl ExpressionConverter {
    pub(crate) fn new(session: VortexSession) -> Self {
        Self(session)
    }

    /// Keep the precision and scale selected by the physical planner at
    /// every node, including intermediates introduced by projection inlining.
    pub(crate) fn aggregate_input(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        if is_volatile(expr) {
            return Ok(None);
        }
        let any = expr.as_ref() as &dyn Any;
        #[cfg(feature = "vortex")]
        if let Some(call) = any.downcast_ref::<ScalarFunctionExpr>()
            && matches!(call.name(), "date_part" | "date_trunc")
            && let [unit, _] = call.args()
            && let Some(unit) = (unit.as_ref() as &dyn Any).downcast_ref::<Literal>()
            && unit.value().to_string().eq_ignore_ascii_case("minute")
        {
            // Keep DataFusion's unit, timezone and result type semantics.
            return opaque_expr(expr, schema, &self.0);
        }
        if let Some(bin) = any.downcast_ref::<BinaryExpr>()
            && let DataType::Decimal128(p, s) = expr.data_type(schema)?
        {
            let op = match bin.op() {
                Operator::Plus => NumericOperator::Add,
                Operator::Minus => NumericOperator::Sub,
                Operator::Multiply => NumericOperator::Mul,
                _ => return Ok(None),
            };
            let operand = |child: &Arc<dyn PhysicalExpr>| -> Result<_> {
                let DataType::Decimal128(precision, scale) = child.data_type(schema)? else {
                    return Ok(None);
                };
                // Integer literals are decimal(20,0) in DataFusion. Align
                // once at bind time instead of scaling each row.
                if op != NumericOperator::Mul
                    && scale < s
                    && let Some(literal) = (child.as_ref() as &dyn Any).downcast_ref::<Literal>()
                {
                    let target = DataType::Decimal128(p, s);
                    let value = literal.value().cast_to(&target)?;
                    if value.is_null() && !literal.value().is_null() {
                        return Ok(None);
                    }
                    let aligned: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(value));
                    return Ok(self
                        .try_convert(&aligned, schema)?
                        .map(|e| (DecimalDType::new(p, s), e)));
                }
                Ok(self
                    .aggregate_input(child, schema)?
                    .map(|e| (DecimalDType::new(precision, scale), e)))
            };
            if let (Some((l, a)), Some((r, b))) = (operand(bin.left())?, operand(bin.right())?) {
                return Ok(scandal::kernel::decimal::arithmetic(
                    op,
                    l,
                    r,
                    DecimalDType::new(p, s),
                    [a, b],
                ));
            }
            return Ok(None);
        }
        self.try_convert(expr, schema)
    }

    pub(crate) fn try_convert(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        // A scan may evaluate a whole subtree once per dictionary entry, or
        // prove its result without calling it. Check before any native rewrite.
        if is_volatile(expr) {
            return Ok(None);
        }
        #[cfg(feature = "vortex")]
        {
            let Some(converted) =
                DefaultExpressionConverter::new(self.0.clone()).try_convert(expr, schema)?
            else {
                return Ok(self.basic(expr, schema));
            };
            match Self::integer_math_mode(expr, schema)? {
                // Vortex's built-in `Binary(Add|Sub|Mul)` is checked (errors on integer overflow),
                // matching DataFusion's `fail_on_overflow = true`.
                IntMathMode::None | IntMathMode::AllChecked => Ok(Some(converted)),
                IntMathMode::AllWrapping => {
                    if let Ok(schema_dtype) = self.0.arrow().from_arrow_schema(schema)
                        && let Some(rewritten) = rewrite_wrapping_int_math(converted, &schema_dtype)
                    {
                        return Ok(Some(rewritten));
                    }
                    self.fallback_integer_math(expr, schema)
                }
                IntMathMode::Mixed => self.fallback_integer_math(expr, schema),
            }
        }
        #[cfg(not(feature = "vortex"))]
        {
            Ok(self.basic(expr, schema))
        }
    }

    #[cfg(feature = "vortex")]
    fn fallback_integer_math(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        // Comparisons evaluate both arguments. Keep their native semantics
        // while handling overflow on each affected operand independently.
        if let Some(binary) = (expr.as_ref() as &dyn Any).downcast_ref::<BinaryExpr>()
            && matches!(
                binary.op(),
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            )
            && let Some(left) = self.try_convert(binary.left(), schema)?
            && let Some(right) = self.try_convert(binary.right(), schema)?
            && let Some(expr) = Self::binary(binary, schema, left, right)
        {
            return Ok(Some(expr));
        }
        opaque_expr(expr, schema, &self.0)
    }

    /// Classifies all integer `+`/`-`/`*` `BinaryExpr` nodes in `expr` as wrapping
    /// (`fail_on_overflow == false`), checked (`fail_on_overflow == true`), mixed, or absent.
    #[cfg(feature = "vortex")]
    fn integer_math_mode(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Result<IntMathMode> {
        let mut mode = IntMathMode::None;
        expr.apply(|node| {
            if let Some(bin) = (node.as_ref() as &dyn Any).downcast_ref::<BinaryExpr>()
                && matches!(
                    bin.op(),
                    Operator::Plus | Operator::Minus | Operator::Multiply
                )
                && node.data_type(schema)?.is_integer()
            {
                let node_mode = if *bin == bin.clone().with_fail_on_overflow(false) {
                    IntMathMode::AllWrapping
                } else {
                    IntMathMode::AllChecked
                };
                mode = mode.merge(node_mode);
                if mode == IntMathMode::Mixed {
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(mode)
    }

    // Only translate operations whose semantics we can establish from
    // DataFusion's already coerced operands. In particular preserve float
    // signed-zero equality and never replace a cast with a comparison.
    fn basic(&self, expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> Option<Expression> {
        let any = expr.as_ref() as &dyn Any;
        if let Some(column) = any.downcast_ref::<Column>() {
            let field = schema.fields().get(column.index())?;
            return Some(col(field.name().as_str()));
        }
        if let Some(literal) = any.downcast_ref::<Literal>() {
            let field = expr.return_field(schema).ok()?;
            let dtype = self.0.arrow().from_arrow_field(&field).ok()?;
            return Some(lit(df_scalar_to_vortex_for_field(
                literal.value(),
                &field,
                &dtype,
                &self.0,
                &mut self.0.create_execution_ctx(),
            )?));
        }
        if let Some(cast) = any.downcast_ref::<CastExpr>() {
            let inner = self.basic(cast.expr(), schema)?;
            let src_dt = cast.expr().data_type(schema).ok()?;
            let dst_dt = cast.cast_type();
            if src_dt.is_integer()
                && (dst_dt.is_integer() || dst_dt.is_floating())
                && (!cast.cast_options().safe || is_infallible_int_cast(&src_dt, dst_dt))
            {
                let field = expr.return_field(schema).ok()?;
                let target_dtype = self.0.arrow().from_arrow_field(&field).ok()?;
                return Some(Cast.new_expr(target_dtype, [inner]));
            }
            return None;
        }
        let binary = any.downcast_ref::<BinaryExpr>()?;
        let left = self.basic(binary.left(), schema)?;
        let right = self.basic(binary.right(), schema)?;
        if matches!(
            binary.op(),
            Operator::Plus | Operator::Minus | Operator::Multiply
        ) {
            let dtype = binary.left().data_type(schema).ok()?;
            if dtype == binary.right().data_type(schema).ok()? && dtype.is_integer() {
                let wrap = *binary == binary.clone().with_fail_on_overflow(false);
                if wrap {
                    let op = match binary.op() {
                        Operator::Plus => WrappingIntOp::Add,
                        Operator::Minus => WrappingIntOp::Sub,
                        Operator::Multiply => WrappingIntOp::Mul,
                        _ => return None,
                    };
                    return Some(WrappingIntMath.new_expr(op, [left, right]));
                }
                let op = match binary.op() {
                    Operator::Plus => vortex_array::scalar::NumericOperator::Add,
                    Operator::Minus => vortex_array::scalar::NumericOperator::Sub,
                    Operator::Multiply => vortex_array::scalar::NumericOperator::Mul,
                    _ => return None,
                };
                return Some(
                    vortex_array::scalar_fn::builtin::numeric::Numeric.new_expr(op, [left, right]),
                );
            }
            return None;
        }
        Self::binary(binary, schema, left, right)
    }

    fn binary(
        binary: &BinaryExpr,
        schema: &Schema,
        left: Expression,
        right: Expression,
    ) -> Option<Expression> {
        let comparison = match binary.op() {
            Operator::And => return Some(and(left, right)),
            Operator::Or => return Some(or(left, right)),
            Operator::Eq => CompareOperator::Eq,
            Operator::NotEq => CompareOperator::NotEq,
            Operator::Lt => CompareOperator::Lt,
            Operator::LtEq => CompareOperator::Lte,
            Operator::Gt => CompareOperator::Gt,
            Operator::GtEq => CompareOperator::Gte,
            _ => return None,
        };
        let dtype = binary.left().data_type(schema).ok()?;
        if dtype != binary.right().data_type(schema).ok()?
            || !(dtype.is_numeric()
                || dtype.is_string()
                || dtype.is_binary()
                || dtype.is_temporal()
                || dtype == arrow_schema::DataType::Boolean)
        {
            return None;
        }
        Some(compare_with_mode(
            comparison,
            CompareMode::new(FloatOrder::ZerosEqual),
            left,
            right,
        ))
    }

    pub(crate) fn projection(
        &self,
        exprs: ProjectionExprs,
        input: &Schema,
        output: Option<&Schema>,
    ) -> Result<ProcessedProjection> {
        #[cfg(feature = "vortex")]
        {
            let split = match output {
                Some(schema) => self.split_projection(exprs, input, schema)?,
                None => self.no_pushdown_projection(exprs, input)?,
            };
            Ok(ProcessedProjection {
                scan_projection: split.scan_projection,
                scan_reference_schema: split.scan_reference_schema,
                leftover_projection: split.leftover_projection,
            })
        }
        #[cfg(not(feature = "vortex"))]
        {
            let _ = output;
            let mut indices = exprs
                .iter()
                .flat_map(|p| collect_columns(&p.expr))
                .map(|c| c.index())
                .collect::<Vec<_>>();
            indices.sort_unstable();
            indices.dedup();
            let schema = input.project(&indices)?;
            let fields = schema
                .fields()
                .iter()
                .map(|field| {
                    let name = field.name().as_str();
                    (name, col(name))
                })
                .collect::<Vec<_>>();
            Ok(ProcessedProjection {
                scan_projection: pack(fields, Nullability::NonNullable),
                scan_reference_schema: schema,
                leftover_projection: exprs,
            })
        }
    }
}

#[cfg(feature = "vortex")]
impl VortexExpressionConverter for ExpressionConverter {
    // The default projection splitter calls this for each output before deduplication.
    fn try_convert(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        self.try_convert(expr, schema)
    }
}

fn is_infallible_int_cast(src: &arrow_schema::DataType, dst: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType::*;
    if src == dst {
        return true;
    }
    matches!(
        (src, dst),
        (Int8, Int16 | Int32 | Int64 | Float32 | Float64)
            | (Int16, Int32 | Int64 | Float32 | Float64)
            | (Int32, Int64 | Float32 | Float64)
            | (Int64, Float32 | Float64)
            | (
                UInt8,
                UInt16 | UInt32 | UInt64 | Int16 | Int32 | Int64 | Float32 | Float64
            )
            | (UInt16, UInt32 | UInt64 | Int32 | Int64 | Float32 | Float64)
            | (UInt32, UInt64 | Int64 | Float32 | Float64)
            | (UInt64, Float32 | Float64)
    )
}
