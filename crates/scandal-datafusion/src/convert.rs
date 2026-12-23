//! Native expression conversion independent of file readers.
//!
//! When the `vortex` feature is enabled, delegates to `vortex-datafusion`'s
//! `DefaultExpressionConverter` before applying ScanDAL's wrapping integer math
//! policy. Without the `vortex` feature, falls back to the built-in basic
//! comparison, cast, and arithmetic converter. Unsupported expressions remain
//! in DataFusion, including after an unnest.

use std::any::Any;
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::Result;
#[cfg(feature = "vortex")]
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column, Literal};
use datafusion::physical_expr::projection::ProjectionExprs;
#[cfg(not(feature = "vortex"))]
use datafusion::physical_expr::utils::collect_columns;
use scandal::plan::ScalarFnExprExt;
use vortex_array::VortexSessionExecute;
#[cfg(not(feature = "vortex"))]
use vortex_array::dtype::Nullability;
use vortex_array::scalar_fn::builtin::cast::Cast;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_arrow::ArrowSessionExt;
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

    pub(crate) fn try_convert(
        &self,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        #[cfg(feature = "vortex")]
        {
            use vortex_datafusion::convert::{
                DefaultExpressionConverter, ExpressionConverter as VortexExpressionConverter,
            };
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
            let mut mode = IntMathMode::None;
            if output.is_some() {
                for item in exprs.iter() {
                    mode = mode.merge(Self::integer_math_mode(&item.expr, input)?);
                    if mode == IntMathMode::Mixed {
                        break;
                    }
                }
            }
            let effective_output = if mode == IntMathMode::Mixed {
                None
            } else {
                output
            };
            if mode == IntMathMode::AllWrapping && effective_output.is_some() {
                let mut processed =
                    vortex_projection(&self.0, exprs.clone(), input, effective_output)?;
                if let Ok(ref_dtype) = self.0.arrow().from_arrow_schema(input)
                    && let Some(rewritten) =
                        rewrite_wrapping_int_math(processed.scan_projection.clone(), &ref_dtype)
                {
                    processed.scan_projection = rewritten;
                    return Ok(processed);
                }
                // Never return checked Vortex `Numeric` for wrapping integer math; fall back
                // to raw column projection so DataFusion evaluates the expression safely.
                return vortex_projection(&self.0, exprs, input, None);
            }
            vortex_projection(&self.0, exprs, input, effective_output)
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
fn vortex_projection(
    session: &VortexSession,
    exprs: ProjectionExprs,
    input: &Schema,
    output: Option<&Schema>,
) -> Result<ProcessedProjection> {
    use vortex_datafusion::convert::{
        DefaultExpressionConverter, ExpressionConverter as VortexExpressionConverter,
    };
    let converter = DefaultExpressionConverter::new(session.clone());
    let split = match output {
        Some(schema) => converter.split_projection(exprs, input, schema)?,
        None => converter.no_pushdown_projection(exprs, input)?,
    };
    Ok(ProcessedProjection {
        scan_projection: split.scan_projection,
        scan_reference_schema: split.scan_reference_schema,
        leftover_projection: split.leftover_projection,
    })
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
