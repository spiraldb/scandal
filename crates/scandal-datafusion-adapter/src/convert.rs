//! Native expression conversion independent of file readers.
//!
//! The host can install a richer converter on its own session. Unsupported
//! expressions remain in DataFusion, including after an unnest.

use std::any::Any;
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::Result;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::utils::collect_columns;
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::Nullability;
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex_arrow::ArrowSessionExt;
use vortex_expr::{Expression, and, col, compare_with_mode, lit, or, pack};
use vortex_session::{SessionExt, SessionVar, VortexSession};

use crate::expr::df_scalar_to_vortex_for_field;

/// Split native projection work from the projection evaluated by DataFusion.
pub struct ProcessedProjection {
    pub scan_projection: Expression,
    pub scan_reference_schema: Schema,
    pub leftover_projection: ProjectionExprs,
}

/// Exact expression translation. Return None for unsupported expressions.
/// Never retain the session inside the converter installed on that session.
pub trait NativeExpressions: std::fmt::Debug + Send + Sync + 'static {
    fn try_convert(
        &self,
        session: &VortexSession,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>>;

    /// A missing output schema requests raw projection only for a residual filter.
    fn projection(
        &self,
        session: &VortexSession,
        exprs: ProjectionExprs,
        input: &Schema,
        output: Option<&Schema>,
    ) -> Result<ProcessedProjection>;
}

#[derive(Debug)]
struct Installed(Arc<dyn NativeExpressions>);

impl SessionVar for Installed {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Install expression support before constructing providers. Clones of this
/// session observe the same converter. Preserve any existing user choice.
pub fn install(session: &VortexSession, native: impl NativeExpressions) {
    session.get_or_insert_with(|| Installed(Arc::new(native)));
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
        if let Some(native) = self.0.get_opt::<Installed>() {
            return native.0.try_convert(&self.0, expr, schema);
        }
        Ok(self.basic(expr, schema))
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
        let binary = any.downcast_ref::<BinaryExpr>()?;
        let left = self.basic(binary.left(), schema)?;
        let right = self.basic(binary.right(), schema)?;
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
        if let Some(native) = self.0.get_opt::<Installed>() {
            return native.0.projection(&self.0, exprs, input, output);
        }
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
