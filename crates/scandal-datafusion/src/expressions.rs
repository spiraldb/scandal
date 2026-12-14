//! The upstream converter lives in the upstream file integration crate.
//! Install that dependency only for the bundled distribution.
use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::common::Result;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::projection::ProjectionExprs;
use scandal_datafusion_adapter::convert::{NativeExpressions, ProcessedProjection};
use vortex_datafusion::convert::{DefaultExpressionConverter, ExpressionConverter};
use vortex_expr::Expression;
use vortex_session::VortexSession;

#[derive(Debug)]
pub(crate) struct VortexExpressions;

impl NativeExpressions for VortexExpressions {
    fn try_convert(
        &self,
        session: &VortexSession,
        expr: &Arc<dyn PhysicalExpr>,
        schema: &Schema,
    ) -> Result<Option<Expression>> {
        DefaultExpressionConverter::new(session.clone()).try_convert(expr, schema)
    }

    fn projection(
        &self,
        session: &VortexSession,
        exprs: ProjectionExprs,
        input: &Schema,
        output: Option<&Schema>,
    ) -> Result<ProcessedProjection> {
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
}
