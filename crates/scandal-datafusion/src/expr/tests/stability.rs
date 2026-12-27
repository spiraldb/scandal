use std::sync::Arc;

use arrow_schema::{DataType, Schema};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Volatility, create_udf};
use datafusion::physical_expr::expressions::{Column, IsNullExpr, Literal};
use datafusion::physical_expr::projection::{ProjectionExpr, ProjectionExprs};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use vortex::VortexSessionDefault;
use vortex_array::dtype::{DType, Nullability};
use vortex_arrow::ArrowSessionExt;
use vortex_session::VortexSession;

use crate::convert::ExpressionConverter;
use crate::expr::{TranslatedFilter, translate_physical_expr};

// Variant extraction is recognized by name. The bound signature must take precedence.
#[test]
fn volatile_variant_call_stays_in_datafusion() -> Result<(), Box<dyn std::error::Error>> {
    let session = VortexSession::default();
    let field = session
        .arrow()
        .to_arrow_field("v", &DType::Variant(Nullability::NonNullable))?;
    let schema = Schema::new(vec![field]);
    let converter = ExpressionConverter::new(session.clone());
    for volatility in [Volatility::Immutable, Volatility::Volatile] {
        let udf = create_udf(
            "try_variant_get",
            vec![schema.field(0).data_type().clone(), DataType::Utf8],
            DataType::Int64,
            volatility,
            Arc::new(|_| unreachable!("planning only")),
        );
        let call: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::try_new(
            Arc::new(udf),
            vec![
                Arc::new(Column::new("v", 0)),
                Arc::new(Literal::new(ScalarValue::from("$.a"))),
            ],
            &schema,
            Arc::default(),
        )?);
        let filter: Arc<dyn PhysicalExpr> = Arc::new(IsNullExpr::new(Arc::clone(&call)));
        let accepted = volatility == Volatility::Immutable;
        let output = Schema::new(vec![call.return_field(&schema)?]);
        let exprs = ProjectionExprs::new(vec![ProjectionExpr::new(
            Arc::clone(&call),
            "out".to_owned(),
        )]);
        let split = converter.projection(exprs, &schema, Some(&output))?;
        let projected = split.leftover_projection.as_ref()[0]
            .expr
            .downcast_ref::<Column>()
            .is_some();
        let pushed = matches!(
            translate_physical_expr(&filter, &[0], &schema, &session),
            TranslatedFilter::Exact(_)
        );
        let converted = converter.try_convert(&call, &schema)?.is_some();
        assert_eq!(
            [converted, pushed, projected],
            [accepted; 3],
            "{volatility:?}"
        );
    }
    Ok(())
}
