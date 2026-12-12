use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, UInt64Type};
use arrow_array::{Float64Array, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use datafusion::common::DataFusionError;
use scandal::plan::FieldId;
use scandal::scan::group_by::build_zone_folded_group_batch;
use vortex::VortexSessionDefault as _;
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_arrow::ArrowExportOptions;
use vortex_expr::{get_item, root};
use vortex_session::VortexSession;

use super::convert_raw_group_by_record_batch;
use crate::agg_exec::ScandalAggExpr;
use crate::exec::arrow_stream::array_to_record_batch;

type TestResult = Result<(), Box<dyn std::error::Error>>;

/// Exercise request lowering, the core's grouped batch builder and native Arrow
/// export together. The target schema describes DataFusion's scalar states.
fn convert_groups(
    groups: &[(u64, Scalar, f64)],
) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let dtype = DType::struct_(
        [("x", DType::Primitive(PType::I16, Nullability::Nullable))],
        Nullability::NonNullable,
    );
    let aggs = [
        ScandalAggExpr::Sum {
            col: FieldId(0),
            data_type: DataType::Int64,
        },
        ScandalAggExpr::AvgPartial {
            expr: get_item("x", root()),
            cols: Arc::from([FieldId(0)]),
            non_null: false,
        },
    ];
    let mut requests = Vec::new();
    for agg in &aggs {
        agg.push_agg_requests(&dtype, &mut requests)?;
    }
    let rows = groups
        .iter()
        .enumerate()
        .map(|(i, (count, sum, avg_sum))| {
            let avg = SumV2::partial_from_sum(Scalar::from(*avg_sum), *count == 0)?;
            let key = Scalar::primitive(i as u64, Nullability::NonNullable);
            let count = Scalar::primitive(*count, Nullability::NonNullable);
            Ok((key, vec![sum.clone(), count, avg]))
        })
        .collect::<vortex_error::VortexResult<Vec<_>>>()?;
    let key_dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let batch = build_zone_folded_group_batch(&key_dtype, &requests, &rows)?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::UInt64, false),
        Field::new("sum", DataType::Int64, true),
        Field::new("avg_count", DataType::UInt64, true),
        Field::new("avg_sum", DataType::Float64, true),
    ]));
    let raw = array_to_record_batch(
        batch,
        &schema,
        None,
        None,
        &ArrowExportOptions::default(),
        &mut ExecutionCtx::new(VortexSession::default()),
    )?;
    Ok(convert_raw_group_by_record_batch(&raw, &aggs, &schema)?)
}

#[test]
fn grouped_sum_and_avg_distinguish_empty_from_zero() -> TestResult {
    let sum = |v| Scalar::primitive(v, Nullability::NonNullable);
    let batch = convert_groups(&[
        (0, SumV2::partial_from_sum(sum(0i64), true)?, 0.0),
        (2, SumV2::partial_from_sum(sum(0i64), false)?, 0.0),
        (3, SumV2::partial_from_sum(sum(-7i64), false)?, -7.0),
    ])?;
    assert_eq!(
        batch.column(1).as_primitive::<Int64Type>(),
        &Int64Array::from(vec![None, Some(0), Some(-7)])
    );
    assert_eq!(
        batch.column(2).as_primitive::<UInt64Type>(),
        &UInt64Array::from(vec![None, Some(2), Some(3)])
    );
    assert_eq!(
        batch.column(3).as_primitive::<Float64Type>(),
        &Float64Array::from(vec![None, Some(0.0), Some(-7.0)])
    );
    Ok(())
}

#[test]
fn grouped_overflow_cannot_be_merged_as_zero_or_null() -> TestResult {
    let overflow = Scalar::null(DType::Primitive(PType::I64, Nullability::Nullable));
    let result = convert_groups(&[(2, SumV2::partial_from_sum(overflow, false)?, 0.0)]);
    assert!(matches!(
        result.as_ref().err().and_then(|e| e.downcast_ref::<DataFusionError>()),
        Some(DataFusionError::Execution(message)) if message.contains("overflow")
    ));
    Ok(())
}
