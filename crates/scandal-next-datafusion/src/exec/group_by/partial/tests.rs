use std::sync::Arc;

use super::convert_raw_group_by_record_batch;
use crate::exec::ScandalAggExpr;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, UInt64Type};
use arrow_array::{Float64Array, Int64Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use scandal_next::plan::FieldOrdinal;
use vortex_expr::{get_item, root};
type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn grouped_sum_and_avg_distinguish_empty_from_zero() -> TestResult {
    let aggs = [
        ScandalAggExpr::Sum {
            col: FieldOrdinal(0),
            data_type: DataType::Int64,
        },
        ScandalAggExpr::SumExpr {
            expr: get_item("y", root()),
            data_type: DataType::UInt64,
        },
        ScandalAggExpr::AvgPartial {
            expr: get_item("x", root()),
            non_null: false,
            sum_data_type: DataType::Float64,
        },
    ];
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::UInt64, false),
        Field::new("sum", DataType::Int64, true),
        Field::new("unsigned_sum", DataType::UInt64, true),
        Field::new("avg_count", DataType::UInt64, true),
        Field::new("avg_sum", DataType::Float64, true),
    ]));
    let raw = arrow_array::RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(UInt64Array::from(vec![0, 1, 2])),
            Arc::new(Int64Array::from(vec![None, Some(0), Some(-7)])),
            Arc::new(UInt64Array::from(vec![None, Some(0), Some(u64::MAX)])),
            Arc::new(UInt64Array::from(vec![0, 2, 3])),
            Arc::new(Float64Array::from(vec![None, Some(0.0), Some(-7.0)])),
        ],
    )?;
    let batch = convert_raw_group_by_record_batch(&raw, 1, &aggs, &schema)?;
    assert_eq!(
        batch
            .column(3)
            .as_primitive::<UInt64Type>()
            .values()
            .as_ptr(),
        raw.column(3).as_primitive::<UInt64Type>().values().as_ptr()
    );
    assert_eq!(
        batch.column(1).as_primitive::<Int64Type>(),
        &Int64Array::from(vec![None, Some(0), Some(-7)])
    );
    assert_eq!(
        batch.column(2).as_primitive::<UInt64Type>(),
        &UInt64Array::from(vec![None, Some(0), Some(u64::MAX)])
    );
    assert_eq!(
        batch.column(3).as_primitive::<UInt64Type>(),
        &UInt64Array::from(vec![None, Some(2), Some(3)])
    );
    assert_eq!(
        batch.column(4).as_primitive::<Float64Type>(),
        &Float64Array::from(vec![None, Some(0.0), Some(-7.0)])
    );
    Ok(())
}
