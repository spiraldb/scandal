use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, UInt64Type};
use arrow_array::{Float64Array, Int64Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use scandal::operator::scan::build_zone_group_batch;
use scandal::plan::FieldOrdinal;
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
#[test]
fn grouped_sum_and_avg_distinguish_empty_from_zero() -> TestResult {
    let groups = [
        (0u64, None, None, 0.0f64),
        (2, Some(0), Some(0), 0.0),
        (3, Some(-7i64), Some(u64::MAX), -7.0),
    ];
    let dtype = DType::struct_(
        [
            ("x", DType::Primitive(PType::I64, Nullability::Nullable)),
            ("y", DType::Primitive(PType::U64, Nullability::Nullable)),
        ],
        Nullability::NonNullable,
    );
    let aggs = [
        ScandalAggExpr::Sum {
            col: FieldOrdinal(0),
            data_type: DataType::Int64,
        },
        ScandalAggExpr::SumExpr {
            expr: get_item("y", root()),
            cols: Arc::from([FieldOrdinal(1)]),
            data_type: DataType::UInt64,
        },
        ScandalAggExpr::AvgPartial {
            expr: get_item("x", root()),
            cols: Arc::from([FieldOrdinal(0)]),
            non_null: false,
            sum_data_type: DataType::Float64,
        },
    ];
    let mut requests = Vec::new();
    for agg in &aggs {
        agg.push_agg_requests(&dtype, &mut requests)?;
    }
    let rows = groups
        .iter()
        .enumerate()
        .map(|(i, (count, sum, unsigned, avg_sum))| {
            let avg = SumV2::partial_from_sum(Scalar::from(*avg_sum), *count == 0)?;
            let key = Scalar::primitive(i as u64, Nullability::NonNullable);
            let count = Scalar::primitive(*count, Nullability::NonNullable);
            Ok((
                key,
                vec![Scalar::from(*sum), Scalar::from(*unsigned), count, avg],
            ))
        })
        .collect::<vortex_error::VortexResult<Vec<_>>>()?;
    let key_dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let batch = build_zone_group_batch(&key_dtype, &requests, &rows)?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::UInt64, false),
        Field::new("sum", DataType::Int64, true),
        Field::new("unsigned_sum", DataType::UInt64, true),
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
