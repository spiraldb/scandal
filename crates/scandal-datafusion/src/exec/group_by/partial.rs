//! Translate native grouped partials to DataFusion's partial aggregate schema.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, BooleanArray, Int64Array, ListArray, RecordBatch, RecordBatchOptions,
    StructArray, UInt64Array,
};
use arrow_schema::{DataType, Field, SchemaRef};
use arrow_select::nullif::nullif;
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{filter, is_not_null};
use datafusion::common::{DataFusionError, Result as DFResult};

use crate::exec::aggregate::ScandalAggExpr;
use crate::exec::reconcile_column_array;

/// Wrapping integer SUM already has DataFusion's nullable state. Floating
/// SUM and AVG use SumV2, where only an empty input becomes a null state.
fn sum_state(column: &ArrowArrayRef, target: &Field) -> DFResult<ArrowArrayRef> {
    if matches!(target.data_type(), DataType::Int64 | DataType::UInt64) {
        if column.data_type() != target.data_type() {
            return Err(DataFusionError::Internal(format!(
                "Expected {} SUM partial, got {}",
                target.data_type(),
                column.data_type()
            )));
        }
        return Ok(Arc::clone(column));
    }
    let invalid = || DataFusionError::Internal("Invalid GroupBy SumV2 partial".to_string());
    let state = column
        .as_any()
        .downcast_ref::<StructArray>()
        .filter(|s| s.null_count() == 0)
        .ok_or_else(invalid)?;
    let flag = |name: &str| {
        state
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<BooleanArray>())
            .filter(|c| c.null_count() == 0)
            .ok_or_else(invalid)
    };
    let sum = state
        .column_by_name("sum")
        .filter(|c| c.null_count() == 0)
        .ok_or_else(invalid)?;
    if flag("is_overflow")?.true_count() != 0 {
        return Err(DataFusionError::Execution(format!(
            "Arithmetic overflow in {} SUM aggregate",
            sum.data_type()
        )));
    }
    let empty = flag("is_empty")?;
    let sum_arr = if empty.true_count() == 0 {
        Arc::clone(sum)
    } else {
        nullif(sum.as_ref(), empty)?
    };
    if sum_arr.data_type() == target.data_type() {
        return Ok(sum_arr);
    }
    if matches!(
        target.data_type(),
        DataType::Decimal32(_, _) | DataType::Decimal64(_, _) | DataType::Decimal128(_, _)
    ) {
        let opts = arrow_cast::CastOptions {
            safe: false,
            ..Default::default()
        };
        return arrow_cast::cast_with_options(sum_arr.as_ref(), target.data_type(), &opts)
            .map_err(DataFusionError::from);
    }
    reconcile_column_array(&sum_arr, target)
}

pub fn convert_raw_group_by_record_batch(
    raw_batch: &RecordBatch,
    num_keys: usize,
    aggs: &[ScandalAggExpr],
    output_schema: &SchemaRef,
) -> DFResult<RecordBatch> {
    let num_rows = raw_batch.num_rows();
    if num_rows == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(output_schema)));
    }
    // AVG contributes two slots on both sides. Every other aggregate
    // contributes one, even when the native state is a struct.
    if raw_batch.num_columns() < num_keys || raw_batch.num_columns() != output_schema.fields().len()
    {
        return Err(DataFusionError::Internal(format!(
            "Emit::grouped_aggregate produced {} columns for {} DataFusion fields",
            raw_batch.num_columns(),
            output_schema.fields().len()
        )));
    }

    let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(output_schema.fields().len());
    for key_idx in 0..num_keys {
        columns.push(reconcile_column_array(
            raw_batch.column(key_idx),
            output_schema.field(key_idx),
        )?);
    }

    // Extra keys precede the measures on the wire. Restore the original
    // aggregate order and hand the final union an empty list for NULL.
    let mut distinct = num_keys;
    let mut measure = num_keys + aggs.iter().filter(|a| matches!(a, ScandalAggExpr::DistinctKey { .. })).count();
    for agg in aggs {
        let target = columns.len();
        let idx = measure;
        match agg {
            ScandalAggExpr::CountStar
            | ScandalAggExpr::CountCol { .. }
            | ScandalAggExpr::CountExpr { .. } => {
                let Some(cnt_col) = raw_batch.columns().get(idx) else {
                    return Err(DataFusionError::Internal(
                        "Missing GroupBy count column".to_string(),
                    ));
                };
                let target_field = output_schema.field(target);
                let arr: ArrowArrayRef =
                    if let Some(u64_arr) = cnt_col.as_any().downcast_ref::<UInt64Array>() {
                        if (u64_arr.values().iter().fold(0u64, |a, &v| a | v) >> 63) != 0 {
                            return Err(DataFusionError::Execution(
                                "COUNT overflowed i64".to_string(),
                            ));
                        }
                        Arc::new(Int64Array::new(
                            ScalarBuffer::from(u64_arr.values().inner().clone()),
                            u64_arr.nulls().cloned(),
                        ))
                    } else {
                        reconcile_column_array(cnt_col, target_field)?
                    };
                columns.push(arr);
            }
            ScandalAggExpr::Min { .. }
            | ScandalAggExpr::MinExpr { .. }
            | ScandalAggExpr::Max { .. }
            | ScandalAggExpr::MaxExpr { .. } => {
                let Some(col) = raw_batch.columns().get(idx) else {
                    return Err(DataFusionError::Internal(
                        "Missing GroupBy aggregate column".to_string(),
                    ));
                };
                columns.push(reconcile_column_array(col, output_schema.field(target))?);
            }
            ScandalAggExpr::Sum { .. } | ScandalAggExpr::SumExpr { .. } => {
                let col = raw_batch.columns().get(idx).ok_or_else(|| {
                    DataFusionError::Internal("Missing GroupBy SUM partial".to_string())
                })?;
                columns.push(sum_state(col, output_schema.field(target))?);
            }
            ScandalAggExpr::AvgPartial { .. } => {
                let (Some(cnt_col), Some(sum_col)) = (
                    raw_batch.columns().get(idx),
                    raw_batch.columns().get(idx + 1),
                ) else {
                    return Err(DataFusionError::Internal(
                        "Missing GroupBy AVG partial columns".to_string(),
                    ));
                };
                let cnt_field = output_schema.field(target);
                let cnt_arr: ArrowArrayRef = if cnt_field.is_nullable()
                    && let Some(u64_arr) = cnt_col.as_any().downcast_ref::<UInt64Array>()
                {
                    if u64_arr.values().iter().all(|&c| c > 0) {
                        Arc::clone(cnt_col)
                    } else {
                        let valid = NullBuffer::from_iter(u64_arr.values().iter().map(|&c| c > 0));
                        Arc::new(UInt64Array::new(
                            u64_arr.values().clone(),
                            NullBuffer::union(u64_arr.nulls(), Some(&valid)),
                        ))
                    }
                } else {
                    reconcile_column_array(cnt_col, cnt_field)?
                };
                columns.push(cnt_arr);
                columns.push(sum_state(sum_col, output_schema.field(target + 1))?);
            }
            ScandalAggExpr::DistinctKey { .. } => {
                let DataType::List(item) = output_schema.field(target).data_type() else {
                    return Err(DataFusionError::Plan("expected DISTINCT list state".into()));
                };
                let key = raw_batch.column(distinct);
                distinct += 1;
                let (offsets, values) = if key.null_count() == 0 {
                    (OffsetBuffer::from_lengths(std::iter::repeat_n(1, num_rows)), key.clone())
                } else {
                    let valid = is_not_null(key.as_ref())?;
                    let lengths = valid.values().iter().map(usize::from);
                    (OffsetBuffer::from_lengths(lengths), filter(key.as_ref(), &valid)?)
                };
                let values = reconcile_column_array(&values, item)?;
                columns.push(Arc::new(ListArray::try_new(item.clone(), offsets, values, None)?));
                continue;
            }
            ScandalAggExpr::CountDistinct { .. } | ScandalAggExpr::AvgSingle { .. } => {
                return Err(DataFusionError::Internal(
                    "Unexpected scalar state inside ScanEmit::GroupBy".to_string(),
                ));
            }
        }
        measure += columns.len() - target;
    }

    RecordBatch::try_new_with_options(
        Arc::clone(output_schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .map_err(DataFusionError::from)
}
