//! Translate native grouped partials to DataFusion's partial aggregate schema.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef as ArrowArrayRef, Int64Array, ListArray, RecordBatch, RecordBatchOptions,
    UInt64Array,
};
use arrow_schema::{DataType, SchemaRef};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::{filter, is_not_null};
use datafusion::common::{DataFusionError, Result as DFResult};

use crate::exec::aggregate::{ScandalAggExpr, sum_array};
use crate::exec::reconcile_column_array;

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
    // AVG contributes two slots on both sides. All other aggregates contribute one.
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
    let mut measure = num_keys
        + aggs
            .iter()
            .filter(|a| matches!(a, ScandalAggExpr::DistinctKey { .. }))
            .count();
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
                columns.push(sum_array(
                    Arc::clone(col),
                    output_schema.field(target).data_type(),
                )?);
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
                columns.push(sum_array(
                    Arc::clone(sum_col),
                    output_schema.field(target + 1).data_type(),
                )?);
            }
            ScandalAggExpr::DistinctKey { .. } => {
                let DataType::List(item) = output_schema.field(target).data_type() else {
                    return Err(DataFusionError::Plan("expected DISTINCT list state".into()));
                };
                let key = raw_batch.column(distinct);
                distinct += 1;
                let (offsets, values) = if key.null_count() == 0 {
                    (
                        OffsetBuffer::from_lengths(std::iter::repeat_n(1, num_rows)),
                        Arc::clone(key),
                    )
                } else {
                    let valid = is_not_null(key.as_ref())?;
                    let lengths = valid.values().iter().map(usize::from);
                    (
                        OffsetBuffer::from_lengths(lengths),
                        filter(key.as_ref(), &valid)?,
                    )
                };
                let values = reconcile_column_array(&values, item)?;
                columns.push(Arc::new(ListArray::try_new(
                    Arc::clone(item),
                    offsets,
                    values,
                    None,
                )?));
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
