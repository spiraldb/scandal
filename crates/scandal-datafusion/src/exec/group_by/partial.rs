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

use crate::exec::aggregate::{Output, ScandalAggExpr, partial_array};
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
        columns.push(partial_array(
            Arc::clone(raw_batch.column(key_idx)),
            output_schema.field(key_idx).data_type(),
        )?);
    }

    // Extra keys precede the measures on the wire. Restore the original
    // aggregate order and hand the final union an empty list for NULL.
    let num_distinct = aggs
        .iter()
        .filter(|a| matches!(a, ScandalAggExpr::DistinctKey { .. }))
        .count();
    let (keys, measures) = raw_batch.columns()[num_keys..]
        .split_at_checked(num_distinct)
        .ok_or_else(|| DataFusionError::Internal("Missing DISTINCT keys".into()))?;
    let mut keys = keys.iter();
    let mut measures = measures.iter();
    for output in aggs.iter().flat_map(ScandalAggExpr::outputs) {
        let col = match output {
            Output::DistinctKey => keys.next(),
            _ => measures.next(),
        }
        .ok_or_else(|| DataFusionError::Internal("Missing GroupBy column".into()))?;
        let target = output_schema.field(columns.len());
        match output {
            Output::Count => {
                let arr: ArrowArrayRef =
                    if let Some(u64_arr) = col.as_any().downcast_ref::<UInt64Array>() {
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
                        reconcile_column_array(col, target)?
                    };
                columns.push(arr);
            }
            Output::Value => columns.push(partial_array(Arc::clone(col), target.data_type())?),
            Output::AvgCount => {
                let cnt_arr: ArrowArrayRef = if target.is_nullable()
                    && let Some(u64_arr) = col.as_any().downcast_ref::<UInt64Array>()
                {
                    if u64_arr.values().iter().all(|&c| c > 0) {
                        Arc::clone(col)
                    } else {
                        let valid = NullBuffer::from_iter(u64_arr.values().iter().map(|&c| c > 0));
                        Arc::new(UInt64Array::new(
                            u64_arr.values().clone(),
                            NullBuffer::union(u64_arr.nulls(), Some(&valid)),
                        ))
                    }
                } else {
                    reconcile_column_array(col, target)?
                };
                columns.push(cnt_arr);
            }
            Output::DistinctKey => {
                let DataType::List(item) = target.data_type() else {
                    return Err(DataFusionError::Plan("expected DISTINCT list state".into()));
                };
                let key = col;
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
                let values = partial_array(values, item.data_type())?;
                columns.push(Arc::new(ListArray::try_new(
                    Arc::clone(item),
                    offsets,
                    values,
                    None,
                )?));
            }
            Output::DistinctInt64 | Output::AvgSingle => {
                return Err(DataFusionError::Internal(
                    "Unexpected scalar state inside ScanEmit::GroupBy".to_string(),
                ));
            }
        }
    }

    RecordBatch::try_new_with_options(
        Arc::clone(output_schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(num_rows)),
    )
    .map_err(DataFusionError::from)
}
