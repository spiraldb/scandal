//! DataFusion 56 [`ExecutionPlan`] (`ScandalExec`) sharing a single `Arc<Scan>` and
//! `Arc<SharedIoPump>` across all `P` DataFusion output partitions.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{
    Array as _, ArrayRef as ArrowArrayRef, RecordBatch, RecordBatchOptions,
    StructArray as ArrowStructArray, new_null_array,
};
use arrow_schema::{DataType, Field as ArrowField, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::RecordBatchStream;
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, Partitioning};
use datafusion::physical_plan::PlanProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::BaselineMetrics;
use futures::Stream;

// Combined `scandal` worker telemetry and `SharedIoPump` I/O wake-lag diagnostics for a [`ScandalExec`].

use super::*;

pub(super) struct ScandalDfPartitionStream {
    pub(super) inner: Option<crate::exec::arrow_stream::ScandalArrowStream>,
    pub(super) ticket: ExecStreamTicket,
    pub(super) projected_schema: SchemaRef,
    pub(super) col_perm: Arc<[usize]>,
    pub(super) is_identity_perm: bool,
    pub(super) intra_zone_sort: Option<LexOrdering>,
    pub(super) baseline: BaselineMetrics,
    pub(super) counters: Arc<GlobalScanCounters>,
    pub(super) done: bool,
}

impl Stream for ScandalDfPartitionStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.done {
            this.inner = None;
            this.ticket.release(false);
            return Poll::Ready(None);
        }
        let Some(inner) = this.inner.as_mut() else {
            this.done = true;
            this.ticket.release(false);
            return Poll::Ready(None);
        };
        match Pin::new(&mut *inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                this.done = true;
                this.counters
                    .sync_from(&inner.telemetry(), &inner.pump_metrics());
                this.baseline.done();
                this.inner = None;
                this.ticket.release(false);
                Poll::Ready(None)
            }
            Poll::Ready(Some(Err(err))) => {
                this.done = true;
                this.counters
                    .sync_from(&inner.telemetry(), &inner.pump_metrics());
                this.inner = None;
                this.ticket.release(true);
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(Some(Ok(batch))) => {
                let mut reconciled = reconcile_batch(
                    batch,
                    &this.projected_schema,
                    &this.col_perm,
                    this.is_identity_perm,
                );
                if let (Ok(rb), Some(ordering)) = (&reconciled, this.intra_zone_sort.as_ref()) {
                    reconciled = crate::rules::sort_elim::ensure_batch_sorted(rb.clone(), ordering);
                }
                if let Ok(ref rb) = reconciled {
                    this.baseline.output_rows().add(rb.num_rows());
                }
                Poll::Ready(Some(reconciled))
            }
        }
    }
}

impl RecordBatchStream for ScandalDfPartitionStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }
}

impl Drop for ScandalDfPartitionStream {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            self.counters
                .sync_from(&inner.telemetry(), &inner.pump_metrics());
            drop(inner);
        }
        self.ticket.release(!self.done);
    }
}

pub(crate) fn reconcile_batch(
    batch: RecordBatch,
    projected_schema: &SchemaRef,
    col_perm: &[usize],
    is_identity_perm: bool,
) -> DFResult<RecordBatch> {
    let target_fields = projected_schema.fields();
    if target_fields.is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::clone(projected_schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(DataFusionError::from);
    }

    if is_identity_perm {
        if batch.num_columns() != target_fields.len() {
            return Err(DataFusionError::Internal(format!(
                "ScandalExec column count mismatch: batch has {} columns, projected schema has {}",
                batch.num_columns(),
                target_fields.len()
            )));
        }
        let mut needs_rebuild = false;
        for (i, field) in target_fields.iter().enumerate() {
            if batch.column(i).data_type() != field.data_type() {
                needs_rebuild = true;
                break;
            }
        }
        if !needs_rebuild && batch.schema().as_ref() == projected_schema.as_ref() {
            return Ok(batch);
        }
    }

    let mut cols: Vec<ArrowArrayRef> = Vec::with_capacity(target_fields.len());
    for (i, field) in target_fields.iter().enumerate() {
        let &src_idx = col_perm.get(i).ok_or_else(|| {
            DataFusionError::Internal(format!("Missing column permutation entry for slot {i}"))
        })?;
        if src_idx >= batch.num_columns() {
            return Err(DataFusionError::Internal(format!(
                "Column permutation index {src_idx} out of bounds for batch with {} columns",
                batch.num_columns()
            )));
        }
        let col = batch.column(src_idx);
        cols.push(reconcile_column_array(col, field.as_ref())?);
    }
    RecordBatch::try_new(Arc::clone(projected_schema), cols).map_err(DataFusionError::from)
}

pub(crate) fn reconcile_column_array(
    col: &ArrowArrayRef,
    target_field: &ArrowField,
) -> DFResult<ArrowArrayRef> {
    if col.data_type() == target_field.data_type() {
        return Ok(Arc::clone(col));
    }
    if let (DataType::Struct(_), DataType::Struct(target_subfields)) =
        (col.data_type(), target_field.data_type())
        && let Some(src_struct) = col.as_any().downcast_ref::<ArrowStructArray>()
    {
        let row_count = src_struct.len();
        let nulls = src_struct.nulls().cloned();
        if target_subfields.is_empty() {
            return Ok(Arc::new(ArrowStructArray::new_empty_fields(
                row_count, nulls,
            )));
        }
        let mut child_cols = Vec::with_capacity(target_subfields.len());
        for tf in target_subfields {
            if let Some(sub_col) = src_struct.column_by_name(tf.name()) {
                child_cols.push(reconcile_column_array(sub_col, tf.as_ref())?);
            } else {
                child_cols.push(try_placeholder_pruned_field_array(tf.as_ref(), row_count)?);
            }
        }
        return ArrowStructArray::try_new(target_subfields.clone(), child_cols, nulls)
            .map(|s| Arc::new(s) as ArrowArrayRef)
            .map_err(DataFusionError::from);
    }
    arrow_cast::cast(col.as_ref(), target_field.data_type()).map_err(DataFusionError::from)
}

pub(crate) fn can_construct_placeholder_field(field: &ArrowField) -> bool {
    field.is_nullable() || can_construct_non_null_placeholder(field.data_type())
}

pub(crate) fn can_construct_non_null_placeholder(dt: &DataType) -> bool {
    match dt {
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_) => true,
        DataType::FixedSizeBinary(w) => *w >= 0,
        DataType::FixedSizeList(elem, size) => {
            *size > 0 && can_construct_placeholder_field(elem.as_ref())
        }
        DataType::Map(entries, _) => matches!(entries.data_type(), DataType::Struct(_)),
        DataType::Dictionary(k, v) => {
            matches!(
                k.as_ref(),
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
            ) && can_construct_non_null_placeholder(v.as_ref())
        }
        DataType::Struct(subfields) => subfields
            .iter()
            .all(|sf| can_construct_placeholder_field(sf.as_ref())),
        _ => false,
    }
}

pub(super) fn try_placeholder_pruned_field_array(
    field: &ArrowField,
    len: usize,
) -> DFResult<ArrowArrayRef> {
    if field.is_nullable() {
        return Ok(new_null_array(field.data_type(), len));
    }
    try_dummy_non_null_array(field.data_type(), len).ok_or_else(|| {
        DataFusionError::Internal(format!(
            "Cannot synthesize non-null placeholder for pruned struct field `{}` of type {:?}",
            field.name(),
            field.data_type()
        ))
    })
}

pub(super) fn try_dummy_non_null_array(dt: &DataType, len: usize) -> Option<ArrowArrayRef> {
    use arrow_schema::{IntervalUnit, TimeUnit};
    use datafusion::arrow::buffer::{BooleanBuffer, OffsetBuffer, ScalarBuffer};

    match dt {
        DataType::Null => Some(Arc::new(arrow_array::NullArray::new(len))),
        DataType::Boolean => Some(Arc::new(arrow_array::BooleanArray::new(
            BooleanBuffer::new_unset(len),
            None,
        ))),
        DataType::Int8 => Some(Arc::new(arrow_array::Int8Array::from_value(0, len))),
        DataType::Int16 => Some(Arc::new(arrow_array::Int16Array::from_value(0, len))),
        DataType::Int32 => Some(Arc::new(arrow_array::Int32Array::from_value(0, len))),
        DataType::Int64 => Some(Arc::new(arrow_array::Int64Array::from_value(0, len))),
        DataType::UInt8 => Some(Arc::new(arrow_array::UInt8Array::from_value(0, len))),
        DataType::UInt16 => Some(Arc::new(arrow_array::UInt16Array::from_value(0, len))),
        DataType::UInt32 => Some(Arc::new(arrow_array::UInt32Array::from_value(0, len))),
        DataType::UInt64 => Some(Arc::new(arrow_array::UInt64Array::from_value(0, len))),
        DataType::Float16 => Some(Arc::new(arrow_array::Float16Array::from_value(
            Default::default(),
            len,
        ))),
        DataType::Float32 => Some(Arc::new(arrow_array::Float32Array::from_value(0.0, len))),
        DataType::Float64 => Some(Arc::new(arrow_array::Float64Array::from_value(0.0, len))),
        DataType::Date32 => Some(Arc::new(arrow_array::Date32Array::from_value(0, len))),
        DataType::Date64 => Some(Arc::new(arrow_array::Date64Array::from_value(0, len))),
        DataType::Time32(TimeUnit::Second) => {
            Some(Arc::new(arrow_array::Time32SecondArray::from_value(0, len)))
        }
        DataType::Time32(TimeUnit::Millisecond) => Some(Arc::new(
            arrow_array::Time32MillisecondArray::from_value(0, len),
        )),
        DataType::Time32(_) => None,
        DataType::Time64(TimeUnit::Microsecond) => Some(Arc::new(
            arrow_array::Time64MicrosecondArray::from_value(0, len),
        )),
        DataType::Time64(TimeUnit::Nanosecond) => Some(Arc::new(
            arrow_array::Time64NanosecondArray::from_value(0, len),
        )),
        DataType::Time64(_) => None,
        DataType::Timestamp(unit, tz) => {
            let arr: ArrowArrayRef = match unit {
                TimeUnit::Second => Arc::new(
                    arrow_array::TimestampSecondArray::from_value(0, len)
                        .with_timezone_opt(tz.clone()),
                ),
                TimeUnit::Millisecond => Arc::new(
                    arrow_array::TimestampMillisecondArray::from_value(0, len)
                        .with_timezone_opt(tz.clone()),
                ),
                TimeUnit::Microsecond => Arc::new(
                    arrow_array::TimestampMicrosecondArray::from_value(0, len)
                        .with_timezone_opt(tz.clone()),
                ),
                TimeUnit::Nanosecond => Arc::new(
                    arrow_array::TimestampNanosecondArray::from_value(0, len)
                        .with_timezone_opt(tz.clone()),
                ),
            };
            Some(arr)
        }
        DataType::Duration(unit) => {
            let arr: ArrowArrayRef = match unit {
                TimeUnit::Second => Arc::new(arrow_array::DurationSecondArray::from_value(0, len)),
                TimeUnit::Millisecond => {
                    Arc::new(arrow_array::DurationMillisecondArray::from_value(0, len))
                }
                TimeUnit::Microsecond => {
                    Arc::new(arrow_array::DurationMicrosecondArray::from_value(0, len))
                }
                TimeUnit::Nanosecond => {
                    Arc::new(arrow_array::DurationNanosecondArray::from_value(0, len))
                }
            };
            Some(arr)
        }
        DataType::Interval(unit) => {
            let arr: ArrowArrayRef = match unit {
                IntervalUnit::YearMonth => {
                    Arc::new(arrow_array::IntervalYearMonthArray::from_value(0, len))
                }
                IntervalUnit::DayTime => Arc::new(arrow_array::IntervalDayTimeArray::from_value(
                    Default::default(),
                    len,
                )),
                IntervalUnit::MonthDayNano => Arc::new(
                    arrow_array::IntervalMonthDayNanoArray::from_value(Default::default(), len),
                ),
            };
            Some(arr)
        }
        DataType::Decimal32(p, s) => arrow_array::Decimal32Array::from_value(0, len)
            .with_precision_and_scale(*p, *s)
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef),
        DataType::Decimal64(p, s) => arrow_array::Decimal64Array::from_value(0, len)
            .with_precision_and_scale(*p, *s)
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef),
        DataType::Decimal128(p, s) => arrow_array::Decimal128Array::from_value(0, len)
            .with_precision_and_scale(*p, *s)
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef),
        DataType::Decimal256(p, s) => {
            arrow_array::Decimal256Array::from_value(Default::default(), len)
                .with_precision_and_scale(*p, *s)
                .ok()
                .map(|a| Arc::new(a) as ArrowArrayRef)
        }
        DataType::Utf8 => Some(Arc::new(arrow_array::StringArray::from_iter_values(
            std::iter::repeat_n("", len),
        ))),
        DataType::LargeUtf8 => Some(Arc::new(arrow_array::LargeStringArray::from_iter_values(
            std::iter::repeat_n("", len),
        ))),
        DataType::Utf8View => Some(Arc::new(arrow_array::StringViewArray::from(vec![""; len]))),
        DataType::Binary => Some(Arc::new(arrow_array::BinaryArray::from_iter_values(
            std::iter::repeat_n(b"".as_slice(), len),
        ))),
        DataType::LargeBinary => Some(Arc::new(arrow_array::LargeBinaryArray::from_iter_values(
            std::iter::repeat_n(b"".as_slice(), len),
        ))),
        DataType::BinaryView => Some(Arc::new(arrow_array::BinaryViewArray::from(vec![
            b"".as_slice();
            len
        ]))),
        DataType::FixedSizeBinary(w) => {
            let width = usize::try_from(*w).ok()?;
            arrow_array::FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                std::iter::repeat_n(Some(vec![0_u8; width]), len),
                *w,
            )
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef)
        }
        DataType::List(elem) => Some(Arc::new(arrow_array::ListArray::new(
            Arc::clone(elem),
            OffsetBuffer::new_zeroed(len),
            arrow_array::new_empty_array(elem.data_type()),
            None,
        ))),
        DataType::LargeList(elem) => Some(Arc::new(arrow_array::LargeListArray::new(
            Arc::clone(elem),
            OffsetBuffer::new_zeroed(len),
            arrow_array::new_empty_array(elem.data_type()),
            None,
        ))),
        DataType::ListView(elem) => Some(Arc::new(arrow_array::ListViewArray::new(
            Arc::clone(elem),
            ScalarBuffer::from(vec![0_i32; len]),
            ScalarBuffer::from(vec![0_i32; len]),
            arrow_array::new_empty_array(elem.data_type()),
            None,
        ))),
        DataType::LargeListView(elem) => Some(Arc::new(arrow_array::LargeListViewArray::new(
            Arc::clone(elem),
            ScalarBuffer::from(vec![0_i64; len]),
            ScalarBuffer::from(vec![0_i64; len]),
            arrow_array::new_empty_array(elem.data_type()),
            None,
        ))),
        DataType::FixedSizeList(elem, size) => {
            if *size <= 0 {
                return None;
            }
            let sz = usize::try_from(*size).ok()?;
            let elem_len = len.checked_mul(sz)?;
            let values = try_placeholder_pruned_field_array(elem.as_ref(), elem_len).ok()?;
            arrow_array::FixedSizeListArray::try_new(Arc::clone(elem), *size, values, None)
                .ok()
                .map(|a| Arc::new(a) as ArrowArrayRef)
        }
        DataType::Map(entries_field, keys_sorted) => {
            let DataType::Struct(entry_subfields) = entries_field.data_type() else {
                return None;
            };
            let empty_cols: Vec<ArrowArrayRef> = entry_subfields
                .iter()
                .map(|sf| arrow_array::new_empty_array(sf.data_type()))
                .collect();
            let entries_arr = if entry_subfields.is_empty() {
                ArrowStructArray::new_empty_fields(0, None)
            } else {
                ArrowStructArray::try_new(entry_subfields.clone(), empty_cols, None).ok()?
            };
            arrow_array::MapArray::try_new(
                Arc::clone(entries_field),
                OffsetBuffer::new_zeroed(len),
                entries_arr,
                None,
                *keys_sorted,
            )
            .ok()
            .map(|a| Arc::new(a) as ArrowArrayRef)
        }
        DataType::Dictionary(key_dt, val_dt) => {
            let values = try_dummy_non_null_array(val_dt.as_ref(), 1)?;
            let arr: ArrowArrayRef = match key_dt.as_ref() {
                DataType::Int8 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::Int8Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::Int16 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::Int16Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::Int32 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::Int32Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::Int64 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::Int64Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::UInt8 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::UInt8Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::UInt16 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::UInt16Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::UInt32 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::UInt32Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                DataType::UInt64 => Arc::new(
                    arrow_array::DictionaryArray::try_new(
                        arrow_array::UInt64Array::from_value(0, len),
                        values,
                    )
                    .ok()?,
                ),
                _ => return None,
            };
            Some(arr)
        }
        DataType::Struct(subfields) => {
            if subfields.is_empty() {
                return Some(Arc::new(ArrowStructArray::new_empty_fields(len, None)));
            }
            let mut children = Vec::with_capacity(subfields.len());
            for sf in subfields {
                children.push(try_placeholder_pruned_field_array(sf.as_ref(), len).ok()?);
            }
            ArrowStructArray::try_new(subfields.clone(), children, None)
                .ok()
                .map(|s| Arc::new(s) as ArrowArrayRef)
        }
        _ => None,
    }
}

pub(crate) fn build_plan_properties(schema: &SchemaRef, partitions: usize) -> PlanProperties {
    build_plan_properties_with_ordering(schema, partitions, None)
}

pub(super) fn build_plan_properties_with_ordering(
    schema: &SchemaRef,
    partitions: usize,
    ordering: Option<&LexOrdering>,
) -> PlanProperties {
    let p = partitions.max(1);
    let eq = match ordering {
        Some(lex) if p == 1 => {
            EquivalenceProperties::new_with_orderings(Arc::clone(schema), [lex.clone()])
        }
        _ => EquivalenceProperties::new(Arc::clone(schema)),
    };
    PlanProperties::new(
        eq,
        Partitioning::UnknownPartitioning(p),
        EmissionType::Incremental,
        Boundedness::Bounded,
    )
}
