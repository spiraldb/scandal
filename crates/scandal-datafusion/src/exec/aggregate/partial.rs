//! Forward cardinality-bounded partials to DataFusion's final aggregate for cross-batch union.

use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_array::{ArrayRef as ArrowArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::BaselineMetrics;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use rustc_hash::FxHashSet;
use scandal_tokio::ScanArrayStream;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};

use super::distinct::DistinctCount;
use super::{ScandalAggExpr, count_value, output_agg_batch, output_scalar};
use crate::exec::execution::Partition;
use crate::exec::shared::ActiveScan;
use crate::provider::vortex_to_df_err;

/// Maximum input rows per core `start_partials` window and cardinality flush threshold for
/// streamed `COUNT(DISTINCT)` partials (64K rows / 64K distinct keys per flush).
pub(super) const MAX_INPUT_ROWS: NonZeroUsize = NonZeroUsize::new(65_536).unwrap();

impl ScandalAggExpr {
    pub(crate) const fn requires_streaming_partial(&self) -> bool {
        matches!(self, Self::CountDistinct { .. })
    }

    /// Each companion must have a stable input and a single, order-independent
    /// state. Wrapping SUM already emits DataFusion's nullable integer state.
    pub(crate) fn supports_streaming_partial(&self) -> bool {
        match self {
            Self::CountDistinct { .. } | Self::CountStar | Self::CountCol { .. } => true,
            Self::Min { data_type, .. } | Self::Max { data_type, .. } => data_type.is_integer(),
            Self::Sum { data_type, .. } => matches!(data_type, DataType::Int64 | DataType::UInt64),
            _ => false,
        }
    }
}

enum SlotBuffer {
    Distinct(FxHashSet<i64>),
    Count(u64),
    Min(Option<Scalar>),
    Max(Option<Scalar>),
    SumI64(Option<i64>),
    SumU64(Option<u64>),
}

impl SlotBuffer {
    fn new(agg: &ScandalAggExpr) -> DFResult<Self> {
        match agg {
            ScandalAggExpr::CountDistinct { .. } => Ok(Self::Distinct(FxHashSet::default())),
            ScandalAggExpr::CountStar | ScandalAggExpr::CountCol { .. } => Ok(Self::Count(0)),
            ScandalAggExpr::Min { .. } => Ok(Self::Min(None)),
            ScandalAggExpr::Max { .. } => Ok(Self::Max(None)),
            ScandalAggExpr::Sum {
                data_type: DataType::Int64,
                ..
            } => Ok(Self::SumI64(None)),
            ScandalAggExpr::Sum {
                data_type: DataType::UInt64,
                ..
            } => Ok(Self::SumU64(None)),
            _ => Err(DataFusionError::Internal(
                "Unsupported streaming partial slot".into(),
            )),
        }
    }

    fn merge(&mut self, value: &Scalar) -> DFResult<()> {
        match self {
            Self::Distinct(set) => DistinctCount::extend_set(value, set).map_err(vortex_to_df_err),
            Self::Count(acc) => {
                let n = count_value(Some(value))?;
                *acc = acc
                    .checked_add(n)
                    .ok_or_else(|| DataFusionError::Execution("COUNT overflowed u64".into()))?;
                Ok(())
            }
            Self::Min(acc) => {
                if !value.is_null() {
                    match acc {
                        None => *acc = Some(value.clone()),
                        Some(cur) if value < cur => *cur = value.clone(),
                        Some(_) => {}
                    }
                }
                Ok(())
            }
            Self::Max(acc) => {
                if !value.is_null() {
                    match acc {
                        None => *acc = Some(value.clone()),
                        Some(cur) if value > cur => *cur = value.clone(),
                        Some(_) => {}
                    }
                }
                Ok(())
            }
            Self::SumI64(acc) => {
                if !value.is_null() {
                    let v = value
                        .as_primitive_opt()
                        .and_then(|p| p.as_::<i64>())
                        .ok_or_else(|| {
                            DataFusionError::Internal("Invalid Int64 SUM partial".into())
                        })?;
                    *acc = Some(acc.map_or(v, |cur| cur.wrapping_add(v)));
                }
                Ok(())
            }
            Self::SumU64(acc) => {
                if !value.is_null() {
                    let v = value
                        .as_primitive_opt()
                        .and_then(|p| p.as_::<u64>())
                        .ok_or_else(|| {
                            DataFusionError::Internal("Invalid UInt64 SUM partial".into())
                        })?;
                    *acc = Some(acc.map_or(v, |cur| cur.wrapping_add(v)));
                }
                Ok(())
            }
        }
    }

    fn distinct_len(&self) -> usize {
        match self {
            Self::Distinct(set) => set.len(),
            _ => 0,
        }
    }
}

struct PendingPartial {
    slots: Vec<SlotBuffer>,
}

impl PendingPartial {
    fn try_new(aggs: &[ScandalAggExpr]) -> DFResult<Self> {
        let slots = aggs
            .iter()
            .map(SlotBuffer::new)
            .collect::<DFResult<Vec<_>>>()?;
        Ok(Self { slots })
    }

    fn merge_row(&mut self, values: &[Scalar]) -> DFResult<()> {
        for (slot, value) in self.slots.iter_mut().zip(values) {
            slot.merge(value)?;
        }
        Ok(())
    }

    fn max_distinct_keys(&self) -> usize {
        self.slots
            .iter()
            .map(SlotBuffer::distinct_len)
            .max()
            .unwrap_or(0)
    }

    fn into_batch(self, ctx: &mut ExecutionCtx, schema: &SchemaRef) -> DFResult<RecordBatch> {
        let mut columns: Vec<ArrowArrayRef> = Vec::with_capacity(self.slots.len());
        for (idx, slot) in self.slots.into_iter().enumerate() {
            let target = schema
                .fields()
                .get(idx)
                .ok_or_else(|| DataFusionError::Internal("Missing aggregate output field".into()))?
                .data_type();
            let col: ArrowArrayRef = match slot {
                SlotBuffer::Distinct(set) => DistinctCount::arrow_state_from_set(&set, target)?,
                SlotBuffer::Count(n) => {
                    let count = i64::try_from(n)
                        .map_err(|_| DataFusionError::Execution("COUNT overflowed i64".into()))?;
                    Arc::new(Int64Array::from(vec![count]))
                }
                SlotBuffer::Min(scalar) | SlotBuffer::Max(scalar) => {
                    output_scalar(ctx, scalar.as_ref(), target)?.to_array_of_size(1)?
                }
                SlotBuffer::SumI64(v) => Arc::new(Int64Array::from(vec![v])),
                SlotBuffer::SumU64(v) => Arc::new(arrow_array::UInt64Array::from(vec![v])),
            };
            columns.push(col);
        }
        RecordBatch::try_new(Arc::clone(schema), columns).map_err(DataFusionError::from)
    }
}

struct Partials {
    // Return the worker before retiring its ticket.
    active: Option<ScanArrayStream>,
    ticket: Partition<ActiveScan>,
    aggs: Arc<[ScandalAggExpr]>,
    schema: SchemaRef,
    baseline: BaselineMetrics,
    pending: Option<PendingPartial>,
    eof: bool,
}

impl Partials {
    async fn next_batch(&mut self) -> DFResult<Option<RecordBatch>> {
        self.ticket.check()?;
        if self.eof {
            self.ticket.complete();
            self.baseline.done();
            return Ok(None);
        }
        if self.active.is_none() {
            let shared = self.ticket.start().await?;
            let arrays = shared.state.arrays()?;
            // Opening is shared. Only a worker can own unreturned partials.
            self.ticket.require_completion();
            self.active = Some(arrays);
        }
        let flush_threshold = MAX_INPUT_ROWS.get();
        let direct_emit_threshold = flush_threshold / 2;
        loop {
            let arrays = self
                .active
                .as_mut()
                .ok_or_else(|| DataFusionError::Internal("Missing active stream".into()))?;
            let next = arrays.next().await;
            self.ticket.check()?;
            let Some(item) = next else {
                self.eof = true;
                if let Some(pending) = self.pending.take() {
                    let batch = pending.into_batch(arrays.execution_ctx(), &self.schema)?;
                    self.ticket.check()?;
                    self.baseline.record_output(batch.num_rows());
                    return Ok(Some(batch));
                }
                self.ticket.complete();
                self.baseline.done();
                return Ok(None);
            };
            let array = item.map_err(vortex_to_df_err)?;
            let values = extract_row_scalars(array, arrays.execution_ctx(), self.aggs.len())?;

            // High-cardinality fast path: if nothing is buffered and this partial is already
            // large enough, emit directly via zero-copy Arrow conversion without re-hashing.
            if self.pending.is_none() {
                let mut max_keys = 0usize;
                for (agg, val) in self.aggs.iter().zip(&values) {
                    if matches!(agg, ScandalAggExpr::CountDistinct { .. }) {
                        max_keys =
                            max_keys.max(DistinctCount::key_count(val).map_err(vortex_to_df_err)?);
                    }
                }
                if max_keys >= direct_emit_threshold {
                    let batch = output_agg_batch(
                        arrays.execution_ctx(),
                        &self.aggs,
                        values.into_iter().map(Some),
                        &self.schema,
                    )?;
                    self.ticket.check()?;
                    self.baseline.record_output(batch.num_rows());
                    return Ok(Some(batch));
                }
            }

            // Low/medium-cardinality path: merge across morsels until distinct-key cardinality
            // reaches `MAX_INPUT_ROWS` (65,536), amortizing DataFusion Final merge overhead.
            let pending = match &mut self.pending {
                Some(p) => p,
                None => self.pending.insert(PendingPartial::try_new(&self.aggs)?),
            };
            pending.merge_row(&values)?;
            if pending.max_distinct_keys() >= flush_threshold {
                let pending = self
                    .pending
                    .take()
                    .ok_or_else(|| DataFusionError::Internal("Missing pending partial".into()))?;
                let batch = pending.into_batch(arrays.execution_ctx(), &self.schema)?;
                self.ticket.check()?;
                self.baseline.record_output(batch.num_rows());
                return Ok(Some(batch));
            }
        }
    }
}

pub fn extract_row_scalars(
    array: ArrayRef,
    ctx: &mut ExecutionCtx,
    expected_len: usize,
) -> DFResult<Vec<Scalar>> {
    if array.len() != 1 {
        return Err(DataFusionError::Internal(format!(
            "Expected one aggregate partial row, got {}",
            array.len()
        )));
    }
    let row = array.execute_scalar(0, ctx).map_err(vortex_to_df_err)?;
    let states = row.as_struct_opt().ok_or_else(|| {
        DataFusionError::Internal("Expected a struct of aggregate partials".into())
    })?;
    let values = states
        .fields_iter()
        .filter(|fields| fields.len() == expected_len)
        .ok_or_else(|| DataFusionError::Internal("Invalid aggregate partial slots".into()))?;
    Ok(values.collect())
}

pub(super) fn stream(
    ticket: Option<Partition<ActiveScan>>,
    aggs: Arc<[ScandalAggExpr]>,
    schema: SchemaRef,
    baseline: BaselineMetrics,
) -> SendableRecordBatchStream {
    let Some(ticket) = ticket else {
        // An exhausted scan has no more sets to union, even for a late partition.
        baseline.done();
        return Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::empty(),
        ));
    };
    let state = Partials {
        ticket,
        aggs,
        schema: Arc::clone(&schema),
        baseline,
        active: None,
        pending: None,
        eof: false,
    };
    let batches = futures::stream::try_unfold(state, |mut state| async move {
        match state.next_batch().await {
            Ok(Some(batch)) => Ok(Some((batch, state))),
            Ok(None) => Ok(None),
            Err(error) => Err(state.ticket.fail(error)),
        }
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, batches))
}
