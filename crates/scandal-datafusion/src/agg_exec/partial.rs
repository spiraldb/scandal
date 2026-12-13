//! Forward one partial at a time. DataFusion's final aggregate owns the cross-batch union.

use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::BaselineMetrics;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use scandal_tokio::ScanArrayStream;
use vortex_array::{ArrayRef, ExecutionCtx};

use super::{ScandalAggExpr, SharedAggScanState, output_agg_batch};
use crate::exec::execution::Partition;
use crate::provider::vortex_to_df_err;

pub(super) const MAX_INPUT_ROWS: NonZeroUsize = NonZeroUsize::new(8_192).unwrap();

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

struct Partials {
    // Return the worker before retiring its ticket.
    active: Option<(ScanArrayStream, ExecutionCtx)>,
    ticket: Partition<SharedAggScanState>,
    aggs: Arc<[ScandalAggExpr]>,
    schema: SchemaRef,
    baseline: BaselineMetrics,
}

impl Partials {
    async fn next_batch(&mut self) -> DFResult<Option<RecordBatch>> {
        self.ticket.check()?;
        let (arrays, ctx) = if let Some(active) = &mut self.active {
            active
        } else {
            let shared = self.ticket.start().await?;
            let scan = shared.participant.scan();
            let dtype = scan.partial_output_dtype().ok_or_else(|| {
                DataFusionError::Internal("Missing aggregate partial dtype".into())
            })?;
            // Opening is shared. Only a worker can own unreturned partials.
            self.ticket.require_completion();
            let arrays =
                ScanArrayStream::new(Arc::clone(scan), Arc::clone(&shared.io.pump), dtype.clone());
            self.active
                .insert((arrays, ExecutionCtx::new(scan.session().clone())))
        };
        let next = arrays.next().await;
        self.ticket.check()?;
        let Some(item) = next else {
            self.ticket.complete();
            self.baseline.done();
            return Ok(None);
        };
        let array = item.map_err(vortex_to_df_err)?;
        let batch = convert(array, ctx, &self.aggs, &self.schema)?;
        self.ticket.check()?;
        self.baseline.record_output(batch.num_rows());
        Ok(Some(batch))
    }
}

fn convert(
    array: ArrayRef,
    ctx: &mut ExecutionCtx,
    aggs: &[ScandalAggExpr],
    schema: &SchemaRef,
) -> DFResult<RecordBatch> {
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
        .filter(|fields| fields.len() == aggs.len())
        .ok_or_else(|| DataFusionError::Internal("Invalid aggregate partial slots".into()))?;
    output_agg_batch(aggs, values.map(Some), schema)
}

pub(super) fn stream(
    ticket: Option<Partition<SharedAggScanState>>,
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
