//! Forward one partial at a time. A worker only retains the current physical
//! group's stream. DataFusion's final aggregate owns the cross-batch union.

use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::BaselineMetrics;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;
use scandal_tokio::ScanArrayStream;
use vortex_array::{ArrayRef, ExecutionCtx};

use super::{ScandalAggExpr, SharedAggScanState, map_agg_vortex_err, output_agg_batch};
use crate::exec::execution::Partition;

pub(super) const MAX_INPUT_ROWS: NonZeroUsize = NonZeroUsize::new(8_192).unwrap();

impl ScandalAggExpr {
    pub(crate) const fn requires_streaming_partial(&self) -> bool {
        matches!(self, Self::CountDistinct { .. })
    }

    /// Each companion must have a stable input and a single, order-independent
    /// state compatible with the existing count or extremum conversion.
    pub(crate) fn supports_streaming_partial(&self) -> bool {
        match self {
            Self::CountDistinct { .. } | Self::CountStar | Self::CountCol { .. } => true,
            Self::Min { data_type, .. } | Self::Max { data_type, .. } => data_type.is_integer(),
            _ => false,
        }
    }
}

struct Partials {
    ticket: Partition<SharedAggScanState>,
    aggs: Arc<[ScandalAggExpr]>,
    schema: SchemaRef,
    baseline: BaselineMetrics,
    group: usize,
    active: Option<(ScanArrayStream, ExecutionCtx)>,
}

impl Partials {
    async fn next_batch(&mut self) -> DFResult<Option<RecordBatch>> {
        loop {
            self.ticket.check()?;
            if let Some((arrays, ctx)) = &mut self.active {
                let next = arrays.next().await;
                self.ticket.check()?;
                if let Some(item) = next {
                    let array = item.map_err(map_agg_vortex_err)?;
                    let batch = convert(array, ctx, &self.aggs, &self.schema)?;
                    self.ticket.check()?;
                    self.baseline.record_output(batch.num_rows());
                    return Ok(Some(batch));
                }
                self.active = None;
                self.group += 1;
            }

            let shared = self.ticket.start().await?;
            let Some((scan, _)) = shared.scans.get(self.group) else {
                self.ticket.complete();
                self.baseline.done();
                return Ok(None);
            };
            let dtype = scan.partial_output_dtype().ok_or_else(|| {
                DataFusionError::Internal("Missing aggregate partial dtype".into())
            })?;
            // Opening is shared. Only a worker can own unreturned partials.
            self.ticket.require_completion();
            let arrays =
                ScanArrayStream::new(Arc::clone(scan), Arc::clone(&shared.io.pump), dtype.clone());
            self.active = Some((arrays, ExecutionCtx::new(scan.session().clone())));
        }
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
    let row = array.execute_scalar(0, ctx).map_err(map_agg_vortex_err)?;
    let states = row.as_struct_opt().ok_or_else(|| {
        DataFusionError::Internal("Expected a struct of aggregate partials".into())
    })?;
    let values = states
        .fields_iter()
        .filter(|fields| fields.len() == aggs.len())
        .ok_or_else(|| DataFusionError::Internal("Invalid aggregate partial slots".into()))?;
    output_agg_batch(aggs, &[values.collect()], schema)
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
        group: 0,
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
