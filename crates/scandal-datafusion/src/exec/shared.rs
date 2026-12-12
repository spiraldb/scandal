//! The row, grouped aggregate and UNNEST adapters differ in how they open a
//! scan and convert a batch. They share worker and execution lifetimes.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{Stream, TryStreamExt, stream};
use parking_lot::Mutex;
use scandal::host::HostScanTelemetry;
use scandal::io::IoScope;
use scandal::scan::{Scan, ScanAdmission};
use scandal_tokio::{IoPumpMetrics, ScanArrayStream, SharedScanLease, StreamLease};
use vortex_array::{ExecutionCtx, dtype::DType};

use super::arrow_stream::ScandalArrowStream;
use super::execution::{Execution, Partition, RunState};
use crate::provider::TableIo;

#[derive(Clone, Debug, Default)]
pub struct ScandalExecTelemetry {
    /// Aggregated static/dynamic zone pruning and emitted-row counters across workers.
    pub scan: HostScanTelemetry,
    /// Pump traffic during execution, including concurrent users of a shared
    /// runtime. Peak lag and concurrency are lifetime gauges of that pump.
    pub pump: IoPumpMetrics,
}

struct Metrics {
    zones_pruned_static: Count,
    zones_pruned_dynamic: Count,
    rows_emitted: Count,
    cancelled_early: Gauge,
    physical_gets: Count,
    bytes_read: Count,
    io_pump_wake_lag_us: Gauge,
    max_in_flight: Gauge,
    last: Mutex<ScandalExecTelemetry>,
}

impl Metrics {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            zones_pruned_static: MetricBuilder::new(metrics).global_counter("zones_pruned_static"),
            zones_pruned_dynamic: MetricBuilder::new(metrics)
                .global_counter("zones_pruned_dynamic"),
            rows_emitted: MetricBuilder::new(metrics).global_counter("rows_emitted"),
            cancelled_early: MetricBuilder::new(metrics).gauge("cancelled_early", 0),
            physical_gets: MetricBuilder::new(metrics).global_counter("physical_gets"),
            bytes_read: MetricBuilder::new(metrics).global_counter("bytes_read"),
            io_pump_wake_lag_us: MetricBuilder::new(metrics).gauge("io_pump_wake_lag_us", 0),
            max_in_flight: MetricBuilder::new(metrics).gauge("max_in_flight", 0),
            last: Mutex::default(),
        }
    }

    fn record(&self, prev: &ScandalExecTelemetry, next: &ScandalExecTelemetry) {
        let add = |counter: &Count, old: u64, new: u64| {
            counter.add(usize::try_from(new.saturating_sub(old)).unwrap_or(usize::MAX));
        };
        add(
            &self.zones_pruned_static,
            prev.scan.zones_pruned_static,
            next.scan.zones_pruned_static,
        );
        add(
            &self.zones_pruned_dynamic,
            prev.scan.zones_pruned_dynamic,
            next.scan.zones_pruned_dynamic,
        );
        add(
            &self.rows_emitted,
            prev.scan.rows_emitted,
            next.scan.rows_emitted,
        );
        add(
            &self.physical_gets,
            prev.pump.physical_gets,
            next.pump.physical_gets,
        );
        add(&self.bytes_read, prev.pump.bytes_read, next.pump.bytes_read);
        self.cancelled_early
            .set(usize::from(next.scan.cancelled_early));
        self.io_pump_wake_lag_us
            .set(usize::try_from(next.pump.max_wake_lag_us()).unwrap_or(usize::MAX));
        self.max_in_flight.set(next.pump.max_in_flight_reads);
    }
}

pub(crate) struct SharedScanState {
    pub(super) scan: Arc<Scan>,
    pub(super) announce_scope: Option<IoScope>,
    _lease: StreamLease,
    // Release routes only after cancelling interests and dropping the lease.
    io: TableIo,
}

impl SharedScanState {
    pub(crate) fn new(scan: Arc<Scan>, io: TableIo, announce_scope: Option<IoScope>) -> Self {
        // Keep the pump alive across a gap between the last polled worker
        // dropping and an already claimed sibling first being polled.
        let mut lease = SharedScanLease::new(Arc::clone(&scan))
            .with_pump(Arc::clone(&io.pump))
            .acquire();
        lease.mark_completed_cleanly();
        Self {
            scan,
            io,
            announce_scope,
            _lease: lease,
        }
    }
}

pub(super) struct ActiveScan {
    pub(super) state: SharedScanState,
    metrics: Arc<Metrics>,
    previous: Mutex<ScandalExecTelemetry>,
}

impl ActiveScan {
    fn snapshot(&self) -> ScandalExecTelemetry {
        let mut previous = self.previous.lock();
        let next = ScandalExecTelemetry {
            scan: self.state.scan.telemetry(),
            pump: self.state.io.metrics(),
        };
        self.metrics.record(&previous, &next);
        *previous = next.clone();
        next
    }
}

impl RunState for ActiveScan {
    fn is_exhausted(&self) -> bool {
        self.state.scan.is_exhausted()
    }

    fn cancel(&self) {
        self.state.scan.cancel();
    }

    fn finish(&self) {
        if let Some(scope) = &self.state.announce_scope {
            scope.clear();
        }
        *self.metrics.last.lock() = self.snapshot();
    }
}

#[derive(Clone)]
pub(crate) struct ScanStreams {
    pub(super) execution: Execution<ActiveScan>,
    metrics: Arc<Metrics>,
}

impl std::fmt::Debug for ScanStreams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanStreams").finish_non_exhaustive()
    }
}

impl ScanStreams {
    pub(crate) fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            execution: Execution::default(),
            metrics: Arc::new(Metrics::new(metrics)),
        }
    }

    pub(super) fn admission(&self) -> Option<ScanAdmission> {
        Some(self.execution.current()?.state.scan.admission())
    }

    pub(crate) fn telemetry(&self) -> ScandalExecTelemetry {
        self.execution
            .current()
            .map_or_else(|| self.metrics.last.lock().clone(), |run| run.snapshot())
    }

    pub(crate) fn execute<F: Future<Output = DFResult<SharedScanState>> + Send + 'static>(
        &self,
        partition: usize,
        partition_count: usize,
        metrics: &ExecutionPlanMetricsSet,
        schema: SchemaRef,
        init: impl FnOnce() -> F,
        convert: impl FnMut(RecordBatch) -> DFResult<RecordBatch> + Send + Unpin + 'static,
    ) -> DFResult<SendableRecordBatchStream> {
        let counters = Arc::clone(&self.metrics);
        let ticket = self.execution.claim(partition, partition_count, || {
            let init = init();
            async move {
                Ok(ActiveScan {
                    state: init.await?,
                    metrics: counters,
                    previous: Mutex::default(),
                })
            }
        })?;
        let Some(ticket) = ticket else {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                schema,
                stream::empty(),
            )));
        };
        let baseline = BaselineMetrics::new(metrics, partition);
        let output = Arc::clone(&schema);
        let open = async move {
            let run = ticket.start().await?;
            let scan = Arc::clone(&run.state.scan);
            let ctx = ExecutionCtx::new(scan.session().clone());
            let arrays = ScanArrayStream::new(scan, Arc::clone(&run.state.io.pump), DType::Null);
            let inner = ScandalArrowStream::new(arrays, schema, ctx);
            Ok::<_, DataFusionError>(Converted {
                active: Some((inner, ticket)),
                baseline,
                convert,
            })
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            output,
            stream::once(open).try_flatten(),
        )))
    }
}

struct Converted<F> {
    // Return the worker's pending work before releasing its partition claim.
    active: Option<(ScandalArrowStream, Partition<ActiveScan>)>,
    baseline: BaselineMetrics,
    convert: F,
}

impl<F: FnMut(RecordBatch) -> DFResult<RecordBatch> + Unpin> Stream for Converted<F> {
    type Item = DFResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some((inner, ticket)) = &mut this.active else {
            return Poll::Ready(None);
        };
        let result = loop {
            if let Err(error) = ticket.check() {
                break Some(Err(error));
            }
            let Some(batch) = ready!(Pin::new(&mut *inner).poll_next(cx)) else {
                ticket.complete();
                break ticket.check().err().map(Err);
            };
            match batch.and_then(&mut this.convert) {
                Ok(batch) if batch.num_rows() == 0 => continue,
                Ok(batch) => {
                    ticket.delivered_batch();
                    this.baseline.output_rows().add(batch.num_rows());
                    return Poll::Ready(Some(Ok(batch)));
                }
                Err(error) => break Some(Err(ticket.fail(error))),
            }
        };
        this.active = None;
        this.baseline.done();
        Poll::Ready(result)
    }
}
