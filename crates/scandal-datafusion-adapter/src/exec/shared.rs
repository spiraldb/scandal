//! The row, grouped aggregate and UNNEST adapters differ in how they open a
//! scan and convert a batch. They share worker and execution lifetimes.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use arrow_array::RecordBatch;
use arrow_schema::{Field as ArrowField, SchemaRef};
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::SendableRecordBatchStream;
use std::time::Duration;

use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, Time,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::{Stream, TryStreamExt, stream};
use parking_lot::Mutex;
use scandal::host::HostScanTelemetry;
use scandal::operator::scan::{Scan, ScanLease, ScanResourceSnapshot};
use scandal_tokio::{IoPumpMetrics, ScanArrayStream};
use vortex_array::ExecutionCtx;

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
    static_zones_pruned: Count,
    dynamic_zones_pruned: Count,
    rows_emitted: Count,
    cancelled_early: Gauge,
    logical_bytes_requested: Count,
    physical_bytes_read: Count,
    coalesced_waste_bytes: Count,
    physical_read_count: Count,
    kv_cache_hits: Count,
    kv_cache_misses: Count,
    rows_scanned: Count,
    rows_pruned_zones: Count,
    rows_pruned_bloom: Count,
    rows_pruned_deletes: Count,
    rows_pruned_filters: Count,
    bloom_probes: Count,
    bloom_prunes: Count,
    filter_time: Time,
    decode_time: Time,
    project_time: Time,
    physical_gets: Count,
    bytes_read: Count,
    pump_wakes: Count,
    wake_to_dispatch_ns_sum: Count,
    wake_to_dispatch_ns_max: Gauge,
    max_in_flight: Gauge,
    last: Mutex<ScandalExecTelemetry>,
}

impl Metrics {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            static_zones_pruned: MetricBuilder::new(metrics).global_counter("static_zones_pruned"),
            dynamic_zones_pruned: MetricBuilder::new(metrics)
                .global_counter("dynamic_zones_pruned"),
            rows_emitted: MetricBuilder::new(metrics).global_counter("rows_emitted"),
            cancelled_early: MetricBuilder::new(metrics).gauge("cancelled_early", 0),
            logical_bytes_requested: MetricBuilder::new(metrics)
                .global_counter("logical_bytes_requested"),
            physical_bytes_read: MetricBuilder::new(metrics).global_counter("physical_bytes_read"),
            coalesced_waste_bytes: MetricBuilder::new(metrics)
                .global_counter("coalesced_waste_bytes"),
            physical_read_count: MetricBuilder::new(metrics).global_counter("physical_read_count"),
            kv_cache_hits: MetricBuilder::new(metrics).global_counter("kv_cache_hits"),
            kv_cache_misses: MetricBuilder::new(metrics).global_counter("kv_cache_misses"),
            rows_scanned: MetricBuilder::new(metrics).global_counter("rows_scanned"),
            rows_pruned_zones: MetricBuilder::new(metrics).global_counter("rows_pruned_zones"),
            rows_pruned_bloom: MetricBuilder::new(metrics).global_counter("rows_pruned_bloom"),
            rows_pruned_deletes: MetricBuilder::new(metrics).global_counter("rows_pruned_deletes"),
            rows_pruned_filters: MetricBuilder::new(metrics).global_counter("rows_pruned_filters"),
            bloom_probes: MetricBuilder::new(metrics).global_counter("bloom_probes"),
            bloom_prunes: MetricBuilder::new(metrics).global_counter("bloom_prunes"),
            filter_time: MetricBuilder::new(metrics).subset_time("filter_time", 0),
            decode_time: MetricBuilder::new(metrics).subset_time("decode_time", 0),
            project_time: MetricBuilder::new(metrics).subset_time("project_time", 0),
            physical_gets: MetricBuilder::new(metrics).global_counter("physical_gets"),
            bytes_read: MetricBuilder::new(metrics).global_counter("bytes_read"),
            pump_wakes: MetricBuilder::new(metrics).global_counter("pump_wakes"),
            wake_to_dispatch_ns_sum: MetricBuilder::new(metrics)
                .global_counter("wake_to_dispatch_ns_sum"),
            wake_to_dispatch_ns_max: MetricBuilder::new(metrics)
                .gauge("wake_to_dispatch_ns_max", 0),
            max_in_flight: MetricBuilder::new(metrics).gauge("max_in_flight", 0),
            last: Mutex::default(),
        }
    }

    fn record(&self, prev: &ScandalExecTelemetry, next: &ScandalExecTelemetry) {
        let add = |counter: &Count, old: u64, new: u64| {
            counter.add(usize::try_from(new.saturating_sub(old)).unwrap_or(usize::MAX));
        };
        let add_time = |timer: &Time, old: u64, new: u64| {
            let delta = new.saturating_sub(old);
            if delta != 0 {
                timer.add_duration(Duration::from_nanos(delta));
            }
        };
        add(
            &self.static_zones_pruned,
            prev.scan.static_zones_pruned,
            next.scan.static_zones_pruned,
        );
        add(
            &self.dynamic_zones_pruned,
            prev.scan.dynamic_zones_pruned,
            next.scan.dynamic_zones_pruned,
        );
        add(
            &self.rows_emitted,
            prev.scan.rows_emitted,
            next.scan.rows_emitted,
        );
        add(
            &self.logical_bytes_requested,
            prev.scan.logical_bytes_requested,
            next.scan.logical_bytes_requested,
        );
        add(
            &self.physical_bytes_read,
            prev.scan.physical_bytes_read,
            next.scan.physical_bytes_read,
        );
        add(
            &self.coalesced_waste_bytes,
            prev.scan.coalesced_waste_bytes,
            next.scan.coalesced_waste_bytes,
        );
        add(
            &self.physical_read_count,
            prev.scan.physical_read_count,
            next.scan.physical_read_count,
        );
        add(
            &self.kv_cache_hits,
            prev.scan.kv_cache_hits,
            next.scan.kv_cache_hits,
        );
        add(
            &self.kv_cache_misses,
            prev.scan.kv_cache_misses,
            next.scan.kv_cache_misses,
        );
        add(
            &self.rows_scanned,
            prev.scan.rows_scanned,
            next.scan.rows_scanned,
        );
        add(
            &self.rows_pruned_zones,
            prev.scan.rows_pruned_zones,
            next.scan.rows_pruned_zones,
        );
        add(
            &self.rows_pruned_bloom,
            prev.scan.rows_pruned_bloom,
            next.scan.rows_pruned_bloom,
        );
        add(
            &self.rows_pruned_deletes,
            prev.scan.rows_pruned_deletes,
            next.scan.rows_pruned_deletes,
        );
        add(
            &self.rows_pruned_filters,
            prev.scan.rows_pruned_filters,
            next.scan.rows_pruned_filters,
        );
        add(
            &self.bloom_probes,
            prev.scan.bloom_probes,
            next.scan.bloom_probes,
        );
        add(
            &self.bloom_prunes,
            prev.scan.bloom_prunes,
            next.scan.bloom_prunes,
        );
        add_time(&self.filter_time, prev.scan.filter_ns, next.scan.filter_ns);
        add_time(&self.decode_time, prev.scan.decode_ns, next.scan.decode_ns);
        add_time(
            &self.project_time,
            prev.scan.project_ns,
            next.scan.project_ns,
        );
        add(
            &self.physical_gets,
            prev.pump.physical_gets,
            next.pump.physical_gets,
        );
        add(&self.bytes_read, prev.pump.bytes_read, next.pump.bytes_read);
        self.cancelled_early
            .set(usize::from(next.scan.cancelled_early));
        add(&self.pump_wakes, prev.pump.pump_wakes, next.pump.pump_wakes);
        add(
            &self.wake_to_dispatch_ns_sum,
            prev.pump.wake_to_dispatch_ns_sum,
            next.pump.wake_to_dispatch_ns_sum,
        );
        self.wake_to_dispatch_ns_max
            .set(usize::try_from(next.pump.wake_to_dispatch_ns_max).unwrap_or(usize::MAX));
        self.max_in_flight.set(next.pump.max_in_flight_reads);
    }
}

pub(crate) struct SharedScanState {
    // Keep the run resumable across poll gaps and release interests before routes.
    resume_lease: ScanLease,
    pub(crate) io: TableIo,
}

impl SharedScanState {
    pub(crate) fn scan(&self) -> &Arc<Scan> {
        self.resume_lease.scan()
    }

    pub(crate) fn arrays(&self) -> DFResult<ScanArrayStream> {
        ScanArrayStream::try_new(Arc::clone(self.scan()), Arc::clone(&self.io.pump))
            .map_err(crate::provider::vortex_to_df_err)
    }

    pub(crate) fn new(scan: Arc<Scan>, io: TableIo) -> Self {
        Self {
            resume_lease: scan.acquire_lease(),
            io,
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
            scan: self.scan().telemetry(),
            pump: self.state.io.metrics(),
        };
        self.metrics.record(&previous, &next);
        *previous = next.clone();
        next
    }
}

impl RunState for ActiveScan {
    fn scan(&self) -> &Scan {
        self.state.scan()
    }

    fn finish(&self) {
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

    pub(super) fn resource_snapshot(&self) -> Option<ScanResourceSnapshot> {
        Some(self.execution.current()?.scan().resource_snapshot())
    }

    pub(crate) fn telemetry(&self) -> ScandalExecTelemetry {
        self.execution
            .current()
            .map_or_else(|| self.metrics.last.lock().clone(), |run| run.snapshot())
    }

    #[expect(clippy::too_many_arguments)]
    pub(crate) fn execute<F: Future<Output = DFResult<SharedScanState>> + Send + 'static>(
        &self,
        partition: usize,
        partition_count: usize,
        metrics: &ExecutionPlanMetricsSet,
        schema: SchemaRef,
        col_perm: Option<Vec<usize>>,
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
        let target_struct_field = (col_perm.is_none() && !schema.fields().is_empty())
            .then(|| Arc::new(ArrowField::new_struct("", schema.fields().clone(), false)));
        let open = async move {
            let run = ticket.start().await?;
            let ctx = ExecutionCtx::new(run.scan().session().clone());
            let arrays = run.state.arrays()?;
            let mut inner = ScandalArrowStream::new(arrays, schema, ctx);
            if let Some(field) = target_struct_field {
                inner = inner.with_target_struct_field(field);
            }
            if let Some(perm) = col_perm {
                inner = inner.with_col_perm(perm);
            }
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
