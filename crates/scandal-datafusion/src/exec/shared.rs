//! The row, projection, grouped aggregate, scalar aggregate and UNNEST modes differ
//! in how they open a scan and convert a batch. They share worker and execution lifetimes.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use arrow_select::coalesce::BatchCoalescer;
use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::coop::cooperative;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, SplitMetrics,
};
use datafusion::physical_plan::stream::{BatchSplitStream, RecordBatchStreamAdapter};
use futures::{Stream, TryStreamExt, stream};
use parking_lot::Mutex;
use scandal::host::HostScanTelemetry;
use scandal::operator::scan::{Scan, ScanLease, ScanOrder, ScanResourceSnapshot};
use scandal_tokio::{IoPumpMetrics, ScanArrayStream};

use super::arrow_stream::{ExportTarget, RowExport, ScandalArrowStream};
use super::execution::{Execution, Partition, RunState};
use crate::provider::TableIo;

/// Shared `physical_gets` / `bytes_read` metric recorder used across `ScandalExec`,
/// `ScandalSortedProbeExec`, and `ScandalProbeHydrateExec`.
#[derive(Debug)]
pub(crate) struct IoMetricsRecorder {
    physical_gets: AtomicU64,
    bytes_read: AtomicU64,
    m_gets: Count,
    m_bytes: Count,
}

impl IoMetricsRecorder {
    pub(crate) fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            physical_gets: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            m_gets: MetricBuilder::new(metrics).global_counter("physical_gets"),
            m_bytes: MetricBuilder::new(metrics).global_counter("bytes_read"),
        }
    }

    /// Adds an interval delta (`gets`, `bytes`) to atomic totals and DataFusion counters.
    pub(crate) fn record_delta(&self, gets: u64, bytes: u64) {
        if gets > 0 {
            self.physical_gets.fetch_add(gets, Ordering::AcqRel);
            self.m_gets.add(usize::try_from(gets).unwrap_or(usize::MAX));
        }
        if bytes > 0 {
            self.bytes_read.fetch_add(bytes, Ordering::AcqRel);
            self.m_bytes
                .add(usize::try_from(bytes).unwrap_or(usize::MAX));
        }
    }

    /// Publishes cumulative pump totals monotonically across concurrent partitions.
    #[cfg(feature = "probe")]
    pub(crate) fn record_cumulative(&self, pump: IoPumpMetrics) {
        let publish = |peak: &AtomicU64, counter: &Count, observed: u64| {
            let prev = peak.fetch_max(observed, Ordering::AcqRel);
            let delta = observed.saturating_sub(prev);
            if delta > 0 {
                counter.add(usize::try_from(delta).unwrap_or(usize::MAX));
            }
        };
        publish(&self.physical_gets, &self.m_gets, pump.physical_gets);
        publish(&self.bytes_read, &self.m_bytes, pump.bytes_read);
    }

    pub(crate) fn snapshot(&self) -> (u64, u64) {
        (
            self.physical_gets.load(Ordering::Acquire),
            self.bytes_read.load(Ordering::Acquire),
        )
    }
}

#[derive(Clone, Debug, Default)]
pub struct ScandalExecTelemetry {
    /// Aggregated static/dynamic zone pruning, metadata aggregate folding, and emitted-row counters.
    pub scan: HostScanTelemetry,
    /// Pump traffic during execution, including concurrent users of a shared
    /// runtime. Peak lag and concurrency are lifetime gauges of that pump.
    pub pump: IoPumpMetrics,
}

struct Metrics {
    static_zones_pruned: Count,
    dynamic_zones_pruned: Count,
    aggregate_zones_pruned: Count,
    nodes_answered_from_metadata: Count,
    zones_answered_from_metadata: Count,
    zones_with_residual_rows: Count,
    rows_emitted: Count,
    cancelled_early: Gauge,
    io: IoMetricsRecorder,
    pump_wakes: Count,
    wake_to_dispatch_ns_sum: Count,
    wake_to_dispatch_ns_max: Gauge,
    max_in_flight: Gauge,
    kv_cache_hits: Count,
    kv_cache_misses: Count,
    last: Mutex<ScandalExecTelemetry>,
}

impl Metrics {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            static_zones_pruned: MetricBuilder::new(metrics).global_counter("static_zones_pruned"),
            dynamic_zones_pruned: MetricBuilder::new(metrics)
                .global_counter("dynamic_zones_pruned"),
            aggregate_zones_pruned: MetricBuilder::new(metrics)
                .global_counter("aggregate_zones_pruned"),
            nodes_answered_from_metadata: MetricBuilder::new(metrics)
                .global_counter("nodes_answered_from_metadata"),
            zones_answered_from_metadata: MetricBuilder::new(metrics)
                .global_counter("zones_answered_from_metadata"),
            zones_with_residual_rows: MetricBuilder::new(metrics)
                .global_counter("zones_with_residual_rows"),
            rows_emitted: MetricBuilder::new(metrics).global_counter("rows_emitted"),
            cancelled_early: MetricBuilder::new(metrics).gauge("cancelled_early", 0),
            io: IoMetricsRecorder::new(metrics),
            pump_wakes: MetricBuilder::new(metrics).global_counter("pump_wakes"),
            wake_to_dispatch_ns_sum: MetricBuilder::new(metrics)
                .global_counter("wake_to_dispatch_ns_sum"),
            wake_to_dispatch_ns_max: MetricBuilder::new(metrics)
                .gauge("wake_to_dispatch_ns_max", 0),
            max_in_flight: MetricBuilder::new(metrics).gauge("max_in_flight", 0),
            kv_cache_hits: MetricBuilder::new(metrics).global_counter("kv_cache_hits"),
            kv_cache_misses: MetricBuilder::new(metrics).global_counter("kv_cache_misses"),
            last: Mutex::default(),
        }
    }

    fn record(&self, prev: &ScandalExecTelemetry, next: &ScandalExecTelemetry) {
        let add = |counter: &Count, old: u64, new: u64| {
            counter.add(usize::try_from(new.saturating_sub(old)).unwrap_or(usize::MAX));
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
            &self.aggregate_zones_pruned,
            prev.scan.aggregate_zones_pruned,
            next.scan.aggregate_zones_pruned,
        );
        add(
            &self.nodes_answered_from_metadata,
            prev.scan.nodes_answered_from_metadata,
            next.scan.nodes_answered_from_metadata,
        );
        add(
            &self.zones_answered_from_metadata,
            prev.scan.zones_answered_from_metadata,
            next.scan.zones_answered_from_metadata,
        );
        add(
            &self.zones_with_residual_rows,
            prev.scan.zones_with_residual_rows,
            next.scan.zones_with_residual_rows,
        );
        add(
            &self.rows_emitted,
            prev.scan.rows_emitted,
            next.scan.rows_emitted,
        );
        self.io.record_delta(
            next.pump
                .physical_gets
                .saturating_sub(prev.pump.physical_gets),
            next.pump.bytes_read.saturating_sub(prev.pump.bytes_read),
        );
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

    pub(crate) fn arrays_with_target_batch_rows(
        &self,
        target_batch_rows: usize,
    ) -> DFResult<ScanArrayStream> {
        self.arrays()
            .map(|stream| stream.with_target_batch_rows(target_batch_rows))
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

/// Grouped states and UNNEST require their own physical-to-logical
/// translation, while still supplying explicit Arrow target types (e.g.
/// `Utf8View`) to avoid per-batch casts after export.
pub(crate) struct ScanOutput {
    schema: SchemaRef,
    target: ExportTarget,
    batch_size: usize,
    coalesce_small_batches: bool,
}

impl ScanOutput {
    pub(crate) fn aligned(
        schema: SchemaRef,
        export_schema: SchemaRef,
        task: &TaskContext,
        coalesce_small_batches: bool,
    ) -> Self {
        Self {
            schema,
            target: ExportTarget::Aligned(export_schema),
            batch_size: task.session_config().batch_size(),
            coalesce_small_batches,
        }
    }

    pub(crate) fn rows(rows: Arc<RowExport>, task: &TaskContext) -> Self {
        Self {
            schema: Arc::clone(rows.schema()),
            target: ExportTarget::Rows(rows),
            batch_size: task.session_config().batch_size(),
            coalesce_small_batches: true,
        }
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

    /// Claims a partition ticket backed by the shared `ActiveScan` metrics/telemetry lifecycle.
    pub(super) fn claim<F: Future<Output = DFResult<SharedScanState>> + Send + 'static>(
        &self,
        partition: usize,
        partition_count: usize,
        init: impl FnOnce() -> F,
    ) -> DFResult<Option<Partition<ActiveScan>>> {
        let counters = Arc::clone(&self.metrics);
        self.execution.claim(partition, partition_count, || {
            let init = init();
            async move {
                Ok(ActiveScan {
                    state: init.await?,
                    metrics: counters,
                    previous: Mutex::default(),
                })
            }
        })
    }

    pub(crate) fn execute<F: Future<Output = DFResult<SharedScanState>> + Send + 'static>(
        &self,
        partition: usize,
        partition_count: usize,
        metrics: &ExecutionPlanMetricsSet,
        output: ScanOutput,
        init: impl FnOnce() -> F,
        convert: impl FnMut(RecordBatch) -> DFResult<RecordBatch> + Send + Unpin + 'static,
    ) -> DFResult<SendableRecordBatchStream> {
        let ScanOutput {
            schema,
            target,
            batch_size,
            coalesce_small_batches,
        } = output;
        let ticket = self.claim(partition, partition_count, init)?;
        let Some(ticket) = ticket else {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                schema,
                stream::empty(),
            )));
        };
        let baseline = BaselineMetrics::new(metrics, partition);
        let output = Arc::clone(&schema);
        let split_baseline = baseline.clone();
        let open = async move {
            let run = ticket.start().await?;
            let scan = run.state.scan();
            // Never concatenate batches into a ChunkedArray before Arrow export:
            // natural chunks export once without extra copies, and LIMIT / ordered /
            // external-feedback (e.g. TopK) scans keep 1-row immediate delivery latency.
            // HashJoin dynamic filters are one-shot (published before probe reads)
            // and do not feed back into the build side, so coalescing stays active.
            let arrays = run.state.arrays_with_target_batch_rows(1)?;
            let budget_cap = run
                .state
                .io
                .scheduler()
                .budget()
                .map(|budget| budget.capacity_bytes());
            let per_partition_cap = budget_cap.map(|cap| cap / partition_count.max(1));
            let immediate = scan.order_mode() != ScanOrder::Unordered
                || scan.requested_limit().is_some()
                || (scan.has_subtree_ranking() && scan.has_dynamic_filters())
                || per_partition_cap.is_some_and(|cap| cap < 256 * 1024)
                || batch_size <= 1;
            let max_buffered_bytes =
                per_partition_cap.map(|cap| (cap / 8).clamp(64 * 1024, 8 * 1024 * 1024));
            let coalescer = (coalesce_small_batches && !immediate && !schema.fields().is_empty())
                .then(|| BatchCoalescer::new(Arc::clone(&schema), batch_size));
            let inner = ScandalArrowStream::from_worker(arrays, schema, target);
            Ok::<_, DataFusionError>(Converted {
                active: Some((inner, ticket)),
                baseline,
                convert,
                coalescer,
                coalesce_threshold: batch_size / 2,
                buffered_bytes: 0,
                max_buffered_bytes,
                wake_probe: None,
                draining_eof: false,
            })
        };
        // Output size is independent of physical morsels. Changing the
        // latter can fragment an indexed row group and defeat pruning.
        let batches =
            RecordBatchStreamAdapter::new(Arc::clone(&output), stream::once(open).try_flatten());
        let split = BatchSplitStream::new(
            Box::pin(batches),
            batch_size,
            SplitMetrics::new(metrics, partition),
        );
        Ok(Box::pin(cooperative(RecordBatchStreamAdapter::new(
            output,
            split.inspect_ok(move |batch| {
                split_baseline.output_rows().add(batch.num_rows());
            }),
        ))))
    }
}

struct WakeProbe {
    woken: AtomicBool,
    inner: Waker,
}

impl Wake for WakeProbe {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.inner.wake_by_ref();
    }
}

struct Converted<F> {
    // Return the worker's pending work before releasing its partition claim.
    active: Option<(ScandalArrowStream, Partition<ActiveScan>)>,
    baseline: BaselineMetrics,
    convert: F,
    // Post-export coalescer for tiny filtered batches (< batch_size / 2) on
    // unordered, unlimited, non-feedback scans. Larger batches bypass it with
    // zero copy so BatchSplitStream slices them directly.
    coalescer: Option<BatchCoalescer>,
    coalesce_threshold: usize,
    buffered_bytes: usize,
    max_buffered_bytes: Option<usize>,
    wake_probe: Option<(Arc<WakeProbe>, Waker)>,
    draining_eof: bool,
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
            if let Some(coalescer) = &mut this.coalescer
                && let Some(ready) = coalescer.next_completed_batch()
            {
                if coalescer.get_buffered_rows() == 0 {
                    this.buffered_bytes = 0;
                }
                ticket.delivered_batch();
                return Poll::Ready(Some(Ok(ready)));
            }
            if this.draining_eof {
                ticket.complete();
                break ticket.check().err().map(Err);
            }
            let has_buffered = this
                .coalescer
                .as_ref()
                .is_some_and(|c| c.get_buffered_rows() > 0);
            let next = if has_buffered {
                let (probe, waker) = match &mut this.wake_probe {
                    Some(cached) if cached.0.inner.will_wake(cx.waker()) => (&cached.0, &cached.1),
                    slot => {
                        let probe = Arc::new(WakeProbe {
                            woken: AtomicBool::new(false),
                            inner: cx.waker().clone(),
                        });
                        let waker = Waker::from(Arc::clone(&probe));
                        let cached = slot.insert((probe, waker));
                        (&cached.0, &cached.1)
                    }
                };
                probe.woken.store(false, Ordering::Release);
                let mut probe_cx = Context::from_waker(waker);
                match Pin::new(&mut *inner).poll_next(&mut probe_cx) {
                    Poll::Pending => {
                        // A cooperative yield self-wakes synchronously: keep
                        // coalescing across the yield. Only flush when parked
                        // on pending I/O so ready rows never stall behind a
                        // blocked file.
                        if !probe.woken.load(Ordering::Acquire)
                            && let Some(coalescer) = &mut this.coalescer
                            && coalescer.get_buffered_rows() > 0
                        {
                            if let Err(error) = coalescer.finish_buffered_batch() {
                                break Some(Err(ticket.fail(DataFusionError::from(error))));
                            }
                            this.buffered_bytes = 0;
                            continue;
                        }
                        return Poll::Pending;
                    }
                    Poll::Ready(next) => next,
                }
            } else {
                match Pin::new(&mut *inner).poll_next(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(next) => next,
                }
            };
            let Some(batch) = next else {
                if let Some(coalescer) = &mut this.coalescer
                    && coalescer.get_buffered_rows() > 0
                {
                    if let Err(error) = coalescer.finish_buffered_batch() {
                        break Some(Err(ticket.fail(DataFusionError::from(error))));
                    }
                    this.buffered_bytes = 0;
                    this.draining_eof = true;
                    continue;
                }
                ticket.complete();
                break ticket.check().err().map(Err);
            };
            match batch.and_then(&mut this.convert) {
                Ok(batch) if batch.num_rows() == 0 => continue,
                Ok(batch) => {
                    if let Some(coalescer) = &mut this.coalescer
                        && batch.num_rows() < this.coalesce_threshold
                    {
                        let batch_bytes = if this.max_buffered_bytes.is_some() {
                            batch.get_array_memory_size()
                        } else {
                            0
                        };
                        if let Err(error) = coalescer.push_batch(batch) {
                            break Some(Err(ticket.fail(DataFusionError::from(error))));
                        }
                        if let Some(cap) = this.max_buffered_bytes {
                            if coalescer.get_buffered_rows() == 0 {
                                this.buffered_bytes = 0;
                            } else {
                                this.buffered_bytes =
                                    this.buffered_bytes.saturating_add(batch_bytes);
                                if this.buffered_bytes >= cap {
                                    if let Err(error) = coalescer.finish_buffered_batch() {
                                        break Some(Err(ticket.fail(DataFusionError::from(error))));
                                    }
                                    this.buffered_bytes = 0;
                                }
                            }
                        }
                        continue;
                    }
                    ticket.delivered_batch();
                    return Poll::Ready(Some(Ok(batch)));
                }
                Err(error) => break Some(Err(ticket.fail(error))),
            }
        };
        this.coalescer = None;
        this.wake_probe = None;
        this.active = None;
        this.baseline.done();
        Poll::Ready(result)
    }
}
