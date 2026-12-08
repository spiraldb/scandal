//! DataFusion 56 [`ExecutionPlan`] (`ScandalExec`) sharing a single `Arc<Scan>` and
//! `Arc<SharedIoPump>` across all `P` DataFusion output partitions.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder,
};
use parking_lot::Mutex;
use scandal::host::{
    HostScanTelemetry, IoPumpMetrics, SharedIoPump,
};
use scandal::io::IoScope;
use scandal::scan::Scan;
use tokio::sync::OnceCell;



#[derive(Clone, Debug, Default)]
pub struct ScandalExecTelemetry {
    /// Aggregated static/dynamic zone pruning and emitted-row counters across workers.
    pub scan: HostScanTelemetry,
    /// Shared I/O pump wake-to-dispatch lag, physical GETs, bytes read, and peak concurrency.
    pub pump: IoPumpMetrics,
}

#[derive(Debug)]
pub(super) struct GlobalScanCounters {
    pub(super) zones_pruned_static: Count,
    pub(super) prev_zones_pruned_static: AtomicU64,
    pub(super) zones_pruned_dynamic: Count,
    pub(super) prev_zones_pruned_dynamic: AtomicU64,
    pub(super) rows_emitted: Count,
    pub(super) prev_rows_emitted: AtomicU64,
    pub(super) cancelled_early: Gauge,
    pub(super) physical_gets: Count,
    pub(super) prev_physical_gets: AtomicU64,
    pub(super) bytes_read: Count,
    pub(super) prev_bytes_read: AtomicU64,
    pub(super) io_pump_wake_lag_us: Gauge,
    pub(super) max_in_flight: Gauge,
}

impl GlobalScanCounters {
    pub(super) fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            zones_pruned_static: MetricBuilder::new(metrics).global_counter("zones_pruned_static"),
            prev_zones_pruned_static: AtomicU64::new(0),
            zones_pruned_dynamic: MetricBuilder::new(metrics)
                .global_counter("zones_pruned_dynamic"),
            prev_zones_pruned_dynamic: AtomicU64::new(0),
            rows_emitted: MetricBuilder::new(metrics).global_counter("rows_emitted"),
            prev_rows_emitted: AtomicU64::new(0),
            cancelled_early: MetricBuilder::new(metrics).gauge("cancelled_early", 0),
            physical_gets: MetricBuilder::new(metrics).global_counter("physical_gets"),
            prev_physical_gets: AtomicU64::new(0),
            bytes_read: MetricBuilder::new(metrics).global_counter("bytes_read"),
            prev_bytes_read: AtomicU64::new(0),
            io_pump_wake_lag_us: MetricBuilder::new(metrics).gauge("io_pump_wake_lag_us", 0),
            max_in_flight: MetricBuilder::new(metrics).gauge("max_in_flight", 0),
        }
    }

    pub(super) fn sync_from(&self, scan_t: &HostScanTelemetry, pump_m: &IoPumpMetrics) {
        add_monotonic_delta(
            &self.zones_pruned_static,
            &self.prev_zones_pruned_static,
            scan_t.zones_pruned_static,
        );
        add_monotonic_delta(
            &self.zones_pruned_dynamic,
            &self.prev_zones_pruned_dynamic,
            scan_t.zones_pruned_dynamic,
        );
        add_monotonic_delta(
            &self.rows_emitted,
            &self.prev_rows_emitted,
            scan_t.rows_emitted,
        );
        self.cancelled_early.set(usize::from(scan_t.cancelled_early));
        add_monotonic_delta(
            &self.physical_gets,
            &self.prev_physical_gets,
            pump_m.physical_gets,
        );
        add_monotonic_delta(&self.bytes_read, &self.prev_bytes_read, pump_m.bytes_read);
        self.io_pump_wake_lag_us
            .set(usize::try_from(pump_m.max_wake_lag_us()).unwrap_or(usize::MAX));
        self.max_in_flight.set(pump_m.max_in_flight_reads);
    }
}

pub(super) fn add_monotonic_delta(counter: &Count, prev_slot: &AtomicU64, latest: u64) {
    let mut cur = prev_slot.load(Ordering::Acquire);
    while latest > cur {
        match prev_slot.compare_exchange_weak(cur, latest, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => {
                let delta = usize::try_from(latest - cur).unwrap_or(usize::MAX);
                counter.add(delta);
                return;
            }
            Err(actual) => cur = actual,
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct StreamSlotTracker {
    pub(super) created_streams: AtomicUsize,
    pub(super) live_streams: AtomicUsize,
}

pub(super) struct ExecStreamTicket {
    pub(super) slots: Arc<StreamSlotTracker>,
    pub(super) shared_state_slot: Arc<Mutex<Arc<OnceCell<SharedScanState>>>>,
    pub(super) shared_state: Arc<OnceCell<SharedScanState>>,
    pub(super) last_telemetry: Arc<Mutex<Option<ScandalExecTelemetry>>>,
    pub(super) expected_streams: usize,
    pub(super) released: bool,
}

impl ExecStreamTicket {
    pub(super) fn acquire(
        slots: Arc<StreamSlotTracker>,
        shared_state_slot: Arc<Mutex<Arc<OnceCell<SharedScanState>>>>,
        shared_state: Arc<OnceCell<SharedScanState>>,
        last_telemetry: Arc<Mutex<Option<ScandalExecTelemetry>>>,
        expected_streams: usize,
    ) -> Self {
        // Increment `live_streams` BEFORE `created_streams` so a finishing sibling stream can
        // never observe `created_streams >= expected_streams` before this stream is counted live!
        slots.live_streams.fetch_add(1, Ordering::AcqRel);
        slots.created_streams.fetch_add(1, Ordering::AcqRel);
        Self {
            slots,
            shared_state_slot,
            shared_state,
            last_telemetry,
            expected_streams,
            released: false,
        }
    }

    pub(super) fn release(&mut self, dropped_early: bool) {
        if self.released {
            return;
        }
        self.released = true;
        if dropped_early
            && let Some(state) = self.shared_state.get()
            && let Some(scan) = state.scan.lock().as_ref()
        {
            scan.cancel();
        }
        let prev_live = self.slots.live_streams.fetch_sub(1, Ordering::AcqRel);
        if prev_live == 1
            && let Some(state) = self.shared_state.get()
            && (self.slots.created_streams.load(Ordering::Acquire) >= self.expected_streams
                || state.is_cancelled())
        {
            let _ = state.announce_scope.lock().take();
            if let Some(scan) = state.scan.lock().take() {
                *state.final_telemetry.lock() = Some(scan.telemetry());
            }
            *self.last_telemetry.lock() = Some(ScandalExecTelemetry {
                scan: state.telemetry(),
                pump: state.pump.metrics(),
            });
            self.slots.created_streams.store(0, Ordering::Release);
            *self.shared_state_slot.lock() = Arc::new(OnceCell::new());
        }
    }
}

impl Drop for ExecStreamTicket {
    fn drop(&mut self) {
        self.release(true);
    }
}

pub(super) struct SharedScanState {
    pub(super) scan: Mutex<Option<Arc<Scan>>>,
    pub(super) final_telemetry: Mutex<Option<HostScanTelemetry>>,
    pub(super) pump: Arc<SharedIoPump>,
    pub(super) announce_scope: Mutex<Option<IoScope>>,
}

impl SharedScanState {
    pub(super) fn is_cancelled(&self) -> bool {
        self.scan
            .lock()
            .as_ref()
            .is_none_or(|s| s.is_cancelled())
    }

    pub(super) fn telemetry(&self) -> HostScanTelemetry {
        if let Some(scan) = self.scan.lock().as_ref() {
            return scan.telemetry();
        }
        (*self.final_telemetry.lock()).unwrap_or_default()
    }
}

impl fmt::Debug for SharedScanState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedScanState")
            .finish_non_exhaustive()
    }
}

