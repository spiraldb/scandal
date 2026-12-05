//! Lock-free scan telemetry snapshot (`HostScanTelemetry`) exposed to host query engines.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Unified scan execution and pruning telemetry exposed to host query engines
/// (DataFusion `MetricsSet`, DuckDB `TableFunction` profiling, ClickHouse `ProfileEvents`).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct HostScanTelemetry {
    /// Total nanoseconds workers spent executing CPU-bound decode, filter, and projection work.
    pub cpu_work_ns: u64,
    /// Total nanoseconds workers stalled waiting on `IoScheduler` physical reads.
    pub io_blocked_ns: u64,
    /// Total nanoseconds workers stalled waiting on `Frontier` / `OrderBuffer`.
    pub frontier_blocked_ns: u64,
    /// Zones pruned in 0 leaf I/O by static Stage-1 `Blueprint` conjuncts.
    pub zones_pruned_static: u64,
    /// Zones pruned mid-scan in 0 leaf I/O by runtime [`super::DynamicFilter`] pushdown.
    pub zones_pruned_dynamic: u64,
    /// Total post-filter / post-`LIMIT` rows emitted across all workers.
    pub rows_emitted: u64,
    /// `true` iff the scan terminated early (`RowLimit` reached or stream/scanner dropped before exhaustion).
    pub cancelled_early: bool,
}

/// Shared lock-free telemetry accumulator across all workers of a `Scan`.
///
/// Workers flush incremental deltas on each `step()` and in `Drop`, so `Scan::telemetry()`,
/// `RecordBatchStream::telemetry()`, and `SyncPullScanner::telemetry()` remain exact both
/// mid-scan and after workers have dropped.
#[derive(Debug, Default)]
pub(crate) struct SharedScanTelemetry {
    cpu_work_ns: AtomicU64,
    io_blocked_ns: AtomicU64,
    frontier_blocked_ns: AtomicU64,
    zones_pruned_static: AtomicU64,
    zones_pruned_dynamic: AtomicU64,
    rows_emitted: AtomicU64,
    cancelled_early: AtomicBool,
}

impl SharedScanTelemetry {
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self {
            cpu_work_ns: AtomicU64::new(0),
            io_blocked_ns: AtomicU64::new(0),
            frontier_blocked_ns: AtomicU64::new(0),
            zones_pruned_static: AtomicU64::new(0),
            zones_pruned_dynamic: AtomicU64::new(0),
            rows_emitted: AtomicU64::new(0),
            cancelled_early: AtomicBool::new(false),
        }
    }

    #[inline]
    pub(crate) fn record_delta(&self, prev: &HostScanTelemetry, cur: &HostScanTelemetry) {
        let d_cpu = cur.cpu_work_ns.saturating_sub(prev.cpu_work_ns);
        if d_cpu > 0 {
            self.cpu_work_ns.fetch_add(d_cpu, Ordering::Relaxed);
        }
        let d_io = cur.io_blocked_ns.saturating_sub(prev.io_blocked_ns);
        if d_io > 0 {
            self.io_blocked_ns.fetch_add(d_io, Ordering::Relaxed);
        }
        let d_fr = cur
            .frontier_blocked_ns
            .saturating_sub(prev.frontier_blocked_ns);
        if d_fr > 0 {
            self.frontier_blocked_ns.fetch_add(d_fr, Ordering::Relaxed);
        }
        let d_zs = cur
            .zones_pruned_static
            .saturating_sub(prev.zones_pruned_static);
        if d_zs > 0 {
            self.zones_pruned_static.fetch_add(d_zs, Ordering::Relaxed);
        }
        let d_zd = cur
            .zones_pruned_dynamic
            .saturating_sub(prev.zones_pruned_dynamic);
        if d_zd > 0 {
            self.zones_pruned_dynamic.fetch_add(d_zd, Ordering::Relaxed);
        }
        let d_rows = cur.rows_emitted.saturating_sub(prev.rows_emitted);
        if d_rows > 0 {
            self.rows_emitted.fetch_add(d_rows, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn add_zones_pruned_dynamic(&self, delta: u64) {
        if delta > 0 {
            self.zones_pruned_dynamic
                .fetch_add(delta, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn mark_cancelled_early(&self) {
        self.cancelled_early.store(true, Ordering::Release);
    }

    #[must_use]
    pub(crate) fn snapshot(&self) -> HostScanTelemetry {
        HostScanTelemetry {
            cpu_work_ns: self.cpu_work_ns.load(Ordering::Acquire),
            io_blocked_ns: self.io_blocked_ns.load(Ordering::Acquire),
            frontier_blocked_ns: self.frontier_blocked_ns.load(Ordering::Acquire),
            zones_pruned_static: self.zones_pruned_static.load(Ordering::Acquire),
            zones_pruned_dynamic: self.zones_pruned_dynamic.load(Ordering::Acquire),
            rows_emitted: self.rows_emitted.load(Ordering::Acquire),
            cancelled_early: self.cancelled_early.load(Ordering::Acquire),
        }
    }
}
