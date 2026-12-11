//! Lock-free scan telemetry snapshot (`HostScanTelemetry`) exposed to host query engines.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Unified scan execution and pruning telemetry exposed to host query engines
/// (DataFusion `MetricsSet`, DuckDB `TableFunction` profiling, ClickHouse `ProfileEvents`).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct HostScanTelemetry {
    /// Zones pruned in 0 leaf I/O by static Stage-1 `Blueprint` conjuncts.
    pub zones_pruned_static: u64,
    /// Zones pruned mid-scan in 0 leaf I/O by runtime [`super::DynamicFilter`] pushdown.
    pub zones_pruned_dynamic: u64,
    /// Total post-filter / post-`LIMIT` rows emitted across all workers.
    pub rows_emitted: u64,
    /// Morsels whose filter and projected payload reads were fused into a single 1-RTT
    /// `IoIntent::Fetch` wave by the adaptive late-materialization cost gate.
    pub fused_single_rtt_morsels: u64,
    /// Morsels that executed 2-phase late materialization (deferring projected payload I/O until
    /// after filter columns were fetched and evaluated).
    pub late_mat_morsels: u64,
    /// `true` iff the scan terminated early (`RowLimit` reached or stream/scanner dropped before exhaustion).
    pub cancelled_early: bool,
    /// Zones folded or pruned in 0 leaf I/O during `Emit::Aggregate`.
    pub zones_folded_zero_io: u64,
    /// Zones that fell back to leaf scanning during `Emit::Aggregate`.
    pub zones_scanned_fallback: u64,
}

#[repr(align(64))]
#[derive(Debug, Default)]
struct Padded<T>(T);

/// Shared lock-free telemetry accumulator across all workers of a `Scan`.
///
/// Workers flush incremental deltas on each batch/completion and in `Drop`, so `Scan::telemetry()`,
/// `RecordBatchStream::telemetry()`, and `SyncPullScanner::telemetry()` remain exact both
/// mid-scan and after workers have dropped.
#[derive(Debug, Default)]
pub(crate) struct SharedScanTelemetry {
    zones_pruned_static: Padded<AtomicU64>,
    zones_pruned_dynamic: Padded<AtomicU64>,
    rows_emitted: Padded<AtomicU64>,
    fused_single_rtt_morsels: Padded<AtomicU64>,
    late_mat_morsels: Padded<AtomicU64>,
    cancelled_early: Padded<AtomicBool>,
    zones_folded_zero_io: Padded<AtomicU64>,
    zones_scanned_fallback: Padded<AtomicU64>,
}

impl SharedScanTelemetry {
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self {
            zones_pruned_static: Padded(AtomicU64::new(0)),
            zones_pruned_dynamic: Padded(AtomicU64::new(0)),
            rows_emitted: Padded(AtomicU64::new(0)),
            fused_single_rtt_morsels: Padded(AtomicU64::new(0)),
            late_mat_morsels: Padded(AtomicU64::new(0)),
            cancelled_early: Padded(AtomicBool::new(false)),
            zones_folded_zero_io: Padded(AtomicU64::new(0)),
            zones_scanned_fallback: Padded(AtomicU64::new(0)),
        }
    }

    #[inline]
    pub(crate) fn record_delta(&self, prev: &HostScanTelemetry, cur: &HostScanTelemetry) {
        let d_zs = cur
            .zones_pruned_static
            .saturating_sub(prev.zones_pruned_static);
        if d_zs > 0 {
            self.zones_pruned_static
                .0
                .fetch_add(d_zs, Ordering::Relaxed);
        }
        let d_zd = cur
            .zones_pruned_dynamic
            .saturating_sub(prev.zones_pruned_dynamic);
        if d_zd > 0 {
            self.zones_pruned_dynamic
                .0
                .fetch_add(d_zd, Ordering::Relaxed);
        }
        let d_rows = cur.rows_emitted.saturating_sub(prev.rows_emitted);
        if d_rows > 0 {
            self.rows_emitted.0.fetch_add(d_rows, Ordering::Relaxed);
        }
        let d_fused = cur
            .fused_single_rtt_morsels
            .saturating_sub(prev.fused_single_rtt_morsels);
        if d_fused > 0 {
            self.fused_single_rtt_morsels
                .0
                .fetch_add(d_fused, Ordering::Relaxed);
        }
        let d_late = cur.late_mat_morsels.saturating_sub(prev.late_mat_morsels);
        if d_late > 0 {
            self.late_mat_morsels.0.fetch_add(d_late, Ordering::Relaxed);
        }
        let d_zf = cur
            .zones_folded_zero_io
            .saturating_sub(prev.zones_folded_zero_io);
        if d_zf > 0 {
            self.zones_folded_zero_io
                .0
                .fetch_add(d_zf, Ordering::Relaxed);
        }
        let d_zfb = cur
            .zones_scanned_fallback
            .saturating_sub(prev.zones_scanned_fallback);
        if d_zfb > 0 {
            self.zones_scanned_fallback
                .0
                .fetch_add(d_zfb, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn add_zones_pruned_static(&self, delta: u64) {
        if delta > 0 {
            self.zones_pruned_static
                .0
                .fetch_add(delta, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn add_zones_pruned_dynamic(&self, delta: u64) {
        if delta > 0 {
            self.zones_pruned_dynamic
                .0
                .fetch_add(delta, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn mark_cancelled_early(&self) {
        self.cancelled_early.0.store(true, Ordering::Release);
    }

    #[must_use]
    pub(crate) fn snapshot(&self) -> HostScanTelemetry {
        HostScanTelemetry {
            zones_pruned_static: self.zones_pruned_static.0.load(Ordering::Acquire),
            zones_pruned_dynamic: self.zones_pruned_dynamic.0.load(Ordering::Acquire),
            rows_emitted: self.rows_emitted.0.load(Ordering::Acquire),
            fused_single_rtt_morsels: self.fused_single_rtt_morsels.0.load(Ordering::Acquire),
            late_mat_morsels: self.late_mat_morsels.0.load(Ordering::Acquire),
            cancelled_early: self.cancelled_early.0.load(Ordering::Acquire),
            zones_folded_zero_io: self.zones_folded_zero_io.0.load(Ordering::Acquire),
            zones_scanned_fallback: self.zones_scanned_fallback.0.load(Ordering::Acquire),
        }
    }
}
