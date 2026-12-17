//! Lock-free scan telemetry snapshot (`HostScanTelemetry`) exposed to host request engines.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Unified scan execution and pruning telemetry exposed to host request engines
/// (DataFusion `MetricsSet`, DuckDB `TableFunction` profiling, ClickHouse `ProfileEvents`).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct HostScanTelemetry {
    /// Zones pruned by static `ScanProgram` conjuncts.
    pub static_zones_pruned: u64,
    /// Zones pruned by dynamic predicates during file opening or execution.
    pub dynamic_zones_pruned: u64,
    /// Total post-filter / post-`LIMIT` rows emitted across all workers.
    pub rows_emitted: u64,
    /// Morsels offered additional filter or payload reads in the initial wave.
    /// A scheduling decision does not establish the number of round trips.
    pub morsels_offered_fused_reads: u64,
    /// Morsels whose initial policy deferred additional reads. The remaining
    /// work may require no payload at all.
    pub morsels_with_deferred_reads: u64,
    /// `true` iff the scan terminated early (`RowLimit` reached or stream/scanner dropped before exhaustion).
    pub cancelled_early: bool,
    /// Zones rejected by subtree evidence during scalar aggregation. Excludes
    /// open-time pruning, field probes and later rechecks. Evidence may require I/O.
    pub aggregate_zones_pruned: u64,
    /// Whole lazy nodes answered by summaries, independent of their zone count.
    pub nodes_answered_from_metadata: u64,
    /// Live zones whose remaining aggregate inputs were all answered by metadata.
    pub zones_answered_from_metadata: u64,
    /// Zones with residual rows at the resident metadata decision. A later
    /// field or lazy summary can still answer them.
    pub zones_with_residual_rows: u64,
    /// Completed KV lookups returning bytes, before payload validation.
    pub kv_cache_hits: u64,
    /// Completed KV lookups returning no value.
    pub kv_cache_misses: u64,
}

#[repr(align(64))]
#[derive(Debug, Default)]
struct Padded<T>(T);

impl Padded<AtomicU64> {
    #[inline]
    fn record_delta(&self, previous: u64, current: u64) {
        let delta = current.saturating_sub(previous);
        if delta != 0 {
            self.0.fetch_add(delta, Ordering::Relaxed);
        }
    }
}

/// Shared lock-free telemetry accumulator across all workers of a `Scan`.
///
/// Workers flush incremental deltas on each batch/completion and in `Drop`, so `Scan::telemetry()`,
/// `RecordBatchStream::telemetry()`, and `SyncPullScanner::telemetry()` reflect published progress.
/// A live snapshot may span concurrent updates.
#[derive(Debug, Default)]
pub(crate) struct SharedScanTelemetry {
    static_zones_pruned: Padded<AtomicU64>,
    dynamic_zones_pruned: Padded<AtomicU64>,
    rows_emitted: Padded<AtomicU64>,
    morsels_offered_fused_reads: Padded<AtomicU64>,
    morsels_with_deferred_reads: Padded<AtomicU64>,
    cancelled_early: Padded<AtomicBool>,
    aggregate_zones_pruned: Padded<AtomicU64>,
    nodes_answered_from_metadata: Padded<AtomicU64>,
    zones_answered_from_metadata: Padded<AtomicU64>,
    zones_with_residual_rows: Padded<AtomicU64>,
    kv_cache_hits: Padded<AtomicU64>,
    kv_cache_misses: Padded<AtomicU64>,
}

impl SharedScanTelemetry {
    #[must_use]
    pub(crate) const fn new() -> Self {
        Self {
            static_zones_pruned: Padded(AtomicU64::new(0)),
            dynamic_zones_pruned: Padded(AtomicU64::new(0)),
            rows_emitted: Padded(AtomicU64::new(0)),
            morsels_offered_fused_reads: Padded(AtomicU64::new(0)),
            morsels_with_deferred_reads: Padded(AtomicU64::new(0)),
            cancelled_early: Padded(AtomicBool::new(false)),
            aggregate_zones_pruned: Padded(AtomicU64::new(0)),
            nodes_answered_from_metadata: Padded(AtomicU64::new(0)),
            zones_answered_from_metadata: Padded(AtomicU64::new(0)),
            zones_with_residual_rows: Padded(AtomicU64::new(0)),
            kv_cache_hits: Padded(AtomicU64::new(0)),
            kv_cache_misses: Padded(AtomicU64::new(0)),
        }
    }

    #[inline]
    pub(crate) fn record_delta(&self, prev: &HostScanTelemetry, cur: &HostScanTelemetry) {
        self.static_zones_pruned
            .record_delta(prev.static_zones_pruned, cur.static_zones_pruned);
        self.dynamic_zones_pruned
            .record_delta(prev.dynamic_zones_pruned, cur.dynamic_zones_pruned);
        self.rows_emitted
            .record_delta(prev.rows_emitted, cur.rows_emitted);
        self.morsels_offered_fused_reads.record_delta(
            prev.morsels_offered_fused_reads,
            cur.morsels_offered_fused_reads,
        );
        self.morsels_with_deferred_reads.record_delta(
            prev.morsels_with_deferred_reads,
            cur.morsels_with_deferred_reads,
        );
        self.aggregate_zones_pruned
            .record_delta(prev.aggregate_zones_pruned, cur.aggregate_zones_pruned);
        self.nodes_answered_from_metadata.record_delta(
            prev.nodes_answered_from_metadata,
            cur.nodes_answered_from_metadata,
        );
        self.zones_answered_from_metadata.record_delta(
            prev.zones_answered_from_metadata,
            cur.zones_answered_from_metadata,
        );
        self.zones_with_residual_rows
            .record_delta(prev.zones_with_residual_rows, cur.zones_with_residual_rows);
        self.kv_cache_hits
            .record_delta(prev.kv_cache_hits, cur.kv_cache_hits);
        self.kv_cache_misses
            .record_delta(prev.kv_cache_misses, cur.kv_cache_misses);
    }

    #[inline]
    pub(crate) fn mark_cancelled_early(&self) {
        self.cancelled_early.0.store(true, Ordering::Release);
    }

    #[must_use]
    pub(crate) fn snapshot(&self) -> HostScanTelemetry {
        HostScanTelemetry {
            static_zones_pruned: self.static_zones_pruned.0.load(Ordering::Acquire),
            dynamic_zones_pruned: self.dynamic_zones_pruned.0.load(Ordering::Acquire),
            rows_emitted: self.rows_emitted.0.load(Ordering::Acquire),
            morsels_offered_fused_reads: self.morsels_offered_fused_reads.0.load(Ordering::Acquire),
            morsels_with_deferred_reads: self.morsels_with_deferred_reads.0.load(Ordering::Acquire),
            cancelled_early: self.cancelled_early.0.load(Ordering::Acquire),
            aggregate_zones_pruned: self.aggregate_zones_pruned.0.load(Ordering::Acquire),
            nodes_answered_from_metadata: self
                .nodes_answered_from_metadata
                .0
                .load(Ordering::Acquire),
            zones_answered_from_metadata: self
                .zones_answered_from_metadata
                .0
                .load(Ordering::Acquire),
            zones_with_residual_rows: self.zones_with_residual_rows.0.load(Ordering::Acquire),
            kv_cache_hits: self.kv_cache_hits.0.load(Ordering::Acquire),
            kv_cache_misses: self.kv_cache_misses.0.load(Ordering::Acquire),
        }
    }
}
