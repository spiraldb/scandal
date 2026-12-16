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

    // --- I/O efficiency ---
    /// Total logical bytes requested by the scan before coalescing.
    pub logical_bytes_requested: u64,
    /// Total physical bytes read from underlying storage.
    pub physical_bytes_read: u64,
    /// Gap bytes read due to range coalescing.
    pub coalesced_waste_bytes: u64,
    /// Number of physical read operations issued.
    pub physical_read_count: u64,
    /// KV cache hits across morsel lookups.
    pub kv_cache_hits: u64,
    /// KV cache misses across morsel lookups.
    pub kv_cache_misses: u64,

    // --- Pruning funnel ---
    /// Total rows in scanned/discovered morsels before pruning.
    pub rows_scanned: u64,
    /// Rows pruned by static/dynamic/aggregate zone pruning.
    pub rows_pruned_zones: u64,
    /// Rows pruned by bloom filter / secondary index probes.
    pub rows_pruned_bloom: u64,
    /// Rows pruned by delete vectors / deletion bitmaps.
    pub rows_pruned_deletes: u64,
    /// Rows pruned by filter evaluation.
    pub rows_pruned_filters: u64,
    /// Number of bloom filter / secondary index probes performed.
    pub bloom_probes: u64,
    /// Number of bloom filter / secondary index probes that pruned rows.
    pub bloom_prunes: u64,

    // --- Phase timings (ns, recorded only when HostSampler is present) ---
    /// Cumulative nanoseconds spent in filter evaluation.
    pub filter_ns: u64,
    /// Cumulative nanoseconds spent in decoding.
    pub decode_ns: u64,
    /// Cumulative nanoseconds spent in projection/output materialization.
    pub project_ns: u64,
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
    logical_bytes_requested: Padded<AtomicU64>,
    physical_bytes_read: Padded<AtomicU64>,
    coalesced_waste_bytes: Padded<AtomicU64>,
    physical_read_count: Padded<AtomicU64>,
    kv_cache_hits: Padded<AtomicU64>,
    kv_cache_misses: Padded<AtomicU64>,
    rows_scanned: Padded<AtomicU64>,
    rows_pruned_zones: Padded<AtomicU64>,
    rows_pruned_bloom: Padded<AtomicU64>,
    rows_pruned_deletes: Padded<AtomicU64>,
    rows_pruned_filters: Padded<AtomicU64>,
    bloom_probes: Padded<AtomicU64>,
    bloom_prunes: Padded<AtomicU64>,
    filter_ns: Padded<AtomicU64>,
    decode_ns: Padded<AtomicU64>,
    project_ns: Padded<AtomicU64>,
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
            logical_bytes_requested: Padded(AtomicU64::new(0)),
            physical_bytes_read: Padded(AtomicU64::new(0)),
            coalesced_waste_bytes: Padded(AtomicU64::new(0)),
            physical_read_count: Padded(AtomicU64::new(0)),
            kv_cache_hits: Padded(AtomicU64::new(0)),
            kv_cache_misses: Padded(AtomicU64::new(0)),
            rows_scanned: Padded(AtomicU64::new(0)),
            rows_pruned_zones: Padded(AtomicU64::new(0)),
            rows_pruned_bloom: Padded(AtomicU64::new(0)),
            rows_pruned_deletes: Padded(AtomicU64::new(0)),
            rows_pruned_filters: Padded(AtomicU64::new(0)),
            bloom_probes: Padded(AtomicU64::new(0)),
            bloom_prunes: Padded(AtomicU64::new(0)),
            filter_ns: Padded(AtomicU64::new(0)),
            decode_ns: Padded(AtomicU64::new(0)),
            project_ns: Padded(AtomicU64::new(0)),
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
        self.logical_bytes_requested
            .record_delta(prev.logical_bytes_requested, cur.logical_bytes_requested);
        self.physical_bytes_read
            .record_delta(prev.physical_bytes_read, cur.physical_bytes_read);
        self.coalesced_waste_bytes
            .record_delta(prev.coalesced_waste_bytes, cur.coalesced_waste_bytes);
        self.physical_read_count
            .record_delta(prev.physical_read_count, cur.physical_read_count);
        self.kv_cache_hits
            .record_delta(prev.kv_cache_hits, cur.kv_cache_hits);
        self.kv_cache_misses
            .record_delta(prev.kv_cache_misses, cur.kv_cache_misses);
        self.rows_scanned
            .record_delta(prev.rows_scanned, cur.rows_scanned);
        self.rows_pruned_zones
            .record_delta(prev.rows_pruned_zones, cur.rows_pruned_zones);
        self.rows_pruned_bloom
            .record_delta(prev.rows_pruned_bloom, cur.rows_pruned_bloom);
        self.rows_pruned_deletes
            .record_delta(prev.rows_pruned_deletes, cur.rows_pruned_deletes);
        self.rows_pruned_filters
            .record_delta(prev.rows_pruned_filters, cur.rows_pruned_filters);
        self.bloom_probes
            .record_delta(prev.bloom_probes, cur.bloom_probes);
        self.bloom_prunes
            .record_delta(prev.bloom_prunes, cur.bloom_prunes);
        self.filter_ns.record_delta(prev.filter_ns, cur.filter_ns);
        self.decode_ns.record_delta(prev.decode_ns, cur.decode_ns);
        self.project_ns
            .record_delta(prev.project_ns, cur.project_ns);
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
            logical_bytes_requested: self.logical_bytes_requested.0.load(Ordering::Acquire),
            physical_bytes_read: self.physical_bytes_read.0.load(Ordering::Acquire),
            coalesced_waste_bytes: self.coalesced_waste_bytes.0.load(Ordering::Acquire),
            physical_read_count: self.physical_read_count.0.load(Ordering::Acquire),
            kv_cache_hits: self.kv_cache_hits.0.load(Ordering::Acquire),
            kv_cache_misses: self.kv_cache_misses.0.load(Ordering::Acquire),
            rows_scanned: self.rows_scanned.0.load(Ordering::Acquire),
            rows_pruned_zones: self.rows_pruned_zones.0.load(Ordering::Acquire),
            rows_pruned_bloom: self.rows_pruned_bloom.0.load(Ordering::Acquire),
            rows_pruned_deletes: self.rows_pruned_deletes.0.load(Ordering::Acquire),
            rows_pruned_filters: self.rows_pruned_filters.0.load(Ordering::Acquire),
            bloom_probes: self.bloom_probes.0.load(Ordering::Acquire),
            bloom_prunes: self.bloom_prunes.0.load(Ordering::Acquire),
            filter_ns: self.filter_ns.0.load(Ordering::Acquire),
            decode_ns: self.decode_ns.0.load(Ordering::Acquire),
            project_ns: self.project_ns.0.load(Ordering::Acquire),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_scan_telemetry_flushes_all_phase_and_funnel_deltas() {
        let shared = SharedScanTelemetry::new();
        let prev = HostScanTelemetry::default();
        let cur = HostScanTelemetry {
            logical_bytes_requested: 1024,
            physical_bytes_read: 1536,
            coalesced_waste_bytes: 512,
            physical_read_count: 2,
            kv_cache_hits: 3,
            kv_cache_misses: 1,
            rows_scanned: 10_000,
            rows_pruned_zones: 4_000,
            rows_pruned_bloom: 1_500,
            rows_pruned_deletes: 250,
            rows_pruned_filters: 3_000,
            bloom_probes: 5,
            bloom_prunes: 2,
            filter_ns: 120_000,
            decode_ns: 340_000,
            project_ns: 80_000,
            ..HostScanTelemetry::default()
        };
        shared.record_delta(&prev, &cur);
        let snap = shared.snapshot();
        assert_eq!(snap, cur);
    }
}
