//! Per-execution scan options shared by direct and reusable scans.

use std::sync::Arc;

use crate::cache::ScanKvCache;
use crate::kernel::{LateMatCostGate, LateMaterializationMode};

use super::Scan;

/// Controls for optional zone maps and I/O-backed secondary indexes.
/// Resident proofs and all residual predicates remain active in every mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EvidencePolicy {
    /// Use available work, latency and memory grants to choose or overlap reads.
    #[default]
    Adaptive,
    /// Wait for applicable zone maps and indexes before reading data.
    WaitForEvidence,
    /// Bypass optional zone and index reads.
    SkipOptionalEvidence,
}

/// Declarative sans-IO execution options for [`Scan`].
#[derive(Clone, Debug)]
pub struct ScanOptions {
    /// Maximum row count per emitted unnest batch (`65_536` default, clamped to `>= 1`).
    pub unnest_max_rows: usize,
    /// Optional maximum row count per emitted output batch delivered to host workers.
    /// Decouples internal compute morsel size from the slice handed to each host thread.
    pub target_output_batch_rows: Option<usize>,
    /// Expected number of concurrent [`ScanWorker`](crate::operator::scan::ScanWorker)s joining this scan (`1` default).
    /// Ordered decoders divide the pipeline target among these consumers.
    /// One worker can poll multiple independent decode tasks.
    pub expected_workers: usize,
    /// Global row-index base offset added to `vortex.row_idx` projections (`0` default).
    pub row_idx_offset: u64,
    /// Sans-IO adaptive 1-RTT vs. 2-RTT late-materialization cost gate.
    pub late_mat_gate: LateMatCostGate,
    /// Scheduling policy for optional secondary indexes.
    pub evidence_policy: EvidencePolicy,
    /// Optional shared sans-IO KV cache (`None` default, zero overhead when disabled).
    pub kv_cache: Option<Arc<ScanKvCache>>,
    /// Soft target for pending expansions per worker, including cache lookups (default one).
    /// An inherited tail cannot block progress on the next required row.
    /// Use the scan-wide expansion limit for a hard bound across handoffs.
    ///
    /// Increasing this value allows high-RTT object stores to overlap metadata loads across
    /// multiple lazy files/partitions simultaneously.
    pub target_pending_expansions_per_worker: usize,
    /// Scan-wide limit on independently admitted expansions.
    /// An independent expansion retains capacity through its last descendant. A container
    /// releases provisional capacity at publication. Defaults to unlimited.
    pub max_expansion_permits_per_scan: usize,
    /// Optional cap on effective pending + queued decoded bytes for lookahead admission.
    /// Ordered decoders also apply this limit across the scan to the estimated
    /// output of extra tasks, independently of worker queue accounting.
    /// Demand and Pioneer progress are never blocked by this cap.
    pub max_decoded_lookahead_bytes: Option<usize>,
}

impl PartialEq for ScanOptions {
    fn eq(&self, other: &Self) -> bool {
        self.unnest_max_rows == other.unnest_max_rows
            && self.target_output_batch_rows == other.target_output_batch_rows
            && self.expected_workers == other.expected_workers
            && self.row_idx_offset == other.row_idx_offset
            && self.evidence_policy == other.evidence_policy
            && self.late_mat_gate == other.late_mat_gate
            && match (&self.kv_cache, &other.kv_cache) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
            && self.target_pending_expansions_per_worker
                == other.target_pending_expansions_per_worker
            && self.max_expansion_permits_per_scan == other.max_expansion_permits_per_scan
            && self.max_decoded_lookahead_bytes == other.max_decoded_lookahead_bytes
    }
}

impl Eq for ScanOptions {}

impl Default for ScanOptions {
    fn default() -> Self {
        Self::new()
    }
}

impl ScanOptions {
    /// Set the policy for optional I/O-backed secondary indexes.
    #[must_use]
    pub const fn with_evidence_policy(mut self, policy: EvidencePolicy) -> Self {
        self.evidence_policy = policy;
        self
    }

    /// Set an optional cap on effective pending + queued decoded bytes for lookahead admission.
    #[must_use]
    pub const fn with_max_decoded_lookahead_bytes(mut self, bytes: Option<usize>) -> Self {
        self.max_decoded_lookahead_bytes = bytes;
        self
    }

    /// Constructs default [`ScanOptions`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            unnest_max_rows: Scan::DEFAULT_UNNEST_MAX_ROWS,
            target_output_batch_rows: None,
            expected_workers: 1,
            row_idx_offset: 0,
            late_mat_gate: LateMatCostGate::new(),
            evidence_policy: EvidencePolicy::Adaptive,
            kv_cache: None,
            target_pending_expansions_per_worker: 1,
            max_expansion_permits_per_scan: usize::MAX,
            max_decoded_lookahead_bytes: None,
        }
    }

    /// Overrides the maximum row count per emitted unnest batch (`>= 1`).
    #[must_use]
    pub const fn with_unnest_max_rows(mut self, max_rows: usize) -> Self {
        self.unnest_max_rows = if max_rows == 0 { 1 } else { max_rows };
        self
    }

    /// Sets the target maximum row count per emitted output batch (`>= 1` when `Some`).
    ///
    /// Larger decoded morsels are sliced zero-copy and shared with peer workers
    /// through the scan frontier so host pipelines stay balanced independently of
    /// physical file chunk boundaries.
    #[must_use]
    pub const fn with_target_output_batch_rows(mut self, max_rows: Option<usize>) -> Self {
        self.target_output_batch_rows = match max_rows {
            Some(0) => Some(1),
            other => other,
        };
        self
    }

    /// Hints the expected number of concurrent workers joining the scan.
    #[must_use]
    pub const fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.expected_workers = if expected_workers == 0 {
            1
        } else {
            expected_workers
        };
        self
    }

    /// Sets the global row-index base offset added to `vortex.row_idx` projections.
    #[must_use]
    pub const fn with_row_idx_offset(mut self, offset: u64) -> Self {
        self.row_idx_offset = offset;
        self
    }

    /// Configures the [`LateMatCostGate`] governing 1-RTT fusion vs. 2-RTT late materialization.
    #[must_use]
    pub const fn with_late_mat_gate(mut self, gate: LateMatCostGate) -> Self {
        self.late_mat_gate = gate;
        self
    }

    /// Sets the [`LateMaterializationMode`] (`Adaptive`, `AlwaysLate`, or `AlwaysFuseSingleRtt`).
    #[must_use]
    pub const fn with_late_materialization_mode(mut self, mode: LateMaterializationMode) -> Self {
        self.late_mat_gate = self.late_mat_gate.with_mode(mode);
        self
    }

    /// Attaches a shared [`ScanKvCache`] for Tier-1 (`PredicateBitmap`) and Tier-2
    /// (`ScanResult` / `AggregatePartial`) caching.
    #[must_use]
    pub fn with_kv_cache(mut self, kv_cache: Arc<ScanKvCache>) -> Self {
        self.kv_cache = Some(kv_cache);
        self
    }

    /// Sets the per-worker target for pending expansions (`>= 1`, default `1`).
    #[must_use]
    pub const fn with_target_pending_expansions_per_worker(mut self, target: usize) -> Self {
        self.target_pending_expansions_per_worker = if target == 0 { 1 } else { target };
        self
    }

    /// Bounds concurrent expansion permits across all workers (minimum one).
    #[must_use]
    pub const fn with_max_expansion_permits_per_scan(mut self, limit: usize) -> Self {
        self.max_expansion_permits_per_scan = if limit == 0 { 1 } else { limit };
        self
    }
}
