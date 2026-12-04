//! Explicit state machines, ordering mode, stats, and 5-arm `ProbeProgress` for Driver 2 (`SemiJoin`).

use vortex_array::ArrayRef;

use crate::scan::OrderMode;
use crate::sync::Waiter;

/// Output ordering contract for `SemiJoin` (`R9`).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum SemiJoinOrderMode {
    /// Emit matched batches as soon as each chunk finishes probing & decoding.
    #[default]
    Unordered,
    /// Process keys in bounded waves (`max_wave_keys`) and emit matched rows strictly ordered by
    /// `SortOrder` across chunks and overlapping sorted runs without deadlocking (`R9`).
    KeyOrdered,
}

impl From<OrderMode> for SemiJoinOrderMode {
    fn from(mode: OrderMode) -> Self {
        match mode {
            OrderMode::Unordered => Self::Unordered,
            OrderMode::WorkerOrdered | OrderMode::RowOrdered => Self::KeyOrdered,
        }
    }
}

/// Explicit state machine for `SemiJoin`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SemiJoinState {
    /// Loading per-zone `[min..=max]` key bounds through `IoScheduler` before probing begins.
    LoadingZones,
    /// Waiting for additional sorted probe keys (or `finish_keys()`).
    NeedKeys,
    /// Actively probing zones/leaves, awaiting `IoScheduler` reads, or draining matched batches.
    Probing,
    /// Key stream is exhausted and all matching batches have been emitted.
    Done,
}

/// 5-arm progress result from `SemiJoin::step`.
#[derive(Debug)]
pub enum ProbeProgress {
    Batch(ArrayRef),
    Yield,
    NeedKeys { seek_hint: u64 },
    Blocked(Waiter),
    Done,
}

/// Telemetry counters for `SemiJoin` zone skipping, RLE key deduplication, and 2-phase I/O.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SemiJoinStats {
    /// Total addressable zones across all registered sorted runs.
    pub total_zones: usize,
    /// Number of zones whose `[min..=max]` bounds overlapped at least one probe key.
    pub zones_probed: usize,
    /// Number of zones skipped completely in 0 GETs via `ZoneGallop`.
    pub zones_skipped: usize,
    /// Distinct key-column `ReadTarget`s submitted to `IoScheduler`.
    pub key_io_requests: usize,
    /// Distinct late-materialized payload `ReadTarget`s submitted to `IoScheduler`.
    pub payload_io_requests: usize,
    /// Unique RLE-collapsed `KeyRun`s probed so far.
    pub key_runs_probed: usize,
    /// Duplicate input probe keys collapsed across intra-batch and cross-batch boundaries.
    pub duplicate_keys_collapsed: u64,
    /// Total build-side rows matched and emitted across all batches.
    pub rows_matched: u64,
}
