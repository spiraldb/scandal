//! Explicit state machines, `MatchMode`, ordering mode, stats, and 5-arm `SortedProbeProgress`
//! for sorted key-stream probing (`SortedProbe` / `SemiJoin`).

use vortex_array::ArrayRef;

use crate::scan::OrderMode;
use crate::sync::Waiter;

/// Row selection semantics for [`super::SortedProbe`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum MatchMode {
    /// Semi-join: emit rows whose sort key matches at least one key in the probe stream.
    #[default]
    Include,
    /// Anti-join complement: emit rows whose sort key does NOT match any key in the probe stream
    /// (zones disjoint from all probe keys are emitted 100% intact with zero key-probe I/O, while
    /// probed zones subtract matched rows via `RowSet::difference`).
    Exclude,
}

/// Output ordering contract for [`super::SortedProbe`] (`R9`).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum SortedProbeOrderMode {
    /// Emit batches as soon as each chunk finishes probing & decoding.
    #[default]
    Unordered,
    /// Process keys in bounded waves (`max_wave_keys`) and emit rows strictly ordered by
    /// `SortOrder` across chunks and overlapping sorted runs without deadlocking (`R9`).
    KeyOrdered,
}

impl From<OrderMode> for SortedProbeOrderMode {
    fn from(mode: OrderMode) -> Self {
        match mode {
            OrderMode::Unordered => Self::Unordered,
            OrderMode::WorkerOrdered | OrderMode::RowOrdered | OrderMode::Reverse => {
                Self::KeyOrdered
            }
        }
    }
}

/// Explicit state machine for [`super::SortedProbe`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SortedProbeState {
    /// Loading per-zone `[min..=max]` key bounds through `IoScheduler` before probing begins.
    LoadingZones,
    /// Waiting for additional sorted probe keys (or `finish_keys()`).
    NeedKeys,
    /// Actively probing zones/leaves, awaiting `IoScheduler` reads, or draining emitted batches.
    Probing,
    /// Key stream is exhausted and all output batches have been emitted.
    Done,
}

/// 5-arm progress result from [`super::SortedProbe::step`].
#[derive(Debug)]
pub enum SortedProbeProgress {
    Batch(ArrayRef),
    Yield,
    NeedKeys { seek_hint: u64 },
    Blocked(Waiter),
    Done,
}

/// Telemetry counters for [`super::SortedProbe`] zone skipping, RLE key deduplication, and 2-phase I/O.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SortedProbeStats {
    /// Total addressable zones across all registered sorted runs.
    pub total_zones: usize,
    /// Number of zones whose `[min..=max]` bounds overlapped at least one probe key.
    pub zones_probed: usize,
    /// Number of zones skipped completely in 0 key-probe GETs via `ZoneGallop`.
    pub zones_skipped: usize,
    /// Distinct key-column `ReadTarget`s submitted to `IoScheduler`.
    pub key_io_requests: usize,
    /// Distinct late-materialized payload `ReadTarget`s submitted to `IoScheduler`.
    pub payload_io_requests: usize,
    /// Unique RLE-collapsed `KeyRun`s probed so far.
    pub key_runs_probed: usize,
    /// Duplicate input probe keys collapsed across intra-batch and cross-batch boundaries.
    pub duplicate_keys_collapsed: u64,
    /// Total build-side rows emitted across all batches.
    pub rows_matched: u64,
}

/// Backwards-compatible alias for [`SortedProbeOrderMode`].
pub type SemiJoinOrderMode = SortedProbeOrderMode;

/// Backwards-compatible alias for [`SortedProbeState`].
pub type SemiJoinState = SortedProbeState;

/// Backwards-compatible alias for [`SortedProbeProgress`].
pub type ProbeProgress = SortedProbeProgress;

/// Backwards-compatible alias for [`SortedProbeStats`].
pub type SemiJoinStats = SortedProbeStats;
