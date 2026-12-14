//! Explicit state machine, telemetry, `PayloadCombineMode`, and `MergeProgress` for `Merge`.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::ArrayRef;

use crate::operator::ComputeWork;
use crate::plan::Plan;
use crate::sync::Waiter;

/// Explicit state machine for `Merge` (LSM compaction / Merge-on-Read).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MergeState {
    /// Asynchronously fetching per-run `ZonedLayout` statistics segments (`FetchPriority::Pioneer`).
    LoadingZones,
    /// Ready to plan the next disjoint `PassthroughZone` or minimal connected overlapping window.
    Active,
    /// Stage 1 of an overlapping window: fetching ONLY the sort-key column across participating runs.
    FetchingKeys,
    /// Stage 2 of an overlapping window: fetching payload columns ONLY for `LoserTree`-winning rows.
    FetchingPayloads,
    /// A CPU task has been handed to the host.
    Computing,
    /// All $K$ sorted runs are completely merged.
    Done,
}

/// Associative payload-folding behavior when [`crate::kernel::DuplicateKeyPolicy::Combine`] collapses equal keys across runs.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum PayloadCombineMode {
    /// Sums numeric payload columns (`Int*`, `UInt*`, `Float*`) across matching runs (`0 -> K-1`)
    /// and selects the newest non-null value on non-numeric (`Utf8`/`Binary`/`Bool`) payload columns
    /// (matching ClickHouse `SummingMergeTree` / LSM counter semantics).
    #[default]
    SumNumeric,
    /// Selects the newest non-null payload value per column across matching runs (`0 -> K-1`),
    /// preserving older non-null column values when a newer run writes `NULL` (partial-row upsert).
    LatestNonNull,
}

/// Execution telemetry recorded by [`super::Merge`] across passthrough zones and overlapping windows.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct MergeStats {
    /// Number of non-overlapping zones emitted via `MergeProgress::PassthroughZone` with 0 decode & 0 data I/O.
    pub passthrough_zones: usize,
    /// Total rows covered by `PassthroughZone` emissions.
    pub passthrough_rows: u64,
    /// Number of overlapping multi-run key windows merged via `LoserTree`.
    pub merged_windows: usize,
    /// Number of source key pages decoded. Retained suffixes do not count again.
    pub key_pages: usize,
    /// Peak visible rows across resident key pages (including retained backing arrays).
    pub peak_buffered_rows: usize,
    /// Total rows emitted in `MergeProgress::Batch` arrays from overlapping windows.
    pub rows_emitted: u64,
    /// Older duplicate rows discarded by `LastWriteWins` BEFORE payload I/O & decode!
    pub superseded_rows: u64,
    /// Multi-run key groups folded under `DuplicateKeyPolicy::Combine`.
    pub combined_groups: u64,
    /// `IoRequest`s issued for auxiliary zone-statistics segments.
    pub zone_meta_io_requests: usize,
    /// Stage-1 `IoRequest`s issued for sort-key columns in overlapping windows.
    pub key_io_requests: usize,
    /// Stage-2 `IoRequest`s issued for payload columns of winning rows only.
    pub payload_io_requests: usize,
    /// Participating stream-windows whose Stage-2 payload I/O was 100% skipped because 0 rows won!
    pub skipped_payload_runs: usize,
}

/// Progress result returned by [`super::Merge::step`].
#[derive(Debug)]
pub enum MergeProgress {
    /// A disjoint zone that can be copied without a key or payload read.
    /// The range is in the source plan's physical coordinates, before deletes.
    /// Every position in it is visible. Earlier positions may have been removed.
    PassthroughZone {
        source_idx: usize,
        plan: Arc<Plan>,
        source_row_range: Range<u64>,
    },
    /// Materialized merged `ArrayRef` batch from an overlapping key window.
    Batch(ArrayRef),
    /// Execute once and return the result to [`super::Merge::complete`].
    /// This merge waits for every slot in its current read batch before
    /// issuing compute. It submits dependent reads only on a later step.
    Compute(ComputeWork),
    /// Service queued I/O and resume on another turn. No external wake is promised.
    Yield,
    /// Waiting for reads or a previously issued computation.
    Blocked(Waiter),
    /// Compaction finished across all $K$ runs.
    Done,
}
