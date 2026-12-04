//! Explicit state machine and 5-arm `MergeProgress` for Driver 3 (`Merge`).

use std::ops::Range;

use vortex_array::ArrayRef;

use crate::sync::Waiter;

/// Explicit state machine for `Merge`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MergeState {
    Active,
    Done,
}

/// 5-arm progress result from `Merge::step`.
#[derive(Debug)]
pub enum MergeProgress {
    PassthroughZone {
        source_idx: usize,
        row_range: Range<u64>,
    },
    Batch(ArrayRef),
    Yield,
    Blocked(Waiter),
    Done,
}
