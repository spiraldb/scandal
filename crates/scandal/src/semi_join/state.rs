//! Explicit state machine and 5-arm `ProbeProgress` for Driver 2 (`SemiJoin`).

use vortex_array::ArrayRef;

use crate::sync::Waiter;

/// Explicit state machine for `SemiJoin`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SemiJoinState {
    NeedKeys,
    Probing,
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
