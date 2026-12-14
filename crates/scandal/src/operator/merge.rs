//! Merge sorted runs with [Merge::open_runs] and [Merge::step].
//!
//! On [MergeProgress::PassthroughZone], the writer checks source identity,
//! projection and schema before copying the indicated original rows. The
//! host services scheduler and budget wakeups as well as the operator's
//! waiter. Finishing the writer can still report an error after the last batch.

pub use crate::kernel::DuplicateKeyPolicy;
pub use crate::merge::key::ExtractedKeys;
pub use crate::merge::{
    Merge, MergeKey, MergeProgress, MergeState, MergeStats, PayloadCombineMode,
};
