//! Relaxed segment-only memory budget and detached LRU segment cache (`R3`, `R4`, `S0`, `S9`).

pub mod segment_budget;
pub mod segment_cache;

pub use segment_budget::{
    BudgetAcquire, BudgetIntent, CachedPermit, PioneerGuard, PioneerKey, SegmentBudget,
    SegmentPermit,
};
pub use segment_cache::{CacheKey, DetachPolicy, SegmentCache};
