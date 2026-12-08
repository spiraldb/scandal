// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Relaxed segment-only memory budget and detached LRU segment cache.

pub mod s3_fifo;
pub mod segment_budget;
pub mod segment_cache;

pub use s3_fifo::{CacheTier, PinnedKind, S3FifoCache, S3FifoStats};
pub use segment_budget::{
    BudgetAcquire, BudgetIntent, CachedPermit, HostMemoryAccountant, PioneerGuard, PioneerKey,
    SegmentBudget, SegmentPermit,
};
pub use segment_cache::{CacheKey, DetachPolicy, SegmentCache};
