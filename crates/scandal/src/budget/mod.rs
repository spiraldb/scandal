// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Relaxed segment-only memory budget and detached LRU segment cache.

mod buffer_pool;
pub mod s3_fifo;
pub mod segment_budget;
pub mod segment_cache;

pub use buffer_pool::BufferPool;
pub use s3_fifo::{CacheTier, PinnedKind, S3FifoCache, S3FifoStats};
pub use segment_budget::{
    ActiveBytesPermit, BudgetAcquire, BudgetIntent, HostMemoryAccountant, PioneerKey,
    PioneerRegistration, ResidentBytesPermit, SegmentBudget,
};
pub use segment_cache::DetachPolicy;
