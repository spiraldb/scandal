//! Block cache values retain their allocation grants across eviction,
//! routing changes, cache hits and runtime shutdown.
use super::RuntimeBlockKey;
use scandal::budget::{CacheTier, CachedPermit, S3FifoCache, S3FifoStats, SegmentBudget};
use std::sync::Arc;
use vortex_buffer::ByteBuffer;

/// The only insertion paths are an independently funded copy and a
/// pre-funded full block fetched by the router.
#[derive(Debug)]
pub struct RuntimeBlockCache {
    index: Arc<S3FifoCache<RuntimeBlockKey, ByteBuffer>>,
    budget: SegmentBudget,
}

impl RuntimeBlockCache {
    /// A standalone cache for a router with no shared host ceiling.
    #[must_use]
    pub fn new(data: usize, pinned: usize) -> Self {
        Self::with_budget(data, pinned, 1, SegmentBudget::new(usize::MAX))
    }

    /// Each cache sharing a budget can shed optional blocks on pressure.
    #[must_use]
    pub fn with_budget(
        data: usize,
        pinned: usize,
        block_size: usize,
        budget: SegmentBudget,
    ) -> Self {
        let index = Arc::new(S3FifoCache::new_for_block_size(data, pinned, block_size));
        index.register(&budget);
        Self { index, budget }
    }

    pub(super) fn reserve(&self, bytes: usize) -> Option<CachedPermit> {
        self.budget.try_reserve_cached_external(bytes)
    }

    pub(super) fn store(
        &self,
        key: RuntimeBlockKey,
        bytes: ByteBuffer,
        grant: CachedPermit,
        tier: CacheTier,
    ) {
        let weight = bytes.len();
        if let Ok(funded) = grant.attach_host(bytes) {
            self.index.insert(key, funded, weight, tier);
        }
    }

    pub(super) fn copy(&self, key: RuntimeBlockKey, bytes: &[u8], tier: CacheTier) {
        if let Some(grant) = self.reserve(bytes.len()) {
            self.store(key, ByteBuffer::copy_from(bytes), grant, tier);
        }
    }

    /// Returned aliases carry the original grant even after eviction.
    #[must_use]
    pub fn get(&self, key: &RuntimeBlockKey) -> Option<ByteBuffer> {
        self.index.get(key)
    }
    pub(super) fn get_if_present(&self, key: &RuntimeBlockKey) -> Option<ByteBuffer> {
        self.index.get_if_present(key)
    }
    /// Does the index currently hold this key?
    #[must_use]
    pub fn contains(&self, key: &RuntimeBlockKey) -> bool {
        self.index.contains(key)
    }
    pub(super) fn is_disabled(&self) -> bool {
        self.index.is_disabled()
    }
    /// Current index weight, excluding evicted aliases.
    #[must_use]
    pub fn resident_bytes(&self) -> usize {
        self.index.resident_bytes()
    }
    /// Cache activity across all shards.
    #[must_use]
    pub fn stats(&self) -> S3FifoStats {
        self.index.stats()
    }
    pub(super) fn clear_reclaimed(&self) -> usize {
        self.index.clear_reclaimed()
    }
}
