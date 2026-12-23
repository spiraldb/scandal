//! Block cache values retain their allocation grants across eviction,
//! routing changes, cache hits and runtime shutdown.
use super::RuntimeBlockKey;
use scandal::budget::{CacheTier, ResidentBytesPermit, S3FifoCache, S3FifoStats, SegmentBudget};
use std::ops::Range;
use std::sync::Arc;
use vortex_buffer::ByteBuffer;

// Keep both edges of a block independently. Adjacent reads can end and
// start within the same block without either covering the other's bytes.
// Only whole blocks may use the persistent cache.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub(super) enum Piece {
    Full,
    Prefix,
    Suffix,
}

/// The only insertion paths are an independently funded copy and a
/// pre-funded full block fetched by the router.
#[derive(Debug)]
pub struct RuntimeBlockCache {
    index: Arc<S3FifoCache<(RuntimeBlockKey, Piece), ByteBuffer>>,
    has_accountant: bool,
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
        let has_accountant = budget.accountant().is_some();
        Self {
            index: S3FifoCache::for_pool(data, pinned, block_size, &budget),
            has_accountant,
        }
    }

    #[inline]
    pub(super) fn has_accountant(&self) -> bool {
        self.has_accountant
    }

    pub(super) fn reserve(&self, bytes: usize) -> Option<ResidentBytesPermit> {
        self.index.reserve_item(bytes)
    }

    pub(super) fn store(
        &self,
        key: RuntimeBlockKey,
        bytes: ByteBuffer,
        grant: ResidentBytesPermit,
        tier: CacheTier,
    ) {
        self.insert((key, Piece::Full), bytes, grant, tier);
    }

    pub(super) fn store_funded(&self, key: RuntimeBlockKey, funded: ByteBuffer, tier: CacheTier) {
        self.insert_funded((key, Piece::Full), funded, tier);
    }

    pub(super) fn insert_funded(
        &self,
        key: (RuntimeBlockKey, Piece),
        funded: ByteBuffer,
        tier: CacheTier,
    ) {
        let weight = funded.len();
        self.index.insert(key, funded, weight, tier);
    }

    fn insert(
        &self,
        key: (RuntimeBlockKey, Piece),
        bytes: ByteBuffer,
        grant: ResidentBytesPermit,
        tier: CacheTier,
    ) {
        if let Ok(funded) = grant.attach_host(bytes) {
            self.insert_funded(key, funded, tier);
        }
    }

    pub(super) fn should_insert_edge(
        &self,
        key: &RuntimeBlockKey,
        piece: Piece,
        len: usize,
    ) -> bool {
        debug_assert!(piece != Piece::Full);
        !self.contains(key)
            && !self
                .index
                .resident_weight(&(*key, piece))
                .is_some_and(|n| n >= len)
    }

    pub(super) fn copy(&self, key: RuntimeBlockKey, bytes: &[u8], tier: CacheTier) {
        if let Some(grant) = self.reserve(bytes.len()) {
            self.store(key, ByteBuffer::copy_from(bytes), grant, tier);
        }
    }

    /// Returned aliases carry the original grant even after eviction.
    #[must_use]
    pub fn get(&self, key: &RuntimeBlockKey) -> Option<ByteBuffer> {
        self.index.get(&(*key, Piece::Full))
    }

    /// Store only bytes already returned by an exact transfer. A fragment
    /// owns its own allocation so it cannot pin the rest of the response.
    pub(super) fn copy_edge(
        &self,
        key: RuntimeBlockKey,
        piece: Piece,
        bytes: &[u8],
        tier: CacheTier,
    ) {
        if !self.should_insert_edge(&key, piece, bytes.len()) {
            return;
        }
        if let Some(grant) = self.reserve(bytes.len()) {
            self.insert((key, piece), ByteBuffer::copy_from(bytes), grant, tier);
        }
    }

    /// Only a covering piece can satisfy a lookup. A short edge is not a
    /// hit. Count at most one miss, on the final full-block probe.
    pub(super) fn slice(
        &self,
        key: RuntimeBlockKey,
        width: usize,
        part: Range<usize>,
        preflight: bool,
    ) -> Option<ByteBuffer> {
        if part.end < width
            && let Some(hit) = self
                .index
                .get_if_present_with_min_weight(&(key, Piece::Prefix), part.end)
        {
            return Some(hit.slice_unaligned(part));
        }
        if part.start > 0
            && let Some(hit) = self
                .index
                .get_if_present_with_min_weight(&(key, Piece::Suffix), width - part.start)
        {
            let start = width.checked_sub(hit.len())?;
            return Some(hit.slice_unaligned(part.start - start..part.end - start));
        }
        let full = if preflight {
            self.index.get_if_present(&(key, Piece::Full))
        } else {
            self.get(&key)
        }?;
        (part.end <= full.len()).then(|| full.slice_unaligned(part))
    }

    /// Does the index currently hold this key?
    #[must_use]
    pub fn contains(&self, key: &RuntimeBlockKey) -> bool {
        self.index.contains(&(*key, Piece::Full))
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
