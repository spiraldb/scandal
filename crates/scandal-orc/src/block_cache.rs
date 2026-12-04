//! Misaligned ORC compression block span calculation & detached `SegmentCache` (`R17`).

use std::ops::Range;

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;

use scandal::budget::DetachPolicy;
use scandal::io::ObjectId;

/// Cache key for a decompressed ORC compression block: `(object, stream_id, block_off)`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct OrcBlockKey {
    pub object: ObjectId,
    pub stream_id: u32,
    pub block_off: u64,
}

/// Detached cache of decompressed ORC compression blocks (`R17`, zero slice pinning).
#[derive(Debug, Default)]
pub struct OrcBlockCache {
    blocks: RwLock<FxHashMap<OrcBlockKey, BufferHandle>>,
}

impl OrcBlockCache {
    /// Creates an empty `OrcBlockCache`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Computes the misaligned compression block read span:
    /// `block_off .. block_off + compression_block_size + 3` (3-byte ORC header).
    #[must_use]
    pub fn compression_block_span(block_off: u64, compression_block_size: u32) -> (u64, u32) {
        (block_off, compression_block_size.saturating_add(3))
    }

    /// Looks up a cached decompressed block.
    #[must_use]
    pub fn get(&self, key: &OrcBlockKey) -> Option<BufferHandle> {
        self.blocks.read().get(key).cloned()
    }

    /// Inserts a detached decompressed block into the cache.
    pub fn insert(&self, key: OrcBlockKey, buf: BufferHandle) {
        self.blocks.write().insert(key, buf);
    }

    /// Slices `range` from `parent` with `DetachPolicy::slice_handle` (`R17`, zero slice pinning)
    /// and caches the detached handle.
    pub fn insert_slice(&self, key: OrcBlockKey, parent: &BufferHandle, range: Range<usize>) {
        let detached = DetachPolicy::slice_handle(parent, range, Alignment::new(1), true);
        self.blocks.write().insert(key, detached);
    }
}
