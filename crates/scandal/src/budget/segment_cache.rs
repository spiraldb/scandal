//! LRU `SegmentCache` storing detached raw segments (`R4`, `S9`).

use std::fmt;
use std::hash::BuildHasher;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use hashbrown::HashMap;
use parking_lot::RwLock;
use rustc_hash::FxBuildHasher;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};

/// Policy helper implementing **Detach-on-Retain** (`slice_len * 4 < parent_len`, `R4`, `S9`).
///
/// Because `vortex_buffer::Buffer::backing` is `pub(crate)`, external crates cannot inspect the
/// underlying allocation capacity of an arbitrary `ByteBuffer`. `DetachPolicy` runs directly at
/// the physical slice boundary in `scandal::io` and `scandal::budget` where `parent_len` is known,
/// copying sparse slices (`slice_len * 4 < parent_len`) into fresh tight `ByteBuffer`s so retaining
/// a 4 KiB dictionary, footer, or `EntryState::Held` slice never pins a 16 MiB coalesced buffer!
#[derive(Debug, Default)]
pub struct DetachPolicy;

impl DetachPolicy {
    /// Ratio threshold: detach whenever `slice_len * 4 < parent_len` (< 25% utilization).
    pub const DETACH_MULTIPLIER: usize = 4;

    /// Returns `true` if a slice of `slice_len` cut from `parent_len` must be copied to detach
    /// from the parent backing allocation.
    #[inline]
    #[must_use]
    pub const fn should_detach(slice_len: usize, parent_len: usize) -> bool {
        slice_len > 0 && slice_len.saturating_mul(Self::DETACH_MULTIPLIER) < parent_len
    }

    /// Cuts `range` from `parent` with `alignment` while enforcing Detach-on-Retain when `retain` is `true`
    /// (or when pointer alignment requires a copy).
    #[must_use]
    pub fn slice_host(
        parent: &ByteBuffer,
        range: Range<usize>,
        alignment: Alignment,
        retain: bool,
    ) -> ByteBuffer {
        let slice_len = range.len();
        if slice_len == 0 {
            return ByteBuffer::empty_aligned(alignment);
        }

        let parent_len = parent.len();
        let sub_slice = &parent.as_slice()[range];

        if (retain && Self::should_detach(slice_len, parent_len))
            || parent.alignment() < alignment
            || !alignment.is_ptr_aligned(sub_slice.as_ptr())
        {
            ByteBuffer::copy_from_aligned(sub_slice, alignment)
        } else {
            parent.slice_ref_with_alignment(sub_slice, alignment)
        }
    }

    /// Cuts `range` from `parent` (`BufferHandle`) with `alignment`, detaching host slices when `retain` is `true`
    /// and `slice_len * 4 < parent_len`.
    #[must_use]
    pub fn slice_handle(
        parent: &BufferHandle,
        range: Range<usize>,
        alignment: Alignment,
        retain: bool,
    ) -> BufferHandle {
        if let Some(host) = parent.as_host_opt() {
            BufferHandle::new_host(Self::slice_host(host, range, alignment, retain))
        } else {
            let sliced = parent.slice(range);
            if sliced.is_ptr_aligned(alignment) {
                sliced
            } else {
                sliced.clone().ensure_aligned(alignment).unwrap_or(sliced)
            }
        }
    }

    /// Produces an unconditionally standalone copy of `buf` when `parent_len` exceeds `4 * buf.len()`.
    #[must_use]
    pub fn ensure_detached(buf: BufferHandle, parent_len: usize) -> BufferHandle {
        let slice_len = buf.len();
        if Self::should_detach(slice_len, parent_len)
            && let Some(host) = buf.as_host_opt()
        {
            return BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                host.as_slice(),
                host.alignment(),
            ));
        }
        buf
    }
}

/// Composite key identifying a cached raw segment or decompressed ORC block (`R4`, `R17`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub object_id: u32,
    pub stream_id: u32,
    pub offset: u64,
    pub len: u32,
}

impl CacheKey {
    /// Creates a `CacheKey` for a byte range on `object_id` (`stream_id = 0`).
    #[must_use]
    pub const fn segment(object_id: u32, offset: u64, len: u32) -> Self {
        Self {
            object_id,
            stream_id: 0,
            offset,
            len,
        }
    }

    /// Creates a `CacheKey` qualified by sub-stream (e.g., ORC `(ObjectId, stream_id, block_off)`).
    #[must_use]
    pub const fn stream_block(object_id: u32, stream_id: u32, offset: u64, len: u32) -> Self {
        Self {
            object_id,
            stream_id,
            offset,
            len,
        }
    }
}

const NONE_IDX: u32 = u32::MAX;

struct CacheNode {
    key: CacheKey,
    buffer: BufferHandle,
    byte_len: usize,
    accessed: AtomicBool,
    prev: u32,
    next: u32,
}

struct LruArena {
    index: HashMap<CacheKey, u32, FxBuildHasher>,
    nodes: Vec<Option<CacheNode>>,
    free_slots: Vec<u32>,
    /// Most-recently-used index.
    head: u32,
    /// Least-recently-used index (evicted first).
    tail: u32,
    cached_bytes: usize,
    max_single_segment_bytes: usize,
}

impl LruArena {
    fn new(max_single_segment_bytes: usize) -> Self {
        Self {
            index: HashMap::with_hasher(FxBuildHasher),
            nodes: Vec::new(),
            free_slots: Vec::new(),
            head: NONE_IDX,
            tail: NONE_IDX,
            cached_bytes: 0,
            max_single_segment_bytes,
        }
    }

    fn detach_node(&mut self, idx: u32) {
        let Some(node) = self.nodes[idx as usize].as_ref() else {
            return;
        };
        let prev = node.prev;
        let next = node.next;

        if prev != NONE_IDX {
            if let Some(p) = self.nodes[prev as usize].as_mut() {
                p.next = next;
            }
        } else {
            self.head = next;
        }

        if next != NONE_IDX {
            if let Some(n) = self.nodes[next as usize].as_mut() {
                n.prev = prev;
            }
        } else {
            self.tail = prev;
        }
    }

    fn attach_front(&mut self, idx: u32) {
        let old_head = self.head;
        if let Some(node) = self.nodes[idx as usize].as_mut() {
            node.prev = NONE_IDX;
            node.next = old_head;
        }
        if old_head != NONE_IDX {
            if let Some(h) = self.nodes[old_head as usize].as_mut() {
                h.prev = idx;
            }
        } else {
            self.tail = idx;
        }
        self.head = idx;
    }

    fn remove_idx(&mut self, idx: u32) -> Option<CacheNode> {
        self.detach_node(idx);
        let node = self.nodes[idx as usize].take()?;
        let _ = self.index.remove(&node.key);
        self.cached_bytes = self.cached_bytes.saturating_sub(node.byte_len);
        self.free_slots.push(idx);
        Some(node)
    }

    fn get(&self, key: &CacheKey) -> Option<BufferHandle> {
        let idx = *self.index.get(key)?;
        let node = self.nodes[idx as usize].as_ref()?;
        if !node.accessed.load(Ordering::Relaxed) {
            node.accessed.store(true, Ordering::Relaxed);
        }
        Some(node.buffer.clone())
    }

    /// Inserts `buffer` (already detached) and returns `(added_bytes, replaced_bytes)`.
    fn insert(&mut self, key: CacheKey, buffer: BufferHandle) -> (usize, usize) {
        let byte_len = buffer.len();
        if byte_len > self.max_single_segment_bytes {
            return (0, 0);
        }

        if let Some(&existing_idx) = self.index.get(&key) {
            let old_len = self.nodes[existing_idx as usize]
                .as_ref()
                .map_or(0, |n| n.byte_len);
            if let Some(node) = self.nodes[existing_idx as usize].as_mut() {
                node.buffer = buffer;
                node.byte_len = byte_len;
                *node.accessed.get_mut() = true;
            }
            self.cached_bytes = self
                .cached_bytes
                .saturating_sub(old_len)
                .saturating_add(byte_len);
            if existing_idx != self.head {
                self.detach_node(existing_idx);
                self.attach_front(existing_idx);
            }
            return (byte_len, old_len);
        }

        let idx = if let Some(slot) = self.free_slots.pop() {
            self.nodes[slot as usize] = Some(CacheNode {
                key,
                buffer,
                byte_len,
                accessed: AtomicBool::new(false),
                prev: NONE_IDX,
                next: NONE_IDX,
            });
            slot
        } else {
            let Ok(slot) = u32::try_from(self.nodes.len()) else {
                return (0, 0);
            };
            self.nodes.push(Some(CacheNode {
                key,
                buffer,
                byte_len,
                accessed: AtomicBool::new(false),
                prev: NONE_IDX,
                next: NONE_IDX,
            }));
            slot
        };

        self.index.insert(key, idx);
        self.cached_bytes = self.cached_bytes.saturating_add(byte_len);
        self.attach_front(idx);
        (byte_len, 0)
    }

    /// Evicts least-recently-used entries until at least `target_reclaim` bytes are freed
    /// (or the cache empties). Drops evicted `BufferHandle`s into `dropped_out` so callers
    /// release memory outside the lock!
    fn evict_bytes(&mut self, target_reclaim: usize, dropped_out: &mut Vec<BufferHandle>) -> usize {
        let mut reclaimed = 0usize;
        while reclaimed < target_reclaim && self.tail != NONE_IDX {
            let victim = self.tail;
            if let Some(node) = self.nodes[victim as usize].as_mut()
                && *node.accessed.get_mut()
            {
                *node.accessed.get_mut() = false;
                if victim != self.head {
                    self.detach_node(victim);
                    self.attach_front(victim);
                }
                continue;
            }
            if let Some(node) = self.remove_idx(victim) {
                reclaimed = reclaimed.saturating_add(node.byte_len);
                dropped_out.push(node.buffer);
            } else {
                break;
            }
        }
        reclaimed
    }
}

const DEFAULT_SHARDS: usize = 64;

#[repr(align(64))]
struct CacheShard {
    arena: RwLock<LruArena>,
}

/// Intrusive-arena $O(1)$ sharded LRU cache of detached raw segments (`R3`, `R4`, `S9`).
///
/// Enforces Detach-on-Retain (`slice_len * 4 < parent_len`) on every insertion so cached slices
/// never pin oversized coalesced buffers, and drops evicted buffers outside the internal mutex.
#[derive(Clone)]
pub struct SegmentCache {
    inner: Arc<SegmentCacheInner>,
}

struct SegmentCacheInner {
    cached_bytes_atomic: AtomicUsize,
    shards: Box<[CacheShard]>,
    shard_mask: usize,
    evict_cursor: AtomicUsize,
}

impl SegmentCacheInner {
    #[inline]
    fn shard_idx(&self, key: &CacheKey) -> usize {
        (FxBuildHasher.hash_one(key) as usize) & self.shard_mask
    }
}

impl fmt::Debug for SegmentCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentCache")
            .field("cached_bytes", &self.cached_bytes())
            .field("len", &self.len())
            .finish()
    }
}

impl SegmentCache {
    /// Creates a `SegmentCache` rejecting individual segments larger than `max_single_segment_bytes`.
    #[must_use]
    pub fn new(max_single_segment_bytes: usize) -> Self {
        Self::with_shards(max_single_segment_bytes, DEFAULT_SHARDS)
    }

    /// Creates a `SegmentCache` with `num_shards` (rounded up to a power of two, clamped to `1..=64`).
    #[must_use]
    pub fn with_shards(max_single_segment_bytes: usize, num_shards: usize) -> Self {
        let num_shards = num_shards.clamp(1, DEFAULT_SHARDS).next_power_of_two();
        let shards = (0..num_shards)
            .map(|_| CacheShard {
                arena: RwLock::new(LruArena::new(max_single_segment_bytes)),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            inner: Arc::new(SegmentCacheInner {
                cached_bytes_atomic: AtomicUsize::new(0),
                shards,
                shard_mask: num_shards - 1,
                evict_cursor: AtomicUsize::new(0),
            }),
        }
    }

    /// Lock-free atomic read of total bytes currently held in the cache.
    #[inline]
    #[must_use]
    pub fn cached_bytes(&self) -> usize {
        self.inner.cached_bytes_atomic.load(Ordering::Acquire)
    }

    /// Returns the number of cached segments.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner
            .shards
            .iter()
            .map(|s| s.arena.read().index.len())
            .sum()
    }

    /// Returns `true` if no segments are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Looks up `key` and promotes it to MRU on hit ($O(1)$, zero allocations).
    #[must_use]
    pub fn get(&self, key: &CacheKey) -> Option<BufferHandle> {
        let idx = self.inner.shard_idx(key);
        self.inner.shards[idx].arena.read().get(key)
    }

    /// Inserts a slice or buffer originating from `parent_len` bytes, detaching first if
    /// `buffer.len() * 4 < parent_len` (`R4`, `S9`).
    pub fn insert_from_parent(
        &self,
        key: CacheKey,
        buffer: BufferHandle,
        parent_len: usize,
    ) -> (usize, usize) {
        let detached = DetachPolicy::ensure_detached(buffer, parent_len);
        let idx = self.inner.shard_idx(&key);
        let (added, replaced) = {
            let mut guard = self.inner.shards[idx].arena.write();
            let (added, replaced) = guard.insert(key, detached);
            if added > replaced {
                self.inner
                    .cached_bytes_atomic
                    .fetch_add(added - replaced, Ordering::Release);
            } else if replaced > added {
                self.inner
                    .cached_bytes_atomic
                    .fetch_sub(replaced - added, Ordering::Release);
            }
            (added, replaced)
        };
        (added, replaced)
    }

    /// Evicts at least `target_reclaim` bytes in LRU order, freeing allocations outside the lock.
    pub fn evict_at_least(&self, target_reclaim: usize) -> usize {
        if target_reclaim == 0 || self.cached_bytes() == 0 {
            return 0;
        }
        let mut dropped = Vec::new();
        let num_shards = self.inner.shards.len();
        let start = self.inner.evict_cursor.fetch_add(1, Ordering::Relaxed) & self.inner.shard_mask;
        let mut reclaimed = 0usize;

        for offset in 0..num_shards {
            if reclaimed >= target_reclaim {
                break;
            }
            let remaining = target_reclaim - reclaimed;
            let idx = (start + offset) & self.inner.shard_mask;
            let r = {
                let mut guard = self.inner.shards[idx].arena.write();
                let r = guard.evict_bytes(remaining, &mut dropped);
                if r > 0 {
                    self.inner
                        .cached_bytes_atomic
                        .fetch_sub(r, Ordering::Release);
                }
                r
            };
            reclaimed = reclaimed.saturating_add(r);
        }

        drop(dropped);
        reclaimed
    }

    /// Removes a specific cached key, returning its byte length if present.
    pub fn remove(&self, key: &CacheKey) -> usize {
        let idx = self.inner.shard_idx(key);
        let mut guard = self.inner.shards[idx].arena.write();
        let removed_buf = guard
            .index
            .get(key)
            .copied()
            .and_then(|node_idx| guard.remove_idx(node_idx));
        if let Some(node) = removed_buf {
            self.inner
                .cached_bytes_atomic
                .fetch_sub(node.byte_len, Ordering::Release);
            node.byte_len
        } else {
            0
        }
    }

    /// Clears the entire cache, returning total reclaimed bytes.
    pub fn clear(&self) -> usize {
        self.evict_at_least(usize::MAX)
    }
}
