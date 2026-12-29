//! Optional bounded reuse for Vortex buffers owned by a host session.
//! The host chooses the backing allocator and the ceiling. This cache owns
//! only idle storage, independently of the scheduler's live segment budget.

use std::alloc::Layout;
use std::collections::VecDeque;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};

use allocator_api2::alloc::{AllocError, Allocator};
use parking_lot::Mutex;
use vortex::buffer::BufferAllocator;

// Leave small allocations on the host's fast path. Reuse matters most
// for buffers large enough to trigger virtual memory operations.
const MIN_BYTES: usize = 128 * 1024;
const MAX_BYTES: usize = 2 * 1024 * 1024;
const MAX_SHARDS: usize = 32;

thread_local! {
    // Only the slot number is thread-local. Cached allocations are always
    // owned by the pool and released with the host session.
    static SLOT: usize = {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed)
    };
}

/// Decorates a host allocator with an exact-layout cache. Install it with
/// `MemorySessionExt::with_allocator` to share storage across decoders.
/// Each worker has a preferred shard. Contention falls back to the host. An allocation cannot
/// enter the pool until its last owner (including any slice) lets go.
#[derive(Debug)]
pub struct BufferPool<A: BufferAllocator> {
    host: A,
    account: Option<crate::allocator::Account>,
    capacity: usize,
    shards: Box<[Mutex<Idle>]>,
}

#[derive(Debug)]
#[repr(align(64))]
struct Idle {
    blocks: VecDeque<Block>,
    bytes: usize,
}

#[derive(Debug)]
struct Block {
    ptr: NonNull<u8>,
    layout: Layout,
}

// SAFETY: a block is uniquely owned, with no live views, and can only be
// used with the pool's Send + Sync host allocator.
unsafe impl Send for Block {}

impl<A: BufferAllocator> BufferPool<A> {
    /// Bound idle storage in requested layout bytes. Any extra padding or
    /// accounting overhead internal to the host allocator is excluded.
    #[must_use]
    pub fn new(host: A, capacity: usize) -> Self {
        let count = (capacity / MAX_BYTES).clamp(1, MAX_SHARDS);
        let capacity = (capacity / count).min(MAX_BYTES);
        let shards = (0..count)
            .map(|_| {
                Mutex::new(Idle {
                    blocks: VecDeque::with_capacity(capacity / MIN_BYTES),
                    bytes: 0,
                })
            })
            .collect();
        Self {
            host,
            account: None,
            capacity,
            shards,
        }
    }

    pub(crate) fn accounted(mut self, account: crate::allocator::Account) -> Self {
        self.account = Some(account);
        self
    }

    fn shard(&self) -> &Mutex<Idle> {
        &self.shards[SLOT.with(|slot| slot % self.shards.len())]
    }

    /// Release idle allocations without holding a mutex across host calls.
    /// A concurrent return can replenish the pool while this runs.
    pub fn trim(&self) {
        for shard in &self.shards {
            let blocks: Vec<Block> = {
                let mut idle = shard.lock();
                if let Some(account) = &self.account {
                    account.update(-(idle.bytes as i64));
                }
                idle.bytes = 0;
                idle.blocks.drain(..).collect()
            };
            for block in blocks {
                // SAFETY: draining transfers unique ownership of each idle allocation.
                unsafe { self.host.deallocate(block.ptr, block.layout) };
            }
        }
    }

    fn eligible(&self, layout: Layout) -> bool {
        (MIN_BYTES..=self.capacity).contains(&layout.size())
    }

    fn take(&self, layout: Layout) -> Option<Block> {
        let mut idle = self.shard().try_lock()?;
        let index = idle.blocks.iter().rposition(|b| b.layout == layout)?;
        let block = idle.blocks.swap_remove_back(index)?;
        idle.bytes -= layout.size();
        if let Some(account) = &self.account {
            account.update(-(layout.size() as i64));
        }
        Some(block)
    }

    fn put(&self, block: Block) -> Option<Block> {
        let Some(mut idle) = self.shard().try_lock() else {
            return Some(block);
        };
        let size = block.layout.size();
        let mut release = None;
        if size > self.capacity - idle.bytes {
            // Rotate one cold entry. Avoid draining many small buffers for
            // a single large request.
            if idle
                .blocks
                .front()
                .is_none_or(|b| size > self.capacity - idle.bytes + b.layout.size())
            {
                return Some(block);
            }
            if let Some(old) = idle.blocks.pop_front() {
                idle.bytes -= old.layout.size();
                release = Some(old);
            }
        }
        if let Some(account) = &self.account {
            account.update(size as i64 - release.as_ref().map_or(0, |b| b.layout.size() as i64));
        }
        idle.bytes += size;
        idle.blocks.push_back(block);
        release
    }
}

// SAFETY: return only the requested size, including on a host over-allocation.
// Thus every legal deallocation uses the exact original size and alignment.
// Idle blocks belong to this allocator alone and leave the mutex exactly once.
unsafe impl<A: BufferAllocator> Allocator for BufferPool<A> {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = if self.eligible(layout)
            && let Some(block) = self.take(layout)
        {
            block.ptr
        } else {
            self.host
                .allocate(layout)
                .or_else(|_| {
                    // An unrelated cached layout may be holding the host's last credit.
                    self.trim();
                    self.host.allocate(layout)
                })?
                .cast()
        };
        Ok(NonNull::slice_from_raw_parts(ptr, layout.size()))
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let mut block = Block { ptr, layout };
        if self.eligible(layout) {
            let Some(release) = self.put(block) else {
                return;
            };
            block = release;
        }
        // SAFETY: the caller surrendered this allocation or we evicted an
        // idle one from the same host. No allocator calls under the lock.
        unsafe { self.host.deallocate(block.ptr, block.layout) };
    }
}

impl<A: BufferAllocator> Drop for BufferPool<A> {
    fn drop(&mut self) {
        self.trim();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use allocator_api2::vec::Vec as AllocVec;
    use std::thread;
    use vortex::buffer::BufferAllocatorRef;

    #[test]
    fn aliases_delay_return_and_workers_can_reuse_storage() {
        let alloc = BufferAllocatorRef::new(BufferPool::new(
            BufferAllocatorRef::statically_allocated(),
            2 * MIN_BYTES,
        ));
        let mut values = alloc.with_capacity::<i32>(MIN_BYTES / size_of::<i32>());
        values.push(42);
        let frozen = values.freeze();
        let ptr = frozen.as_ptr();
        let slice = frozen.slice(0..1);
        drop(frozen);
        let concurrent = alloc.with_capacity::<i32>(MIN_BYTES / size_of::<i32>());
        assert_ne!(concurrent.as_ptr(), ptr);
        thread::spawn(move || {
            assert_eq!(slice.as_slice(), &[42]);
            drop(slice);
        })
        .join()
        .unwrap();
        let reused = alloc.zeroed::<i32>(MIN_BYTES / size_of::<i32>());
        assert_eq!(reused.as_ptr(), ptr);
        assert!(reused.as_slice().iter().all(|v| *v == 0));
    }

    #[test]
    fn parallel_returns_share_one_ceiling_and_trim_releases_every_shard() {
        let budget = 4 * MAX_BYTES;
        let pool = BufferPool::new(BufferAllocatorRef::statically_allocated(), budget);
        thread::scope(|scope| {
            for value in 0..8u8 {
                let pool = &pool;
                scope.spawn(move || {
                    let mut held = Vec::new();
                    for _ in 0..5 {
                        let mut block = AllocVec::with_capacity_in(MAX_BYTES / 2, pool);
                        block.push(value);
                        held.push(block);
                    }
                    assert!(held.iter().all(|b| b[0] == value));
                });
            }
        });
        let idle = || pool.shards.iter().map(|s| s.lock().bytes).sum::<usize>();
        assert!((1..=budget).contains(&idle()));
        pool.trim();
        assert_eq!(idle(), 0);
    }

    #[test]
    fn keeps_layouts_separate_and_bounds_idle_bytes() {
        let host = BufferAllocatorRef::statically_allocated();
        let pool = BufferPool::new(host, MIN_BYTES * 2);
        for align in [1, 64, 128, 256] {
            let layout = Layout::from_size_align(MIN_BYTES, align).unwrap();
            let block = pool.allocate_zeroed(layout).unwrap().cast::<u8>();
            assert_eq!(block.as_ptr().addr() % align, 0);
            // SAFETY: unique block obtained immediately above for this layout.
            unsafe { pool.deallocate(block, layout) };
            assert!(pool.shard().lock().bytes <= 2 * MIN_BYTES);
        }
        pool.trim();
        assert_eq!(pool.shard().lock().bytes, 0);
    }
}
