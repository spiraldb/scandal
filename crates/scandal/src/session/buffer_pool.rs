//! Optional bounded reuse for Vortex buffers owned by a host session.
//! The host chooses the backing allocator and the ceiling. This cache owns
//! only idle storage, independently of the scheduler's live segment budget.

use std::alloc::Layout;
use std::collections::VecDeque;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::scan::MemoryAccount;
use allocator_api2::alloc::{AllocError, Allocator};
use parking_lot::Mutex;
use vortex_buffer::BufferAllocator;

// A smaller block costs its allocator no virtual memory operation.
const PAGE: usize = 1 << 12;

#[derive(Default)]
struct Class {
    blocks: Mutex<VecDeque<Block>>,
    occupied: AtomicBool,
}

impl Class {
    // Number pages from zero. Above sixteen pages each doubling drops
    // another low bit and adds eight slots to the preceding range.
    fn index(size: usize) -> (usize, usize) {
        let page = (size - 1) / PAGE;
        let shift = (page | 1).ilog2().saturating_sub(3) as usize;
        ((page >> shift) + 8 * shift, PAGE << shift)
    }

    fn pop(&self, align: Option<usize>) -> Option<Block> {
        if !self.occupied.load(Ordering::Relaxed) {
            return None;
        }
        let mut blocks = self.blocks.lock();
        let block = match align {
            Some(align) => {
                let i = blocks.iter().rposition(|b| b.layout.align() == align)?;
                blocks.remove(i)
            }
            None => blocks.pop_front(),
        };
        if blocks.is_empty() {
            self.occupied.store(false, Ordering::Relaxed);
        }
        block
    }
}

/// Decorates a host allocator with a cache of idle blocks. Install it with
/// `MemorySessionExt::with_allocator` to share storage across decoders.
/// Workers share one ceiling and reuse the newest matching block in a size class.
/// A block becomes idle only after its last owner releases it.
pub struct BufferPool<A: BufferAllocator> {
    host: A,
    account: Option<Box<dyn MemoryAccount>>,
    capacity: usize,
    idle: AtomicUsize,
    hand: AtomicUsize,
    classes: Box<[Class]>,
}

impl<A: BufferAllocator> std::fmt::Debug for BufferPool<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BufferPool")
            .field("host", &self.host)
            .field("capacity", &self.capacity)
            .finish_non_exhaustive()
    }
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
    /// Bound idle storage in size-class bytes. Any extra padding or
    /// accounting overhead internal to the host allocator is excluded.
    #[must_use]
    pub fn new(host: A, capacity: usize) -> Self {
        let count = if capacity < PAGE {
            0
        } else {
            Class::index(capacity).0 + 1
        };
        Self {
            host,
            account: None,
            capacity,
            idle: AtomicUsize::new(0),
            hand: AtomicUsize::new(0),
            classes: (0..count).map(|_| Class::default()).collect(),
        }
    }

    /// Mirror idle bytes, including class padding, into the host's account.
    #[must_use]
    pub fn accounted(mut self, account: impl MemoryAccount + 'static) -> Self {
        // Existing blocks belong to the previous account.
        self.trim();
        self.account = Some(Box::new(account));
        self
    }

    /// Release idle allocations without holding a mutex across host calls.
    /// A concurrent return can replenish the pool while this runs.
    pub fn trim(&self) {
        for class in &self.classes {
            let blocks = {
                let mut blocks = class.blocks.lock();
                class.occupied.store(false, Ordering::Relaxed);
                std::mem::take(&mut *blocks)
            };
            for block in blocks {
                self.leave(&block);
                self.free(block);
            }
        }
    }

    /// Account for a block that is no longer idle.
    fn leave(&self, block: &Block) {
        self.idle.fetch_sub(block.layout.size(), Ordering::Relaxed);
        if let Some(account) = &self.account {
            account.shrink(block.layout.size());
        }
    }

    fn free(&self, block: Block) {
        // SAFETY: the block came from this host with this layout and has no other owner.
        unsafe { self.host.deallocate(block.ptr, block.layout) };
    }

    /// Eight classes to a doubling, none closer than a page: a block is larger than its
    /// request by less than an eighth or less than a page.
    fn class(&self, layout: Layout) -> Option<(&Class, Layout)> {
        let size = layout.size();
        if size < PAGE || size > self.capacity {
            return None;
        }
        let (index, step) = Class::index(size);
        let rounded = size.next_multiple_of(step);
        if rounded > self.capacity {
            return None;
        }
        Some((
            &self.classes[index],
            Layout::from_size_align(rounded, layout.align()).ok()?,
        ))
    }

    fn evict(&self) -> Option<Block> {
        for _ in &self.classes {
            let index = self.hand.fetch_add(1, Ordering::Relaxed) % self.classes.len();
            if let Some(block) = self.classes[index].pop(None) {
                return Some(block);
            }
        }
        None
    }

    fn put(&self, class: &Class, block: Block) {
        let size = block.layout.size();
        // Reserve space before publishing. A concurrent return can own
        // the remaining credit without having published its block yet.
        while self
            .idle
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |idle| {
                (idle <= self.capacity - size).then(|| idle + size)
            })
            .is_err()
        {
            let Some(old) = self.evict() else {
                self.free(block);
                return;
            };
            self.leave(&old);
            self.free(old);
        }
        if let Some(account) = &self.account {
            account.grow(size);
        }
        let mut blocks = class.blocks.lock();
        blocks.push_back(block);
        class.occupied.store(true, Ordering::Relaxed);
    }
}

// SAFETY: return only the requested size, including on a host over-allocation.
// Thus every legal deallocation uses the exact original size and alignment.
// Idle blocks belong to this allocator alone and leave the mutex exactly once.
unsafe impl<A: BufferAllocator> Allocator for BufferPool<A> {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let class = self.class(layout);
        let ptr = if let Some(block) = class.and_then(|(c, l)| c.pop(Some(l.align()))) {
            self.leave(&block);
            block.ptr
        } else {
            let layout = class.map_or(layout, |(_, l)| l);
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
        if let Some((class, layout)) = self.class(layout) {
            self.put(class, Block { ptr, layout });
        } else {
            // SAFETY: this layout was passed through unchanged.
            unsafe { self.host.deallocate(ptr, layout) };
        }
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
    use vortex_buffer::BufferAllocatorRef;

    /// The idle bytes, which must agree with the pool's own count.
    fn held(pool: &BufferPool<BufferAllocatorRef>) -> usize {
        let classes = pool.classes.iter().map(|c| c.blocks.lock());
        let bytes = classes.map(|s| s.iter().map(|b| b.layout.size()).sum::<usize>());
        let bytes = bytes.sum();
        assert_eq!(pool.idle.load(Ordering::Relaxed), bytes);
        bytes
    }

    #[test]
    fn a_worker_reuses_a_large_block_that_another_released() {
        let pool = BufferPool::new(BufferAllocatorRef::statically_allocated(), 8 << 20);
        let read = AllocVec::<u8, _>::with_capacity_in(5 << 20, &pool);
        let ptr = read.as_ptr().addr();
        thread::scope(|scope| {
            scope.spawn(move || drop(read));
        });
        let next = AllocVec::<u8, _>::with_capacity_in(5 << 20, &pool);
        assert_eq!(next.as_ptr().addr(), ptr);
    }

    #[test]
    fn nearby_requests_share_a_block_and_charge_the_full_class() {
        #[derive(Clone, Default)]
        struct Account(std::sync::Arc<AtomicUsize>);
        impl MemoryAccount for Account {
            fn grow(&self, bytes: usize) {
                self.0.fetch_add(bytes, Ordering::Relaxed);
            }
            fn shrink(&self, bytes: usize) {
                self.0.fetch_sub(bytes, Ordering::Relaxed);
            }
        }
        let account = Account::default();
        let pool = BufferPool::new(BufferAllocatorRef::statically_allocated(), PAGE * 2)
            .accounted(account.clone());
        let a = AllocVec::<u8, _>::with_capacity_in(PAGE + 1, &pool);
        let ptr = a.as_ptr();
        drop(a);
        assert_eq!(account.0.load(Ordering::Relaxed), PAGE * 2);
        let b = AllocVec::<u8, _>::with_capacity_in(PAGE * 2, &pool);
        assert_eq!(b.as_ptr(), ptr);
        assert_eq!(account.0.load(Ordering::Relaxed), 0);
        drop(b);
        let next = Account::default();
        let pool = pool.accounted(next.clone());
        assert_eq!(account.0.load(Ordering::Relaxed), 0);
        drop(pool);
        assert_eq!(next.0.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn aliases_delay_return_and_workers_can_reuse_storage() {
        let alloc = BufferAllocatorRef::new(BufferPool::new(
            BufferAllocatorRef::statically_allocated(),
            2 * PAGE,
        ));
        let mut values = alloc.with_capacity::<i32>(PAGE / size_of::<i32>());
        values.push(42);
        let frozen = values.freeze();
        let ptr = frozen.as_ptr();
        let slice = frozen.slice(0..1);
        drop(frozen);
        let concurrent = alloc.with_capacity::<i32>(PAGE / size_of::<i32>());
        assert_ne!(concurrent.as_ptr(), ptr);
        thread::spawn(move || {
            assert_eq!(slice.as_slice(), &[42]);
            drop(slice);
        })
        .join()
        .unwrap();
        let reused = alloc.zeroed::<i32>(PAGE / size_of::<i32>());
        assert_eq!(reused.as_ptr(), ptr);
        assert!(reused.as_slice().iter().all(|v| *v == 0));
    }

    #[test]
    fn parallel_returns_share_one_ceiling_and_trim_releases_every_class() {
        let budget = 8 << 20;
        let pool = BufferPool::new(BufferAllocatorRef::statically_allocated(), budget);
        thread::scope(|scope| {
            for value in 0..8u8 {
                let pool = &pool;
                scope.spawn(move || {
                    let mut held = Vec::new();
                    for _ in 0..5 {
                        let mut block = AllocVec::with_capacity_in(1 << 20, pool);
                        block.push(value);
                        held.push(block);
                    }
                    assert!(held.iter().all(|b| b[0] == value));
                });
            }
        });
        let idle = held(&pool);
        assert!((1..=budget).contains(&idle));
        pool.trim();
        assert_eq!(held(&pool), 0);
    }

    #[test]
    fn keeps_layouts_separate_and_bounds_idle_bytes() {
        let host = BufferAllocatorRef::statically_allocated();
        let pool = BufferPool::new(host, PAGE * 2);
        for align in [1, 64, 128, 256] {
            let layout = Layout::from_size_align(PAGE, align).unwrap();
            let block = pool.allocate_zeroed(layout).unwrap().cast::<u8>();
            assert_eq!(block.as_ptr().addr() % align, 0);
            // SAFETY: unique block obtained immediately above for this layout.
            unsafe { pool.deallocate(block, layout) };
            assert!(held(&pool) <= 2 * PAGE);
        }
        pool.trim();
        assert_eq!(held(&pool), 0);
    }

    #[test]
    fn clock_evicts_oldest_and_lookup_prefers_newest() {
        let pool = BufferPool::new(BufferAllocatorRef::statically_allocated(), 5 * PAGE);
        let alloc = |n| AllocVec::<u8, _>::with_capacity_in(n * PAGE, &pool);
        let blocks = [alloc(1), alloc(1), alloc(1), alloc(2)];
        let newest = blocks[2].as_ptr();
        let middle = blocks[1].as_ptr();
        drop(blocks);
        drop(alloc(3));
        // The clock takes one page, then two, leaving two one-page blocks.
        assert_eq!(held(&pool), 5 * PAGE);
        let first = alloc(1);
        assert_eq!(first.as_ptr(), newest);
        assert_eq!(alloc(1).as_ptr(), middle);
    }
}
