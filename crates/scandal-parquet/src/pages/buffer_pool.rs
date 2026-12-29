//! Contention-free two-tier (thread-local + global overflow) scratch buffer pool for Parquet page
//! decompression and multi-segment stitching.
//!
//! Eliminates macOS/Linux kernel `mmap` / `munmap` (`mach_vm_map` `vm_map` lock + 16-core TLB
//! shootdown IPIs) on `[16 KiB ..= 8 MiB]` page buffers by keeping up to 16 pre-faulted buffers
//! (`<= 2 MiB` per thread, each `<= 256 KiB`) in each worker thread's zero-lock TLS cache and
//! spilling cross-thread `Bytes::from_owner` drops and oversized buffers into a `try_lock` global
//! ring (`128` slots).

use std::cell::RefCell;

use bytes::Bytes;
use parking_lot::Mutex;
use vortex_buffer::{Alignment, Buffer, BufferMut};

const MIN_POOLED_BYTES: usize = 16 * 1024;
/// Upper capacity bound for thread-local scratch retention so worker TLS memory stays tightly
/// bounded on every host without requiring explicit host idle callbacks.
const MAX_LOCAL_BUF_CAP: usize = 256 * 1024;
const MAX_POOLED_BUF_CAP: usize = 8 * 1024 * 1024;
const MAX_LOCAL_POOL_BYTES: usize = 2 * 1024 * 1024;
const MAX_LOCAL_BUFFERS: usize = 16;
const MAX_POOLED_BUFFERS: usize = 128;

static RELEASED_BUFFERS: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());

thread_local! {
    static LOCAL_BUFFERS: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

/// Reusable byte buffer backed by a two-tier contention-free pool for Parquet page payloads.
#[derive(Debug)]
pub struct PageBuffer {
    buf: Vec<u8>,
}

/// Zero-contention pool facade for acquiring [`PageBuffer`]s.
#[derive(Debug, Default)]
pub struct PageBufferPool;

impl PageBufferPool {
    /// Acquires a [`PageBuffer`] with at least `capacity` bytes reserved.
    ///
    /// Checks the calling thread's zero-lock TLS pool first (hot cache + pre-faulted VM pages),
    /// then the non-blocking global `RELEASED_BUFFERS` overflow pool, before allocating.
    #[must_use]
    pub fn acquire(capacity: usize) -> PageBuffer {
        if (MIN_POOLED_BYTES..=MAX_POOLED_BUF_CAP).contains(&capacity) {
            let take_local = || {
                LOCAL_BUFFERS
                    .try_with(|cell| {
                        let Ok(mut local) = cell.try_borrow_mut() else {
                            return None;
                        };
                        Self::take_best_fit(&mut local, capacity)
                    })
                    .ok()
                    .flatten()
            };
            let take_global = || {
                RELEASED_BUFFERS
                    .try_lock()
                    .and_then(|mut pool| Self::take_best_fit(&mut pool, capacity))
            };
            if capacity > MAX_LOCAL_BUF_CAP {
                if let Some(buf) = take_global().or_else(take_local) {
                    return PageBuffer { buf };
                }
            } else if let Some(buf) = take_local().or_else(take_global) {
                return PageBuffer { buf };
            }
        }
        PageBuffer {
            buf: Vec::with_capacity(capacity),
        }
    }

    #[inline]
    fn take_best_fit(pool: &mut Vec<Vec<u8>>, capacity: usize) -> Option<Vec<u8>> {
        let max_reusable_cap = capacity.saturating_mul(4).max(256 * 1024);
        if let Some(best_idx) = pool
            .iter()
            .enumerate()
            .filter(|(_, b)| b.capacity() >= capacity && b.capacity() <= max_reusable_cap)
            .min_by_key(|(_, b)| b.capacity())
            .map(|(idx, _)| idx)
        {
            let mut buf = pool.swap_remove(best_idx);
            buf.clear();
            return Some(buf);
        }
        // Reuse the largest pre-faulted buffer smaller than `capacity` and grow it in-place rather
        // than leaving smaller buffers stranded when page sizes drift upward.
        if let Some(largest_idx) = pool
            .iter()
            .enumerate()
            .filter(|(_, b)| b.capacity() < capacity)
            .max_by_key(|(_, b)| b.capacity())
            .map(|(idx, _)| idx)
        {
            let mut buf = pool.swap_remove(largest_idx);
            buf.clear();
            buf.reserve(capacity);
            return Some(buf);
        }
        None
    }
}

impl PageBuffer {
    /// Mutable access to the underlying `Vec<u8>` while populating decompressed or stitched bytes.
    #[inline]
    pub fn as_mut_vec(&mut self) -> &mut Vec<u8> {
        &mut self.buf
    }

    /// Converts this `PageBuffer` into `Bytes`, retaining pool ownership when its capacity falls
    /// within `[16 KiB ..= 8 MiB]` so dropping the last slice recycles the allocation.
    #[must_use]
    pub fn into_bytes(mut self) -> Bytes {
        if (MIN_POOLED_BYTES..=MAX_POOLED_BUF_CAP).contains(&self.buf.capacity()) {
            Bytes::from_owner(self)
        } else {
            Bytes::from(std::mem::take(&mut self.buf))
        }
    }
}

impl AsRef<[u8]> for PageBuffer {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for PageBuffer {
    fn drop(&mut self) {
        if !(MIN_POOLED_BYTES..=MAX_POOLED_BUF_CAP).contains(&self.buf.capacity()) {
            return;
        }
        self.buf.clear();
        let recycled = std::mem::take(&mut self.buf);
        let leftover = if recycled.capacity() <= MAX_LOCAL_BUF_CAP {
            match LOCAL_BUFFERS.try_with(|cell| {
                let Ok(mut local) = cell.try_borrow_mut() else {
                    return Some(recycled);
                };
                let local_bytes: usize = local.iter().map(Vec::capacity).sum();
                if local.len() < MAX_LOCAL_BUFFERS
                    && local_bytes + recycled.capacity() <= MAX_LOCAL_POOL_BYTES
                {
                    local.push(recycled);
                    None
                } else {
                    Some(recycled)
                }
            }) {
                Ok(opt) => opt,
                // During thread teardown (`LOCAL_BUFFERS` already destroyed), simply drop the buffer
                // cleanly rather than touching TLS!
                Err(_) => return,
            }
        } else {
            // Drop oversized >256 KiB scratch buffers from TLS immediately; bounded global overflow
            // may still recycle them across workers without pinning per-thread memory.
            Some(recycled)
        };
        if let Some(buf) = leftover
            && let Some(mut pool) = RELEASED_BUFFERS.try_lock()
            && pool.len() < MAX_POOLED_BUFFERS
        {
            pool.push(buf);
        }
    }
}

thread_local! {
    static CODES: RefCell<Vec<BufferMut<u32>>> = const { RefCell::new(Vec::new()) };
}

/// Only default-allocator buffers enter this cache. An exported dictionary
/// can outlive its worker, so return its storage on the final reference.
pub(crate) struct CodeStorage(Buffer<u32>);

impl CodeStorage {
    pub fn acquire(capacity: usize) -> BufferMut<u32> {
        // Bytes owners expose only their visible length. Reuse at most
        // the extra capacity a fresh aligned allocation could have.
        let largest = capacity + Alignment::DEFAULT_ALIGNMENT.as_usize() / size_of::<u32>();
        CODES
            .try_with(|cell| {
                let mut pool = cell.try_borrow_mut().ok()?;
                let (i, _) = pool
                    .iter()
                    .enumerate()
                    .filter(|(_, b)| (capacity..=largest).contains(&b.capacity()))
                    .min_by_key(|(_, b)| b.capacity())?;
                Some(pool.swap_remove(i))
            })
            .ok()
            .flatten()
            .unwrap_or_else(|| BufferMut::with_capacity(capacity))
    }

    pub fn release(mut buf: BufferMut<u32>) {
        if !(MIN_POOLED_BYTES..=MAX_LOCAL_POOL_BYTES).contains(&(buf.capacity() * size_of::<u32>()))
        {
            return;
        }
        buf.clear();
        let _ = CODES.try_with(|cell| {
            if let Ok(mut pool) = cell.try_borrow_mut() {
                while pool.len() >= MAX_LOCAL_BUFFERS
                    || pool.iter().map(BufferMut::capacity).sum::<usize>() + buf.capacity()
                        > MAX_LOCAL_POOL_BYTES / size_of::<u32>()
                {
                    pool.remove(0);
                }
                pool.push(buf);
            }
        });
    }

    pub fn share(buf: BufferMut<u32>) -> Buffer<u32> {
        if !(MIN_POOLED_BYTES..=MAX_LOCAL_POOL_BYTES).contains(&(buf.capacity() * size_of::<u32>()))
        {
            return buf.freeze();
        }
        Buffer::from_bytes_aligned(
            Bytes::from_owner(Self(buf.freeze())),
            Alignment::of::<u32>(),
        )
    }
}

impl AsRef<[u8]> for CodeStorage {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl Drop for CodeStorage {
    fn drop(&mut self) {
        if let Ok(buf) = std::mem::take(&mut self.0).try_into_mut() {
            Self::release(buf);
        }
    }
}
