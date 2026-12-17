//! Reuse page payloads and decoded columns across row groups. Keep each allocation in
//! its original type, sharing the same byte and count limits across types. The last
//! reader returns storage to its thread's cache or the nonblocking overflow pool.

use std::cell::RefCell;

use arrow_buffer::ToByteSlice;
use bytes::Bytes;
use parking_lot::Mutex;
use vortex_buffer::{Buffer, BufferMut, ByteBuffer};

const MIN_POOLED_BYTES: usize = 16 * 1024;
const MAX_POOLED_BUF_CAP: usize = 2 * 1024 * 1024;
const MAX_LOCAL_POOL_BYTES: usize = 8 * 1024 * 1024;
const MAX_LOCAL_BUFFERS: usize = 16;
const MAX_POOLED_BUFFERS: usize = 128;

struct Buffers {
    pages: Vec<Vec<u8>>,
    integers: Vec<BufferMut<i32>>,
}

impl Buffers {
    const fn new() -> Self {
        Self {
            pages: Vec::new(),
            integers: Vec::new(),
        }
    }

    fn len(&self) -> usize {
        self.pages.len() + self.integers.len()
    }

    fn bytes(&self) -> usize {
        self.pages.iter().map(Vec::capacity).sum::<usize>()
            + self.integers.iter().map(BufferMut::capacity).sum::<usize>() * size_of::<i32>()
    }
}

static RELEASED_BUFFERS: Mutex<Buffers> = Mutex::new(Buffers::new());

thread_local! {
    static LOCAL_BUFFERS: RefCell<Buffers> = const { RefCell::new(Buffers::new()) };
}

/// Reusable byte buffer backed by a two-tier contention-free pool for Parquet page payloads.
#[derive(Debug)]
pub struct PageBuffer {
    buf: Vec<u8>,
}

pub(super) struct IntegerBuffer {
    pub(super) values: BufferMut<i32>,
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
        let mut buf = Self::take(capacity, |pool| &mut pool.pages, Vec::capacity)
            .unwrap_or_else(|| Vec::with_capacity(capacity));
        buf.reserve(capacity);
        PageBuffer { buf }
    }

    pub(super) fn acquire_i32(rows: usize) -> IntegerBuffer {
        let mut values = Self::take(
            rows * size_of::<i32>(),
            |pool| &mut pool.integers,
            |buf| buf.capacity() * size_of::<i32>(),
        )
        .unwrap_or_else(|| BufferMut::with_capacity(rows));
        values.reserve(rows);
        IntegerBuffer { values }
    }

    fn take<T>(
        bytes: usize,
        slots: fn(&mut Buffers) -> &mut Vec<T>,
        capacity: fn(&T) -> usize,
    ) -> Option<T> {
        if !(MIN_POOLED_BYTES..=MAX_POOLED_BUF_CAP).contains(&bytes) {
            return None;
        }
        let best_fit = |pool: &mut Buffers| {
            let buffers = slots(pool);
            // Prefer the smallest fit, otherwise grow the largest after releasing the lock.
            let index = buffers
                .iter()
                .enumerate()
                .filter(|(_, buf)| capacity(buf) >= bytes)
                .min_by_key(|(_, buf)| capacity(buf))
                .or_else(|| {
                    buffers
                        .iter()
                        .enumerate()
                        .max_by_key(|(_, buf)| capacity(buf))
                })
                .map(|(idx, _)| idx)?;
            Some(buffers.swap_remove(index))
        };
        LOCAL_BUFFERS
            .try_with(|cell| {
                cell.try_borrow_mut()
                    .ok()
                    .and_then(|mut pool| best_fit(&mut pool))
            })
            .ok()
            .flatten()
            .or_else(|| {
                RELEASED_BUFFERS
                    .try_lock()
                    .and_then(|mut pool| best_fit(&mut pool))
            })
    }

    /// Drops all thread-local pooled buffers on the calling thread.
    pub fn trim_thread_local() {
        let _ = LOCAL_BUFFERS.try_with(|cell| {
            if let Ok(mut local) = cell.try_borrow_mut() {
                *local = Buffers::new();
            }
        });
    }
}

impl PageBuffer {
    /// Mutable access to the underlying `Vec<u8>` while populating decompressed or stitched bytes.
    #[inline]
    pub fn as_mut_vec(&mut self) -> &mut Vec<u8> {
        &mut self.buf
    }

    /// Converts this `PageBuffer` into `Bytes`, retaining pool ownership when its capacity falls
    /// within `[16 KiB ..= 2 MiB]` so dropping the last slice recycles the allocation.
    #[must_use]
    pub fn into_bytes(mut self) -> Bytes {
        if (MIN_POOLED_BYTES..=MAX_POOLED_BUF_CAP).contains(&self.buf.capacity()) {
            Bytes::from_owner(self)
        } else {
            Bytes::from(std::mem::take(&mut self.buf))
        }
    }

    /// Converts this `PageBuffer` into an unaligned (`Alignment::none()`) Vortex [`ByteBuffer`].
    #[must_use]
    pub fn into_byte_buffer(self) -> ByteBuffer {
        ByteBuffer::from(self.into_bytes())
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
        PageBufferPool::recycle(self.buf.capacity(), std::mem::take(&mut self.buf), |pool| {
            &mut pool.pages
        });
    }
}

impl IntegerBuffer {
    pub(super) fn freeze(mut self) -> Buffer<i32> {
        if !(MIN_POOLED_BYTES..=MAX_POOLED_BUF_CAP).contains(&self.capacity_bytes()) {
            return self.values.take().freeze();
        }
        // Keep the aligned allocation alive through all clones and slices, even
        // when a consumer releases the last one on a different thread.
        let alignment = self.values.alignment();
        Buffer::from_bytes_aligned(Bytes::from_owner(self), alignment)
    }

    fn capacity_bytes(&self) -> usize {
        self.values.capacity() * size_of::<i32>()
    }
}

impl AsRef<[u8]> for IntegerBuffer {
    fn as_ref(&self) -> &[u8] {
        self.values.as_slice().to_byte_slice()
    }
}

impl Drop for IntegerBuffer {
    fn drop(&mut self) {
        if (MIN_POOLED_BYTES..=MAX_POOLED_BUF_CAP).contains(&self.capacity_bytes()) {
            self.values.clear();
            PageBufferPool::recycle(self.capacity_bytes(), self.values.take(), |pool| {
                &mut pool.integers
            });
        }
    }
}

impl PageBufferPool {
    fn recycle<T>(bytes: usize, recycled: T, slots: fn(&mut Buffers) -> &mut Vec<T>) {
        let leftover = match LOCAL_BUFFERS.try_with(|cell| {
            let Ok(mut local) = cell.try_borrow_mut() else {
                return Some(recycled);
            };
            if local.len() >= MAX_LOCAL_BUFFERS || local.bytes() + bytes > MAX_LOCAL_POOL_BYTES {
                return Some(recycled);
            }
            slots(&mut local).push(recycled);
            None
        }) {
            Ok(opt) => opt,
            // During thread teardown (`LOCAL_BUFFERS` already destroyed), simply drop the buffer
            // cleanly rather than touching TLS!
            Err(_) => return,
        };
        if let Some(buf) = leftover
            && let Some(mut pool) = RELEASED_BUFFERS.try_lock()
            && pool.len() < MAX_POOLED_BUFFERS
        {
            slots(&mut pool).push(buf);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use vortex_buffer::BufferMut;

    use super::{
        IntegerBuffer, LOCAL_BUFFERS, MAX_LOCAL_POOL_BYTES, MAX_POOLED_BUF_CAP, PageBuffer,
        PageBufferPool,
    };
    use crate::pages::trim_thread_local_page_caches;

    #[test]
    fn last_slice_returns_integer_storage_to_the_releasing_thread() {
        let rows = 100_000;
        let mut first = PageBufferPool::acquire_i32(rows);
        first.values.push_n(i32::MIN, rows);
        let address = first.values.as_ptr().addr();
        let slice = first.freeze().slice(1..4);

        let mut next = PageBufferPool::acquire_i32(rows);
        next.values.push_n(i32::MAX, rows);
        assert_ne!(next.values.as_ptr().addr(), address);
        thread::scope(|scope| {
            scope.spawn(move || {
                assert_eq!(slice.as_slice(), &[i32::MIN; 3]);
                drop(slice);
                let reused = PageBufferPool::acquire_i32(rows);
                assert_eq!(reused.values.as_ptr().addr(), address);
                assert!(reused.values.is_empty());
            });
        });
        assert!(
            next.values
                .as_slice()
                .iter()
                .all(|&value| value == i32::MAX)
        );
    }

    #[test]
    fn integer_and_byte_storage_share_the_local_budget_and_trim() {
        trim_thread_local_page_caches();
        // Simulate returning a decoded column and enough page payloads to fill
        // the local cache. The final payload must spill or be released.
        drop(IntegerBuffer {
            values: BufferMut::with_capacity(100_000),
        });
        let pages = MAX_LOCAL_POOL_BYTES / MAX_POOLED_BUF_CAP;
        for _ in 0..pages {
            drop(PageBuffer {
                buf: Vec::with_capacity(MAX_POOLED_BUF_CAP),
            });
        }
        LOCAL_BUFFERS.with_borrow(|local| {
            assert_eq!(local.integers.len(), 1);
            assert_eq!(local.pages.len(), pages - 1);
            assert!(local.bytes() <= MAX_LOCAL_POOL_BYTES);
        });
        trim_thread_local_page_caches();
        LOCAL_BUFFERS.with_borrow(|local| assert_eq!(local.len(), 0));
    }
}
