// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! DuckDB session and local read buffer allocators.
//!
//! Plugged into this crate's [`VortexSession`](vortex::session::VortexSession) via
//! [`MemorySessionExt::with_allocator`](vortex::array::memory::MemorySessionExt::with_allocator)
//! for Vortex buffers and decoded arrays. Local positional reads and copies
//! that inherit their allocator use DuckDB's process-wide default allocator.
//! The C allocation API can route large buffers through a different heap.

use std::alloc::Layout;
use std::ffi::c_void;
use std::ptr::NonNull;
use std::sync::LazyLock;

use allocator_api2::alloc::AllocError;
use allocator_api2::alloc::Allocator;
use scandal::session::{BufferPool, DEFAULT_POOL_BYTES};
use vortex::buffer::BufferAllocatorRef;

use crate::{DatabaseRef, cpp};
use scandal::scan::MemoryAccount;
use vortex::array::memory::MemorySessionExt;
use vortex::session::VortexSession;

#[derive(Debug)]
pub(crate) struct Account(NonNull<c_void>);

// SAFETY: C++ owns a thread-safe weak database reference. Each update
// takes a strong reference for the duration of the buffer pool call.
unsafe impl Send for Account {}
unsafe impl Sync for Account {}

impl Account {
    pub(crate) fn new(context: cpp::duckdb_client_context) -> Self {
        Self::owner(std::ptr::null_mut(), context)
    }

    fn owner(db: cpp::duckdb_database, context: cpp::duckdb_client_context) -> Self {
        let ptr = unsafe { cpp::duckdb_vx_memory_owner(db, context) };
        Self(unsafe { NonNull::new_unchecked(ptr) })
    }

    pub(crate) fn update(&self, delta: i64) {
        unsafe { cpp::duckdb_vx_memory_change(self.0.as_ptr(), delta) }
    }
}

impl Drop for Account {
    fn drop(&mut self) {
        unsafe { cpp::duckdb_vx_memory_release(self.0.as_ptr()) }
    }
}

impl MemoryAccount for Account {
    fn grow(&self, bytes: usize) {
        self.update(bytes as i64);
    }
    fn shrink(&self, bytes: usize) {
        self.update(-(bytes as i64));
    }
}

impl DatabaseRef {
    /// Install the database's pool in a fresh session before sharing it.
    pub fn scan_allocator(&self, session: VortexSession) -> VortexSession {
        let owner = Account::owner(self.as_ptr(), std::ptr::null_mut());
        let pool = BufferAllocatorRef::new(
            BufferPool::new(DuckDbAllocator, DEFAULT_POOL_BYTES).accounted(owner),
        );
        session.with_allocator(pool)
    }
}

/// Backing allocator for the session's byte buffers.
#[derive(Copy, Clone, Debug, Default)]
pub struct DuckDbAllocator;

static SESSION_ALLOCATOR: LazyLock<BufferAllocatorRef> = LazyLock::new(|| {
    // This is the adapter's own session allocator. Applications supplying
    // their own allocator retain full control of its lifetime and policy.
    BufferAllocatorRef::new(BufferPool::new(DuckDbAllocator, DEFAULT_POOL_BYTES))
});

impl DuckDbAllocator {
    /// Returns a shared [`BufferAllocatorRef`] backed by DuckDB's allocator.
    #[must_use]
    pub fn buffer_allocator() -> BufferAllocatorRef {
        SESSION_ALLOCATOR.clone()
    }
}

// SAFETY: DuckDB's process allocator accepts cross-thread frees. Vortex aligns
// byte storage internally. Explicitly aligned layouts use the system allocator.
// The layout selects the same implementation on return.
unsafe impl Allocator for DuckDbAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let size = layout.size();
        if size == 0 {
            // SAFETY: `layout.align()` is always a non-zero power of two.
            let ptr =
                unsafe { NonNull::new_unchecked(std::ptr::without_provenance_mut(layout.align())) };
            return Ok(NonNull::slice_from_raw_parts(ptr, 0));
        }

        if layout.align() == 1 {
            // SAFETY: `size > 0`; `duckdb_vx_read_allocate` returns null on OOM.
            let raw = unsafe { cpp::duckdb_vx_read_allocate(size) }.cast::<u8>();
            let ptr = NonNull::new(raw).ok_or(AllocError)?;
            return Ok(NonNull::slice_from_raw_parts(ptr, size));
        }

        // SAFETY: `size > 0` and `layout` is a valid non-zero-sized `Layout`.
        let raw = unsafe { std::alloc::alloc(layout) };
        let ptr = NonNull::new(raw).ok_or(AllocError)?;
        Ok(NonNull::slice_from_raw_parts(ptr, size))
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        if layout.size() == 0 {
            return;
        }
        if layout.align() == 1 {
            // SAFETY: `ptr` was returned directly by `duckdb_vx_read_allocate` in `allocate`.
            unsafe { cpp::duckdb_vx_read_free(ptr.as_ptr().cast(), layout.size()) };
            return;
        }
        // SAFETY: `ptr` was returned by `std::alloc::alloc(layout)` in `allocate` with the same
        // `layout`.
        unsafe { std::alloc::dealloc(ptr.as_ptr(), layout) };
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use vortex::buffer::Alignment;

    use super::*;

    #[test]
    fn local_read_can_outlive_its_worker() {
        let slice = std::thread::spawn(|| {
            let alloc = DuckDbAllocator::buffer_allocator();
            let mut buffer = alloc.with_capacity_aligned::<u8>(65_537, Alignment::new(4096));
            buffer.push_n(0x5a, 65_537);
            buffer.freeze().slice(4096..)
        })
        .join()
        .unwrap();
        assert_eq!(slice.len(), 65_537 - 4096);
        assert_eq!(slice.as_ptr() as usize % 4096, 0);
        assert!(slice.as_slice().iter().all(|byte| *byte == 0x5a));
    }

    #[test]
    fn duckdb_allocator_roundtrips_all_alignments() {
        let session = DuckDbAllocator::buffer_allocator();
        for alloc in [session, BufferAllocatorRef::new(DuckDbAllocator)] {
            for align in [1usize, 8, 16, 32, 64, 4096] {
                for len in [0usize, 1, 17, 1024, 65_536, 65_537, 262_144, 2_097_152] {
                    let mut buf = alloc.with_capacity_aligned::<u8>(len, Alignment::new(align));
                    for i in 0..len {
                        buf.push((i & 0xff) as u8);
                    }
                    let frozen = buf.freeze();
                    assert_eq!(frozen.len(), len);
                    if len > 0 {
                        assert_eq!((frozen.as_ptr() as usize) % align, 0);
                        assert_eq!(frozen.as_slice()[0], 0);
                        assert_eq!(frozen.as_slice()[len - 1], ((len - 1) & 0xff) as u8);
                    }
                }
            }
        }
    }
}
