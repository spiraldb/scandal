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

use crate::buffer_pool::BufferPool;
use allocator_api2::alloc::AllocError;
use allocator_api2::alloc::Allocator;
use vortex::buffer::BufferAllocatorRef;

use crate::{DatabaseRef, cpp};
use scandal::scan::MemoryAccount;
use std::any::Any;
use vortex::array::memory::MemorySessionExt;
use vortex::session::{SessionExt, SessionVar, VortexSession};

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

#[derive(Debug)]
struct DatabasePool(BufferAllocatorRef);
impl SessionVar for DatabasePool {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl DatabaseRef {
    /// Install the database's pool in a fresh session before sharing it.
    pub fn scan_allocator(&self, session: VortexSession) -> VortexSession {
        let owner = Account::owner(self.as_ptr(), std::ptr::null_mut());
        let pool =
            BufferAllocatorRef::new(BufferPool::new(DuckDbAllocator, POOL_BYTES).accounted(owner));
        session.register(DatabasePool(pool.clone()));
        session.with_allocator(pool)
    }
}

const POOL_BYTES: usize = 32 * 1024 * 1024;

/// Maximum alignment we trust `duckdb_malloc` to satisfy directly without an alignment header.
const DIRECT_ALIGN_MAX: usize = align_of::<usize>();

/// Vortex [`BufferAllocator`](vortex::buffer::BufferAllocator) delegating to DuckDB's allocator
/// (`duckdb_malloc` / `duckdb_free`) with arbitrary power-of-two alignment support.
#[derive(Copy, Clone, Debug, Default)]
pub struct DuckDbAllocator;

static SESSION_ALLOCATOR: LazyLock<BufferAllocatorRef> = LazyLock::new(|| {
    // This is the adapter's own session allocator. Applications supplying
    // their own allocator retain full control of its lifetime and policy.
    BufferAllocatorRef::new(BufferPool::new(DuckDbAllocator, POOL_BYTES))
});

impl DuckDbAllocator {
    /// Returns a shared [`BufferAllocatorRef`] backed by DuckDB's allocator.
    #[must_use]
    pub fn buffer_allocator() -> BufferAllocatorRef {
        SESSION_ALLOCATOR.clone()
    }

    pub(crate) fn session_read(session: &VortexSession) -> BufferAllocatorRef {
        let allocator = session.allocator();
        if session
            .get_opt::<DatabasePool>()
            .is_some_and(|p| allocator.ptr_eq(&p.0))
        {
            BufferAllocatorRef::new(ReadAllocator)
        } else {
            Self::for_read(allocator)
        }
    }

    /// Use the host's native allocator only for the adapter's own read buffers.
    /// Honor caller-provided allocators and the session's opt-out.
    pub(crate) fn for_read(allocator: BufferAllocatorRef) -> BufferAllocatorRef {
        if allocator.ptr_eq(&SESSION_ALLOCATOR) {
            BufferAllocatorRef::new(ReadAllocator)
        } else {
            allocator
        }
    }
}

// SAFETY: `duckdb_malloc` and `duckdb_free` are thread-safe global allocation entry points in
// DuckDB; allocations of `size == 0` return a well-aligned dangling pointer and are ignored on
// deallocate. Alignments `<= DIRECT_ALIGN_MAX` use `duckdb_malloc`/`duckdb_free` directly.
// Alignments `> DIRECT_ALIGN_MAX` (16/32/64B SIMD/Arrow buffers) intentionally route through
// `std::alloc::alloc`/`std::alloc::dealloc` with the exact `Layout` to avoid `size + align + 8`
// power-of-two slab fragmentation.
// `deallocate` receives the same `Layout` as `allocate`, so `duckdb_free` and `std::alloc::dealloc`
// always pair 1:1.
unsafe impl Allocator for DuckDbAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let size = layout.size();
        if size == 0 {
            // SAFETY: `layout.align()` is always a non-zero power of two.
            let ptr =
                unsafe { NonNull::new_unchecked(std::ptr::without_provenance_mut(layout.align())) };
            return Ok(NonNull::slice_from_raw_parts(ptr, 0));
        }

        if layout.align() <= DIRECT_ALIGN_MAX {
            // SAFETY: `size > 0`; `duckdb_malloc` returns null on OOM.
            let raw = unsafe { cpp::duckdb_malloc(size) }.cast::<u8>();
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
        if layout.align() <= DIRECT_ALIGN_MAX {
            // SAFETY: `ptr` was returned directly by `duckdb_malloc` in `allocate`.
            unsafe { cpp::duckdb_free(ptr.as_ptr().cast::<c_void>()) };
            return;
        }
        // SAFETY: `ptr` was returned by `std::alloc::alloc(layout)` in `allocate` with the same
        // `layout`.
        unsafe { std::alloc::dealloc(ptr.as_ptr(), layout) };
    }
}

/// DuckDB's C malloc API can bypass its native large-buffer allocator.
/// Vortex requests raw byte storage and aligns the view within it.
#[derive(Debug)]
struct ReadAllocator;

// SAFETY: DuckDB's default allocator is process-wide and supports cross-thread
// frees. All clones dispatch to the same allocator for a given layout.
unsafe impl Allocator for ReadAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 || layout.align() != 1 {
            return DuckDbAllocator.allocate(layout);
        }
        // SAFETY: A nonzero byte allocation has no extra alignment requirement.
        let raw = unsafe { cpp::duckdb_vx_read_allocate(layout.size()) }.cast::<u8>();
        let ptr = NonNull::new(raw).ok_or(AllocError)?;
        Ok(NonNull::slice_from_raw_parts(ptr, layout.size()))
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        if layout.size() == 0 || layout.align() != 1 {
            // SAFETY: The identical layout selected this allocator above.
            unsafe { DuckDbAllocator.deallocate(ptr, layout) };
        } else {
            // SAFETY: Pair the original byte allocation with its exact size.
            unsafe { cpp::duckdb_vx_read_free(ptr.as_ptr().cast(), layout.size()) };
        }
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use vortex::buffer::Alignment;

    use super::*;

    #[test]
    fn local_read_respects_allocator_identity_and_can_outlive_its_worker() {
        let custom = BufferAllocatorRef::new(DuckDbAllocator);
        for allocator in [custom, BufferAllocatorRef::statically_allocated()] {
            assert!(DuckDbAllocator::for_read(allocator.clone()).ptr_eq(&allocator));
        }

        let slice = std::thread::spawn(|| {
            let alloc = DuckDbAllocator::for_read(DuckDbAllocator::buffer_allocator());
            assert!(!alloc.ptr_eq(&SESSION_ALLOCATOR));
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
        for alloc in [session.clone(), DuckDbAllocator::for_read(session)] {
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
