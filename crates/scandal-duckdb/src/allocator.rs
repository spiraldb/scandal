// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`BufferAllocator`] backed by DuckDB's C allocator (`duckdb_malloc` / `duckdb_free`).
//!
//! Plugged into `vortex-duckdb`'s [`VortexSession`](vortex::session::VortexSession) via
//! [`MemorySessionExt::with_allocator`](vortex::array::memory::MemorySessionExt::with_allocator)
//! so Vortex I/O buffers and decoded arrays flow through DuckDB's allocator (and `ExecutionCtx`).

use std::alloc::Layout;
use std::ffi::c_void;
use std::ptr::NonNull;

use allocator_api2::alloc::AllocError;
use allocator_api2::alloc::Allocator;
use vortex::buffer::BufferAllocatorRef;

use crate::cpp;

/// Maximum alignment we trust `duckdb_malloc` to satisfy directly without an alignment header.
const DIRECT_ALIGN_MAX: usize = align_of::<usize>();

/// Vortex [`BufferAllocator`](vortex::buffer::BufferAllocator) delegating to DuckDB's allocator
/// (`duckdb_malloc` / `duckdb_free`) with arbitrary power-of-two alignment support.
#[derive(Copy, Clone, Debug, Default)]
pub struct DuckDbAllocator;

impl DuckDbAllocator {
    /// Returns a shared [`BufferAllocatorRef`] backed by DuckDB's allocator.
    #[must_use]
    pub fn buffer_allocator() -> BufferAllocatorRef {
        BufferAllocatorRef::new(Self)
    }
}

// SAFETY: `duckdb_malloc` and `duckdb_free` are thread-safe global allocation entry points in
// DuckDB; allocations of `size == 0` return a well-aligned dangling pointer and are ignored on
// deallocate; alignments above `DIRECT_ALIGN_MAX` over-allocate and stash the original pointer
// immediately before the aligned start address, recovering it on `deallocate`.
unsafe impl Allocator for DuckDbAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let size = layout.size();
        if size == 0 {
            // SAFETY: `layout.align()` is always a non-zero power of two.
            let ptr =
                unsafe { NonNull::new_unchecked(std::ptr::without_provenance_mut(layout.align())) };
            return Ok(NonNull::slice_from_raw_parts(ptr, 0));
        }

        let align = layout.align();
        if align <= DIRECT_ALIGN_MAX {
            // SAFETY: `size > 0`; `duckdb_malloc` returns null on OOM.
            let raw = unsafe { cpp::duckdb_malloc(size) }.cast::<u8>();
            let ptr = NonNull::new(raw).ok_or(AllocError)?;
            return Ok(NonNull::slice_from_raw_parts(ptr, size));
        }

        let ptr_size = size_of::<*mut c_void>();
        let total = size
            .checked_add(align)
            .and_then(|v| v.checked_add(ptr_size))
            .ok_or(AllocError)?;

        // SAFETY: `total > 0`; `duckdb_malloc` returns null on OOM.
        let raw = unsafe { cpp::duckdb_malloc(total) };
        if raw.is_null() {
            return Err(AllocError);
        }

        let raw_addr = raw as usize;
        let min_aligned = raw_addr + ptr_size;
        let aligned_addr = (min_aligned + align - 1) & !(align - 1);
        let offset = aligned_addr - raw_addr;
        debug_assert!(offset + size <= total);

        // SAFETY: `offset >= ptr_size`, `aligned_ptr` keeps `raw`'s provenance and is aligned to
        // `align >= ptr_size`.
        unsafe {
            let aligned_ptr = raw.cast::<u8>().add(offset);
            let header = aligned_ptr.sub(ptr_size).cast::<*mut c_void>();
            header.write(raw);
            let ptr = NonNull::new_unchecked(aligned_ptr);
            Ok(NonNull::slice_from_raw_parts(ptr, size))
        }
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
        let ptr_size = size_of::<*mut c_void>();
        // SAFETY: `allocate` wrote the original `raw` pointer immediately before `ptr`.
        unsafe {
            let header = ptr.as_ptr().sub(ptr_size).cast::<*mut c_void>();
            let raw = header.read();
            cpp::duckdb_free(raw);
        }
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use vortex::buffer::Alignment;

    use super::*;

    #[test]
    fn duckdb_allocator_roundtrips_all_alignments() {
        let alloc = DuckDbAllocator::buffer_allocator();
        for align in [1usize, 8, 16, 32, 64, 4096] {
            for len in [0usize, 1, 17, 1024, 65537] {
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
