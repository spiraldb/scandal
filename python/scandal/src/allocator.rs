//! Value buffers come from Polars, so frames we hand over follow its memory policy.
use std::alloc::Layout;
use std::ptr::NonNull;

use allocator_api2::alloc::{AllocError, Allocator};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;
use vortex::buffer::BufferAllocatorRef;

/// The start of the table Polars publishes for its extensions. Sizes come before alignments.
#[derive(Debug)]
#[repr(C)]
struct Table {
    alloc: unsafe extern "C" fn(usize, usize) -> *mut u8,
    dealloc: unsafe extern "C" fn(*mut u8, usize, usize),
    alloc_zeroed: unsafe extern "C" fn(usize, usize) -> *mut u8,
}

#[derive(Debug)]
struct Polars(&'static Table);

pub fn polars(py: Python<'_>) -> PyResult<BufferAllocatorRef> {
    let name = c"polars.polars._allocator";
    // SAFETY: Polars documents this table for extensions and keeps it in a static.
    let table = unsafe { PyCapsule::import::<Table>(py, name)? };
    // SAFETY: as above, the table outlives the interpreter.
    Ok(BufferAllocatorRef::new(Polars(unsafe {
        &*std::ptr::from_ref(table)
    })))
}

fn bytes(ptr: *mut u8, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
    let ptr = NonNull::new(ptr).ok_or(AllocError)?;
    Ok(NonNull::slice_from_raw_parts(ptr, layout.size()))
}

fn empty(layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
    bytes(std::ptr::without_provenance_mut(layout.align()), layout)
}

// SAFETY: the table's functions are thread-safe and process-wide, and each block returns to
// the table that made it. Empty blocks never reach it.
unsafe impl Allocator for Polars {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 {
            return empty(layout);
        }
        // SAFETY: the size is not zero and the layout is valid.
        bytes(
            unsafe { (self.0.alloc)(layout.size(), layout.align()) },
            layout,
        )
    }

    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 {
            return empty(layout);
        }
        // SAFETY: the size is not zero and the layout is valid.
        bytes(
            unsafe { (self.0.alloc_zeroed)(layout.size(), layout.align()) },
            layout,
        )
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        if layout.size() != 0 {
            // SAFETY: the caller returns a block of this allocator with its layout.
            unsafe { (self.0.dealloc)(ptr.as_ptr(), layout.size(), layout.align()) }
        }
    }
}
