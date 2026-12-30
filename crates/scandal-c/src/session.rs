//! Shared host resources. Callbacks remain valid for the lifetime of every scan.
use crate::Handle;
use allocator_api2::alloc::{AllocError, Allocator};
use scandal::scan::Memory;
use std::{alloc::Layout, ptr::NonNull, sync::Arc};
use vortex_array::memory::MemorySessionExt;
use vortex_buffer::BufferAllocatorRef;
use vortex_session::VortexSession;

pub type Clock = extern "C" fn() -> u64;
type Allocate = extern "C" fn(usize, usize) -> *mut u8;
type Release = extern "C" fn(*mut u8, usize, usize);
#[derive(Debug)]
struct HostAllocator(Allocate, Release);

// SAFETY: the C session contract requires thread-safe callbacks and aligned storage.
unsafe impl Allocator for HostAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = if layout.size() == 0 {
            layout.dangling_ptr()
        } else {
            NonNull::new((self.0)(layout.size(), layout.align())).ok_or(AllocError)?
        };
        Ok(NonNull::slice_from_raw_parts(ptr, layout.size()))
    }
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        if layout.size() != 0 {
            (self.1)(ptr.as_ptr(), layout.size(), layout.align())
        }
    }
}
pub struct Session {
    pub session: VortexSession,
    pub bank: Arc<Memory>,
    pub clock: Option<Clock>,
}
impl Session {
    pub fn new(budget: usize) -> Self {
        Self {
            session: scandal::session::new_scan_session(),
            bank: Memory::new(budget),
            clock: None,
        }
    }
}
/// # Safety
/// Callbacks must honor the allocation and lifetime contract in scandal.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_session_new(
    budget: usize,
    clock: Clock,
    alloc: Allocate,
    free: Release,
) -> *mut Session {
    std::panic::catch_unwind(|| {
        let mut s = Session::new(budget);
        s.clock = Some(clock);
        s.session = s
            .session
            .with_allocator(BufferAllocatorRef::new(HostAllocator(alloc, free)));
        Box::into_raw(Box::new(s))
    })
    .unwrap_or_default()
}
/// # Safety
/// Return the unique pointer from scandal_session_new once, after all opens.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_session_free(s: *mut Session) {
    if !s.is_null() {
        // SAFETY: ownership returns to the library.
        drop(unsafe { Box::from_raw(s) });
    }
}
#[unsafe(no_mangle)]
pub extern "C" fn scandal_open_in(s: &Session, size: u64) -> *mut Handle {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| Handle::open(s, size)))
        .unwrap_or_default()
}
