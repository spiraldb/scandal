//! Retained callback contexts and host allocation.
use std::alloc::Layout;
use std::ffi::c_void;
use std::ptr::{NonNull, null_mut};
use std::sync::{Arc, OnceLock};

use allocator_api2::alloc::{AllocError, Allocator};
use vortex_array::memory::MemorySessionExt;
use vortex_buffer::BufferAllocatorRef;
use vortex_error::vortex_err;

use crate::ffi::*;

pub type Callback = extern "C" fn(*mut c_void);

#[derive(Debug)]
pub(crate) struct Context {
    pub ptr: *mut c_void,
    release: OnceLock<Callback>,
}

// SAFETY: the host permits callbacks on any thread until release.
unsafe impl Send for Context {}
// SAFETY: the host synchronizes concurrent access to its context.
unsafe impl Sync for Context {}

impl Context {
    /// Transfer ownership only after all initialization succeeds.
    pub fn install<T>(
        ptr: *mut c_void,
        release: Option<Callback>,
        build: impl FnOnce(Arc<Self>) -> T,
    ) -> T {
        let context = Arc::new(Self {
            ptr,
            release: OnceLock::new(),
        });
        let result = build(Arc::clone(&context));
        if let Some(release) = release {
            let _ = context.release.set(release);
        }
        result
    }
}
impl Drop for Context {
    fn drop(&mut self) {
        if let Some(release) = self.release.get() {
            release(self.ptr)
        }
    }
}

type Allocate = extern "C" fn(*mut c_void, usize, usize) -> *mut c_void;
type Deallocate = extern "C" fn(*mut c_void, *mut c_void, usize, usize);

#[repr(C)]
#[derive(Default)]
pub struct scandal_allocator {
    pub context: *mut c_void,
    pub allocate: Option<Allocate>,
    pub deallocate: Option<Deallocate>,
    pub release: Option<Callback>,
}

#[derive(Debug)]
struct HostAllocator {
    context: Arc<Context>,
    allocate: Allocate,
    deallocate: Deallocate,
}

// SAFETY: scandal.h requires correctly aligned, live storage for each allocation.
unsafe impl Allocator for HostAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = if layout.size() == 0 {
            layout.dangling_ptr()
        } else {
            NonNull::new((self.allocate)(self.context.ptr, layout.size(), layout.align()).cast())
                .unwrap_or_else(|| std::process::abort())
        };
        Ok(NonNull::slice_from_raw_parts(ptr, layout.size()))
    }
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        if layout.size() != 0 {
            (self.deallocate)(
                self.context.ptr,
                ptr.as_ptr().cast(),
                layout.size(),
                layout.align(),
            )
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_session_new(
    allocator: *const scandal_allocator,
    err: *mut *mut scandal_error,
) -> *mut scandal_session {
    // SAFETY: the optional descriptor and error slot are live for this call.
    unsafe {
        call(err, null_mut(), || {
            let session = scandal::session::new_scan_session();
            let Some(a) = allocator.as_ref() else {
                return Ok(owned(session));
            };
            let allocate = a.allocate.ok_or_else(|| vortex_err!("missing allocate"))?;
            let deallocate = a
                .deallocate
                .ok_or_else(|| vortex_err!("missing deallocate"))?;
            Ok(Context::install(a.context, a.release, |context| {
                owned(
                    session.with_allocator(BufferAllocatorRef::new(HostAllocator {
                        context,
                        allocate,
                        deallocate,
                    })),
                )
            }))
        })
    }
}
