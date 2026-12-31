use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use allocator_api2::alloc::{AllocError, Allocator, Global, Layout};

/// Count requested bytes, including rejected requests.
#[derive(Debug, Clone, Default)]
pub struct Tracking(pub Arc<AtomicUsize>, pub usize);

// SAFETY: accepted requests and their original layouts pass straight through to Global.
unsafe impl Allocator for Tracking {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        self.0.fetch_add(layout.size(), Ordering::Relaxed);
        if layout.size() > self.1 {
            return Err(AllocError);
        }
        Global.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: the caller returns a live allocation with its original layout.
        unsafe { Global.deallocate(ptr, layout) }
    }
}
