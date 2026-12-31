//! Results retain the opening session so exporters can execute encoded arrays.
use crate::ffi::*;
use scandal::scan::Batch;
use std::ptr::null_mut;
use vortex_array::{ExecutionCtx, VortexSessionExecute};
use vortex_error::vortex_ensure;
use vortex_session::VortexSession;

pub struct scandal_batch {
    pub session: VortexSession,
    pub batch: Batch,
}

impl scandal_batch {
    pub fn into_parts(self) -> (Batch, ExecutionCtx) {
        (self.batch, self.session.create_execution_ctx())
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_batch_get_info(batch: *const scandal_batch) -> scandal_batch_info {
    guard(|| {
        // SAFETY: host lends a live batch.
        let b = &unsafe { get(batch) }.batch;
        scandal_batch_info {
            rows: b.array.len() as u64,
            start: b.start,
            sequence: b.sequence,
        }
    })
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_batch_dtype(
    batch: *const scandal_batch,
    err: *mut *mut scandal_error,
) -> *mut scandal_message {
    // SAFETY: live batch and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            encode_dtype(get(batch).batch.array.dtype()).map(owned)
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_batch_positions(
    batch: *const scandal_batch,
    out: *mut u64,
    len: usize,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: host lends a batch and disjoint storage for len positions and errors.
    unsafe {
        call(err, false, || {
            let batch = &get(batch).batch;
            vortex_ensure!(len >= batch.array.len(), "position buffer too small");
            let positions = batch.positions();
            vortex_ensure!(
                positions.len() == batch.array.len(),
                "aggregate has no positions"
            );
            if !positions.is_empty() {
                out.copy_from_nonoverlapping(positions.as_ptr(), positions.len())
            }
            Ok(true)
        })
    }
}
