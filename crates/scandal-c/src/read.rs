//! A read owns its completion even when the scan or load has been freed.
use crate::ffi::*;
use crate::session::Callback;
use bytes::Bytes;
use scandal::plan::Span;
use scandal::scan::{Clock, Read};
use std::ffi::c_void;
use vortex_array::memory::MemorySessionExt;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

pub struct scandal_read {
    pub read: Read,
    pub clock: Option<Clock>,
    pub session: VortexSession,
}
#[repr(C)]
#[derive(Default)]
pub struct scandal_buffer {
    pub data: *const u8,
    pub len: usize,
    pub release: Option<Callback>,
    pub owner: *mut c_void,
}

struct Transfer {
    bytes: scandal_bytes,
    release: Callback,
    owner: *mut c_void,
}
// SAFETY: transferred bytes remain immutable and release is valid on every thread.
unsafe impl Send for Transfer {}
impl AsRef<[u8]> for Transfer {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: the host keeps storage live until Drop.
        unsafe { self.bytes.as_slice() }
    }
}
impl Drop for Transfer {
    fn drop(&mut self) {
        (self.release)(self.owner)
    }
}
impl scandal_buffer {
    pub(crate) unsafe fn receive(
        &self,
        session: &VortexSession,
        len: usize,
    ) -> VortexResult<ByteBuffer> {
        let bytes = scandal_bytes {
            data: self.data,
            len: self.len,
        };
        let transfer = self.release.map(|release| Transfer {
            bytes,
            release,
            owner: self.owner,
        });
        vortex_ensure!(
            self.len == len,
            "expected {len} bytes, received {}",
            self.len
        );
        vortex_ensure!(len == 0 || !self.data.is_null(), "missing read buffer");
        if let Some(owner) = transfer {
            Ok(Bytes::from_owner(owner).into())
        } else {
            // SAFETY: borrowed storage stays valid for the copy.
            Ok(ByteBuffer::copy_from_in(
                unsafe { bytes.as_slice() },
                session.allocator(),
            ))
        }
    }
}
impl From<Span> for scandal_span {
    fn from(s: Span) -> Self {
        Self {
            object: s.object,
            offset: s.offset,
            len: s.len,
        }
    }
}
impl From<scandal_span> for Span {
    fn from(s: scandal_span) -> Self {
        Self {
            object: s.object,
            offset: s.offset,
            len: s.len,
        }
    }
}
impl scandal_read {
    fn finish(self, sent: Option<u64>, result: VortexResult<ByteBuffer>) {
        match (self.clock, sent) {
            (Some(clock), Some(start)) => self.read.complete_timed(start, clock.as_ref(), result),
            (Some(clock), None) => self.read.complete(clock(), result),
            (None, _) => self.read.complete(0, result),
        }
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_read_span(read: *const scandal_read) -> scandal_span {
    // SAFETY: host lends a live read.
    guard(|| unsafe { get(read) }.read.span().into())
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_read_object(
    read: *const scandal_read,
    out: *mut scandal_object,
) -> bool {
    // SAFETY: the host supplies a live read and writable object slot.
    unsafe {
        guard(|| {
            let Some(object) = get(read).read.object() else {
                return false;
            };
            out.write(object.into());
            true
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_read_complete(
    read: *mut scandal_read,
    sent: *const u64,
    buffer: *const scandal_buffer,
) {
    // SAFETY: consume both transfers once, borrowing the optional timestamp.
    unsafe {
        guard(|| {
            let read = take(read);
            let result = get(buffer).receive(&read.session, read.read.span().len as usize);
            read.finish(sent.as_ref().copied(), result)
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_read_fail(
    read: *mut scandal_read,
    sent: *const u64,
    message: scandal_bytes,
) {
    // SAFETY: consume the read and copy the optional timestamp and message.
    unsafe {
        guard(|| {
            let read = take(read);
            let message = String::from_utf8_lossy(message.as_slice());
            read.finish(sent.as_ref().copied(), Err(vortex_err!("{message}")))
        })
    }
}
