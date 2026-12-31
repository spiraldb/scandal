//! Exact-length output for streaming decoders.

use std::io::Read;

use allocator_api2::vec::Vec;
use bytes::Bytes;
use vortex_buffer::{Alignment, BufferAllocatorRef, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

/// Require decoder progress before trusting a declared length. Reserve once,
/// fallibly, and probe for excess output without extending the allocation.
pub fn read_frame(
    mut decoder: impl Read,
    encoded_len: usize,
    size: usize,
    alignment: Alignment,
    allocator: &BufferAllocatorRef,
) -> VortexResult<ByteBuffer> {
    let mut first = [0];
    let n = decoder.read(&mut first)?;
    if size == 0 {
        vortex_ensure!(n == 0, "expected an empty frame");
        return Ok(ByteBuffer::empty());
    }
    vortex_ensure!(n == 1, "empty or truncated frame");
    let align = alignment.as_usize();
    let capacity = size
        .checked_add(align - 1)
        .ok_or_else(|| vortex_err!("frame too large"))?;
    let mut out = Vec::<u8, _>::new_in(allocator.clone());
    out.try_reserve_exact(capacity)
        .map_err(|e| vortex_err!("cannot allocate {capacity} bytes: {e}"))?;
    let start = out.as_ptr().align_offset(align);
    out.resize(start, 0);
    out.push(first[0]);
    // Initialize only as the stream advances. A short frame with an inflated
    // length must not fault in the whole reservation. Start with the input
    // length, then double the initialized prefix as compression warrants.
    while out.len() < start + size {
        let at = out.len();
        let window = encoded_len.max(at - start).min(start + size - at);
        out.resize(at + window, 0);
        decoder.read_exact(&mut out[at..])?;
    }
    vortex_ensure!(
        decoder.read(&mut first)? == 0,
        "frame exceeds declared length"
    );
    Ok(ByteBuffer::from_bytes_aligned(
        Bytes::from_owner(out).slice(start..),
        alignment,
    ))
}
