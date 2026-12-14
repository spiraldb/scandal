//! Detach-on-Retain policy for raw segment slices (`R4`, `S9`).

use std::ops::Range;

use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};

/// Policy helper implementing **Detach-on-Retain** (`slice_len * 4 < parent_len`, `R4`, `S9`).
///
/// Because `vortex_buffer::Buffer::backing` is `pub(crate)`, external crates cannot inspect the
/// underlying allocation capacity of an arbitrary `ByteBuffer`. `DetachPolicy` runs directly at
/// the physical slice boundary in `scandal::io` and `scandal::budget` where `parent_len` is known,
/// copying sparse slices (`slice_len * 4 < parent_len`) into fresh tight `ByteBuffer`s so retaining
/// a 4 KiB dictionary, footer, or `DemandEntryState::Held` slice never pins a 16 MiB coalesced buffer!
#[derive(Debug, Default)]
pub struct DetachPolicy;

impl DetachPolicy {
    /// Ratio threshold: detach whenever `slice_len * 4 < parent_len` (< 25% utilization).
    pub const DETACH_MULTIPLIER: usize = 4;

    /// Returns `true` if a slice of `slice_len` cut from `parent_len` must be copied to detach
    /// from the parent backing allocation.
    #[inline]
    #[must_use]
    pub const fn should_detach(slice_len: usize, parent_len: usize) -> bool {
        slice_len > 0 && slice_len.saturating_mul(Self::DETACH_MULTIPLIER) < parent_len
    }

    /// Cuts `range` from `parent` with `alignment` while enforcing Detach-on-Retain when `retain` is `true`
    /// (or when pointer alignment requires a copy).
    #[must_use]
    pub fn slice_host(
        parent: &ByteBuffer,
        range: Range<usize>,
        alignment: Alignment,
        retain: bool,
    ) -> ByteBuffer {
        let slice_len = range.len();
        if slice_len == 0 {
            return ByteBuffer::empty_aligned(alignment);
        }

        let parent_len = parent.len();
        let sub_slice = &parent.as_slice()[range];

        if (retain && Self::should_detach(slice_len, parent_len))
            || parent.alignment() < alignment
            || !alignment.is_ptr_aligned(sub_slice.as_ptr())
        {
            ByteBuffer::copy_from_aligned(sub_slice, alignment)
        } else {
            parent.slice_ref_with_alignment(sub_slice, alignment)
        }
    }

    /// Cuts `range` from `parent` (`BufferHandle`) with `alignment`, detaching host slices when `retain` is `true`
    /// and `slice_len * 4 < parent_len`.
    #[must_use]
    pub fn slice_handle(
        parent: &BufferHandle,
        range: Range<usize>,
        alignment: Alignment,
        retain: bool,
    ) -> BufferHandle {
        if let Some(host) = parent.as_host_opt() {
            BufferHandle::new_host(Self::slice_host(host, range, alignment, retain))
        } else {
            let sliced = parent.slice(range);
            if sliced.is_ptr_aligned(alignment) {
                sliced
            } else {
                sliced.clone().ensure_aligned(alignment).unwrap_or(sliced)
            }
        }
    }

    /// Produces an unconditionally standalone copy of `buf` when `parent_len` exceeds `4 * buf.len()`.
    #[must_use]
    pub fn ensure_detached(buf: BufferHandle, parent_len: usize) -> BufferHandle {
        let slice_len = buf.len();
        if Self::should_detach(slice_len, parent_len)
            && let Some(host) = buf.as_host_opt()
        {
            return BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                host.as_slice(),
                host.alignment(),
            ));
        }
        buf
    }
}
