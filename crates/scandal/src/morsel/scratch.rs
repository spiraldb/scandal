//! Per-worker reusable scratch buffers for zero-alloc steady-state scanning.

use vortex_array::dtype::FieldMask;

use crate::io::IoRequest;

/// Default high-water-mark capacity for reusable [`IoRequest`] scratch.
const MAX_IO_REQUESTS_CAP: usize = 1_024;
/// Default high-water-mark capacity for reusable `u64` row-index scratch.
const MAX_ROW_INDICES_CAP: usize = 65_536;
/// Default high-water-mark capacity for reusable `u8` byte scratch (4 MiB).
const MAX_BYTES_CAP: usize = 4 * 1024 * 1024;
/// Default high-water-mark capacity for reusable [`FieldMask`] scratch.
const MAX_FIELD_MASKS_CAP: usize = 256;
/// Default high-water-mark capacity for reusable `usize` column-index scratch.
const MAX_COL_INDICES_CAP: usize = 256;

/// Per-worker reusable scratch buffers with bounded high-water-mark caps.
///
/// Buffers are cleared between uses and dropped if their capacity exceeds the
/// configured high-water-mark cap so a single pathological morsel cannot pin
/// excessive memory for the lifetime of the worker.
#[derive(Debug, Default)]
pub struct WorkerScratch {
    io_requests: Vec<IoRequest>,
    row_indices: Vec<u64>,
    bytes: Vec<u8>,
    field_masks: Vec<FieldMask>,
    col_indices: Vec<usize>,
}

impl WorkerScratch {
    /// Creates an empty [`WorkerScratch`] with no initial heap allocations.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Clears all scratch buffers and drops any buffer whose capacity exceeds
    /// its high-water-mark cap.
    pub fn reset(&mut self) {
        clear_or_drop(&mut self.io_requests, MAX_IO_REQUESTS_CAP);
        clear_or_drop(&mut self.row_indices, MAX_ROW_INDICES_CAP);
        clear_or_drop(&mut self.bytes, MAX_BYTES_CAP);
        clear_or_drop(&mut self.field_masks, MAX_FIELD_MASKS_CAP);
        clear_or_drop(&mut self.col_indices, MAX_COL_INDICES_CAP);
    }

    /// Returns a cleared mutable reference to the reusable [`IoRequest`] buffer.
    pub fn io_requests_mut(&mut self) -> &mut Vec<IoRequest> {
        clear_or_drop(&mut self.io_requests, MAX_IO_REQUESTS_CAP);
        &mut self.io_requests
    }

    /// Returns a cleared mutable reference to the reusable `u64` row-index buffer.
    pub fn row_indices_mut(&mut self) -> &mut Vec<u64> {
        clear_or_drop(&mut self.row_indices, MAX_ROW_INDICES_CAP);
        &mut self.row_indices
    }

    /// Returns a cleared mutable reference to the reusable `u8` byte buffer.
    pub fn bytes_mut(&mut self) -> &mut Vec<u8> {
        clear_or_drop(&mut self.bytes, MAX_BYTES_CAP);
        &mut self.bytes
    }

    /// Returns a cleared mutable reference to the reusable [`FieldMask`] buffer.
    pub fn field_masks_mut(&mut self) -> &mut Vec<FieldMask> {
        clear_or_drop(&mut self.field_masks, MAX_FIELD_MASKS_CAP);
        &mut self.field_masks
    }

    /// Returns a cleared mutable reference to the reusable `usize` column-index buffer.
    pub fn col_indices_mut(&mut self) -> &mut Vec<usize> {
        clear_or_drop(&mut self.col_indices, MAX_COL_INDICES_CAP);
        &mut self.col_indices
    }
}

#[inline]
fn clear_or_drop<T>(buf: &mut Vec<T>, max_cap: usize) {
    if buf.capacity() > max_cap {
        *buf = Vec::new();
    } else {
        buf.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scratch_reuses_within_cap_and_drops_oversized() {
        let mut scratch = WorkerScratch::new();

        {
            let rows = scratch.row_indices_mut();
            rows.extend(0..128_u64);
            assert_eq!(rows.len(), 128);
        }
        let reused = scratch.row_indices_mut();
        assert!(reused.is_empty());
        let retained_cap = reused.capacity();
        assert!(retained_cap >= 128);

        {
            let bytes = scratch.bytes_mut();
            bytes.reserve(MAX_BYTES_CAP + 1);
            assert!(bytes.capacity() > MAX_BYTES_CAP);
        }
        scratch.reset();
        assert_eq!(scratch.bytes_mut().capacity(), 0);
    }
}
