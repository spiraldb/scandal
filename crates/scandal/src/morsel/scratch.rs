//! Per-worker reusable scratch buffers for zero-alloc steady-state scanning.
//!
//! Each [`WorkerScratch`] is owned by a single worker or compute context and
//! recycles temporary `Vec` allocations across morsels. Returned buffers are
//! cleared and capped at a bounded high-water mark so a single pathological
//! morsel never pins unbounded memory.

use std::mem;

use vortex_array::dtype::FieldMask;

use crate::io::IoRequest;

/// Maximum retained capacity for `IoRequest` scratch buffers.
const MAX_IO_REQUESTS_CAP: usize = 4096;
/// Maximum retained capacity for `u64` row-index scratch buffers (512 KiB).
const MAX_ROW_INDICES_CAP: usize = 65_536;
/// Maximum retained capacity for `u8` byte scratch buffers (4 MiB).
const MAX_BYTES_CAP: usize = 4 * 1024 * 1024;
/// Maximum retained capacity for `FieldMask` scratch buffers.
const MAX_FIELD_MASKS_CAP: usize = 1024;
/// Maximum retained capacity for `usize` column-index scratch buffers.
const MAX_COL_INDICES_CAP: usize = 4096;

/// Reusable per-worker scratch buffers with bounded high-water-mark caps.
#[derive(Debug, Default)]
pub struct WorkerScratch {
    io_requests: Vec<IoRequest>,
    row_indices: Vec<u64>,
    bytes: Vec<u8>,
    field_masks: Vec<FieldMask>,
    col_indices: Vec<usize>,
}

impl WorkerScratch {
    /// Creates an empty `WorkerScratch` with no upfront allocations.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Takes the reusable `Vec<IoRequest>` buffer, cleared and ready for use.
    pub fn take_io_requests(&mut self) -> Vec<IoRequest> {
        let mut buf = mem::take(&mut self.io_requests);
        buf.clear();
        buf
    }

    /// Returns an `IoRequest` buffer to the pool, shrinking if it exceeded the cap.
    pub fn return_io_requests(&mut self, mut buf: Vec<IoRequest>) {
        buf.clear();
        if buf.capacity() > MAX_IO_REQUESTS_CAP {
            buf.shrink_to(MAX_IO_REQUESTS_CAP);
        }
        self.io_requests = buf;
    }

    /// Borrows the reusable `Vec<IoRequest>` buffer mutably after clearing it.
    pub fn io_requests_mut(&mut self) -> &mut Vec<IoRequest> {
        self.io_requests.clear();
        &mut self.io_requests
    }

    /// Takes the reusable `Vec<u64>` row-index buffer, cleared and ready for use.
    pub fn take_row_indices(&mut self) -> Vec<u64> {
        let mut buf = mem::take(&mut self.row_indices);
        buf.clear();
        buf
    }

    /// Returns a `Vec<u64>` row-index buffer to the pool, shrinking if it exceeded the cap.
    pub fn return_row_indices(&mut self, mut buf: Vec<u64>) {
        buf.clear();
        if buf.capacity() > MAX_ROW_INDICES_CAP {
            buf.shrink_to(MAX_ROW_INDICES_CAP);
        }
        self.row_indices = buf;
    }

    /// Borrows the reusable `Vec<u64>` row-index buffer mutably after clearing it.
    pub fn row_indices_mut(&mut self) -> &mut Vec<u64> {
        self.row_indices.clear();
        &mut self.row_indices
    }

    /// Takes the reusable `Vec<u8>` byte buffer, cleared and ready for use.
    pub fn take_bytes(&mut self) -> Vec<u8> {
        let mut buf = mem::take(&mut self.bytes);
        buf.clear();
        buf
    }

    /// Returns a `Vec<u8>` byte buffer to the pool, shrinking if it exceeded the cap.
    pub fn return_bytes(&mut self, mut buf: Vec<u8>) {
        buf.clear();
        if buf.capacity() > MAX_BYTES_CAP {
            buf.shrink_to(MAX_BYTES_CAP);
        }
        self.bytes = buf;
    }

    /// Borrows the reusable `Vec<u8>` byte buffer mutably after clearing it.
    pub fn bytes_mut(&mut self) -> &mut Vec<u8> {
        self.bytes.clear();
        &mut self.bytes
    }

    /// Takes the reusable `Vec<FieldMask>` buffer, cleared and ready for use.
    pub fn take_field_masks(&mut self) -> Vec<FieldMask> {
        let mut buf = mem::take(&mut self.field_masks);
        buf.clear();
        buf
    }

    /// Returns a `Vec<FieldMask>` buffer to the pool, shrinking if it exceeded the cap.
    pub fn return_field_masks(&mut self, mut buf: Vec<FieldMask>) {
        buf.clear();
        if buf.capacity() > MAX_FIELD_MASKS_CAP {
            buf.shrink_to(MAX_FIELD_MASKS_CAP);
        }
        self.field_masks = buf;
    }

    /// Borrows the reusable `Vec<FieldMask>` buffer mutably after clearing it.
    pub fn field_masks_mut(&mut self) -> &mut Vec<FieldMask> {
        self.field_masks.clear();
        &mut self.field_masks
    }

    /// Takes the reusable `Vec<usize>` column-index buffer, cleared and ready for use.
    pub fn take_col_indices(&mut self) -> Vec<usize> {
        let mut buf = mem::take(&mut self.col_indices);
        buf.clear();
        buf
    }

    /// Returns a `Vec<usize>` column-index buffer to the pool, shrinking if it exceeded the cap.
    pub fn return_col_indices(&mut self, mut buf: Vec<usize>) {
        buf.clear();
        if buf.capacity() > MAX_COL_INDICES_CAP {
            buf.shrink_to(MAX_COL_INDICES_CAP);
        }
        self.col_indices = buf;
    }

    /// Borrows the reusable `Vec<usize>` column-index buffer mutably after clearing it.
    pub fn col_indices_mut(&mut self) -> &mut Vec<usize> {
        self.col_indices.clear();
        &mut self.col_indices
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scratch_reuse_and_high_water_mark_cap() {
        let mut scratch = WorkerScratch::new();

        let mut rows = scratch.take_row_indices();
        rows.extend(0..128);
        let cap = rows.capacity();
        scratch.return_row_indices(rows);

        let reused = scratch.take_row_indices();
        assert!(reused.is_empty());
        assert_eq!(reused.capacity(), cap);
        scratch.return_row_indices(reused);

        // Pathological growth is shrunk back to the cap on return.
        let mut huge = Vec::with_capacity(MAX_ROW_INDICES_CAP * 4);
        huge.push(1);
        scratch.return_row_indices(huge);
        let bounded = scratch.take_row_indices();
        assert!(bounded.is_empty());
        assert!(bounded.capacity() <= MAX_ROW_INDICES_CAP * 2);
    }
}
