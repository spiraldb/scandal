//! Only private, reusable buffers. Keys and partials own their output storage.

use super::{dense::Groups, hashed::Entry};

/// Workspace for one worker. Each grouping attempt resets the buffers it uses,
/// including on retry after an overflowing sum or a failed tuple comparison.
#[derive(Default)]
pub struct GroupScratch {
    // Set only when an index merged equal integer keys in this attempt.
    pub(super) unique_integers: bool,
    pub(super) groups: Groups,
    pub(super) table: Vec<Entry>,
    pub(super) codes: Vec<usize>,
    pub(super) starts: Vec<bool>,
}

impl GroupScratch {
    /// Whether the last successful request to `partials_with` proved that
    /// each integer key occurs at most once in its output.
    pub fn unique_integers(&self) -> bool {
        self.unique_integers
    }

    pub(super) fn release(&mut self) {
        // Never pin a measure's input buffer between calls.
        self.groups.integers = None;
        let bytes = self.groups.rows.capacity() * size_of::<u32>()
            + self.groups.first.capacity() * size_of::<u32>()
            + self.groups.counts.capacity() * size_of::<u64>()
            + self.groups.active.capacity() * size_of::<usize>()
            + self.groups.ids.capacity() * size_of::<u32>()
            + self.table.capacity() * size_of::<Entry>()
            + self.codes.capacity() * size_of::<usize>()
            + self.starts.capacity()
            + self.groups.sums.capacity() * size_of::<i64>();
        // Keep a 256K-row batch including a half-full hash table.
        if bytes > 16 << 20 {
            // The caller consumes the grouping result after release.
            // Only the next grouping attempt resets its uniqueness proof.
            *self = Self {
                unique_integers: self.unique_integers,
                ..Self::default()
            };
        }
    }
}
