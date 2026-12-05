//! Morsel-local `(SlotId, RowSet)` `ColumnCache` for decoded arrays and shared Dremel metadata.

use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;

use crate::plan::{RowSet, SlotId};

/// Morsel-local cache of decoded column arrays (`SlotId`) and shared Dremel offsets/validity (`u64` tag).
#[derive(Debug, Default)]
pub struct ColumnCache {
    entries: FxHashMap<SlotId, Vec<(RowSet, ArrayRef)>>,
    shared: FxHashMap<u64, Vec<(RowSet, ArrayRef)>>,
}

impl ColumnCache {
    /// Creates an empty `ColumnCache`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Retrieves a cached array for `(slot, rows)`.
    #[must_use]
    pub fn get(&self, slot: SlotId, rows: &RowSet) -> Option<&ArrayRef> {
        self.entries
            .get(&slot)?
            .iter()
            .find(|(r, _)| r == rows)
            .map(|(_, arr)| arr)
    }

    /// Inserts a decoded array for `(slot, rows)`.
    pub fn insert(&mut self, slot: SlotId, rows: RowSet, array: ArrayRef) {
        let bucket = self.entries.entry(slot).or_default();
        if let Some((_, existing)) = bucket.iter_mut().find(|(r, _)| r == &rows) {
            *existing = array;
        } else {
            bucket.push((rows, array));
        }
    }

    /// Inserts or computes a decoded array for `(slot, rows)`.
    pub fn get_or_insert_with<F, E>(
        &mut self,
        slot: SlotId,
        rows: &RowSet,
        decode: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce() -> Result<ArrayRef, E>,
    {
        if let Some(existing) = self.get(slot, rows) {
            return Ok(existing.clone());
        }
        let arr = decode()?;
        self.insert(slot, rows.clone(), arr.clone());
        Ok(arr)
    }

    /// Retrieves a shared format/Dremel array (e.g. shared list `offsets` or `validity`) by `tag`.
    #[must_use]
    pub fn get_shared(&self, tag: u64, rows: &RowSet) -> Option<&ArrayRef> {
        self.shared
            .get(&tag)?
            .iter()
            .find(|(r, _)| r == rows)
            .map(|(_, arr)| arr)
    }

    /// Inserts a shared format/Dremel array under `tag` without colliding with `SlotId`s.
    pub fn insert_shared(&mut self, tag: u64, rows: RowSet, array: ArrayRef) {
        let bucket = self.shared.entry(tag).or_default();
        if let Some((_, existing)) = bucket.iter_mut().find(|(r, _)| r == &rows) {
            *existing = array;
        } else {
            bucket.push((rows, array));
        }
    }

    /// Clears all cached entries at the end of a morsel.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.shared.clear();
    }
}
