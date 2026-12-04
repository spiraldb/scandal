//! Morsel-local `(FieldId, RowSet)` `ColumnCache` for decoded arrays and shared Dremel metadata.

use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;

use crate::plan::{FieldId, RowSet};

/// Morsel-local cache of decoded column arrays and shared Dremel offsets/validity.
#[derive(Debug, Default)]
pub struct ColumnCache {
    entries: FxHashMap<FieldId, Vec<(RowSet, ArrayRef)>>,
}

impl ColumnCache {
    /// Creates an empty `ColumnCache`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Retrieves a cached array for `(field, rows)`.
    #[must_use]
    pub fn get(&self, field: FieldId, rows: &RowSet) -> Option<&ArrayRef> {
        self.entries
            .get(&field)?
            .iter()
            .find(|(r, _)| r == rows)
            .map(|(_, arr)| arr)
    }

    /// Inserts a decoded array for `(field, rows)`.
    pub fn insert(&mut self, field: FieldId, rows: RowSet, array: ArrayRef) {
        let bucket = self.entries.entry(field).or_default();
        if let Some((_, existing)) = bucket.iter_mut().find(|(r, _)| r == &rows) {
            *existing = array;
        } else {
            bucket.push((rows, array));
        }
    }

    /// Inserts or computes a decoded array for `(field, rows)`.
    pub fn get_or_insert_with<F, E>(
        &mut self,
        field: FieldId,
        rows: &RowSet,
        decode: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce() -> Result<ArrayRef, E>,
    {
        if let Some(existing) = self.get(field, rows) {
            return Ok(existing.clone());
        }
        let arr = decode()?;
        self.insert(field, rows.clone(), arr.clone());
        Ok(arr)
    }

    /// Clears all cached entries at the end of a morsel.
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}
