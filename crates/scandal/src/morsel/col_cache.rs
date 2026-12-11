//! Morsel-local `(SlotId, RowSet)` `ColumnCache` for decoded arrays and shared Dremel metadata.

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::arrays::DictArray;
use vortex_array::arrays::dict::{Dict, DictArraySlotsExt};
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::plan::{RowSet, SlotId};

/// Applies `mask` to `array`, preserving top-level `DictArray` encoding by filtering `codes`
/// directly so downstream dict projection pushdown (e.g. `byte_length(dict)`) stays dictionary-encoded.
fn filter_preserving_dict(array: &ArrayRef, mask: Mask) -> VortexResult<ArrayRef> {
    if let Some(dict) = array.as_opt::<Dict>() {
        let filtered_codes = dict.codes().filter(mask)?;
        return Ok(DictArray::try_new(filtered_codes, dict.values().clone())?.into_array());
    }
    array.filter(mask)
}

/// Alignment state for a cached column array in [`ColumnCache`].
#[derive(Debug, Clone)]
enum CacheEntry {
    /// Decoded over `0..morsel_rows` (full morsel span). Never eagerly filtered on narrowing.
    FullMorsel { morsel_rows: u64, array: ArrayRef },
    /// Decoded at `base_rows`, with pending relative filter masks accumulated in O(1).
    Narrowed {
        base_rows: RowSet,
        base_array: ArrayRef,
        pending: SmallVec<[Mask; 4]>,
        cur_rows: RowSet,
    },
}

/// Morsel-local cache of decoded column arrays (`SlotId`) and shared Dremel offsets/validity (`u64` tag).
#[derive(Debug, Default)]
pub struct ColumnCache {
    entries: Vec<SmallVec<[CacheEntry; 1]>>,
    shared: FxHashMap<u64, Vec<(RowSet, ArrayRef)>>,
}

impl ColumnCache {
    /// Creates an empty `ColumnCache`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if the cache contains no column or shared entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.iter().all(SmallVec::is_empty) && self.shared.is_empty()
    }

    #[inline]
    fn bucket(&self, slot: SlotId) -> Option<&SmallVec<[CacheEntry; 1]>> {
        self.entries.get(slot.0)
    }

    #[inline]
    fn bucket_mut(&mut self, slot: SlotId) -> &mut SmallVec<[CacheEntry; 1]> {
        let idx = slot.0;
        if idx >= self.entries.len() {
            self.entries.resize_with(idx + 1, SmallVec::new);
        }
        &mut self.entries[idx]
    }

    /// Returns `true` if any live slot has a `Narrowed` entry (requiring a relative mask on narrow).
    #[must_use]
    pub fn has_live_narrowed(&self, mut is_live: impl FnMut(SlotId) -> bool) -> bool {
        self.entries.iter().enumerate().any(|(idx, bucket)| {
            !bucket.is_empty()
                && is_live(SlotId(idx))
                && bucket
                    .iter()
                    .any(|e| matches!(e, CacheEntry::Narrowed { .. }))
        })
    }

    /// Returns `true` if `slot` has a cached entry that can satisfy `rows` (either `FullMorsel`
    /// covering `rows` or `Narrowed` at `cur_rows == rows`).
    #[must_use]
    pub fn has(&self, slot: SlotId, rows: &RowSet) -> bool {
        let Some(bucket) = self.bucket(slot) else {
            return false;
        };
        bucket.iter().any(|entry| match entry {
            CacheEntry::FullMorsel { morsel_rows, .. } => {
                rows.bounds().is_none_or(|b| b.end <= *morsel_rows)
            }
            CacheEntry::Narrowed { cur_rows, .. } => cur_rows == rows,
        })
    }

    /// Retrieves a raw `FullMorsel` array for `(slot, 0..morsel_rows)` in O(1) without filtering.
    #[must_use]
    pub fn get_full(&self, slot: SlotId, morsel_rows: u64) -> Option<ArrayRef> {
        self.bucket(slot)?.iter().find_map(|entry| match entry {
            CacheEntry::FullMorsel {
                morsel_rows: mr,
                array,
            } if *mr == morsel_rows => Some(array.clone()),
            _ => None,
        })
    }

    /// Retrieves a cached array for `(slot, rows)` without mutating pending state.
    ///
    /// Returns `Some` for an exact `FullMorsel` match or an un-compacted `Narrowed` match with
    /// empty `pending`. For general materialization (including applying pending masks or slicing
    /// `FullMorsel`), use [`Self::get_or_materialize`].
    #[must_use]
    pub fn get(&self, slot: SlotId, rows: &RowSet) -> Option<ArrayRef> {
        self.bucket(slot)?.iter().find_map(|entry| match entry {
            CacheEntry::FullMorsel { morsel_rows, array }
                if rows.len() == *morsel_rows && rows.bounds() == Some(0..*morsel_rows) =>
            {
                Some(array.clone())
            }
            CacheEntry::Narrowed {
                base_array,
                pending,
                cur_rows,
                ..
            } if cur_rows == rows && pending.is_empty() => Some(base_array.clone()),
            _ => None,
        })
    }

    /// Retrieves and lazily materializes a cached array for `(slot, target_rows)`.
    ///
    /// - `FullMorsel`: returns `array.clone()` in O(1) if `target_rows == 0..morsel_rows`, else
    ///   filters `array` once to `target_rows`.
    /// - `Narrowed`: if `cur_rows == target_rows`, composes any `pending` relative masks via
    ///   `intersect_by_rank` and filters `base_array` once, caching the compacted result so
    ///   subsequent reads at `target_rows` are O(1).
    pub fn get_or_materialize(
        &mut self,
        slot: SlotId,
        target_rows: &RowSet,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(bucket) = self.entries.get_mut(slot.0) else {
            return Ok(None);
        };
        for entry in bucket.iter_mut() {
            match entry {
                CacheEntry::FullMorsel { morsel_rows, array } => {
                    if target_rows.len() == *morsel_rows
                        && target_rows.bounds() == Some(0..*morsel_rows)
                    {
                        return Ok(Some(array.clone()));
                    }
                    if target_rows.bounds().is_none_or(|b| b.end <= *morsel_rows) {
                        let mask =
                            target_rows
                                .slice_to_mask(0..*morsel_rows)
                                .unwrap_or_else(|| {
                                    Mask::new_false(
                                        usize::try_from(*morsel_rows).unwrap_or(usize::MAX),
                                    )
                                });
                        let filtered = filter_preserving_dict(array, mask)?;
                        return Ok(Some(filtered));
                    }
                }
                CacheEntry::Narrowed {
                    base_rows,
                    base_array,
                    pending,
                    cur_rows,
                } if cur_rows == target_rows => {
                    if pending.is_empty() {
                        return Ok(Some(base_array.clone()));
                    }
                    let mut iter = pending.drain(..);
                    if let Some(first) = iter.next() {
                        let composed = iter.fold(first, |acc, m| acc.intersect_by_rank(&m));
                        let filtered = filter_preserving_dict(base_array, composed)?;
                        *base_array = filtered.clone();
                        *base_rows = cur_rows.clone();
                        return Ok(Some(filtered));
                    }
                    return Ok(Some(base_array.clone()));
                }
                _ => {}
            }
        }
        Ok(None)
    }

    /// Inserts a decoded `FullMorsel` array for `(slot, 0..morsel_rows)`.
    pub fn insert_full(&mut self, slot: SlotId, morsel_rows: u64, array: ArrayRef) {
        let bucket = self.bucket_mut(slot);
        if let Some(existing) = bucket.iter_mut().find(
            |e| matches!(e, CacheEntry::FullMorsel { morsel_rows: mr, .. } if *mr == morsel_rows),
        ) {
            *existing = CacheEntry::FullMorsel { morsel_rows, array };
        } else {
            bucket.push(CacheEntry::FullMorsel { morsel_rows, array });
        }
    }

    /// Inserts a decoded `Narrowed` array at `base_rows` with deferred `pending` relative masks
    /// reaching `cur_rows`.
    pub fn insert_narrowed(
        &mut self,
        slot: SlotId,
        base_rows: RowSet,
        base_array: ArrayRef,
        pending: SmallVec<[Mask; 4]>,
        cur_rows: RowSet,
    ) {
        let bucket = self.bucket_mut(slot);
        bucket
            .retain(|e| !matches!(e, CacheEntry::Narrowed { cur_rows: cr, .. } if cr == &cur_rows));
        bucket.push(CacheEntry::Narrowed {
            base_rows,
            base_array,
            pending,
            cur_rows,
        });
    }

    /// Inserts a decoded array for `(slot, rows)`.
    pub fn insert(&mut self, slot: SlotId, rows: RowSet, array: ArrayRef) {
        let arr_len = array.len() as u64;
        if rows.len() == arr_len && rows.bounds() == Some(0..arr_len) {
            self.insert_full(slot, arr_len, array);
        } else {
            self.insert_narrowed(slot, rows.clone(), array, SmallVec::new(), rows);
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
            return Ok(existing);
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

    /// Narrows any cached arrays keyed by `prev_rows` in-place to `next_rows` via `mask` so
    /// projected columns decoded by earlier filter steps remain warm across subsequent static and
    /// dynamic filter steps without re-decoding.
    pub fn narrow_rows(&mut self, prev_rows: &RowSet, next_rows: &RowSet, mask: &Mask) {
        self.narrow_rows_live(prev_rows, next_rows, mask, |_| true);
    }

    /// Narrows cached arrays keyed by `prev_rows` in-place to `next_rows` via `mask`, dropping
    /// any slot where `is_live(slot)` returns `false` before narrowing.
    ///
    /// - `FullMorsel`: untouched (zero allocations, zero filters).
    /// - `Narrowed`: pushes `mask` onto `pending` and updates `cur_rows = next_rows` in O(1).
    pub fn narrow_rows_live(
        &mut self,
        prev_rows: &RowSet,
        next_rows: &RowSet,
        mask: &Mask,
        mut is_live: impl FnMut(SlotId) -> bool,
    ) {
        for (idx, bucket) in self.entries.iter_mut().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            if !is_live(SlotId(idx)) {
                bucket.clear();
                continue;
            }
            for entry in bucket.iter_mut() {
                match entry {
                    CacheEntry::FullMorsel { .. } => {}
                    CacheEntry::Narrowed {
                        pending, cur_rows, ..
                    } if cur_rows == prev_rows => {
                        pending.push(mask.clone());
                        *cur_rows = next_rows.clone();
                    }
                    CacheEntry::Narrowed { .. } => {}
                }
            }
        }
    }

    /// Evicts any cached slot where `is_live(slot)` returns `false` without computing a
    /// relative narrowing mask.
    pub fn retain_live(&mut self, mut is_live: impl FnMut(SlotId) -> bool) {
        for (idx, bucket) in self.entries.iter_mut().enumerate() {
            if !bucket.is_empty() && !is_live(SlotId(idx)) {
                bucket.clear();
            }
        }
    }

    /// Clears all cached entries at the end of a morsel.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.shared.clear();
    }
}

#[cfg(test)]
mod tests {
    use smallvec::smallvec;
    use vortex_array::IntoArray;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_mask::Mask;

    use super::ColumnCache;
    use crate::plan::{RowSet, SlotId};

    #[test]
    fn lazy_compaction_defers_filter_until_materialize() {
        let mut cache = ColumnCache::new();
        let slot = SlotId(1);
        let arr = PrimitiveArray::from_iter([10i32, 20, 30, 40, 50, 60]).into_array();
        cache.insert_full(slot, 6, arr);

        let r0 = RowSet::from_range(0..6);
        let r1 = RowSet::from_indices(vec![0, 2, 4, 5]);
        let r2 = RowSet::from_indices(vec![2, 5]);
        let m1 = Mask::from_iter([true, false, true, false, true, true]);
        let m2 = Mask::from_iter([false, true, false, true]);

        cache.narrow_rows_live(&r0, &r1, &m1, |_| true);
        assert!(cache.get_full(slot, 6).is_some());
        assert!(cache.has(slot, &r1));

        cache.narrow_rows_live(&r1, &r2, &m2, |_| true);
        let mat = cache
            .get_or_materialize(slot, &r2)
            .ok()
            .flatten()
            .unwrap_or_else(|| PrimitiveArray::from_iter(Vec::<i32>::new()).into_array());
        assert_eq!(mat.len(), 2);

        // Narrowed entry with pending masks composes on materialize and caches compacted result.
        let slot2 = SlotId(2);
        let arr2 = PrimitiveArray::from_iter([100i32, 200, 300, 400]).into_array();
        cache.insert_narrowed(slot2, r1.clone(), arr2, smallvec![m2], r2.clone());
        let mat2 = cache
            .get_or_materialize(slot2, &r2)
            .ok()
            .flatten()
            .unwrap_or_else(|| PrimitiveArray::from_iter(Vec::<i32>::new()).into_array());
        assert_eq!(mat2.len(), 2);
        // Subsequent read is O(1) with empty pending.
        assert!(cache.get(slot2, &r2).is_some());
    }
}
