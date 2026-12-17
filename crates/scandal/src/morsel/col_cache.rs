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

/// Slices `array` to `range`, preserving top-level `DictArray` encoding by slicing `codes`
/// directly so downstream dict projection pushdown stays dictionary-encoded.
fn slice_preserving_dict(
    array: &ArrayRef,
    range: std::ops::Range<usize>,
) -> VortexResult<ArrayRef> {
    if let Some(dict) = array.as_opt::<Dict>() {
        let sliced_codes = dict.codes().slice(range)?;
        return Ok(DictArray::try_new(sliced_codes, dict.values().clone())?.into_array());
    }
    array.slice(range)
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

const DENSE_SLOT_LIMIT: usize = 256;

/// Morsel-local cache of decoded column arrays (`SlotId`) and shared Dremel offsets/validity (`u64` tag).
#[derive(Debug, Default)]
pub struct ColumnCache {
    entries: Vec<SmallVec<[CacheEntry; 1]>>,
    sparse: FxHashMap<SlotId, SmallVec<[CacheEntry; 1]>>,
    shared: FxHashMap<u64, Vec<(RowSet, ArrayRef)>>,
    expr_cache: FxHashMap<usize, (RowSet, ArrayRef)>,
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
        self.buckets().all(|(_, bucket)| bucket.is_empty())
            && self.shared.is_empty()
            && self.expr_cache.is_empty()
    }

    /// Caches an evaluated CSE subexpression array aligned to `rows`.
    pub fn insert_expr(&mut self, cse_idx: usize, rows: RowSet, array: ArrayRef) {
        self.expr_cache.insert(cse_idx, (rows, array));
    }

    /// Returns a cached CSE subexpression array narrowed to `target_rows`, if available.
    pub fn get_expr(&self, cse_idx: usize, target_rows: &RowSet) -> Option<ArrayRef> {
        let (cached_rows, arr) = self.expr_cache.get(&cse_idx)?;
        if cached_rows == target_rows {
            return Some(arr.clone());
        }
        if target_rows.len() <= cached_rows.len() && target_rows.difference(cached_rows).is_empty()
        {
            let mask = crate::scan::compute::subset_positional_mask(cached_rows, target_rows);
            return arr.filter(mask).ok();
        }
        None
    }

    #[inline]
    fn bucket(&self, slot: SlotId) -> Option<&SmallVec<[CacheEntry; 1]>> {
        if slot.0 < DENSE_SLOT_LIMIT {
            self.entries.get(slot.0)
        } else {
            self.sparse.get(&slot)
        }
    }

    #[inline]
    fn bucket_mut(&mut self, slot: SlotId) -> &mut SmallVec<[CacheEntry; 1]> {
        let idx = slot.0;
        if idx >= DENSE_SLOT_LIMIT {
            return self.sparse.entry(slot).or_default();
        }
        if idx >= self.entries.len() {
            self.entries.resize_with(idx + 1, SmallVec::new);
        }
        &mut self.entries[idx]
    }

    fn existing_bucket_mut(&mut self, slot: SlotId) -> Option<&mut SmallVec<[CacheEntry; 1]>> {
        if slot.0 < DENSE_SLOT_LIMIT {
            self.entries.get_mut(slot.0)
        } else {
            self.sparse.get_mut(&slot)
        }
    }

    fn buckets(&self) -> impl Iterator<Item = (SlotId, &SmallVec<[CacheEntry; 1]>)> {
        self.entries
            .iter()
            .enumerate()
            .map(|(index, bucket)| (SlotId(index), bucket))
            .chain(self.sparse.iter().map(|(slot, bucket)| (*slot, bucket)))
    }

    fn buckets_mut(&mut self) -> impl Iterator<Item = (SlotId, &mut SmallVec<[CacheEntry; 1]>)> {
        self.entries
            .iter_mut()
            .enumerate()
            .map(|(index, bucket)| (SlotId(index), bucket))
            .chain(self.sparse.iter_mut().map(|(slot, bucket)| (*slot, bucket)))
    }

    /// Returns `true` if any live slot has a `Narrowed` entry (requiring a relative mask on narrow).
    #[must_use]
    pub fn has_live_narrowed(&self, mut is_live: impl FnMut(SlotId) -> bool) -> bool {
        self.buckets().any(|(slot, bucket)| {
            !bucket.is_empty()
                && is_live(slot)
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
        let Some(bucket) = self.existing_bucket_mut(slot) else {
            return Ok(None);
        };
        for entry in bucket.iter_mut() {
            if let CacheEntry::Narrowed {
                base_rows,
                base_array,
                pending,
                cur_rows,
            } = entry
                && cur_rows == target_rows
            {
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
        }
        let mut newly_narrowed = None;
        let mut result = None;
        for entry in bucket.iter() {
            if let CacheEntry::FullMorsel { morsel_rows, array } = entry {
                if target_rows.is_empty() {
                    result = Some(slice_preserving_dict(array, 0..0)?);
                    break;
                }
                if target_rows.len() == *morsel_rows
                    && target_rows.bounds() == Some(0..*morsel_rows)
                {
                    result = Some(array.clone());
                    break;
                }
                if target_rows.bounds().is_none_or(|b| b.end <= *morsel_rows) {
                    if let Some(bounds) = target_rows.bounds()
                        && bounds.end - bounds.start == target_rows.len()
                    {
                        let start = usize::try_from(bounds.start).unwrap_or(usize::MAX);
                        let end = usize::try_from(bounds.end).unwrap_or(usize::MAX);
                        result = Some(slice_preserving_dict(array, start..end)?);
                        break;
                    }
                    let mask = target_rows
                        .slice_to_mask(0..*morsel_rows)
                        .unwrap_or_else(|| {
                            Mask::new_false(usize::try_from(*morsel_rows).unwrap_or(usize::MAX))
                        });
                    let filtered = filter_preserving_dict(array, mask)?;
                    newly_narrowed = Some(CacheEntry::Narrowed {
                        base_rows: target_rows.clone(),
                        base_array: filtered.clone(),
                        pending: SmallVec::new(),
                        cur_rows: target_rows.clone(),
                    });
                    result = Some(filtered);
                    break;
                }
            }
        }
        if let Some(narrowed) = newly_narrowed {
            bucket.push(narrowed);
        }
        Ok(result)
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
        for (slot, bucket) in self.buckets_mut() {
            if bucket.is_empty() {
                continue;
            }
            if !is_live(slot) {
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
        for (slot, bucket) in self.buckets_mut() {
            if !bucket.is_empty() && !is_live(slot) {
                bucket.clear();
            }
        }
    }

    /// Clears all cached entries at the end of a morsel.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.sparse.clear();
        self.shared.clear();
        self.expr_cache.clear();
    }
}

#[cfg(test)]
mod tests {
    use crate::compile::EvidenceEvaluator;
    use smallvec::smallvec;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_error::VortexResult;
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
        let r1 = RowSet::from_indices(vec![0, 2, 4, 5]).unwrap();
        let r2 = RowSet::from_indices(vec![2, 5]).unwrap();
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
    #[test]
    fn sparse_high_slots_keep_actual_liveness_and_materialize_pending_masks() -> VortexResult<()> {
        let mut cache = ColumnCache::new();
        let sparse = SlotId(usize::MAX);
        let dense = SlotId(1);
        let rows = RowSet::from_range(0..4);
        let selected = RowSet::from_indices(vec![1, 3]).unwrap();
        let array = PrimitiveArray::from_iter([10_i32, 20, 30, 40]).into_array();
        cache.insert_narrowed(
            sparse,
            rows.clone(),
            array.clone(),
            smallvec![],
            rows.clone(),
        );
        cache.insert_full(dense, 4, array);
        assert!(cache.has_live_narrowed(|slot| slot == sparse));
        cache.narrow_rows_live(
            &rows,
            &selected,
            &Mask::from_iter([false, true, false, true]),
            |slot| slot == sparse,
        );
        assert!(!cache.has(dense, &rows));
        let materialized = cache
            .get_or_materialize(sparse, &selected)?
            .expect("sparse slot survives narrowing");
        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        assert_eq!(
            materialized
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i32>(),
            &[20, 40]
        );
        cache.retain_live(|slot| slot == sparse);
        assert!(cache.has(sparse, &selected));
        cache.retain_live(|_| false);
        assert!(cache.is_empty());
        cache.clear();
        assert!(cache.is_empty());
        Ok(())
    }

    #[test]
    fn full_morsel_contiguous_slice_and_empty() -> VortexResult<()> {
        let mut cache = ColumnCache::new();
        let slot = SlotId(0);
        let arr = PrimitiveArray::from_iter([10i32, 20, 30, 40, 50]).into_array();
        cache.insert_full(slot, 5, arr);

        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        let empty = cache
            .get_or_materialize(slot, &RowSet::empty())?
            .ok_or_else(|| vortex_error::vortex_err!("expected empty slice"))?;
        assert_eq!(empty.len(), 0);

        let contiguous = RowSet::from_range(1..4);
        let sliced = cache
            .get_or_materialize(slot, &contiguous)?
            .ok_or_else(|| vortex_error::vortex_err!("expected contiguous slice"))?;
        assert_eq!(
            sliced
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i32>(),
            &[20, 30, 40]
        );
        Ok(())
    }

    #[test]
    fn full_morsel_non_contiguous_caches_narrowed() -> VortexResult<()> {
        let mut cache = ColumnCache::new();
        let slot = SlotId(1);
        let arr = PrimitiveArray::from_iter([10i32, 20, 30, 40, 50]).into_array();
        cache.insert_full(slot, 5, arr);

        let non_contiguous = RowSet::from_indices(vec![0, 2, 4])?;
        let first = cache
            .get_or_materialize(slot, &non_contiguous)?
            .ok_or_else(|| vortex_error::vortex_err!("expected first materialization"))?;
        let second = cache
            .get(slot, &non_contiguous)
            .ok_or_else(|| vortex_error::vortex_err!("expected Narrowed cache hit"))?;

        let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        assert_eq!(
            first.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i32>(),
            &[10, 30, 50]
        );
        assert_eq!(
            second
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i32>(),
            &[10, 30, 50]
        );
        Ok(())
    }

    #[test]
    fn expr_cache_insert_narrow_and_clear() -> VortexResult<()> {
        let mut cache = ColumnCache::new();
        let rows = RowSet::from_range(0..4);
        let arr = PrimitiveArray::from_iter([10_i32, 20, 30, 40]).into_array();
        cache.insert_expr(0, rows.clone(), arr);
        assert!(!cache.is_empty());

        let exact = cache.get_expr(0, &rows);
        assert!(exact.is_some());

        let subset = RowSet::from_indices(vec![1, 3])?;
        let narrowed = cache.get_expr(0, &subset);
        assert!(narrowed.is_some());
        if let Some(arr) = narrowed {
            let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
            assert_eq!(
                arr.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i32>(),
                &[20, 40]
            );
        }

        cache.clear();
        assert!(cache.get_expr(0, &rows).is_none());
        assert!(cache.is_empty());
        Ok(())
    }
}
