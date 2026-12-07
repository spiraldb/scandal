//! Owned `CanonicalSlots` for `Plan::Dict` values (adapting PR #12625 onto pinned Vortex `abf3b3aaf`).
//!
//! Keyed by `(ShareId, ArrayRef::addr())` at the `scandal` scan/morsel boundary so compressed
//! `ScalarFn` kernels run directly on bare `values` before consulting/caching canonical `values`.
//! Each cached slot pins a clone of the source `values: ArrayRef` while resident in the bounded
//! FIFO table (`MAX_CANONICAL_SLOTS`), preventing heap-address reuse (ABA) across ephemeral lazy
//! file plans even if external callers reuse `ShareId`s, while capping resident entries across
//! multi-hundred-file scans.

use std::collections::VecDeque;
use std::sync::Arc;

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_array::expr::BoundExpression;
use vortex_mask::Mask;

use crate::plan::{Plan, ShareId};

/// Maximum number of canonicalized dictionary `values` arrays retained concurrently in one
/// [`CanonicalSlots`] instance before FIFO eviction reclaims the oldest entry.
pub(crate) const MAX_CANONICAL_SLOTS: usize = 256;

type RawValuesKey = (ShareId, usize);
type CanonicalSlotKey = (ShareId, usize);
type DictEvalSlotKey = (usize, BoundExpression);

/// Result of a 0-`codes`-I/O short-circuit check on `Plan::Dict` `values`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DictShortCircuit {
    /// All dictionary values evaluate to `false` -> entire morsel is `DefinitelyFalse` (0 `codes` I/O).
    AllFalse,
    /// All dictionary values evaluate to `true` and `codes` are non-null -> `DefinitelyTrue` (0 `codes` I/O).
    AllTrueNonNullCodes,
    /// Mixed selectivity; must decode `codes`.
    Mixed,
}

#[derive(Debug)]
struct SlotCell {
    /// Pinned source `values` array: keeps `source.addr()` allocated on the heap for as long as
    /// this cell remains in `CanonicalSlots`, making allocator ABA reuse impossible while cached.
    source: ArrayRef,
    value: Mutex<Option<ArrayRef>>,
}

impl SlotCell {
    #[inline]
    fn matches(&self, values: &ArrayRef) -> bool {
        self.source.addr() == values.addr()
            && self.source.len() == values.len()
            && self.source.dtype() == values.dtype()
    }
}

#[derive(Debug)]
struct RawSlotCell {
    /// Pinned `values` `Arc<Plan>` so `Arc::as_ptr(&self.plan)` cannot suffer ABA reuse while cached.
    plan: Arc<Plan>,
    value: Mutex<Option<ArrayRef>>,
}

impl RawSlotCell {
    #[inline]
    fn matches(&self, values_plan: &Arc<Plan>) -> bool {
        Arc::ptr_eq(&self.plan, values_plan)
    }
}

#[derive(Debug, Default)]
struct CanonicalSlotsInner {
    raw_map: FxHashMap<RawValuesKey, Arc<RawSlotCell>>,
    raw_fifo: VecDeque<RawValuesKey>,
    map: FxHashMap<CanonicalSlotKey, Arc<SlotCell>>,
    fifo: VecDeque<CanonicalSlotKey>,
    eval_map: FxHashMap<DictEvalSlotKey, Arc<SlotCell>>,
    eval_fifo: VecDeque<DictEvalSlotKey>,
}

/// Scan-scoped singleflight cache of canonicalized and pushdown-evaluated `Plan::Dict` `values` arrays.
#[derive(Debug, Default)]
pub struct CanonicalSlots {
    inner: RwLock<CanonicalSlotsInner>,
}

impl CanonicalSlots {
    /// Creates an empty `CanonicalSlots` cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of currently cached canonical dictionary entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.inner.read().map.len()
    }

    /// Returns the number of currently cached pushdown-evaluated dictionary `values` entries.
    #[must_use]
    pub fn eval_len(&self) -> usize {
        self.inner.read().eval_map.len()
    }

    /// Returns `true` when zero dictionary entries are cached.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        let guard = self.inner.read();
        guard.map.is_empty() && guard.eval_map.is_empty()
    }

    /// Looks up a previously canonicalized `values` array by `(share_id, values.addr())`.
    #[must_use]
    pub fn get(&self, share_id: ShareId, values: &ArrayRef) -> Option<ArrayRef> {
        let key = (share_id, values.addr());
        let cell = self
            .inner
            .read()
            .map
            .get(&key)
            .filter(|c| c.matches(values))
            .cloned()?;
        let guard = cell.value.lock();
        guard.clone()
    }

    /// Inserts or returns the cached canonical `values` array with singleflight deduplication so
    /// concurrent worker threads never decompress the same shared dictionary `values` in parallel.
    pub fn get_or_insert_with<F, E>(
        &self,
        share_id: ShareId,
        values: &ArrayRef,
        canonicalize: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce(&ArrayRef) -> Result<ArrayRef, E>,
    {
        let key = (share_id, values.addr());
        let fast = self
            .inner
            .read()
            .map
            .get(&key)
            .filter(|c| c.matches(values))
            .cloned();
        let cell = match fast {
            Some(existing) => existing,
            None => {
                let mut evicted: Vec<Arc<SlotCell>> = Vec::new();
                let inserted = {
                    let mut guard = self.inner.write();
                    if let Some(existing) = guard.map.get(&key).filter(|c| c.matches(values)) {
                        Arc::clone(existing)
                    } else {
                        while guard.map.len() >= MAX_CANONICAL_SLOTS {
                            let Some(old_key) = guard.fifo.pop_front() else {
                                break;
                            };
                            if let Some(removed) = guard.map.remove(&old_key) {
                                evicted.push(removed);
                            }
                        }
                        let fresh = Arc::new(SlotCell {
                            source: values.clone(),
                            value: Mutex::new(None),
                        });
                        if let Some(replaced) = guard.map.insert(key, Arc::clone(&fresh)) {
                            evicted.push(replaced);
                        } else {
                            guard.fifo.push_back(key);
                        }
                        fresh
                    }
                };
                // Drop evicted cells outside the write lock (and strictly AFTER their keys have
                // been removed from `guard.map`, so subsequent heap reuse of `source.addr()` can
                // never hit a stale map entry).
                drop(evicted);
                inserted
            }
        };
        let mut slot = cell.value.lock();
        if let Some(existing) = slot.as_ref() {
            return Ok(existing.clone());
        }
        let canonical = canonicalize(values)?;
        *slot = Some(canonical.clone());
        Ok(canonical)
    }

    /// Decodes or returns the cached uncanonical `values` array for `(share_id, values_plan)`
    /// with singleflight deduplication and ABA-safe `Arc<Plan>` pinning, ensuring all morsels
    /// sharing a dictionary reuse one `values: ArrayRef` allocation (`values.addr()`).
    pub fn get_or_decode_values<F, E>(
        &self,
        share_id: ShareId,
        values_plan: &Arc<Plan>,
        decode: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce() -> Result<ArrayRef, E>,
    {
        let key = (share_id, Arc::as_ptr(values_plan) as usize);
        let fast = self
            .inner
            .read()
            .raw_map
            .get(&key)
            .filter(|c| c.matches(values_plan))
            .cloned();
        let cell = match fast {
            Some(existing) => existing,
            None => {
                let mut evicted: Vec<Arc<RawSlotCell>> = Vec::new();
                let inserted = {
                    let mut guard = self.inner.write();
                    if let Some(existing) =
                        guard.raw_map.get(&key).filter(|c| c.matches(values_plan))
                    {
                        Arc::clone(existing)
                    } else {
                        while guard.raw_map.len() >= MAX_CANONICAL_SLOTS {
                            let Some(old_key) = guard.raw_fifo.pop_front() else {
                                break;
                            };
                            if let Some(removed) = guard.raw_map.remove(&old_key) {
                                evicted.push(removed);
                            }
                        }
                        let fresh = Arc::new(RawSlotCell {
                            plan: Arc::clone(values_plan),
                            value: Mutex::new(None),
                        });
                        if let Some(replaced) = guard.raw_map.insert(key, Arc::clone(&fresh)) {
                            evicted.push(replaced);
                        } else {
                            guard.raw_fifo.push_back(key);
                        }
                        fresh
                    }
                };
                drop(evicted);
                inserted
            }
        };
        let mut slot = cell.value.lock();
        if let Some(existing) = slot.as_ref() {
            return Ok(existing.clone());
        }
        let decoded = decode()?;
        *slot = Some(decoded.clone());
        Ok(decoded)
    }

    /// Evaluates or returns a cached pushdown subexpression `expr(values)` over uncanonical
    /// dictionary `values` (`O(|dict|)`) with singleflight deduplication and ABA-safe `source`
    /// pinning bounded to `MAX_CANONICAL_SLOTS` entries.
    pub fn eval_or_insert_with<F, E>(
        &self,
        values: &ArrayRef,
        expr: &BoundExpression,
        evaluate: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce(&ArrayRef) -> Result<ArrayRef, E>,
    {
        let key = (values.addr(), expr.clone());
        let fast = self
            .inner
            .read()
            .eval_map
            .get(&key)
            .filter(|c| c.matches(values))
            .cloned();
        let cell = match fast {
            Some(existing) => existing,
            None => {
                let mut evicted: Vec<Arc<SlotCell>> = Vec::new();
                let inserted = {
                    let mut guard = self.inner.write();
                    if let Some(existing) = guard.eval_map.get(&key).filter(|c| c.matches(values)) {
                        Arc::clone(existing)
                    } else {
                        while guard.eval_map.len() >= MAX_CANONICAL_SLOTS {
                            let Some(old_key) = guard.eval_fifo.pop_front() else {
                                break;
                            };
                            if let Some(removed) = guard.eval_map.remove(&old_key) {
                                evicted.push(removed);
                            }
                        }
                        let fresh = Arc::new(SlotCell {
                            source: values.clone(),
                            value: Mutex::new(None),
                        });
                        if let Some(replaced) =
                            guard.eval_map.insert(key.clone(), Arc::clone(&fresh))
                        {
                            evicted.push(replaced);
                        } else {
                            guard.eval_fifo.push_back(key);
                        }
                        fresh
                    }
                };
                drop(evicted);
                inserted
            }
        };
        let mut slot = cell.value.lock();
        if let Some(existing) = slot.as_ref() {
            return Ok(existing.clone());
        }
        let evaluated = evaluate(values)?;
        *slot = Some(evaluated.clone());
        Ok(evaluated)
    }

    /// Returns `true` if `live_rows_len * 16 < dict_len` (sparse-take escape hatch:
    /// gather `values.take(codes[live_rows])` instead of canonicalizing all `D` values).
    #[must_use]
    pub fn should_sparse_take(live_rows_len: usize, dict_len: usize) -> bool {
        live_rows_len.saturating_mul(16) < dict_len
    }

    /// Evaluates the 0-`codes`-I/O short-circuit from a `D`-bit mask over `values`.
    #[must_use]
    pub fn check_short_circuit(values_mask: &Mask, codes_non_null: bool) -> DictShortCircuit {
        if values_mask.all_false() {
            DictShortCircuit::AllFalse
        } else if values_mask.all_true() && codes_non_null {
            DictShortCircuit::AllTrueNonNullCodes
        } else {
            DictShortCircuit::Mixed
        }
    }

    /// Clears all cached entries (e.g., on scan completion).
    pub fn clear(&self) {
        let mut guard = self.inner.write();
        guard.raw_map.clear();
        guard.raw_fifo.clear();
        guard.map.clear();
        guard.fifo.clear();
        guard.eval_map.clear();
        guard.eval_fifo.clear();
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::IntoArray;
    use vortex_array::arrays::VarBinViewArray;
    use vortex_error::VortexResult;

    use crate::plan::ShareId;

    use super::{CanonicalSlots, MAX_CANONICAL_SLOTS};

    #[test]
    fn colliding_share_id_ephemeral_dicts_never_aba_and_bound_cache_size() -> VortexResult<()> {
        let slots = CanonicalSlots::new();
        let colliding_id = ShareId(1);

        for iter in 0..1_024_usize {
            let expected_len = if iter % 2 == 0 { 133 } else { 257 };
            let values = VarBinViewArray::from_iter_str(
                (0..expected_len).map(|i| format!("ephemeral_dict_{iter}_{i:016}")),
            )
            .into_array();

            let canon = slots.get_or_insert_with(colliding_id, &values, |v| {
                VortexResult::Ok(v.clone())
            })?;
            assert_eq!(
                canon.len(),
                expected_len,
                "ABA stale canonical hit at iter={iter}: got len={}, expected={expected_len}",
                canon.len()
            );
            assert!(
                slots.len() <= MAX_CANONICAL_SLOTS,
                "CanonicalSlots exceeded cap {}: got {}",
                MAX_CANONICAL_SLOTS,
                slots.len()
            );
            drop(canon);
            drop(values);
        }
        Ok(())
    }
}
