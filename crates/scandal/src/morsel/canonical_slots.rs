//! Owned `CanonicalSlots` for `Plan::Dict` values (adapting PR #12625 onto pinned Vortex `abf3b3aaf`).
//!
//! Keyed by `(ShareId, ArrayRef::addr())` at the `scandal` scan/morsel boundary so compressed
//! `ScalarFn` kernels run directly on bare `values` before consulting/caching canonical `values`.
//! Each cached slot pins a clone of the source `values: ArrayRef` while resident in the bounded
//! FIFO table (`MAX_CANONICAL_SLOTS`), preventing heap-address reuse (ABA) across ephemeral lazy
//! file plans even if external callers reuse `ShareId`s, while capping resident entries across
//! multi-hundred-file scans.

use std::collections::VecDeque;
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_array::expr::BoundExpression;
use vortex_mask::Mask;

use crate::plan::{Plan, ShareId};

/// Number of cache-line-padded shards in [`CanonicalSlots`].
const NUM_SHARDS: usize = 64;
const SHARD_MASK: usize = NUM_SHARDS - 1;

/// Maximum number of canonicalized dictionary `values` arrays retained concurrently per shard
/// before FIFO eviction reclaims the oldest entry.
const MAX_CANONICAL_SLOTS_PER_SHARD: usize = 64;

/// Maximum total number of canonicalized dictionary `values` arrays retained concurrently in one
/// [`CanonicalSlots`] instance (`64 * 64 = 4,096`).
#[allow(dead_code)]
pub(crate) const MAX_CANONICAL_SLOTS: usize = NUM_SHARDS * MAX_CANONICAL_SLOTS_PER_SHARD;

/// Default byte budget for cached canonical dictionary `values` arrays (`64 MiB`).
/// Prevents multi-hundred-file scans with large string dictionaries from pinning gigabytes in RAM.
pub(crate) const DEFAULT_CANONICAL_SLOTS_BUDGET_BYTES: usize = 64 * 1024 * 1024;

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
    value: OnceLock<ArrayRef>,
    nbytes: AtomicUsize,
    init: Mutex<()>,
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
    value: OnceLock<ArrayRef>,
    init: Mutex<()>,
}

impl RawSlotCell {
    #[inline]
    fn matches(&self, values_plan: &Arc<Plan>) -> bool {
        Arc::ptr_eq(&self.plan, values_plan)
    }
}

#[derive(Debug, Default)]
struct CanonicalShardState {
    raw_map: FxHashMap<RawValuesKey, Arc<RawSlotCell>>,
    raw_fifo: VecDeque<RawValuesKey>,
    map: FxHashMap<CanonicalSlotKey, Arc<SlotCell>>,
    fifo: VecDeque<CanonicalSlotKey>,
    eval_map: FxHashMap<DictEvalSlotKey, Arc<SlotCell>>,
    eval_fifo: VecDeque<DictEvalSlotKey>,
}

enum PendingSlot {
    Canonical {
        key: CanonicalSlotKey,
        cell: Arc<SlotCell>,
    },
    Raw {
        key: RawValuesKey,
        cell: Arc<RawSlotCell>,
    },
    Eval {
        key: DictEvalSlotKey,
        cell: Arc<SlotCell>,
    },
}

struct SlotInitGuard<'a> {
    slots: &'a CanonicalSlots,
    shard_idx: usize,
    pending: Option<PendingSlot>,
}

impl SlotInitGuard<'_> {
    fn disarm(&mut self) {
        self.pending = None;
    }
}

impl Drop for SlotInitGuard<'_> {
    fn drop(&mut self) {
        let Some(pending) = self.pending.take() else {
            return;
        };
        match pending {
            PendingSlot::Canonical { key, cell } => {
                let removed = {
                    let mut guard = self.slots.shards()[self.shard_idx].state.write();
                    if guard.map.get(&key).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
                        guard.fifo.retain(|k| *k != key);
                        guard.map.remove(&key)
                    } else {
                        None
                    }
                };
                drop(removed);
                drop(cell);
            }
            PendingSlot::Raw { key, cell } => {
                let removed = {
                    let mut guard = self.slots.shards()[self.shard_idx].state.write();
                    if guard
                        .raw_map
                        .get(&key)
                        .is_some_and(|c| Arc::ptr_eq(c, &cell))
                    {
                        guard.raw_fifo.retain(|k| *k != key);
                        guard.raw_map.remove(&key)
                    } else {
                        None
                    }
                };
                drop(removed);
                drop(cell);
            }
            PendingSlot::Eval { key, cell } => {
                let removed = {
                    let mut guard = self.slots.shards()[self.shard_idx].state.write();
                    if guard
                        .eval_map
                        .get(&key)
                        .is_some_and(|c| Arc::ptr_eq(c, &cell))
                    {
                        guard.eval_fifo.retain(|k| *k != key);
                        guard.eval_map.remove(&key)
                    } else {
                        None
                    }
                };
                drop(removed);
                drop(cell);
            }
        }
    }
}

#[repr(align(128))]
#[derive(Debug, Default)]
struct CanonicalShard {
    state: RwLock<CanonicalShardState>,
}

/// Scan-scoped singleflight cache of canonicalized and pushdown-evaluated `Plan::Dict` `values` arrays.
#[derive(Debug)]
pub struct CanonicalSlots {
    shards: OnceLock<Box<[CanonicalShard]>>,
    canon_bytes: AtomicUsize,
    budget_bytes: usize,
    closed: AtomicBool,
}

impl Default for CanonicalSlots {
    fn default() -> Self {
        Self {
            shards: OnceLock::new(),
            canon_bytes: AtomicUsize::new(0),
            budget_bytes: DEFAULT_CANONICAL_SLOTS_BUDGET_BYTES,
            closed: AtomicBool::new(false),
        }
    }
}

impl CanonicalSlots {
    fn initialized(&self) -> &[CanonicalShard] {
        self.shards.get().map_or(&[], AsRef::as_ref)
    }

    fn shards(&self) -> &[CanonicalShard] {
        self.shards
            .get_or_init(|| (0..NUM_SHARDS).map(|_| CanonicalShard::default()).collect())
    }

    /// Creates an empty `CanonicalSlots` cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    fn shard_idx(share_id: ShareId) -> usize {
        (share_id.0 as usize) & SHARD_MASK
    }

    #[inline]
    fn eval_shard_idx(values: &ArrayRef) -> usize {
        (values.addr() >> 6) & SHARD_MASK
    }

    /// Returns the number of currently cached canonical dictionary entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.initialized()
            .iter()
            .map(|s| s.state.read().map.len())
            .sum()
    }

    /// Returns the number of currently cached raw decoded dictionary `values` entries.
    #[must_use]
    pub fn raw_len(&self) -> usize {
        self.initialized()
            .iter()
            .map(|s| s.state.read().raw_map.len())
            .sum()
    }

    /// Returns the number of currently cached pushdown-evaluated dictionary `values` entries.
    #[must_use]
    pub fn eval_len(&self) -> usize {
        self.initialized()
            .iter()
            .map(|s| s.state.read().eval_map.len())
            .sum()
    }

    /// Returns `true` when zero dictionary entries are cached across all tables.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.initialized().iter().all(|s| {
            let guard = s.state.read();
            guard.raw_map.is_empty() && guard.map.is_empty() && guard.eval_map.is_empty()
        })
    }

    /// Looks up a previously canonicalized `values` array by `(share_id, values.addr())`.
    #[must_use]
    pub fn get(&self, share_id: ShareId, values: &ArrayRef) -> Option<ArrayRef> {
        let key = (share_id, values.addr());
        let cell = self
            .initialized()
            .get(Self::shard_idx(share_id))?
            .state
            .read()
            .map
            .get(&key)
            .filter(|c| c.matches(values))
            .cloned()?;
        cell.value.get().cloned()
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
        let shard_idx = Self::shard_idx(share_id);
        let Some(shard) = self.shards().get(shard_idx) else {
            return canonicalize(values);
        };
        let fast = shard
            .state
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
                    let mut guard = shard.state.write();
                    if self.is_closed() {
                        drop(guard);
                        return canonicalize(values);
                    }
                    if let Some(existing) = guard.map.get(&key).filter(|c| c.matches(values)) {
                        Arc::clone(existing)
                    } else {
                        while guard.map.len() >= MAX_CANONICAL_SLOTS_PER_SHARD {
                            let Some(old_key) = guard.fifo.pop_front() else {
                                break;
                            };
                            if let Some(removed) = guard.map.remove(&old_key) {
                                let b = removed.nbytes.swap(0, Ordering::AcqRel);
                                self.canon_bytes.fetch_sub(b, Ordering::AcqRel);
                                evicted.push(removed);
                            }
                        }
                        let fresh = Arc::new(SlotCell {
                            source: values.clone(),
                            value: OnceLock::new(),
                            nbytes: AtomicUsize::new(0),
                            init: Mutex::new(()),
                        });
                        if let Some(replaced) = guard.map.insert(key, Arc::clone(&fresh)) {
                            let b = replaced.nbytes.swap(0, Ordering::AcqRel);
                            self.canon_bytes.fetch_sub(b, Ordering::AcqRel);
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
        if let Some(existing) = cell.value.get() {
            return Ok(existing.clone());
        }
        let mut cleanup = SlotInitGuard {
            slots: self,
            shard_idx,
            pending: None,
        };
        let _guard = cell.init.lock();
        if let Some(existing) = cell.value.get() {
            return Ok(existing.clone());
        }
        cleanup.pending = Some(PendingSlot::Canonical {
            key,
            cell: Arc::clone(&cell),
        });
        let canonical = canonicalize(values)?;
        let _ = cell.value.set(canonical.clone());
        let entry_bytes = usize::try_from(canonical.nbytes()).unwrap_or(usize::MAX);
        cell.nbytes.store(entry_bytes, Ordering::Release);
        self.canon_bytes.fetch_add(entry_bytes, Ordering::AcqRel);
        cleanup.disarm();
        if self.canon_bytes.load(Ordering::Acquire) > self.budget_bytes {
            self.evict_canonical_overflow(shard_idx);
        }
        Ok(canonical)
    }

    fn evict_canonical_overflow(&self, start_shard: usize) {
        let shards = self.initialized();
        if shards.is_empty() {
            return;
        }
        for offset in 0..shards.len() {
            if self.canon_bytes.load(Ordering::Acquire) <= self.budget_bytes {
                return;
            }
            let idx = (start_shard + offset) % shards.len();
            let mut evicted: Vec<Arc<SlotCell>> = Vec::new();
            {
                let mut guard = shards[idx].state.write();
                while self.canon_bytes.load(Ordering::Acquire) > self.budget_bytes {
                    let Some(old_key) = guard.fifo.pop_front() else {
                        break;
                    };
                    if let Some(removed) = guard.map.remove(&old_key) {
                        let b = removed.nbytes.swap(0, Ordering::AcqRel);
                        self.canon_bytes.fetch_sub(b, Ordering::AcqRel);
                        evicted.push(removed);
                    }
                }
            }
            drop(evicted);
        }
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
        let shard_idx = Self::shard_idx(share_id);
        let Some(shard) = self.shards().get(shard_idx) else {
            return decode();
        };
        let fast = shard
            .state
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
                    let mut guard = shard.state.write();
                    if self.is_closed() {
                        drop(guard);
                        return decode();
                    }
                    if let Some(existing) =
                        guard.raw_map.get(&key).filter(|c| c.matches(values_plan))
                    {
                        Arc::clone(existing)
                    } else {
                        while guard.raw_map.len() >= MAX_CANONICAL_SLOTS_PER_SHARD {
                            let Some(old_key) = guard.raw_fifo.pop_front() else {
                                break;
                            };
                            if let Some(removed) = guard.raw_map.remove(&old_key) {
                                evicted.push(removed);
                            }
                        }
                        let fresh = Arc::new(RawSlotCell {
                            plan: Arc::clone(values_plan),
                            value: OnceLock::new(),
                            init: Mutex::new(()),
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
        if let Some(existing) = cell.value.get() {
            return Ok(existing.clone());
        }
        let mut cleanup = SlotInitGuard {
            slots: self,
            shard_idx,
            pending: None,
        };
        let _guard = cell.init.lock();
        if let Some(existing) = cell.value.get() {
            return Ok(existing.clone());
        }
        cleanup.pending = Some(PendingSlot::Raw {
            key,
            cell: Arc::clone(&cell),
        });
        let decoded = decode()?;
        let _ = cell.value.set(decoded.clone());
        cleanup.disarm();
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
        let shard_idx = Self::eval_shard_idx(values);
        let Some(shard) = self.shards().get(shard_idx) else {
            return evaluate(values);
        };
        let fast = shard
            .state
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
                    let mut guard = shard.state.write();
                    if self.is_closed() {
                        drop(guard);
                        return evaluate(values);
                    }
                    if let Some(existing) = guard.eval_map.get(&key).filter(|c| c.matches(values)) {
                        Arc::clone(existing)
                    } else {
                        while guard.eval_map.len() >= MAX_CANONICAL_SLOTS_PER_SHARD {
                            let Some(old_key) = guard.eval_fifo.pop_front() else {
                                break;
                            };
                            if let Some(removed) = guard.eval_map.remove(&old_key) {
                                evicted.push(removed);
                            }
                        }
                        let fresh = Arc::new(SlotCell {
                            source: values.clone(),
                            value: OnceLock::new(),
                            nbytes: AtomicUsize::new(0),
                            init: Mutex::new(()),
                        });
                        if let Some(replaced) =
                            guard.eval_map.insert(key.clone(), Arc::clone(&fresh))
                        {
                            evicted.push(replaced);
                        } else {
                            guard.eval_fifo.push_back(key.clone());
                        }
                        fresh
                    }
                };
                drop(evicted);
                inserted
            }
        };
        if let Some(existing) = cell.value.get() {
            return Ok(existing.clone());
        }
        let mut cleanup = SlotInitGuard {
            slots: self,
            shard_idx,
            pending: None,
        };
        let _guard = cell.init.lock();
        if let Some(existing) = cell.value.get() {
            return Ok(existing.clone());
        }
        cleanup.pending = Some(PendingSlot::Eval {
            key,
            cell: Arc::clone(&cell),
        });
        let evaluated = evaluate(values)?;
        let _ = cell.value.set(evaluated.clone());
        cleanup.disarm();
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

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    // Close publication before detaching any entries. Previously acquired
    // cells can finish without repopulating the cache or holding a shard.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        // Serialize retirement with first use. If close wins, publish an empty
        // table. Otherwise clear synchronizes with each writer under its lock.
        self.shards.get_or_init(Box::default);
        self.clear();
    }

    /// Non-blockingly clears all cached entries (e.g., on scan completion or `Scan::cancel`),
    /// dropping all pinned `ArrayRef`s and `Arc<Plan>`s outside the internal `RwLock`.
    pub fn clear(&self) {
        for shard in self.initialized() {
            let old = {
                let mut guard = shard.state.write();
                mem::take(&mut *guard)
            };
            drop(old);
        }
        self.canon_bytes.store(0, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use vortex_array::IntoArray;
    use vortex_array::arrays::VarBinViewArray;
    use vortex_array::dtype::DType;
    use vortex_error::{VortexResult, vortex_err};
    use vortex_expr::{eq, lit, root};

    use crate::plan::{Plan, ShareId};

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

            let canon =
                slots.get_or_insert_with(colliding_id, &values, |v| VortexResult::Ok(v.clone()))?;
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

    #[test]
    fn retirement_before_first_dictionary_does_not_reopen_the_table() -> VortexResult<()> {
        let slots = CanonicalSlots::new();
        slots.close();
        let values = VarBinViewArray::from_iter_str(["a", "b"]).into_array();
        let _ = slots.get_or_insert_with(ShareId(1), &values, |v| {
            Ok::<_, vortex_error::VortexError>(v.clone())
        })?;
        assert!(slots.is_empty());
        assert!(slots.get(ShareId(1), &values).is_none());
        Ok(())
    }

    #[test]
    fn error_and_panic_evict_uninitialized_slots_and_clear_empties_all_maps() -> VortexResult<()> {
        let slots = CanonicalSlots::new();
        let share_id = ShareId(42);
        let values = VarBinViewArray::from_iter_str(["alpha", "beta", "gamma"]).into_array();
        let dummy_plan = Arc::new(Plan::Empty { dtype: DType::Null });
        let expr = eq(root(), lit("beta")).bind(values.dtype())?;

        // 1. Err during compute must remove the uninitialized cell from all 3 maps.
        assert!(
            slots
                .get_or_insert_with(share_id, &values, |_| Err(vortex_err!("canon failed")))
                .is_err()
        );
        assert!(
            slots
                .get_or_decode_values(share_id, &dummy_plan, || Err(vortex_err!("decode failed")))
                .is_err()
        );
        assert!(
            slots
                .eval_or_insert_with(&values, &expr, |_| Err(vortex_err!("eval failed")))
                .is_err()
        );
        assert!(slots.is_empty());
        assert_eq!(slots.len(), 0);
        assert_eq!(slots.raw_len(), 0);
        assert_eq!(slots.eval_len(), 0);

        // 2. Panic unwind during compute must also remove uninitialized cells cleanly without deadlocking.
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _: VortexResult<_> =
                    slots.get_or_insert_with(share_id, &values, |_| panic!("boom canon"));
            }))
            .is_err()
        );
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _: VortexResult<_> =
                    slots.get_or_decode_values(share_id, &dummy_plan, || panic!("boom raw"));
            }))
            .is_err()
        );
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _: VortexResult<_> =
                    slots.eval_or_insert_with(&values, &expr, |_| panic!("boom eval"));
            }))
            .is_err()
        );
        assert!(slots.is_empty());

        // 3. Subsequent retry with the exact same keys succeeds, and `clear()` purges all 3 tables.
        let _ = slots.get_or_insert_with(share_id, &values, |v| VortexResult::Ok(v.clone()))?;
        let _ = slots
            .get_or_decode_values(share_id, &dummy_plan, || VortexResult::Ok(values.clone()))?;
        let _ = slots.eval_or_insert_with(&values, &expr, |v| VortexResult::Ok(v.clone()))?;
        assert!(!slots.is_empty());
        assert_eq!(slots.len(), 1);
        assert_eq!(slots.raw_len(), 1);
        assert_eq!(slots.eval_len(), 1);

        slots.clear();
        assert!(slots.is_empty());
        assert_eq!(slots.len(), 0);
        assert_eq!(slots.raw_len(), 0);
        assert_eq!(slots.eval_len(), 0);
        Ok(())
    }
}
