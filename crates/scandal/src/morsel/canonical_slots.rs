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
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_mask::Mask;

use crate::kernel::cardinality::AtomicGroupByCardinalityPolicy;
use crate::morsel::shared::{Shared, SharedArrayExt, SharedArraySlotsExt};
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

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DictEvalSlotKey {
    values_addr: usize,
    ext_dtype: Option<DType>,
    expr: BoundExpression,
    dyn_gen: Option<u64>,
}

/// Cached per-`(c_idx, dyn_gen)` snapshot and pushdown rewrites for dynamic conjuncts.
#[derive(Clone, Debug)]
pub(crate) struct DynamicConjunctSnapshot {
    /// `true` iff `eval` simplified to a constant false/null literal (`!= Some(true)`).
    pub(crate) is_const_false: bool,
    /// `true` iff `eval` simplified to a constant `true` literal.
    pub(crate) is_const_true: bool,
    /// Rewritten single-column expression for `eval`, if any.
    pub(crate) single_col_expr: Option<BoundExpression>,
    /// Dict pushdown eligibility of `eval` with `nullable_codes = true`.
    pub(crate) dict_pushdown_nullable: bool,
    /// Dict pushdown eligibility of `eval` with `nullable_codes = false`.
    pub(crate) dict_pushdown_non_nullable: bool,
    /// Whether `eval` (or its single-col rewrite) has ordered comparisons on `Utf8`/`Binary`.
    pub(crate) needs_canonical_utf8: bool,
}

const MAX_DYNAMIC_CONJUNCT_CACHE_ENTRIES: usize = 256;
const MAX_DICT_GROUP_META_ENTRIES: usize = 256;

#[derive(Debug)]
struct DictGroupMetaEntry {
    /// Pinned dictionary values array so `source.addr()` cannot experience ABA reuse while cached.
    source: ArrayRef,
    hashes: Option<Arc<[u64]>>,
    all_valid_and_distinct: Option<bool>,
}

impl DictGroupMetaEntry {
    #[inline]
    fn matches(&self, values: &ArrayRef) -> bool {
        self.source.addr() == values.addr()
            && self.source.len() == values.len()
            && self.source.dtype() == values.dtype()
    }
}

#[derive(Debug, Default)]
struct DictGroupMetaCache {
    map: FxHashMap<usize, DictGroupMetaEntry>,
    fifo: VecDeque<usize>,
}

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

#[inline]
fn retained_array_bytes(array: &ArrayRef) -> usize {
    if let Some(shared) = array.as_opt::<Shared>() {
        let source = usize::try_from(shared.source().nbytes()).unwrap_or(usize::MAX);
        let cached = shared
            .cached_canonical()
            .map_or(0, |c| usize::try_from(c.nbytes()).unwrap_or(usize::MAX));
        source.saturating_add(cached)
    } else {
        usize::try_from(array.nbytes()).unwrap_or(usize::MAX)
    }
}

#[derive(Debug)]
struct RawSlotCell {
    /// Pinned `values` `Arc<Plan>` so `Arc::as_ptr(&self.plan)` cannot suffer ABA reuse while cached.
    plan: Arc<Plan>,
    value: OnceLock<ArrayRef>,
    nbytes: AtomicUsize,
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

type DynamicConjunctCache = RwLock<FxHashMap<(usize, u64), Arc<DynamicConjunctSnapshot>>>;

/// Scan-scoped singleflight cache of canonicalized and pushdown-evaluated `Plan::Dict` `values` arrays.
#[derive(Debug)]
pub struct CanonicalSlots {
    shards: OnceLock<Box<[CanonicalShard]>>,
    retained_bytes: AtomicUsize,
    budget_bytes: usize,
    closed: AtomicBool,
    dynamic_conjuncts: OnceLock<DynamicConjunctCache>,
    dict_group_meta: OnceLock<RwLock<DictGroupMetaCache>>,
    group_by_policy: AtomicGroupByCardinalityPolicy,
}

impl Default for CanonicalSlots {
    fn default() -> Self {
        Self {
            shards: OnceLock::new(),
            retained_bytes: AtomicUsize::new(0),
            budget_bytes: DEFAULT_CANONICAL_SLOTS_BUDGET_BYTES,
            closed: AtomicBool::new(false),
            dynamic_conjuncts: OnceLock::new(),
            dict_group_meta: OnceLock::new(),
            group_by_policy: AtomicGroupByCardinalityPolicy::new(),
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

    /// Creates an empty `CanonicalSlots` cache with an explicit FIFO byte budget.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_budget_bytes(budget_bytes: usize) -> Self {
        Self {
            shards: OnceLock::new(),
            retained_bytes: AtomicUsize::new(0),
            budget_bytes,
            closed: AtomicBool::new(false),
            dynamic_conjuncts: OnceLock::new(),
            dict_group_meta: OnceLock::new(),
            group_by_policy: AtomicGroupByCardinalityPolicy::new(),
        }
    }

    /// Returns the total bytes currently accounted across all cached maps.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.retained_bytes.load(Ordering::Acquire)
    }

    #[inline]
    fn sub_retained(&self, bytes: usize) {
        if bytes > 0 {
            self.retained_bytes.fetch_sub(bytes, Ordering::AcqRel);
        }
    }

    #[inline]
    fn add_retained(&self, bytes: usize) {
        if bytes > 0 {
            self.retained_bytes.fetch_add(bytes, Ordering::AcqRel);
        }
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
                                self.sub_retained(removed.nbytes.swap(0, Ordering::AcqRel));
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
                            self.sub_retained(replaced.nbytes.swap(0, Ordering::AcqRel));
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
        let entry_bytes = retained_array_bytes(&canonical);
        cleanup.disarm();
        if entry_bytes > self.budget_bytes {
            let removed = {
                let mut guard = shard.state.write();
                if guard.map.get(&key).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
                    guard.fifo.retain(|k| *k != key);
                    guard.map.remove(&key)
                } else {
                    None
                }
            };
            drop(removed);
        } else {
            let accounted = {
                let guard = shard.state.read();
                if guard.map.get(&key).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
                    cell.nbytes.store(entry_bytes, Ordering::Release);
                    self.add_retained(entry_bytes);
                    true
                } else {
                    false
                }
            };
            if accounted && self.retained_bytes.load(Ordering::Acquire) > self.budget_bytes {
                self.evict_overflow(shard_idx);
            }
        }
        Ok(canonical)
    }

    fn evict_overflow(&self, start_shard: usize) {
        let shards = self.initialized();
        if shards.is_empty() {
            return;
        }
        for offset in 0..shards.len() {
            if self.retained_bytes.load(Ordering::Acquire) <= self.budget_bytes {
                return;
            }
            let idx = (start_shard + offset) % shards.len();
            let mut evicted_cells: Vec<Arc<SlotCell>> = Vec::new();
            let mut evicted_raw: Vec<Arc<RawSlotCell>> = Vec::new();
            {
                let mut guard = shards[idx].state.write();
                while self.retained_bytes.load(Ordering::Acquire) > self.budget_bytes {
                    let mut progressed = false;
                    if let Some(old_key) = guard.raw_fifo.pop_front() {
                        progressed = true;
                        if let Some(removed) = guard.raw_map.remove(&old_key) {
                            self.sub_retained(removed.nbytes.swap(0, Ordering::AcqRel));
                            evicted_raw.push(removed);
                        }
                        if self.retained_bytes.load(Ordering::Acquire) <= self.budget_bytes {
                            break;
                        }
                    }
                    if let Some(old_key) = guard.eval_fifo.pop_front() {
                        progressed = true;
                        if let Some(removed) = guard.eval_map.remove(&old_key) {
                            self.sub_retained(removed.nbytes.swap(0, Ordering::AcqRel));
                            evicted_cells.push(removed);
                        }
                        if self.retained_bytes.load(Ordering::Acquire) <= self.budget_bytes {
                            break;
                        }
                    }
                    if let Some(old_key) = guard.fifo.pop_front() {
                        progressed = true;
                        if let Some(removed) = guard.map.remove(&old_key) {
                            self.sub_retained(removed.nbytes.swap(0, Ordering::AcqRel));
                            evicted_cells.push(removed);
                        }
                    }
                    if !progressed {
                        break;
                    }
                }
            }
            drop(evicted_cells);
            drop(evicted_raw);
        }
    }

    fn refresh_raw_bytes(
        &self,
        shard_idx: usize,
        key: &RawValuesKey,
        cell: &Arc<RawSlotCell>,
        arr: &ArrayRef,
    ) {
        if !arr.is::<Shared>() {
            return;
        }
        let prev = cell.nbytes.load(Ordering::Acquire);
        if prev == 0 {
            return;
        }
        let current = retained_array_bytes(arr);
        if current <= prev {
            return;
        }
        let over_budget = {
            let guard = self.shards()[shard_idx].state.read();
            if guard.raw_map.get(key).is_some_and(|c| Arc::ptr_eq(c, cell)) {
                let mut observed = cell.nbytes.load(Ordering::Acquire);
                loop {
                    if observed == 0 || current <= observed {
                        break false;
                    }
                    match cell.nbytes.compare_exchange_weak(
                        observed,
                        current,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            self.add_retained(current - observed);
                            break self.retained_bytes.load(Ordering::Acquire) > self.budget_bytes;
                        }
                        Err(actual) => observed = actual,
                    }
                }
            } else {
                false
            }
        };
        if over_budget {
            self.evict_overflow(shard_idx);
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
                                self.sub_retained(removed.nbytes.swap(0, Ordering::AcqRel));
                                evicted.push(removed);
                            }
                        }
                        let fresh = Arc::new(RawSlotCell {
                            plan: Arc::clone(values_plan),
                            value: OnceLock::new(),
                            nbytes: AtomicUsize::new(0),
                            init: Mutex::new(()),
                        });
                        if let Some(replaced) = guard.raw_map.insert(key, Arc::clone(&fresh)) {
                            self.sub_retained(replaced.nbytes.swap(0, Ordering::AcqRel));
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
            let cloned = existing.clone();
            self.refresh_raw_bytes(shard_idx, &key, &cell, &cloned);
            return Ok(cloned);
        }
        let mut cleanup = SlotInitGuard {
            slots: self,
            shard_idx,
            pending: None,
        };
        let _guard = cell.init.lock();
        if let Some(existing) = cell.value.get() {
            let cloned = existing.clone();
            self.refresh_raw_bytes(shard_idx, &key, &cell, &cloned);
            return Ok(cloned);
        }
        cleanup.pending = Some(PendingSlot::Raw {
            key,
            cell: Arc::clone(&cell),
        });
        let decoded = decode()?;
        let _ = cell.value.set(decoded.clone());
        let entry_bytes = retained_array_bytes(&decoded);
        cleanup.disarm();
        if entry_bytes > self.budget_bytes {
            let removed = {
                let mut guard = shard.state.write();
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
        } else {
            let accounted = {
                let guard = shard.state.read();
                if guard
                    .raw_map
                    .get(&key)
                    .is_some_and(|c| Arc::ptr_eq(c, &cell))
                {
                    cell.nbytes.store(entry_bytes, Ordering::Release);
                    self.add_retained(entry_bytes);
                    true
                } else {
                    false
                }
            };
            if accounted && self.retained_bytes.load(Ordering::Acquire) > self.budget_bytes {
                self.evict_overflow(shard_idx);
            }
        }
        Ok(decoded)
    }

    /// Evaluates or returns a cached pushdown subexpression `expr(values)` over uncanonical
    /// dictionary `values` (`O(|dict|)`) with singleflight deduplication and ABA-safe `source`
    /// pinning bounded to `MAX_CANONICAL_SLOTS` entries.
    ///
    /// For `ExtensionArray` inputs, keys on the underlying storage `values.addr()` plus extension
    /// `DType` so repeated morsels wrapping the same shared storage array hit the cache.
    pub fn eval_or_insert_with<F, E>(
        &self,
        values: &ArrayRef,
        expr: &BoundExpression,
        evaluate: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce(&ArrayRef) -> Result<ArrayRef, E>,
    {
        if let Some(ext) = values.as_opt::<Extension>() {
            let storage = ext.storage_array();
            return self.eval_ext_with_gen_or_insert_with(
                storage,
                Some(values.dtype()),
                expr,
                None,
                |_| evaluate(values),
            );
        }
        self.eval_ext_with_gen_or_insert_with(values, None, expr, None, evaluate)
    }

    /// Evaluates or returns a cached pushdown subexpression keyed by
    /// `(storage_values.addr(), ext_dtype, expr, dyn_gen)` so callers handling `Extension`-typed
    /// dictionaries can construct the `ExtensionArray` wrapper strictly inside the miss closure,
    /// and dynamic conjuncts cache per generation without thrashing or colliding with static ones.
    pub fn eval_ext_with_gen_or_insert_with<F, E>(
        &self,
        storage_values: &ArrayRef,
        ext_dtype: Option<&DType>,
        expr: &BoundExpression,
        dyn_gen: Option<u64>,
        evaluate: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce(&ArrayRef) -> Result<ArrayRef, E>,
    {
        let key = DictEvalSlotKey {
            values_addr: storage_values.addr(),
            ext_dtype: ext_dtype.cloned(),
            expr: expr.clone(),
            dyn_gen,
        };
        let shard_idx = Self::eval_shard_idx(storage_values);
        let Some(shard) = self.shards().get(shard_idx) else {
            return evaluate(storage_values);
        };
        let fast = shard
            .state
            .read()
            .eval_map
            .get(&key)
            .filter(|c| c.matches(storage_values))
            .cloned();
        let cell = match fast {
            Some(existing) => existing,
            None => {
                let mut evicted: Vec<Arc<SlotCell>> = Vec::new();
                let inserted = {
                    let mut guard = shard.state.write();
                    if self.is_closed() {
                        drop(guard);
                        return evaluate(storage_values);
                    }
                    if let Some(existing) = guard
                        .eval_map
                        .get(&key)
                        .filter(|c| c.matches(storage_values))
                    {
                        Arc::clone(existing)
                    } else {
                        while guard.eval_map.len() >= MAX_CANONICAL_SLOTS_PER_SHARD {
                            let Some(old_key) = guard.eval_fifo.pop_front() else {
                                break;
                            };
                            if let Some(removed) = guard.eval_map.remove(&old_key) {
                                self.sub_retained(removed.nbytes.swap(0, Ordering::AcqRel));
                                evicted.push(removed);
                            }
                        }
                        let fresh = Arc::new(SlotCell {
                            source: storage_values.clone(),
                            value: OnceLock::new(),
                            nbytes: AtomicUsize::new(0),
                            init: Mutex::new(()),
                        });
                        if let Some(replaced) =
                            guard.eval_map.insert(key.clone(), Arc::clone(&fresh))
                        {
                            self.sub_retained(replaced.nbytes.swap(0, Ordering::AcqRel));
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
            key: key.clone(),
            cell: Arc::clone(&cell),
        });
        let evaluated = evaluate(storage_values)?;
        let _ = cell.value.set(evaluated.clone());
        let entry_bytes =
            retained_array_bytes(storage_values).saturating_add(retained_array_bytes(&evaluated));
        cleanup.disarm();
        if entry_bytes > self.budget_bytes {
            let removed = {
                let mut guard = shard.state.write();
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
        } else {
            let accounted = {
                let guard = shard.state.read();
                if guard
                    .eval_map
                    .get(&key)
                    .is_some_and(|c| Arc::ptr_eq(c, &cell))
                {
                    cell.nbytes.store(entry_bytes, Ordering::Release);
                    self.add_retained(entry_bytes);
                    true
                } else {
                    false
                }
            };
            if accounted && self.retained_bytes.load(Ordering::Acquire) > self.budget_bytes {
                self.evict_overflow(shard_idx);
            }
        }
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
        // Serialize retirement with first use. If close wins, publish empty
        // tables. Otherwise clear synchronizes with each writer under its lock.
        self.shards.get_or_init(Box::default);
        self.dynamic_conjuncts.get_or_init(Default::default);
        self.dict_group_meta.get_or_init(Default::default);
        self.clear();
    }

    /// Returns the scan-shared sticky adaptive cardinality policy for grouped aggregation.
    #[inline]
    #[must_use]
    pub(crate) fn group_by_policy(&self) -> &AtomicGroupByCardinalityPolicy {
        &self.group_by_policy
    }

    /// Looks up a cached dynamic conjunct snapshot for `(c_idx, dyn_gen)`.
    #[must_use]
    pub(crate) fn get_dynamic_conjunct(
        &self,
        c_idx: usize,
        dyn_gen: u64,
    ) -> Option<Arc<DynamicConjunctSnapshot>> {
        self.dynamic_conjuncts
            .get()?
            .read()
            .get(&(c_idx, dyn_gen))
            .cloned()
    }

    /// Inserts a dynamic conjunct snapshot for `(c_idx, dyn_gen)` into the bounded cache.
    pub(crate) fn insert_dynamic_conjunct(
        &self,
        c_idx: usize,
        dyn_gen: u64,
        snap: Arc<DynamicConjunctSnapshot>,
    ) {
        if self.is_closed() {
            return;
        }
        let cache = self.dynamic_conjuncts.get_or_init(Default::default);
        let mut guard = cache.write();
        if self.is_closed() {
            return;
        }
        if guard.len() >= MAX_DYNAMIC_CONJUNCT_CACHE_ENTRIES {
            guard.clear();
        }
        guard.insert((c_idx, dyn_gen), snap);
    }

    /// Looks up previously cached full-dictionary value hashes for `values` (`O(1)`).
    #[must_use]
    pub(crate) fn get_dict_hashes(&self, values: &ArrayRef) -> Option<Arc<[u64]>> {
        let cache = self.dict_group_meta.get()?;
        let guard = cache.read();
        let entry = guard.map.get(&values.addr())?;
        entry
            .matches(values)
            .then(|| entry.hashes.clone())
            .flatten()
    }

    /// Returns or computes full-dictionary value hashes keyed by `values.addr()` with ABA-safe pinning.
    pub(crate) fn get_or_insert_dict_hashes<E>(
        &self,
        values: &ArrayRef,
        compute: impl FnOnce() -> Result<Arc<[u64]>, E>,
    ) -> Result<Arc<[u64]>, E> {
        if let Some(hit) = self.get_dict_hashes(values) {
            return Ok(hit);
        }
        let computed = compute()?;
        if self.is_closed() {
            return Ok(computed);
        }
        let cache = self.dict_group_meta.get_or_init(Default::default);
        let evicted = {
            let mut guard = cache.write();
            if self.is_closed() {
                return Ok(computed);
            }
            let addr = values.addr();
            if let Some(existing) = guard.map.get_mut(&addr)
                && existing.matches(values)
            {
                let stored = existing.hashes.get_or_insert_with(|| Arc::clone(&computed));
                return Ok(Arc::clone(stored));
            }
            let mut evicted = Vec::new();
            while guard.map.len() >= MAX_DICT_GROUP_META_ENTRIES {
                let Some(old) = guard.fifo.pop_front() else {
                    break;
                };
                if let Some(removed) = guard.map.remove(&old) {
                    evicted.push(removed);
                }
            }
            if let Some(replaced) = guard.map.insert(
                addr,
                DictGroupMetaEntry {
                    source: values.clone(),
                    hashes: Some(Arc::clone(&computed)),
                    all_valid_and_distinct: None,
                },
            ) {
                evicted.push(replaced);
            } else {
                guard.fifo.push_back(addr);
            }
            evicted
        };
        drop(evicted);
        Ok(computed)
    }

    /// Returns or computes whether `values` is all-valid and globally distinct across entries,
    /// keyed by `values.addr()` with ABA-safe pinning.
    pub(crate) fn get_or_insert_dict_distinct<E>(
        &self,
        values: &ArrayRef,
        compute: impl FnOnce() -> Result<bool, E>,
    ) -> Result<bool, E> {
        if let Some(cache) = self.dict_group_meta.get() {
            let guard = cache.read();
            if let Some(entry) = guard.map.get(&values.addr())
                && entry.matches(values)
                && let Some(flag) = entry.all_valid_and_distinct
            {
                return Ok(flag);
            }
        }
        let distinct = compute()?;
        if self.is_closed() {
            return Ok(distinct);
        }
        let cache = self.dict_group_meta.get_or_init(Default::default);
        let evicted = {
            let mut guard = cache.write();
            if self.is_closed() {
                return Ok(distinct);
            }
            let addr = values.addr();
            if let Some(existing) = guard.map.get_mut(&addr)
                && existing.matches(values)
            {
                existing.all_valid_and_distinct = Some(distinct);
                return Ok(distinct);
            }
            let mut evicted = Vec::new();
            while guard.map.len() >= MAX_DICT_GROUP_META_ENTRIES {
                let Some(old) = guard.fifo.pop_front() else {
                    break;
                };
                if let Some(removed) = guard.map.remove(&old) {
                    evicted.push(removed);
                }
            }
            if let Some(replaced) = guard.map.insert(
                addr,
                DictGroupMetaEntry {
                    source: values.clone(),
                    hashes: None,
                    all_valid_and_distinct: Some(distinct),
                },
            ) {
                evicted.push(replaced);
            } else {
                guard.fifo.push_back(addr);
            }
            evicted
        };
        drop(evicted);
        Ok(distinct)
    }

    /// Non-blockingly clears all cached entries (e.g., on scan completion or `Scan::cancel`),
    /// dropping all pinned `ArrayRef`s and `Arc<Plan>`s outside the internal `RwLock`.
    pub fn clear(&self) {
        if let Some(dyn_cache) = self.dynamic_conjuncts.get() {
            let old = mem::take(&mut *dyn_cache.write());
            drop(old);
        }
        if let Some(meta_cache) = self.dict_group_meta.get() {
            let old = mem::take(&mut *meta_cache.write());
            drop(old);
        }
        for shard in self.initialized() {
            let old = {
                let mut guard = shard.state.write();
                let mut freed = 0usize;
                for cell in guard.raw_map.values() {
                    freed = freed.saturating_add(cell.nbytes.swap(0, Ordering::AcqRel));
                }
                for cell in guard.map.values() {
                    freed = freed.saturating_add(cell.nbytes.swap(0, Ordering::AcqRel));
                }
                for cell in guard.eval_map.values() {
                    freed = freed.saturating_add(cell.nbytes.swap(0, Ordering::AcqRel));
                }
                self.sub_retained(freed);
                mem::take(&mut *guard)
            };
            drop(old);
        }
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
        assert_eq!(slots.retained_bytes(), 0);
        Ok(())
    }

    #[test]
    fn raw_and_eval_maps_evict_fifo_when_byte_budget_exceeded() -> VortexResult<()> {
        let make_values = |tag: usize| {
            VarBinViewArray::from_iter_str(
                (0..16).map(|i| format!("dict_{tag:04}_{i:04}_padding_bytes_0123456789")),
            )
            .into_array()
        };
        let sample = make_values(0);
        let one_raw_bytes = usize::try_from(sample.nbytes()).unwrap();
        let budget = one_raw_bytes * 2 + one_raw_bytes / 2;

        // 1. raw_map FIFO eviction strictly enforces byte budget.
        let raw_slots = CanonicalSlots::with_budget_bytes(budget);
        let mut plans = Vec::new();
        for i in 0..8 {
            let plan = Arc::new(Plan::Empty { dtype: DType::Null });
            let v = make_values(i);
            let _ = raw_slots.get_or_decode_values(ShareId(1), &plan, || VortexResult::Ok(v))?;
            assert!(
                raw_slots.retained_bytes() <= budget,
                "raw_map exceeded budget at iter={i}: {} > {budget}",
                raw_slots.retained_bytes()
            );
            assert!(raw_slots.raw_len() <= 2);
            plans.push(plan);
        }
        assert_eq!(raw_slots.raw_len(), 2);

        // 2. eval_map FIFO eviction strictly enforces byte budget (counting source + value).
        let expr = eq(root(), lit("never")).bind(sample.dtype())?;
        let eval_sample =
            VarBinViewArray::from_iter_str((0..16).map(|i| format!("res_{i:04}"))).into_array();
        let one_eval_bytes = one_raw_bytes + usize::try_from(eval_sample.nbytes()).unwrap();
        let eval_budget = one_eval_bytes * 2 + one_eval_bytes / 2;
        let eval_slots = CanonicalSlots::with_budget_bytes(eval_budget);
        let mut sources = Vec::new();
        for i in 0..8 {
            let v = make_values(i + 100);
            let out = eval_sample.clone();
            let _ = eval_slots.eval_or_insert_with(&v, &expr, |_| VortexResult::Ok(out))?;
            assert!(
                eval_slots.retained_bytes() <= eval_budget,
                "eval_map exceeded budget at iter={i}: {} > {eval_budget}",
                eval_slots.retained_bytes()
            );
            assert!(eval_slots.eval_len() <= 2);
            sources.push(v);
        }
        assert_eq!(eval_slots.eval_len(), 2);

        // 3. Clearing resets retained_bytes to zero.
        raw_slots.clear();
        eval_slots.clear();
        assert_eq!(raw_slots.retained_bytes(), 0);
        assert_eq!(eval_slots.retained_bytes(), 0);
        Ok(())
    }

    #[test]
    fn concurrent_inserts_and_clear_never_underflow_retained_bytes() {
        use std::sync::Barrier;
        use std::thread;

        let slots = Arc::new(CanonicalSlots::with_budget_bytes(1024 * 1024));
        let barrier = Arc::new(Barrier::new(5));
        let mut handles = Vec::new();

        for tid in 0..4usize {
            let slots = Arc::clone(&slots);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                for iter in 0..256usize {
                    let share_id = ShareId(u64::try_from((tid * 7 + iter) % 64).unwrap());
                    let values = VarBinViewArray::from_iter_str(
                        (0..8).map(|i| format!("t{tid}_i{iter}_{i:08}")),
                    )
                    .into_array();
                    let plan = Arc::new(Plan::Empty { dtype: DType::Null });
                    let _ = slots
                        .get_or_insert_with(share_id, &values, |v| VortexResult::Ok(v.clone()));
                    let _ = slots
                        .get_or_decode_values(share_id, &plan, || VortexResult::Ok(values.clone()));
                    let bytes = slots.retained_bytes();
                    assert!(
                        bytes <= 1024 * 1024 * 4,
                        "retained_bytes underflowed or blew up: {bytes}"
                    );
                }
            }));
        }

        {
            let slots = Arc::clone(&slots);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                for _ in 0..256usize {
                    slots.clear();
                    let bytes = slots.retained_bytes();
                    assert!(
                        bytes <= 1024 * 1024 * 4,
                        "retained_bytes underflowed during clear: {bytes}"
                    );
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }
        slots.clear();
        assert!(slots.is_empty());
        assert_eq!(slots.retained_bytes(), 0);
    }

    #[test]
    fn get_or_decode_values_accounts_for_shared_canonical_growth_and_evicts() -> VortexResult<()> {
        use vortex_array::arrays::ConstantArray;
        use vortex_array::scalar::Scalar;
        use vortex_array::{Canonical, ExecutionCtx};
        use vortex_session::VortexSession;

        use crate::morsel::shared::{Shared, SharedArrayExt};

        // `ConstantArray` is non-canonical and small (~8 bytes), while its canonicalized
        // `PrimitiveArray<i64>` of length 256 is 2,048 bytes.
        let source = ConstantArray::new(Scalar::from(42i64), 256).into_array();
        let source_bytes = usize::try_from(source.nbytes()).unwrap();
        let canon_bytes = 256 * size_of::<i64>();
        assert!(canon_bytes > source_bytes);

        let budget = canon_bytes / 2;
        let slots = CanonicalSlots::with_budget_bytes(budget);
        let plan = Arc::new(Plan::Empty { dtype: DType::Null });
        let share_id = ShareId(7);

        let decoded = slots.get_or_decode_values(share_id, &plan, || {
            VortexResult::Ok(Shared::wrap(source.clone()))
        })?;
        assert!(decoded.is::<Shared>());
        assert_eq!(slots.retained_bytes(), source_bytes);
        assert_eq!(slots.raw_len(), 1);

        // Execute `Shared` so it materializes the much larger canonical array inside its OnceLock.
        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let _ = decoded.clone().execute::<Canonical>(&mut ctx)?;
        assert!(
            decoded
                .as_opt::<Shared>()
                .unwrap()
                .cached_canonical()
                .is_some()
        );

        // Subsequent cache hit must observe the larger retained bytes and evict because it now
        // exceeds `budget`.
        let _ = slots.get_or_decode_values(share_id, &plan, || -> VortexResult<_> {
            panic!("should hit cached Shared cell before eviction")
        })?;
        assert!(
            slots.retained_bytes() <= budget,
            "expected eviction after Shared growth: retained={} > budget={budget}",
            slots.retained_bytes()
        );
        assert_eq!(slots.raw_len(), 0);
        assert_eq!(slots.retained_bytes(), 0);
        Ok(())
    }

    #[test]
    fn eval_ext_and_dynamic_gen_hit_cache_without_rebuilding_wrapper() -> VortexResult<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use vortex_array::arrays::{ExtensionArray, PrimitiveArray};
        use vortex_array::dtype::Nullability;
        use vortex_temporal::datetime::{Date, TimeUnit};

        let slots = CanonicalSlots::new();
        let storage = PrimitiveArray::from_iter([1i32, 2, 3, 4]).into_array();
        let ext_dtype = Date::new(TimeUnit::Days, Nullability::NonNullable).erased();
        let ext_dt = DType::Extension(ext_dtype.clone());
        let expr = eq(root(), lit(2i32)).bind(storage.dtype())?;

        // Two distinct ExtensionArray wrappers over the exact same `storage` must hit the cache.
        let misses = AtomicUsize::new(0);
        let ext1 = ExtensionArray::try_new(ext_dtype.clone(), storage.clone())?.into_array();
        let ext2 = ExtensionArray::try_new(ext_dtype.clone(), storage.clone())?.into_array();
        assert_ne!(ext1.addr(), ext2.addr());

        let r1 = slots.eval_or_insert_with(&ext1, &expr, |_| {
            misses.fetch_add(1, Ordering::Relaxed);
            VortexResult::Ok(storage.clone())
        })?;
        let r2 = slots.eval_or_insert_with(&ext2, &expr, |_| {
            misses.fetch_add(1, Ordering::Relaxed);
            VortexResult::Ok(storage.clone())
        })?;
        assert_eq!(r1.addr(), r2.addr());
        assert_eq!(misses.load(Ordering::Relaxed), 1);

        // Storage-keyed `eval_ext_with_gen_or_insert_with` hits the same static entry and
        // separates distinct dynamic generations cleanly.
        let r3 =
            slots.eval_ext_with_gen_or_insert_with(&storage, Some(&ext_dt), &expr, None, |_| {
                misses.fetch_add(1, Ordering::Relaxed);
                VortexResult::Ok(storage.clone())
            })?;
        assert_eq!(r1.addr(), r3.addr());
        assert_eq!(misses.load(Ordering::Relaxed), 1);

        let d0_a = slots.eval_ext_with_gen_or_insert_with(
            &storage,
            Some(&ext_dt),
            &expr,
            Some(0),
            |_| {
                misses.fetch_add(1, Ordering::Relaxed);
                VortexResult::Ok(storage.clone())
            },
        )?;
        let d0_b = slots.eval_ext_with_gen_or_insert_with(
            &storage,
            Some(&ext_dt),
            &expr,
            Some(0),
            |_| {
                misses.fetch_add(1, Ordering::Relaxed);
                VortexResult::Ok(storage.clone())
            },
        )?;
        assert_eq!(d0_a.addr(), d0_b.addr());
        assert_eq!(misses.load(Ordering::Relaxed), 2);

        let _d1 = slots.eval_ext_with_gen_or_insert_with(
            &storage,
            Some(&ext_dt),
            &expr,
            Some(1),
            |_| {
                misses.fetch_add(1, Ordering::Relaxed);
                VortexResult::Ok(storage.clone())
            },
        )?;
        assert_eq!(misses.load(Ordering::Relaxed), 3);
        Ok(())
    }
}
