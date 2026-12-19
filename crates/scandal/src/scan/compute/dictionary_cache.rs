//! Shared dictionary values and per-conjunct filter results.
use crate::morsel::CanonicalSlots;
use crate::plan::{LeafNode, PinnedArcKey, Plan, ShareId};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use vortex_array::ArrayRef;
use vortex_mask::Mask;

/// Pinned identity key for dictionary values [`Plan`] / [`LeafNode`] instances in
/// [`DictionaryCache`], preventing ABA pointer reuse without raw `usize` addresses.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum DictValuesKey {
    Leaf(PinnedArcKey<dyn LeafNode>),
    Plan(PinnedArcKey<Plan>),
}

impl DictValuesKey {
    #[must_use]
    pub(crate) fn from_values_plan(values: &Arc<Plan>) -> Self {
        match values.as_ref() {
            Plan::Leaf(leaf) => Self::Leaf(PinnedArcKey::new(Arc::clone(leaf))),
            Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. }
            | Plan::Selected { data, .. }
            | Plan::Deleted { data, .. } => Self::from_values_plan(data),
            _ => Self::Plan(PinnedArcKey::new(Arc::clone(values))),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CachedDictFilter {
    pub(crate) values_arr: ArrayRef,
    pub(crate) val_mask: Mask,
    pub(crate) dyn_gen: u64,
}

pub(crate) const DICT_FILTER_CACHE_SHARDS: usize = 64;
pub(crate) const MAX_DICT_FILTER_CACHE_ENTRIES_PER_SHARD: usize = 64;
/// Default byte budget for cached dictionary filter entries (`64 MiB`), matching
/// `DecodedSegmentCache::DEFAULT_TRANSIENT_DECODED_BUDGET_BYTES` so multi-file scans
/// evict finished files' string dictionaries instead of pinning gigabytes in RAM.
pub(crate) const DEFAULT_DICT_FILTER_CACHE_BUDGET_BYTES: usize = 64 * 1024 * 1024;
#[cfg(test)]
pub(crate) const MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES: usize =
    DICT_FILTER_CACHE_SHARDS * MAX_DICT_FILTER_CACHE_ENTRIES_PER_SHARD;

type DictFilterKey = (ShareId, DictValuesKey, usize);

#[derive(Debug, Default)]
struct DictFilterShardState {
    map: FxHashMap<DictFilterKey, (CachedDictFilter, usize)>,
    fifo: VecDeque<DictFilterKey>,
}

#[repr(align(64))]
#[derive(Debug, Default)]
struct DictFilterShard {
    inner: RwLock<DictFilterShardState>,
}

/// 64-way cache-line-padded sharded cache of dictionary-values filter evaluations
/// (`(ShareId, DictValuesKey, c_idx)` -> `(values_arr, val_mask, dyn_gen)`), avoiding
/// duplicate `Like(OnPair)` / `Like(FSST)` work and cross-core `.write()` eviction thrashing
/// across concurrent worker threads scanning the same file.
#[derive(Debug)]
pub(crate) struct DictionaryCache {
    pub(crate) values: CanonicalSlots,
    shards: Box<[DictFilterShard; DICT_FILTER_CACHE_SHARDS]>,
    total_bytes: AtomicUsize,
    budget_bytes: usize,
}

impl Default for DictionaryCache {
    fn default() -> Self {
        Self::new()
    }
}

impl DictionaryCache {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            values: CanonicalSlots::new(),
            shards: Box::new(std::array::from_fn(|_| DictFilterShard::default())),
            total_bytes: AtomicUsize::new(0),
            budget_bytes: DEFAULT_DICT_FILTER_CACHE_BUDGET_BYTES,
        }
    }

    #[inline]
    fn shard_for(key: &DictFilterKey) -> usize {
        let mut h = rustc_hash::FxHasher::default();
        key.hash(&mut h);
        (h.finish() as usize) & (DICT_FILTER_CACHE_SHARDS - 1)
    }

    pub(crate) fn get(&self, key: &DictFilterKey, cur_gen: u64) -> Option<CachedDictFilter> {
        let shard = &self.shards[Self::shard_for(key)];
        let guard = shard.inner.read();
        let (entry, _) = guard.map.get(key)?;
        (entry.dyn_gen == cur_gen).then(|| entry.clone())
    }

    pub(crate) fn insert(&self, key: DictFilterKey, cached: CachedDictFilter) {
        let entry_bytes = usize::try_from(cached.values_arr.nbytes()).unwrap_or(usize::MAX);
        if entry_bytes > self.budget_bytes {
            return;
        }
        let shard_idx = Self::shard_for(&key);
        let shard = &self.shards[shard_idx];
        // The keys pin arbitrary format nodes. Drop replaced keys and
        // arrays only after unlocking, including on capacity eviction.
        let displaced = {
            let mut guard = shard.inner.write();
            if self.values.is_closed() {
                return;
            }
            let mut evicted = Vec::new();
            if let Some((old_key, (_, old_bytes))) = guard.map.remove_entry(&key) {
                self.total_bytes.fetch_sub(old_bytes, Ordering::AcqRel);
                guard.fifo.retain(|k| k != &key);
                evicted.push(old_key);
            }
            while guard.map.len() >= MAX_DICT_FILTER_CACHE_ENTRIES_PER_SHARD {
                let Some(victim) = guard.fifo.pop_front() else {
                    break;
                };
                if let Some((old_key, (_, old_bytes))) = guard.map.remove_entry(&victim) {
                    self.total_bytes.fetch_sub(old_bytes, Ordering::AcqRel);
                    evicted.push(old_key);
                }
            }
            self.total_bytes.fetch_add(entry_bytes, Ordering::AcqRel);
            while self.total_bytes.load(Ordering::Acquire) > self.budget_bytes {
                let Some(victim) = guard.fifo.pop_front() else {
                    break;
                };
                if let Some((old_key, (_, old_bytes))) = guard.map.remove_entry(&victim) {
                    self.total_bytes.fetch_sub(old_bytes, Ordering::AcqRel);
                    evicted.push(old_key);
                }
            }
            guard.fifo.push_back(key.clone());
            guard.map.insert(key, (cached, entry_bytes));
            evicted
        };
        drop(displaced);
        if self.total_bytes.load(Ordering::Acquire) > self.budget_bytes {
            self.evict_overflow_across_shards(shard_idx);
        }
    }

    fn evict_overflow_across_shards(&self, start_shard: usize) {
        for offset in 1..=DICT_FILTER_CACHE_SHARDS {
            if self.total_bytes.load(Ordering::Acquire) <= self.budget_bytes {
                return;
            }
            let idx = (start_shard + offset) % DICT_FILTER_CACHE_SHARDS;
            let evicted = {
                let mut guard = self.shards[idx].inner.write();
                let mut batch = Vec::new();
                while self.total_bytes.load(Ordering::Acquire) > self.budget_bytes {
                    let Some(victim) = guard.fifo.pop_front() else {
                        break;
                    };
                    if let Some((old_key, (_, old_bytes))) = guard.map.remove_entry(&victim) {
                        self.total_bytes.fetch_sub(old_bytes, Ordering::AcqRel);
                        batch.push(old_key);
                    }
                }
                batch
            };
            drop(evicted);
        }
    }

    pub(crate) fn close(&self) {
        self.values.close();
        for shard in self.shards.iter() {
            // PinnedArcKey hashes pointer identity, independent of node contents.
            let old = std::mem::take(&mut *shard.inner.write());
            drop(old);
        }
        self.total_bytes.store(0, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.shards.iter().map(|s| s.inner.read().map.len()).sum()
    }
}
