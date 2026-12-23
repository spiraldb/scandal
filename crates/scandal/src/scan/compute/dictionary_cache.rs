//! Shared dictionary values and per-conjunct filter results.
use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_mask::Mask;

use crate::morsel::CanonicalSlots;
use crate::plan::{LeafNode, PinnedArcKey, Plan, ShareId};
use crate::sync::sharded_fifo::{FifoByteBudget, ShardedFifoCache, SizedEntry};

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
            | Plan::Visibility { data, .. } => Self::from_values_plan(data),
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

/// 64-way cache-line-padded sharded cache of dictionary-values filter evaluations
/// (`(ShareId, DictValuesKey, c_idx)` -> `(values_arr, val_mask, dyn_gen)`), avoiding
/// duplicate `Like(OnPair)` / `Like(FSST)` work and cross-core `.write()` eviction thrashing
/// across concurrent worker threads scanning the same file.
#[derive(Debug)]
pub(crate) struct DictionaryCache {
    pub(crate) values: CanonicalSlots,
    filters: ShardedFifoCache<DictFilterKey, SizedEntry<CachedDictFilter>>,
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
            filters: ShardedFifoCache::new(
                DICT_FILTER_CACHE_SHARDS,
                MAX_DICT_FILTER_CACHE_ENTRIES_PER_SHARD,
                Arc::new(FifoByteBudget::new(DEFAULT_DICT_FILTER_CACHE_BUDGET_BYTES)),
            ),
        }
    }

    pub(crate) fn get(&self, key: &DictFilterKey, cur_gen: u64) -> Option<CachedDictFilter> {
        let shard = self.filters.shard_for_key(key);
        self.filters.get_with(key, shard, |entry| {
            (entry.dyn_gen == cur_gen).then(|| entry.clone())
        })
    }

    pub(crate) fn insert(&self, key: DictFilterKey, cached: CachedDictFilter) {
        if self.values.is_closed() {
            return;
        }
        let entry_bytes = usize::try_from(cached.values_arr.nbytes()).unwrap_or(usize::MAX);
        let shard = self.filters.shard_for_key(&key);
        self.filters.insert(key, cached, entry_bytes, shard);
    }

    pub(crate) fn close(&self) {
        self.values.close();
        self.filters.close();
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.filters.len()
    }
}
