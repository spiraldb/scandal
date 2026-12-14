//! Shared dictionary values and per-conjunct filter results.
use crate::morsel::CanonicalSlots;
use crate::plan::{LeafNode, PinnedArcKey, Plan, ShareId};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use std::hash::{Hash, Hasher};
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
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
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
#[cfg(test)]
pub(crate) const MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES: usize =
    DICT_FILTER_CACHE_SHARDS * MAX_DICT_FILTER_CACHE_ENTRIES_PER_SHARD;

#[repr(align(64))]
#[derive(Debug, Default)]
struct DictFilterShard {
    map: RwLock<FxHashMap<(ShareId, DictValuesKey, usize), CachedDictFilter>>,
}

/// 64-way cache-line-padded sharded cache of dictionary-values filter evaluations
/// (`(ShareId, DictValuesKey, c_idx)` -> `(values_arr, val_mask, val_bools)`), avoiding
/// duplicate `Like(OnPair)` / `Like(FSST)` work and cross-core `.write()` eviction thrashing
/// across concurrent worker threads scanning the same file.
#[derive(Debug)]
pub(crate) struct DictionaryCache {
    pub(crate) values: CanonicalSlots,
    shards: Box<[DictFilterShard; DICT_FILTER_CACHE_SHARDS]>,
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
        }
    }

    #[inline]
    fn shard_for(key: &(ShareId, DictValuesKey, usize)) -> usize {
        let mut h = rustc_hash::FxHasher::default();
        key.hash(&mut h);
        (h.finish() as usize) & (DICT_FILTER_CACHE_SHARDS - 1)
    }

    pub(crate) fn get(
        &self,
        key: &(ShareId, DictValuesKey, usize),
        cur_gen: u64,
    ) -> Option<CachedDictFilter> {
        let shard = &self.shards[Self::shard_for(key)];
        let guard = shard.map.read();
        let entry = guard.get(key)?;
        (entry.dyn_gen == cur_gen).then(|| entry.clone())
    }

    pub(crate) fn insert(&self, key: (ShareId, DictValuesKey, usize), cached: CachedDictFilter) {
        let shard = &self.shards[Self::shard_for(&key)];
        // The keys pin arbitrary format nodes. Drop replaced keys and
        // arrays only after unlocking, including on capacity eviction.
        let displaced = {
            let mut guard = shard.map.write();
            if self.values.is_closed() {
                return;
            }
            let old = guard.remove_entry(&key).or_else(|| {
                if guard.len() < MAX_DICT_FILTER_CACHE_ENTRIES_PER_SHARD {
                    return None;
                }
                let victim = guard.keys().next()?.clone();
                guard.remove_entry(&victim)
            });
            guard.insert(key, cached);
            old
        };
        drop(displaced);
    }

    pub(crate) fn close(&self) {
        self.values.close();
        for shard in self.shards.iter() {
            // PinnedArcKey hashes pointer identity, independent of node contents.
            #[expect(clippy::mutable_key_type)]
            let old = std::mem::take(&mut *shard.map.write());
            drop(old);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.shards.iter().map(|s| s.map.read().len()).sum()
    }
}
