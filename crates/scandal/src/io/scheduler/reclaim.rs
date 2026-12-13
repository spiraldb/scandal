//! A scheduler indexes only stripes with resident host data. Its budget
//! can ask any such index to shed references without owning a scheduler.
use super::ObjectShard;
use super::demand::DeferredCacheDrops;
use crate::budget::SegmentBudget;
use crate::budget::segment_budget::Reclaimable;
use crate::io::ObjectId;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

#[derive(Default)]
pub(super) struct Retained {
    stripes: Mutex<BTreeMap<(ObjectId, usize), Weak<ObjectShard>>>,
    weight: AtomicUsize,
}

impl Retained {
    pub(super) fn bytes(&self) -> usize {
        self.weight.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.stripes.lock().is_empty()
    }

    // Caller holds the stripe lock. Publish membership and diagnostic
    // weight together, regardless of how many entries changed.
    pub(super) fn update(
        &self,
        shard: &Arc<ObjectShard>,
        index: usize,
        before: usize,
        after: usize,
    ) {
        if before == after {
            return;
        }
        let key = (shard.id, index);
        if after > before {
            if before == 0 {
                self.stripes.lock().insert(key, Arc::downgrade(shard));
            }
            self.weight.fetch_add(after - before, Ordering::Relaxed);
        } else {
            if after == 0 {
                self.stripes.lock().remove(&key);
            }
            let old = self.weight.fetch_sub(before - after, Ordering::Relaxed);
            debug_assert!(old >= before - after);
        }
    }
}

impl Reclaimable for Retained {
    fn weight(&self) -> usize {
        self.bytes()
    }

    fn evict(&self, budget: &SegmentBudget, bytes: usize) -> usize {
        let mut removed = 0;
        let mut cursor = None;
        // Never wait for a stripe under the index lock. Concurrent additions
        // cannot extend this pass indefinitely.
        let count = self.stripes.lock().len();
        for _ in 0..count {
            let next = {
                let stripes = self.stripes.lock();
                let entry = match cursor {
                    None => stripes.first_key_value(),
                    Some(last) => stripes
                        .range((std::ops::Bound::Excluded(last), std::ops::Bound::Unbounded))
                        .next(),
                };
                entry.map(|(&key, weak)| (key, weak.clone()))
            };
            let Some((key, weak)) = next else { break };
            cursor = Some(key);
            let Some(shard) = weak.upgrade() else {
                continue;
            };
            let index = key.1;
            let mut retired = DeferredCacheDrops::default();
            let mut demand = shard.sub_shards[index].demand.lock();
            let before = demand.retained;
            demand.evict_held_host_bytes(bytes - removed, &mut retired);
            self.update(&shard, index, before, demand.retained);
            removed += before - demand.retained;
            drop(demand);
            retired.dispose(Some(budget));
            if removed >= bytes {
                break;
            }
        }
        removed
    }
}
