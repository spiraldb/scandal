//! Reclaim optional reads without holding the lock that protects a new
//! request. A pool can span many objects, most of which never cache data.

use std::sync::atomic::Ordering;

use super::demand::DeferredCacheDrops;
use super::{IoScheduler, ObjectShard};

impl IoScheduler {
    /// The stripe lock serializes publication, consumption and retirement.
    /// A large table with only a handful of live buffers needs only those
    /// stripes indexed, even if every object has served reads in the past.
    pub(super) fn cache_transition(
        &self,
        shard: &ObjectShard,
        index: usize,
        before: bool,
        after: bool,
    ) {
        if before == after || self.budget.is_none() {
            return;
        }
        let key = (shard.id, index);
        if after {
            self.cached_stripes.lock().insert(key);
        } else {
            self.cached_stripes.lock().remove(&key);
        }
    }

    /// Only visit stripes which published cache entries. A scope may have
    /// already consumed them. Never hold the index or another demand lock
    /// while waiting for a stripe. Permit returns may wake a host inline.
    /// Returns index weight removed. The next acquisition determines whether
    /// any physical allocation became available.
    pub(super) fn reclaim_cached(&self, bytes: usize) -> usize {
        if bytes == 0 || self.retained_host_bytes() == 0 {
            return 0;
        }
        let mut removed = 0_usize;
        let mut cursor = None;
        // New producers cannot extend this pass indefinitely.
        let stripe_count = self.cached_stripes.lock().len();
        for _ in 0..stripe_count {
            let next = {
                let cached = self.cached_stripes.lock();
                match cursor {
                    None => cached.first().copied(),
                    Some(last) => cached
                        .range((std::ops::Bound::Excluded(last), std::ops::Bound::Unbounded))
                        .next()
                        .copied(),
                }
            };
            let Some((id, index)) = next else { break };
            cursor = next;
            let Some(shard) = self.shard(id) else {
                continue;
            };
            let mut retired = DeferredCacheDrops::default();
            let mut demand = shard.sub_shards[index].demand.lock();
            let had_cache = demand.has_host_cache();
            let needed = bytes - removed;
            let (released, slabs) = demand.evict_held_host_bytes(needed, &mut retired);
            self.cache_transition(&shard, index, had_cache, demand.has_host_cache());
            if slabs != 0 {
                self.gap_slab_bytes.0.fetch_sub(slabs, Ordering::Relaxed);
            }
            if released > slabs {
                self.held_host_bytes
                    .0
                    .fetch_sub(released - slabs, Ordering::Relaxed);
            }
            drop(demand);
            drop(retired);
            removed = removed.saturating_add(released);
            if removed >= bytes {
                break;
            }
        }
        removed
    }
}
