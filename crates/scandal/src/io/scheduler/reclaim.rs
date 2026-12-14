//! A scheduler indexes only stripes with resident host data. Its budget
//! can ask any such index to shed references without owning a scheduler.
use super::ObjectShard;
use super::demand::{DeferredCacheDrops, StripeDemand};
use crate::budget::SegmentBudget;
use crate::budget::segment_budget::Reclaimable;
use crate::io::ObjectId;
use parking_lot::Mutex;
use parking_lot::MutexGuard;
use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

#[derive(Default)]
pub(super) struct RetainedStripeIndex {
    stripes: Mutex<BTreeMap<(ObjectId, usize), Weak<ObjectShard>>>,
    retained_bytes: AtomicUsize,
}

/// The lock and its original weight travel together. Every path,
/// including early exits, publishes the stripe delta before unlocking.
pub(super) struct StripeAccountingGuard<'a> {
    owner: &'a RetainedStripeIndex,
    shard: &'a Arc<ObjectShard>,
    index: usize,
    before: usize,
    stripe_demand: MutexGuard<'a, StripeDemand>,
}

impl Deref for StripeAccountingGuard<'_> {
    type Target = StripeDemand;
    fn deref(&self) -> &StripeDemand {
        &self.stripe_demand
    }
}
impl DerefMut for StripeAccountingGuard<'_> {
    fn deref_mut(&mut self) -> &mut StripeDemand {
        &mut self.stripe_demand
    }
}
impl Drop for StripeAccountingGuard<'_> {
    fn drop(&mut self) {
        self.owner.update(
            self.shard,
            self.index,
            self.before,
            self.stripe_demand.retained,
        );
    }
}

impl RetainedStripeIndex {
    pub(super) fn edit<'a>(
        &'a self,
        shard: &'a Arc<ObjectShard>,
        index: usize,
        stripe_demand: MutexGuard<'a, StripeDemand>,
        retired: &mut DeferredCacheDrops,
        budget: Option<&SegmentBudget>,
    ) -> StripeAccountingGuard<'a> {
        if stripe_demand.retained != 0 {
            retired.protect(budget);
        }
        StripeAccountingGuard {
            owner: self,
            shard,
            index,
            before: stripe_demand.retained,
            stripe_demand,
        }
    }

    pub(super) fn bytes(&self) -> usize {
        self.retained_bytes.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.stripes.lock().is_empty()
    }

    // Caller holds the stripe lock. Publish membership and diagnostic
    // weight together, regardless of how many entries changed.
    fn update(&self, shard: &Arc<ObjectShard>, index: usize, before: usize, after: usize) {
        if before == after {
            return;
        }
        let key = (shard.id, index);
        if after > before {
            if before == 0 {
                self.stripes.lock().insert(key, Arc::downgrade(shard));
            }
            self.retained_bytes
                .fetch_add(after - before, Ordering::Relaxed);
        } else {
            if after == 0 {
                self.stripes.lock().remove(&key);
            }
            let old = self
                .retained_bytes
                .fetch_sub(before - after, Ordering::Relaxed);
            debug_assert!(old >= before - after);
        }
    }
}

impl Reclaimable for RetainedStripeIndex {
    fn retained_bytes(&self) -> usize {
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
            let mut stripe_demand = self.edit(
                &shard,
                index,
                shard.sub_shards[index].stripe_demand.lock(),
                &mut retired,
                Some(budget),
            );
            let before = stripe_demand.retained;
            stripe_demand.evict_held_host_bytes(bytes - removed, &mut retired);
            removed += before - stripe_demand.retained;
            drop(stripe_demand);
            drop(retired);
            if removed >= bytes {
                break;
            }
        }
        removed
    }
}
