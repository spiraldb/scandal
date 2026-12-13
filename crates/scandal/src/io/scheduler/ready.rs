//! Both kinds of drain visit the same live directory. Selecting a stripe
//! never hides it from another session. Only taking a seed moves ownership.
//! Lock order is demand then directory. Iteration releases the directory
//! before entering demand or calling out to the host.

use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;

use super::{Demand, IoScheduler, ObjectId, ObjectShard};

#[derive(Clone, Copy)]
enum Class {
    Pioneer,
    Ordinary,
}

type Key = (ObjectId, usize);

/// Object IDs cannot be reused. A stable key supports exact retirement,
/// class changes and bounded round-robin traversal without a reverse index.
#[derive(Default)]
struct Ring {
    members: BTreeMap<Key, Arc<ObjectShard>>,
    next: Option<Key>,
}

impl Ring {
    fn successor(&self, key: Key) -> Option<Key> {
        self.members
            .range((Excluded(key), Unbounded))
            .next()
            .or_else(|| self.members.first_key_value())
            .map(|(&key, _)| key)
    }

    fn remove(&mut self, key: Key) {
        if self.members.remove(&key).is_some() && self.next == Some(key) {
            self.next = self.successor(key);
        }
    }

    fn insert(&mut self, key: Key, shard: &Arc<ObjectShard>) {
        self.members.entry(key).or_insert_with(|| Arc::clone(shard));
        self.next.get_or_insert(key);
    }
}

#[derive(Default)]
pub(super) struct Ready {
    classes: Mutex<[Ring; 2]>,
    len: AtomicUsize,
}

impl Ready {
    pub(super) fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    fn update(&self, index: usize, shard: &Arc<ObjectShard>, class: Option<Class>) {
        let key = (shard.id, index);
        let mut classes = self.classes.lock();
        let [pioneer, ordinary] = &mut *classes;
        match class {
            Some(Class::Pioneer) => {
                ordinary.remove(key);
                pioneer.insert(key, shard);
            }
            Some(Class::Ordinary) => {
                pioneer.remove(key);
                ordinary.insert(key, shard);
            }
            None => {
                ordinary.remove(key);
                pioneer.remove(key);
            }
        }
        self.len.store(
            pioneer.members.len() + ordinary.members.len(),
            Ordering::Release,
        );
    }

    /// Freeze only the starting point and turn budget. Visit each original
    /// position at most once per class, even if work arrives mid-drain.
    pub(super) fn candidates(&self) -> impl Iterator<Item = (Arc<ObjectShard>, usize)> + '_ {
        let bounds = self
            .classes
            .lock()
            .each_ref()
            .map(|ring| (ring.next, ring.members.len()));
        bounds
            .into_iter()
            .enumerate()
            .flat_map(move |(index, (start, count))| {
                let mut previous = None;
                let mut wrapped = false;
                std::iter::from_fn(move || {
                    let start = start?;
                    let mut classes = self.classes.lock();
                    let ring = &mut classes[index];
                    let next = match previous {
                        None => ring.members.range(start..).next(),
                        Some(last) => ring.members.range((Excluded(last), Unbounded)).next(),
                    };
                    let (&key, shard) = next.or_else(|| {
                        if wrapped {
                            return None;
                        }
                        wrapped = true;
                        ring.members.first_key_value()
                    })?;
                    if wrapped && key >= start {
                        return None;
                    }
                    previous = Some(key);
                    ring.next = ring.successor(key);
                    Some((Arc::clone(shard), key.1))
                })
                .take(count)
            })
    }
}

impl IoScheduler {
    /// The seed mask is a directory of potential work, including stripes
    /// blocked on object credit. Publish it before the slot-release handshake.
    pub(super) fn reconcile(
        &self,
        shard: &Arc<ObjectShard>,
        index: usize,
        demand: &Demand,
    ) -> bool {
        let bit = 1u16 << index;
        let class = if demand.seeds.is_empty() {
            if shard.seeded_mask.fetch_and(!bit, Ordering::AcqRel) & bit == 0 {
                return false;
            }
            None
        } else {
            shard.seeded_mask.fetch_or(bit, Ordering::Release);
            shard.slots.should_requeue(shard).then(|| {
                if demand.seeds.has_pioneer() {
                    Class::Pioneer
                } else {
                    Class::Ordinary
                }
            })
        };
        self.ready.update(index, shard, class);
        class.is_some()
    }

    pub(super) fn revisit(&self, shard: &Arc<ObjectShard>, index: usize) {
        if shard.seeded_mask.load(Ordering::Acquire) & (1 << index) != 0 {
            let demand = shard.sub_shards[index].demand.lock();
            self.reconcile(shard, index, &demand);
        }
    }
}
