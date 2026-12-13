//! Both kinds of drain visit the same live directory. Selecting a stripe
//! never hides it from another session. Only taking a seed moves ownership.
//! Lock order is demand then directory. Iteration releases the directory
//! before entering demand or calling out to the host.

use smallvec::SmallVec;
use std::collections::BTreeSet;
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

/// The directory holds no object references. Its next position survives
/// even when a shared object slot temporarily parks every stripe.
#[derive(Default)]
struct Ring {
    members: BTreeSet<Key>,
    next: Option<Key>,
}

impl Ring {
    fn insert(&mut self, key: Key) {
        self.members.insert(key);
        self.next.get_or_insert(key);
    }

    fn snapshot(&self, out: &mut SmallVec<[Key; 8]>) {
        if let Some(start) = self.next {
            out.extend(self.members.range(start..).copied());
            out.extend(self.members.range(..start).copied());
        }
    }

    fn attempted(&mut self, key: Key) {
        if self.members.contains(&key) {
            self.next = self
                .members
                .range((Excluded(key), Unbounded))
                .next()
                .or_else(|| self.members.first())
                .copied();
        }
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
                ordinary.members.remove(&key);
                pioneer.insert(key);
            }
            Some(Class::Ordinary) => {
                pioneer.members.remove(&key);
                ordinary.insert(key);
            }
            None => {
                ordinary.members.remove(&key);
                pioneer.members.remove(&key);
            }
        }
        self.len.store(
            pioneer.members.len() + ordinary.members.len(),
            Ordering::Release,
        );
    }

    /// A drain sees each currently ready stripe once. Capture both classes
    /// under one guard. Later promotion, demotion or re-entry cannot hide a
    /// sibling session or extend the turn. Revalidate actual work under demand.
    pub(super) fn candidates(&self) -> SmallVec<[Key; 8]> {
        let classes = self.classes.lock();
        let mut keys = SmallVec::with_capacity(self.len());
        for ring in classes.iter() {
            ring.snapshot(&mut keys);
        }
        keys
    }

    /// Skipping an unrelated session must not consume its place.
    pub(super) fn attempted(&self, key: Key) {
        let mut classes = self.classes.lock();
        for ring in classes.iter_mut() {
            ring.attempted(key);
        }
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
