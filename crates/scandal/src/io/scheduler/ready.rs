//! Both kinds of drain visit the same live directory. Selecting a stripe
//! never hides it from another session. Only taking a seed moves ownership.
//! Lock order is demand then directory. Iteration releases the directory
//! before entering demand or calling out to the host.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use parking_lot::Mutex;
use smallvec::SmallVec;

use super::seeds::Pass;
use super::{Demand, IoScheduler, ObjectId, ObjectShard};

type Key = (ObjectId, usize);

#[derive(Clone, Copy)]
struct Position {
    age: [u64; 2],
    // A full object parks its stripes without losing their place.
    active: bool,
    pioneer: bool,
}

#[derive(Default)]
struct Directory {
    stripes: BTreeMap<Key, Position>,
    sequence: u64,
}

#[derive(Default)]
pub(super) struct Ready {
    directory: Mutex<Directory>,
    len: AtomicUsize,
}

impl Ready {
    pub(super) fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    fn update(&self, key: Key, seeded: bool, active: bool, pioneer: bool) {
        let mut directory = self.directory.lock();
        let was_active = if seeded {
            let sequence = directory.sequence;
            let position = directory.stripes.entry(key).or_insert(Position {
                age: [sequence; 2],
                active: false,
                pioneer,
            });
            position.pioneer = pioneer;
            std::mem::replace(&mut position.active, active)
        } else {
            directory.stripes.remove(&key).is_some_and(|p| p.active)
        };
        if active != was_active {
            if active {
                self.len.fetch_add(1, Ordering::Release);
            } else {
                self.len.fetch_sub(1, Ordering::Release);
            }
        }
    }

    /// Freeze membership once. Visit actual pioneers first, then let
    /// every stripe compete for ordinary work, including demoted tickets.
    /// The two orders are independent even when sessions share a stripe.
    pub(super) fn candidates(&self) -> impl Iterator<Item = (Pass, Key)> + use<> {
        let directory = self.directory.lock();
        let mut candidates = SmallVec::<[(Pass, u64, Key); 8]>::with_capacity(self.len());
        for (&key, position) in &directory.stripes {
            if position.active {
                if position.pioneer {
                    candidates.push((Pass::Pioneer, position.age[Pass::Pioneer as usize], key));
                }
                candidates.push((Pass::Ordinary, position.age[Pass::Ordinary as usize], key));
            }
        }
        drop(directory);
        candidates.sort_unstable();
        candidates.into_iter().map(|(pass, _, key)| (pass, key))
    }

    /// Age the class that actually obtained an offer, never an unrelated
    /// session or a sibling that had no slot. A new stripe joins the tail.
    pub(super) fn attempted(&self, pass: Pass, key: Key) {
        let mut directory = self.directory.lock();
        directory.sequence += 1;
        let age = directory.sequence;
        if let Some(position) = directory.stripes.get_mut(&key) {
            position.age[pass as usize] = age;
        }
    }
}

impl IoScheduler {
    /// A live subscriber can require a retry, even while another driver
    /// prices or performs its read. Queued hints also need a driver, including
    /// those parked on object slots. Orphaned transfers own their own ack.
    #[must_use]
    pub fn needs_driver(&self) -> bool {
        // A drain publishes its Activity before removing a seed, and
        // republishes any restored seed before retirement. Sample under
        // the directory lock to include both sides of that handoff.
        let directory = self.ready.directory.lock();
        !directory.stripes.is_empty()
            || self.forming_reads.0.load(Ordering::Acquire) != 0
            || self.has_live_io()
    }

    /// The seed mask is a directory of potential work, including stripes
    /// blocked on object credit. Publish it before the slot-release handshake.
    pub(super) fn reconcile(
        &self,
        shard: &Arc<ObjectShard>,
        index: usize,
        demand: &Demand,
    ) -> bool {
        let bit = 1u16 << index;
        let seeded = !demand.seeds.is_empty();
        let active = if seeded {
            shard.seeded_mask.fetch_or(bit, Ordering::Release);
            shard.slots.should_requeue(shard)
        } else {
            if shard.seeded_mask.fetch_and(!bit, Ordering::AcqRel) & bit == 0 {
                return false;
            }
            false
        };
        self.ready.update(
            (shard.id, index),
            seeded,
            active,
            demand.seeds.has_pioneer(),
        );
        active
    }

    pub(super) fn revisit(&self, shard: &Arc<ObjectShard>, index: usize) {
        if shard.seeded_mask.load(Ordering::Acquire) & (1 << index) != 0 {
            let demand = shard.sub_shards[index].demand.lock();
            self.reconcile(shard, index, &demand);
        }
    }
}
