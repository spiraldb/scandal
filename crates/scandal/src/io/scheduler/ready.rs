//! A stripe publishes current readiness while its demand is locked. Drivers
//! release the ready lane before entering demand, including on scoped drains.
//! A parked driver holds a candidate to recheck, never a right to enqueue it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

use super::{CachePadded, Demand, IoScheduler, NUM_SUB_SHARDS, ObjectId, ObjectShard, PaddedUsize};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Pioneer,
    Ordinary,
}

type Position = (Class, u64);
type Stripe = (Arc<ObjectShard>, usize);

/// Both priority classes share one lock so moving an object between
/// queues is invisible to a scoped snapshot. The reverse index permits
/// removal without scanning other objects.
#[derive(Default)]
struct Lane {
    fifo: BTreeMap<Position, Arc<ObjectShard>>,
    positions: FxHashMap<ObjectId, Position>,
    next: u64,
}

impl Lane {
    fn reconcile(&mut self, shard: &Arc<ObjectShard>, class: Option<Class>, publish: bool) {
        if let Some(&position) = self.positions.get(&shard.id) {
            if Some(position.0) == class {
                return;
            }
            self.fifo.remove(&position);
            self.positions.remove(&shard.id);
        } else if !publish {
            return;
        }
        if let Some(class) = class {
            let position = (class, self.next);
            self.next = self.next.wrapping_add(1);
            self.positions.insert(shard.id, position);
            self.fifo.insert(position, Arc::clone(shard));
        }
        debug_assert_eq!(self.positions.len(), self.fifo.len());
    }

    fn pioneer(&self) -> bool {
        matches!(self.fifo.first_key_value(), Some(((Class::Pioneer, _), _)))
    }
}

pub(super) struct Ready {
    lanes: [CachePadded<Mutex<Lane>>; NUM_SUB_SHARDS],
    pioneers: AtomicU16,
    cursor: PaddedUsize,
    len: PaddedUsize,
}

impl Ready {
    pub(super) fn new() -> Self {
        Self {
            lanes: std::array::from_fn(|_| CachePadded(Mutex::default())),
            pioneers: AtomicU16::new(0),
            cursor: PaddedUsize(0.into()),
            len: PaddedUsize(0.into()),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len.0.load(Ordering::Acquire)
    }

    fn update(&self, index: usize, shard: &Arc<ObjectShard>, class: Option<Class>, publish: bool) {
        let mut lane = self.lanes[index].lock();
        let old = lane.fifo.len();
        let was_pioneer = lane.pioneer();
        lane.reconcile(shard, class, publish);
        if was_pioneer != lane.pioneer() {
            if was_pioneer {
                self.pioneers.fetch_and(!(1 << index), Ordering::Release);
            } else {
                self.pioneers.fetch_or(1 << index, Ordering::Release);
            }
        }
        match old.cmp(&lane.fifo.len()) {
            std::cmp::Ordering::Less => {
                self.len.0.fetch_add(1, Ordering::Release);
            }
            std::cmp::Ordering::Greater => {
                self.len.0.fetch_sub(1, Ordering::Release);
            }
            std::cmp::Ordering::Equal => {}
        }
    }

    pub(super) fn pop(&self) -> Option<Stripe> {
        let start = self.cursor.0.fetch_add(1, Ordering::Relaxed);
        let pioneers = self.pioneers.load(Ordering::Acquire);
        for mask in [pioneers, !pioneers] {
            if mask == 0 {
                continue;
            }
            for offset in 0..NUM_SUB_SHARDS {
                let index = start.wrapping_add(offset) % NUM_SUB_SHARDS;
                if mask & (1 << index) == 0 {
                    continue;
                }
                let mut lane = self.lanes[index].lock();
                if let Some(((class, _), shard)) = lane.fifo.pop_first() {
                    let removed = lane.positions.remove(&shard.id);
                    debug_assert!(removed.is_some());
                    if class == Class::Pioneer && !lane.pioneer() {
                        self.pioneers.fetch_and(!(1 << index), Ordering::Release);
                    }
                    self.len.0.fetch_sub(1, Ordering::Release);
                    return Some((shard, index));
                }
            }
        }
        None
    }

    pub(super) fn snapshot(&self) -> SmallVec<[Stripe; 8]> {
        let mut out = SmallVec::new();
        let mut ordinary = SmallVec::<[Stripe; 8]>::new();
        for (index, lane) in self.lanes.iter().enumerate() {
            for ((class, _), shard) in &lane.lock().fifo {
                let target = if *class == Class::Pioneer {
                    &mut out
                } else {
                    &mut ordinary
                };
                target.push((Arc::clone(shard), index));
            }
        }
        out.extend(ordinary);
        out
    }
}

impl IoScheduler {
    /// The seed mask is a directory of potential work, including stripes
    /// blocked on object credit. Publish it before the slot-release handshake.
    /// A global drain defers fresh enqueues until the end of its fair turn.
    pub(super) fn reconcile(
        &self,
        shard: &Arc<ObjectShard>,
        index: usize,
        demand: &Demand,
        publish: bool,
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
        self.ready.update(index, shard, class, publish);
        class.is_some()
    }

    pub(super) fn revisit(&self, shard: &Arc<ObjectShard>, index: usize) {
        if shard.seeded_mask.load(Ordering::Acquire) & (1 << index) != 0 {
            let demand = shard.sub_shards[index].demand.lock();
            self.reconcile(shard, index, &demand, true);
        }
    }
}
