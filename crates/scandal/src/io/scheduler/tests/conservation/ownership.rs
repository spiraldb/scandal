//! A bounded host model. Each key names one exact 64-byte transfer per run.
//! Slot IDs also identify independent scopes. A new subscriber gets a fresh ID,
//! even when joining an orphaned transfer. No scheduler counters feed the model.
use std::collections::{BTreeMap, BTreeSet};

use super::*;
use crate::host::ReadCompletion;
use crate::io::{IoRequest, IoResourceSnapshot, IoScope, PhysicalReadId, ReadBatch};

mod cases;

const SIZE: usize = 64;
type Slot = usize;
type Alias = usize;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Key {
    scheduler: usize,
    object: usize,
}

impl Key {
    fn identity(self) -> ObjectIdentity {
        ObjectIdentity::named(format!("memory://{}/{}", self.scheduler, self.object))
    }

    fn tag(self) -> u8 {
        1 + (2 * self.scheduler + self.object) as u8
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Backing {
    Input(Key),
    Copy(Key, Alias),
}

impl Backing {
    fn key(self) -> Key {
        match self {
            Self::Input(key) | Self::Copy(key, _) => key,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SlotState {
    Waiting,
    Filled,
    Failed,
}

#[derive(Debug)]
struct Subscription {
    key: Key,
    retain: bool,
    state: SlotState,
}

#[derive(Default, Debug)]
struct Model {
    slots: BTreeMap<Slot, Subscription>,
    flights: BTreeMap<Key, PhysicalReadId>,
    cache: BTreeMap<Slot, Key>,
    views: BTreeMap<Alias, Backing>,
}

impl Model {
    fn waiting(&self, scheduler: usize) -> impl Iterator<Item = Key> {
        self.slots.values().filter_map(move |slot| {
            (slot.key.scheduler == scheduler && slot.state == SlotState::Waiting)
                .then_some(slot.key)
        })
    }

    fn queued(&self, scheduler: usize) -> BTreeSet<Key> {
        self.waiting(scheduler)
            .filter(|key| !self.flights.contains_key(key))
            .collect()
    }

    fn resource_snapshot(&self, scheduler: usize) -> IoResourceSnapshot {
        let queued_logical_reads = self.queued(scheduler).len();
        let in_flight_reads = self
            .flights
            .keys()
            .filter(|k| k.scheduler == scheduler)
            .count();
        let retained = self
            .cache
            .values()
            .filter(|k| k.scheduler == scheduler)
            .collect::<BTreeSet<_>>();
        IoResourceSnapshot {
            queued_logical_reads,
            queued_logical_bytes: SIZE * queued_logical_reads,
            in_flight_reads,
            in_flight_bytes: SIZE * in_flight_reads,
            reclaimable_host_bytes: SIZE * retained.len(),
        }
    }

    fn settle(&mut self, key: Key, success: bool) {
        self.flights.remove(&key).unwrap();
        for (&id, slot) in &mut self.slots {
            if slot.key != key || slot.state != SlotState::Waiting {
                continue;
            }
            slot.state = if success {
                if slot.retain {
                    self.cache.insert(id, key);
                }
                SlotState::Filled
            } else {
                SlotState::Failed
            };
        }
    }

    fn resident(&self) -> BTreeSet<Backing> {
        let filled = self.slots.values().filter_map(|slot| {
            (slot.state == SlotState::Filled).then_some(Backing::Input(slot.key))
        });
        filled
            .chain(self.cache.values().copied().map(Backing::Input))
            .chain(self.views.values().copied())
            .collect()
    }
}

struct Run {
    model: Model,
    ledger: Arc<Ledger>,
    pool: SegmentBudget,
    io: [Arc<IoScheduler>; 2],
    targets: [[ReadTarget; 2]; 2],
    scopes: BTreeMap<Slot, IoScope>,
    batches: BTreeMap<Slot, ReadBatch>,
    acks: BTreeMap<(usize, u64), ReadCompletion>,
    views: BTreeMap<Alias, ByteBuffer>,
}

impl Run {
    fn new(limit: usize) -> Self {
        let ledger = Ledger::new(limit);
        let pool = SegmentBudget::new(4 * SIZE).with_accountant(ledger.clone());
        let io = std::array::from_fn(|_| {
            Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(pool.clone())))
        });
        let targets = std::array::from_fn(|scheduler| {
            std::array::from_fn(|object| {
                let identity = Key { scheduler, object }.identity();
                let id = io[scheduler].register(ObjectSpec::new(identity, 1, None, Some(64)));
                ReadTarget::new(id, ByteRead::range(0, 64))
            })
        });
        Self {
            model: Model::default(),
            ledger,
            pool,
            io,
            targets,
            scopes: BTreeMap::new(),
            batches: BTreeMap::new(),
            acks: BTreeMap::new(),
            views: BTreeMap::new(),
        }
    }

    fn subscribe(&mut self, id: Slot, key: Key, retain: bool) {
        let scope = self.io[key.scheduler].scope();
        let mut builder = ReadBatchBuilder::default();
        builder.add_fetch_retained(self.targets[key.scheduler][key.object], retain);
        let batch = scope.submit_batch(&mut scope.session(), builder, FetchPriority::Normal);
        assert!(self.scopes.insert(id, scope).is_none());
        self.batches.insert(id, batch);
        self.model.slots.insert(
            id,
            Subscription {
                key,
                retain,
                state: SlotState::Waiting,
            },
        );
        self.check();
    }

    fn withdraw(&mut self, id: Slot) {
        self.model.slots.remove(&id).unwrap();
        drop(self.batches.remove(&id).unwrap());
        self.check();
    }

    fn issue(&mut self, scheduler: usize) {
        let mut expected = self.model.queued(scheduler);
        // Empty demand is also checked for spurious issue. A nonempty
        // dispatch may return any positive subset of the funded reads.
        loop {
            let before = expected.len();
            for (read, ack) in self.io[scheduler].issue_owned_reads(None, 4) {
                let key = expected
                    .iter()
                    .copied()
                    .find(|key| {
                        self.targets[scheduler][key.object]
                            == ReadTarget::new(read.object, read.read)
                    })
                    .expect("unexpected transfer");
                assert_eq!(read.identity, key.identity());
                expected.remove(&key);
                assert_eq!(read.placement, MemoryPlacement::Host);
                assert!(self.model.flights.insert(key, read.id).is_none());
                assert!(self.acks.insert((scheduler, read.id.0), ack).is_none());
            }
            self.check();
            if expected.is_empty() {
                break;
            }
            assert!(expected.len() < before, "unissued {expected:?}");
        }
    }

    fn settle(&mut self, key: Key, success: bool) {
        let id = self.model.flights[&key];
        self.model.settle(key, success);
        let ack = self.acks.remove(&(key.scheduler, id.0)).unwrap();
        if success {
            ack.complete(Ok(self.ledger.tagged(SIZE, key.tag())));
        } else {
            drop(ack);
        }
        self.check();
    }

    fn take(&mut self, id: Slot, alias: Alias) {
        let slot = self.model.slots.remove(&id).unwrap();
        let batch = self.batches.remove(&id).unwrap();
        match (slot.state, batch.poll()) {
            (SlotState::Filled, ReadBatchStep::Ready(Ok(out))) => {
                assert_eq!(out.len(), 1);
                assert_eq!(out[0].as_host().len(), SIZE);
                self.model.views.insert(alias, Backing::Input(slot.key));
                assert!(self.views.insert(alias, out[0].as_host().clone()).is_none());
            }
            (SlotState::Failed, ReadBatchStep::Ready(Err(_))) => {}
            _ => panic!("incorrect delivery to {id} for {slot:?}"),
        }
        drop(batch);
        self.check();
    }

    fn slice(&mut self, from: Alias, to: Alias) {
        let view = self.views[&from].slice_unaligned(1..3);
        self.model.views.insert(to, self.model.views[&from]);
        assert!(self.views.insert(to, view).is_none());
        self.check();
    }

    fn copy(&mut self, from: Alias, to: Alias) {
        let key = self.model.views[&from].key();
        let grant = self.pool.try_reserve_resident_bytes(SIZE).unwrap();
        let bytes = grant.attach_host(self.views[&from].clone()).unwrap();
        assert_ne!(bytes.as_ptr(), self.views[&from].as_ptr());
        self.model.views.insert(to, Backing::Copy(key, to));
        assert!(self.views.insert(to, bytes).is_none());
        self.check();
    }

    fn release(&mut self, alias: Alias) {
        self.model.views.remove(&alias).unwrap();
        drop(self.views.remove(&alias).unwrap());
        self.check();
    }

    fn clear(&mut self, id: Slot) {
        self.model.cache.remove(&id).unwrap();
        self.scopes[&id].clear();
        self.check();
    }

    fn wrong_owner(&self) -> Option<Alias> {
        self.model.views.iter().find_map(|(&id, backing)| {
            let bytes = self.views[&id].as_slice();
            (bytes.is_empty() || bytes.iter().any(|&b| b != backing.key().tag())).then_some(id)
        })
    }

    #[track_caller]
    fn check(&self) {
        assert_eq!(self.model.slots.len(), self.batches.len());
        for (id, slot) in &self.model.slots {
            let waiting = usize::from(slot.state == SlotState::Waiting);
            assert_eq!(self.batches[id].remaining(), waiting, "slot {id} {slot:?}");
        }
        for (scheduler, io) in self.io.iter().enumerate() {
            assert_eq!(
                io.resource_snapshot(),
                self.model.resource_snapshot(scheduler),
                "{:?}",
                self.model
            );
            assert_eq!(
                io.pending_fetches.0.load(Ordering::Acquire),
                self.model.waiting(scheduler).count()
            );
            for (object, &target) in self.targets[scheduler].iter().enumerate() {
                let key = Key { scheduler, object };
                let request = IoRequest::new(target, IoIntent::Fetch(FetchPriority::Normal));
                assert_eq!(
                    io.read_residency_hint(request),
                    self.model.cache.values().any(|&cached| cached == key),
                    "{key:?}"
                );
            }
        }
        assert_eq!(self.views.len(), self.model.views.len());
        assert_eq!(self.wrong_owner(), None, "{:?}", self.model);
        let active = self.model.flights.len() * SIZE;
        let resident = self.model.resident().len() * SIZE;
        // Ledger::tagged uses a foreign owner. At a quiescent point it
        // must have been retired even when the imported backing stays paid.
        assert_eq!(self.ledger.allocations.load(Ordering::SeqCst), 0);
        assert_eq!(self.pool.active_bytes(), active);
        assert_eq!(self.pool.resident_bytes(), resident, "{:?}", self.model);
        assert_eq!(self.pool.total_bytes(), active + resident);
        assert_eq!(self.ledger.charged(), active + resident);
    }

    fn finish(self) {
        self.check();
        assert!(self.batches.is_empty() && self.views.is_empty() && self.acks.is_empty());
        assert!(self.model.cache.is_empty());
        let ledger = self.ledger.clone();
        drop(self);
        assert_eq!(ledger.charged(), 0);
    }
}
