//! Physical read ownership survives replacement of a storage object's registration.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::budget::SegmentPermit;
use crate::io::object::{ObjectId, ObjectIdentity};

use super::{IoScheduler, ObjectShard};

/// Registration ID in the upper half (zero while retired), outstanding reads in
/// the lower half. One atomic transition fences dispatch pinned to an old shard
/// against replacement, even when the new registration lowers its limit.
#[repr(align(64))]
pub(super) struct ReadSlots {
    identity: ObjectIdentity,
    state: AtomicU64,
}

impl ReadSlots {
    const COUNT: u64 = u32::MAX as u64;

    pub(super) fn new(identity: ObjectIdentity) -> Self {
        Self {
            identity,
            state: AtomicU64::new(0),
        }
    }

    fn owner(state: u64) -> Option<ObjectId> {
        let id = u32::try_from(state >> 32).ok()?;
        (id != 0).then_some(ObjectId(id))
    }

    pub(super) fn current(&self) -> Option<ObjectId> {
        Self::owner(self.state.load(Ordering::Acquire))
    }

    // Registration changes are serialized under the registry write lock.
    pub(super) fn activate(&self, id: ObjectId) {
        self.state.fetch_or(u64::from(id.0) << 32, Ordering::AcqRel);
    }

    pub(super) fn retire(&self) -> bool {
        self.state.fetch_and(Self::COUNT, Ordering::AcqRel) & Self::COUNT == 0
    }

    pub(super) fn available(&self, shard: &ObjectShard) -> bool {
        Self::can_claim(self.state.load(Ordering::Acquire), shard)
    }

    pub(super) fn remaining(&self, shard: &ObjectShard) -> usize {
        let state = self.state.load(Ordering::Acquire);
        if !Self::can_claim(state, shard) {
            return 0;
        }
        shard.spec.concurrency.min(Self::COUNT as usize) - (state & Self::COUNT) as usize
    }

    // Before parking a seed off-queue, publish its mask to a racing release.
    // Either we see its freed slot here or its fetch_sub acquires our mask.
    pub(super) fn should_requeue(&self, shard: &ObjectShard) -> bool {
        Self::can_claim(self.state.fetch_add(0, Ordering::AcqRel), shard)
    }

    fn can_claim(state: u64, shard: &ObjectShard) -> bool {
        let count = state & Self::COUNT;
        Self::owner(state) == Some(shard.id)
            && count < Self::COUNT
            && count < shard.spec.concurrency as u64
    }

    fn acquire(&self, shard: &ObjectShard) -> bool {
        self.state
            .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                Self::can_claim(state, shard).then(|| state + 1)
            })
            .is_ok()
    }

    fn release(&self, scheduler: &IoScheduler) -> Option<ObjectId> {
        let previous = self.state.fetch_sub(1, Ordering::AcqRel);
        if previous == 1 {
            // Last read with no active registration. A concurrent registration
            // may already have reused or replaced this entry under the lock.
            let mut registry = scheduler.registry.write();
            if registry
                .by_identity
                .get(&self.identity)
                .is_some_and(|slots| {
                    std::ptr::eq(slots.as_ref(), self) && self.state.load(Ordering::Acquire) == 0
                })
            {
                registry.by_identity.remove(&self.identity);
            }
        }
        Self::owner(previous)
    }
}

/// The optional memory grant is acquired before the scheduler counters. A
/// failed admission returns it to the caller for rollback outside demand locks.
#[must_use]
pub(super) struct ReadCharge {
    pub(super) bytes: usize,
    pub(super) _permit: Option<SegmentPermit>,
}

/// Owned by exactly one live group or retired read. No reference back to the
/// scheduler, shard, session, or consumers is required.
#[must_use]
pub(super) struct ReadReservation {
    slots: Arc<ReadSlots>,
    charge: ReadCharge,
    // Count active logical keys, not subscribers. Only the transition to
    // or from zero affects the scheduler's estimate of useful work.
    live_members: usize,
}

impl ReadReservation {
    pub(super) fn commit(&mut self, live_members: usize) {
        debug_assert!(live_members > 0, "dispatch requires a live seed");
        self.live_members = live_members;
    }

    pub(super) fn join(&mut self, scheduler: &IoScheduler) {
        if self.live_members == 0 {
            scheduler.orphaned_reads.0.fetch_sub(1, Ordering::Release);
        }
        self.live_members += 1;
    }

    pub(super) fn withdraw(&mut self, scheduler: &IoScheduler) -> bool {
        if self.live_members == 1 {
            self.abandon(scheduler);
            true
        } else {
            self.live_members -= 1;
            false
        }
    }

    pub(super) fn is_live(&self) -> bool {
        self.live_members != 0
    }

    pub(super) fn abandon(&mut self, scheduler: &IoScheduler) {
        if self.live_members != 0 {
            self.live_members = 0;
            scheduler.orphaned_reads.0.fetch_add(1, Ordering::Release);
        }
    }

    pub(super) fn release(self, scheduler: &IoScheduler) -> Option<ObjectId> {
        scheduler
            .in_flight_bytes
            .0
            .fetch_sub(self.charge.bytes, Ordering::AcqRel);
        scheduler.in_flight_reads.0.fetch_sub(1, Ordering::AcqRel);
        if self.live_members == 0 {
            scheduler.orphaned_reads.0.fetch_sub(1, Ordering::Release);
        }
        self.slots.release(scheduler)
    }
}

impl IoScheduler {
    // Shard locks protect demand, but other sub-shards can consume either limit while
    // we form the read. Claim the object last so a provisional object slot never
    // suppresses a sibling's requeue without a corresponding completion.
    pub(super) fn try_admit_read(
        &self,
        shard: &ObjectShard,
        charge: ReadCharge,
        can_borrow_bytes: bool,
    ) -> Result<ReadReservation, ReadCharge> {
        let bytes = charge.bytes;
        let reads = &self.in_flight_reads.0;
        let previous = if self.limits.concurrency == usize::MAX {
            reads.fetch_add(1, Ordering::AcqRel)
        } else {
            match reads.try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < self.limits.concurrency).then(|| n + 1)
            }) {
                Ok(previous) => previous,
                Err(_) => return Err(charge),
            }
        };
        let limit = self.limits.in_flight_bytes;
        let in_flight = &self.in_flight_bytes.0;
        if limit == 0 || can_borrow_bytes {
            in_flight.fetch_add(bytes, Ordering::AcqRel);
        } else if in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                let total = used.checked_add(bytes)?;
                (total <= limit || (previous == 0 && used == 0)).then_some(total)
            })
            .is_err()
        {
            reads.fetch_sub(1, Ordering::AcqRel);
            return Err(charge);
        }

        if shard.slots.acquire(shard) {
            return Ok(ReadReservation {
                slots: Arc::clone(&shard.slots),
                charge,
                live_members: 1,
            });
        }
        in_flight.fetch_sub(bytes, Ordering::AcqRel);
        reads.fetch_sub(1, Ordering::AcqRel);
        Err(charge)
    }
}
