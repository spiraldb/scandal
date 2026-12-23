//! Physical read ownership survives replacement of a storage object's registration.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::budget::segment_budget::{PublicationGuard, guard_host, import_host};
use crate::budget::{ActiveBytesPermit, ResidentBytesPermit};
use crate::io::object::{ObjectId, ObjectIdentity};
use crate::io::types::PhysicalReadResult;
use crate::sync::WaitQueue;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};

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
pub(super) struct TransferCharge {
    pub(super) bytes: usize,
    pub(super) permit: Option<ActiveBytesPermit>,
}

/// Owned by exactly one live group or retired read. No reference back to the
/// scheduler, shard, session, or consumers is required.
#[must_use]
pub(super) struct PhysicalReadReservation {
    slots: Arc<ReadSlots>,
    charge: TransferCharge,
    non_inline: bool,
}

/// Once removed from the in-flight table the reservation is owned by
/// the acknowledgement, including while destructors and wakes can unwind.
pub(super) struct ReadReleaseGuard<'a> {
    device_wake: Option<WaitQueue>,
    scheduler: &'a IoScheduler,
    live: Option<&'a Arc<ObjectShard>>,
    slots: Arc<ReadSlots>,
    charge: TransferCharge,
    non_inline: bool,
}

impl PhysicalReadReservation {
    pub(super) fn acknowledge<'a>(
        self,
        scheduler: &'a IoScheduler,
        live: Option<&'a Arc<ObjectShard>>,
    ) -> ReadReleaseGuard<'a> {
        ReadReleaseGuard {
            device_wake: None,
            scheduler,
            live,
            slots: self.slots,
            charge: self.charge,
            non_inline: self.non_inline,
        }
    }
}

impl ReadReleaseGuard<'_> {
    /// A device cache keeps the original transfer grant. The queue
    /// notification is delayed until acknowledgement leaves the lock.
    pub(super) fn retain_device(&mut self, slot: &mut Option<ResidentBytesPermit>) -> bool {
        let Some(transfer) = self.charge.permit.as_mut() else {
            return self.scheduler.budget().is_none();
        };
        let Some((permit, wake)) = transfer.retain_device() else {
            return false;
        };
        self.device_wake = Some(wake);
        *slot = Some(permit);
        true
    }

    pub(super) fn publish_host(
        &mut self,
        read: &mut PhysicalReadResult,
        alignment: Alignment,
        retired: &mut Option<PhysicalReadResult>,
    ) -> Option<PublicationGuard> {
        let bytes = read.bytes.as_host_opt()?;
        if let Some(permit) = self.charge.permit.take_if(|_| !bytes.is_empty()) {
            let raw =
                std::mem::replace(&mut read.bytes, BufferHandle::new_host(ByteBuffer::empty()))
                    .unwrap_host();
            let (owned, foreign) = import_host(raw, alignment);
            *retired = foreign.map(|bytes| {
                PhysicalReadResult::new(BufferHandle::new_host(bytes), read.object_len_bytes)
            });
            let (buffer, pin) = permit.publish(owned);
            read.bytes = BufferHandle::new_host(buffer);
            Some(pin)
        } else {
            read.bytes = BufferHandle::new_host(guard_host(bytes.clone()));
            None
        }
    }
}

impl Drop for ReadReleaseGuard<'_> {
    fn drop(&mut self) {
        self.scheduler
            .in_flight_bytes
            .0
            .fetch_sub(self.charge.bytes, Ordering::AcqRel);
        self.scheduler
            .in_flight_reads
            .0
            .fetch_sub(1, Ordering::AcqRel);
        if self.non_inline {
            self.scheduler.sub_non_inline_in_flight();
        }
        let owner = self.slots.release(self.scheduler);
        self.scheduler.wake_after_release(owner, self.live);
        drop(self.charge.permit.take());
        if let Some(queue) = self.device_wake.take() {
            let _ = queue.notify_all();
        }
    }
}

/// Additional bytes carried by an already admitted transport. Keep this
/// guard until the larger operation stops, including on cancellation.
/// The original acknowledgement continues to own the slot and base bytes.
#[must_use]
pub struct ExtraReadBytesPermit<'a> {
    scheduler: &'a IoScheduler,
    extra_bytes: usize,
}

impl Drop for ExtraReadBytesPermit<'_> {
    fn drop(&mut self) {
        let old = self
            .scheduler
            .in_flight_bytes
            .0
            .fetch_sub(self.extra_bytes, Ordering::AcqRel);
        debug_assert!(old >= self.extra_bytes);
        self.scheduler.notify_driver();
    }
}

impl IoScheduler {
    /// Admit an optional increase in transfer size. The caller separately
    /// owns storage for the larger response. Expansion cannot borrow
    /// past the window or consume another concurrency slot.
    pub fn try_expand_read(&self, extra_bytes: usize) -> Option<ExtraReadBytesPermit<'_>> {
        if extra_bytes == 0 || !self.reserve_window(extra_bytes, false) {
            return None;
        }
        Some(ExtraReadBytesPermit {
            scheduler: self,
            extra_bytes,
        })
    }

    fn reserve_window(&self, bytes: usize, allow_oversize: bool) -> bool {
        let limit = self.limits.in_flight_bytes;
        let in_flight = &self.in_flight_bytes.0;
        if limit == 0 {
            in_flight.fetch_add(bytes, Ordering::AcqRel);
            return true;
        }
        in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                let total = used.checked_add(bytes)?;
                (total <= limit || (allow_oversize && used == 0)).then_some(total)
            })
            .is_ok()
    }
}

impl IoScheduler {
    // Shard locks protect demand, but other sub-shards can consume either limit while
    // we form the read. Claim the object last so a provisional object slot never
    // suppresses a sibling's requeue without a corresponding completion.
    pub(super) fn try_admit_read(
        &self,
        shard: &ObjectShard,
        charge: TransferCharge,
        can_borrow_bytes: bool,
        inline: bool,
    ) -> Result<PhysicalReadReservation, TransferCharge> {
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
        let in_flight = &self.in_flight_bytes.0;
        if can_borrow_bytes {
            in_flight.fetch_add(bytes, Ordering::AcqRel);
        } else if !self.reserve_window(bytes, previous == 0) {
            reads.fetch_sub(1, Ordering::AcqRel);
            return Err(charge);
        }

        if shard.slots.acquire(shard) {
            if !inline {
                self.add_non_inline_in_flight();
            }
            return Ok(PhysicalReadReservation {
                slots: Arc::clone(&shard.slots),
                charge,
                non_inline: !inline,
            });
        }
        in_flight.fetch_sub(bytes, Ordering::AcqRel);
        reads.fetch_sub(1, Ordering::AcqRel);
        Err(charge)
    }
}
