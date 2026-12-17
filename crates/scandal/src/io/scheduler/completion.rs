//! Physical read completion (`IoScheduler::complete`), Detach-on-Retain slicing, and scope cleanup.

use crate::sync::CallbackPanicGuard;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use smallvec::{SmallVec, smallvec};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{SharedVortexResult, VortexResult, vortex_err};

use crate::budget::DetachPolicy;
use crate::io::object::ObjectId;
use crate::io::scope::ScopeId;
use crate::io::types::{ByteRead, PhysicalReadId, PhysicalReadResult};

mod delivery;
mod retention;
#[cfg(test)]
mod tests;

use self::delivery::ReadFanout;
use self::retention::Interest;
use super::PendingNotifications;
use super::demand::{DemandEntryState, DemandKey, InFlightGroup, StripeDemand};
use super::{IoScheduler, ObjectShard};

/// A cached member charged by its own size must own its backing allocation.
/// A delivery paid for by the whole slab can share it until consumed.
enum SliceUse {
    Detached(BufferHandle),
    Transient,
    Retained,
    Independent,
    Shared,
}

impl InFlightGroup {
    /// Only a valid response may establish the extent. Return the same
    /// snapshot for suffix resolution, cache identity and retention.
    /// Device measurement must already have happened outside the stripe.
    fn validate_response(
        &self,
        scheduler: &IoScheduler,
        shard: &ObjectShard,
        read: &PhysicalReadResult,
        measured: Option<usize>,
    ) -> VortexResult<Option<u64>> {
        let supplied = read.object_len_bytes;
        let known = shard.object_len();
        let conflict = || {
            PhysicalReadResult::object_conflict(format!(
                "conflicting length for registered object {:?}",
                shard.id
            ))
        };
        if supplied
            .zip(known)
            .is_some_and(|(size, known)| size != known)
        {
            return Err(conflict());
        }
        let len = measured.ok_or_else(|| vortex_err!("device measurement failed"))?;
        if read.bytes.is_on_device() == self.placement.is_host() {
            return Err(vortex_err!(
                "host returned a buffer on the wrong memory placement"
            ));
        }
        if scheduler.requires_in_place(self.placement)
            && self.placement.is_host()
            && !read.aligned_host(self.physical_read)
        {
            return Err(vortex_err!("host violated the issued read alignment"));
        }
        let check = |extent| {
            if self.physical_read.accepts(len, extent) {
                Ok(extent)
            } else {
                Err(vortex_err!("invalid response extent for {:?}", shard.id))
            }
        };
        check(supplied)?;
        if supplied.is_some_and(|size| !shard.accept_length(size)) {
            return Err(conflict());
        }
        // A sibling stripe can establish a length during this response.
        check(shard.object_len())
    }
}

impl IoScheduler {
    /// Changes when a scope or object release may have left an issued read
    /// without consumers. Drivers can skip cancellation checks while unchanged.
    #[must_use]
    pub fn orphan_epoch(&self) -> u64 {
        self.orphan_epoch.0.load(Ordering::Acquire)
    }

    pub(super) fn notify_orphaned(&self) {
        self.orphan_epoch.0.fetch_add(1, Ordering::Release);
        self.notify_driver();
    }

    /// Atomically close an unused physical read to new subscribers. If true,
    /// the host may cancel the read and must still acknowledge it via
    /// [`Self::complete`]. Its physical reservation lasts until that call.
    /// A late subscriber gets a new read, never the cancellation.
    #[must_use]
    pub fn retire_if_unused(&self, id: PhysicalReadId) -> bool {
        let Some(shard) = self.shard(id.object()) else {
            return true;
        };
        let seq = id.read_seq();
        let index = (seq as usize) & (super::NUM_SUB_SHARDS - 1);
        let mut stripe_demand = shard.sub_shards[index].stripe_demand.lock();
        let StripeDemand {
            entries,
            in_flight,
            retired,
            ..
        } = &mut *stripe_demand;
        let Some(group) = in_flight.get_mut(&seq) else {
            return *retired;
        };
        if group
            .member_keys
            .iter()
            .any(|key| entries.get(key).is_some_and(|entry| entry.needs_flight()))
        {
            return false;
        }
        for key in group.member_keys.drain(..) {
            entries.remove(&key);
        }
        true
    }

    // Removal is the exactly-once boundary, including a duplicate completion
    // after a cancellation acknowledgement. Never wake a driver under this lock.
    fn complete_retired(&self, id: PhysicalReadId, result: SharedVortexResult<PhysicalReadResult>) {
        let reservation = self.retired_reads.lock().remove(&id);
        let _ack = reservation.map(|r| r.acknowledge(self, None));
        let _ = CallbackPanicGuard::invoke(|| drop(result));
    }

    // Only the current generation can have dispatchable seeds. A release
    // racing unregister can find its replacement even on the live group path.
    pub(super) fn wake_after_release(
        &self,
        owner: Option<ObjectId>,
        live: Option<&Arc<ObjectShard>>,
    ) {
        let replacement;
        let shard = match owner {
            Some(id) if live.is_some_and(|shard| shard.id == id) => live,
            Some(id) => {
                replacement = self.shard(id);
                replacement.as_ref()
            }
            None => None,
        };
        if let Some(shard) = shard
            && shard.slots.available(shard)
        {
            let mut mask = shard.seeded_mask.load(Ordering::Acquire);
            while mask != 0 {
                let index = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                self.revisit(shard, index);
            }
        }
        if self.has_live_io() || self.has_formable_io() {
            self.notify_driver();
        }
    }

    /// Completes an in-flight [`PhysicalReadId`], slicing member ranges with **Detach-on-Retain**
    /// (`slice_len * 4 < parent_len`, `R4`, `S9`) when retaining into `DemandEntryState::Held` and
    /// delivering responses in batched per-session calls (`R12`, `S2`).
    pub fn complete(&self, id: PhysicalReadId, result: SharedVortexResult<PhysicalReadResult>) {
        self.complete_measured(id, result);
    }

    pub(crate) fn complete_measured(
        &self,
        id: PhysicalReadId,
        result: SharedVortexResult<PhysicalReadResult>,
    ) -> usize {
        let object_id = id.object();
        let read_seq = id.read_seq();
        let sub_idx = (read_seq as usize) & (super::NUM_SUB_SHARDS - 1);

        // Keep `has_pending_io()` true across slicing + completion delivery so no concurrent
        // worker observes `in_flight_reads == 0` before its batch/inbox waiter has been woken.
        let _callbacks = CallbackPanicGuard::enter();
        let _formation = self.read_formation_guard();

        let Some(shard) = self.shard(object_id) else {
            self.complete_retired(id, result);
            return 0;
        };

        let stripe = &shard.sub_shards[sub_idx];
        // Measuring a device buffer invokes host code.
        let measured = result.as_ref().map_or(Some(0), |read| {
            CallbackPanicGuard::invoke(|| read.bytes.len())
        });
        let len = measured.unwrap_or_default();
        let (group, interest, invalid) = {
            let mut stripe_demand = stripe.stripe_demand.lock();
            let Some(group) = stripe_demand.in_flight.remove(&read_seq) else {
                drop(stripe_demand);
                self.complete_retired(id, result);
                return 0;
            };
            // Removing the group transfers its reservation exactly once.
            // Cache admission can call the host, so capture interest under
            // this lock and recheck subscribers at publication below.
            let (extent, invalid) = match &result {
                Ok(read) => match group.validate_response(self, &shard, read, measured) {
                    Ok(extent) => (extent, None),
                    Err(error) => (None, Some(error)),
                },
                Err(_) => (None, None),
            };
            let interest = result.as_ref().ok().and_then(|read| {
                // A short range can fail a required member. No cache transaction
                // may refund the grant before notifications of such failures.
                if invalid.is_some()
                    || (matches!(group.physical_read, ByteRead::Range { .. })
                        && len < group.physical_read.len())
                {
                    return None;
                }
                if let ByteRead::Suffix { .. } = group.physical_read {
                    let resolved = group.physical_read.resolve_suffix(extent);
                    if shard.sub_shard_for_read(resolved) != sub_idx {
                        return None;
                    }
                }
                // The same extent must govern validation, stripe and cache
                // identity even if a sibling publishes a length concurrently.
                let paid = group.placement.is_host() && self.requires_in_place(group.placement);
                Interest::snapshot(&group, &stripe_demand, len, extent, paid.then_some(read))
            });
            (group, interest, invalid)
        };
        let mut ack = group.reservation.acknowledge(self, Some(&shard));
        // A rejected or imported payload can re-enter from its destructor.
        // Keep it until the failed sinks and siblings have been retired.
        let mut retired = None;
        let mut result = match (result, invalid) {
            (Ok(read), Some(error)) => {
                retired = Some(read);
                Err(Arc::new(error))
            }
            (result, _) => result,
        };
        let conflict = result
            .as_ref()
            .is_err_and(|e| PhysicalReadResult::conflicts(e));
        let publication = result
            .as_mut()
            .ok()
            .and_then(|read| ack.publish_host(read, group.physical_read.alignment(), &mut retired));
        let mut retention = match (interest, &result) {
            (Some(interest), Ok(read)) => Some(interest.acquire(
                self,
                group.physical_read,
                &group.member_keys,
                &read.bytes,
                publication.is_some(),
            )),
            _ => None,
        };
        let mut fanout = ReadFanout::new(publication.is_some());
        let mut superseded = super::demand::DeferredCacheDrops::default();
        {
            let mut stripe_demand = self.retained_stripes.edit(
                &shard,
                sub_idx,
                stripe.stripe_demand.lock(),
                &mut superseded,
                self.budget(),
            );
            if stripe_demand.retired {
                drop(stripe_demand);
                drop(retention);
                let _ = CallbackPanicGuard::invoke(|| drop((retired, result)));
                return 0;
            }

            // Recheck the complete set after unlocked cache admission.
            // Publishing even a compatible sibling can pin the full slab
            // while the same batch waits for a stronger late subscriber.
            let retry = publication.is_some()
                && result.as_ref().is_ok_and(|read| {
                    ReadFanout::needs_reissue(
                        &stripe_demand,
                        group.physical_read,
                        &group.member_keys,
                        read,
                    )
                });
            let mut cache = retention.as_mut().filter(|_| !retry);
            for (index, &key) in group.member_keys.iter().enumerate() {
                let Some(mut entry) = stripe_demand.entries.remove(&key) else {
                    continue;
                };
                if let Some(priority) = fanout.select(
                    group.physical_read,
                    key,
                    &mut entry,
                    result.as_ref().ok().map(|read| (len, read)),
                    retry,
                    group.speculative_span && !conflict,
                ) {
                    let previous = entry.reopen(Some(stripe_demand.seeds.insert(key, priority)));
                    debug_assert!(matches!(previous, DemandEntryState::InFlight));
                    stripe_demand.entries.insert(key, entry);
                    continue;
                }
                let exact = cache.as_mut().is_some_and(|cache| {
                    entry.commit_retention();
                    if group.member_keys.len() == 1
                        && key.0 == group.physical_read
                        && cache.publish_exact(&mut entry, stripe_demand.retained, self)
                    {
                        return true;
                    }
                    cache.observe(key.0, &entry);
                    false
                });
                let subscribers = std::mem::take(&mut entry.subscribers);
                if !subscribers.is_empty() {
                    entry.retainers.retain(|r| {
                        !subscribers
                            .iter()
                            .any(|subscriber| r.consumed_by(subscriber.scope_id))
                    });
                }
                let held = exact
                    || cache
                        .as_mut()
                        .is_some_and(|cache| cache.publish_member(index, &mut entry, &mut ack));
                if !subscribers.is_empty() {
                    fanout.push(key.0, &entry, subscribers);
                }
                if held {
                    if key.1.is_host()
                        && let DemandEntryState::Held { buffer, .. } = &entry.state
                    {
                        stripe_demand.retained += buffer.len();
                    }
                    stripe_demand.entries.insert(key, entry);
                }
            }
            if let Some(cache) = cache {
                cache.publish_slab(self, &mut stripe_demand, &mut superseded);
            }

            self.reconcile(&shard, sub_idx, &mut stripe_demand);
        }
        // No provisional cache grant may compete with required fan-out.
        drop(retention);
        drop(superseded);
        let notifications = fanout.settle(self, group.physical_read, len, result);
        let _ = CallbackPanicGuard::invoke(|| drop(retired));
        drop(ack);
        // A synchronous wake can immediately consume the final alias.
        // Bridge the transition with runnable interest, so no producer
        // copy survives into the consumer's wake.
        let _handoff = publication
            .as_ref()
            .and_then(|_| self.budget()?.input_progress_guard());
        drop(publication);
        notifications.notify(Some(self));
        len
    }

    pub(in crate::io) fn drop_scope(
        &self,
        scope_id: ScopeId,
        objects: impl IntoIterator<Item = (ObjectId, u16)>,
        exact: Option<DemandKey>,
        notifications: &mut PendingNotifications,
    ) {
        for (obj_id, mut stripes) in objects {
            let Some(shard) = self.shard(obj_id) else {
                continue;
            };
            while stripes != 0 {
                let index = stripes.trailing_zeros() as usize;
                stripes &= stripes - 1;
                let sub = &shard.sub_shards[index];
                let mut stripe_demand = self.retained_stripes.edit(
                    &shard,
                    index,
                    sub.stripe_demand.lock(),
                    &mut notifications.deferred,
                    self.budget(),
                );

                if let Some(key) = exact {
                    let (changed, lost_consumers) = Self::withdraw(
                        &mut stripe_demand,
                        key,
                        &mut notifications.deferred,
                        |entry| entry.remove_scope(scope_id, &mut notifications.cancelled),
                    );
                    notifications.orphaned |= lost_consumers;
                    notifications.driver_changed |= changed;
                } else {
                    let keys: SmallVec<[DemandKey; 8]> =
                        stripe_demand.entries.keys().copied().collect();
                    for key in keys {
                        let (changed, lost_consumers) = Self::withdraw(
                            &mut stripe_demand,
                            key,
                            &mut notifications.deferred,
                            |entry| entry.remove_scope(scope_id, &mut notifications.cancelled),
                        );
                        notifications.orphaned |= lost_consumers;
                        notifications.driver_changed |= changed;
                    }
                }
                self.reconcile(&shard, index, &mut stripe_demand);
                notifications.driver_changed |= self.withdraw_slabs(
                    &mut stripe_demand,
                    scope_id,
                    None,
                    &mut notifications.deferred,
                );
            }
        }
    }

    /// Required metered reads are admitted for their final alignment.
    /// A compatible pointer needs only a stronger view, never a new grant.
    pub(super) fn aligned_handle(
        &self,
        buffer: &BufferHandle,
        alignment: Alignment,
    ) -> SharedVortexResult<BufferHandle> {
        if let Some(host) = buffer.as_host_opt() {
            if host.alignment() >= alignment {
                return Ok(buffer.clone());
            }
            if alignment.is_ptr_aligned(host.as_ptr()) {
                return Ok(BufferHandle::new_host(
                    host.clone().ensure_aligned(alignment),
                ));
            }
            if self.budget().is_some_and(|b| b.accountant().is_some()) {
                return Err(Arc::new(vortex_err!(
                    "host read does not satisfy requested alignment"
                )));
            }
            return self.delivery_slice(buffer, 0..host.len(), alignment, false);
        }
        CallbackPanicGuard::invoke(|| {
            if buffer.is_aligned_to(alignment) {
                Ok(buffer.clone())
            } else {
                buffer.clone().ensure_aligned(alignment).map_err(Arc::new)
            }
        })
        .unwrap_or_else(|| Err(Arc::new(vortex_err!("device alignment failed"))))
    }

    pub(super) fn delivery_slice(
        &self,
        parent: &BufferHandle,
        range: Range<usize>,
        alignment: Alignment,
        retain: bool,
    ) -> SharedVortexResult<BufferHandle> {
        let host = parent.as_host();
        if range.is_empty() {
            return Ok(BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                [],
                alignment,
            )));
        }
        let Some(budget) = self.budget().filter(|b| b.reserves_host_io()) else {
            return Ok(BufferHandle::new_host(DetachPolicy::slice_host(
                host, range, alignment, retain,
            )));
        };
        let bytes = &host.as_slice()[range];
        let grant = if host.alignment() < alignment || !alignment.is_ptr_aligned(bytes.as_ptr()) {
            // Only revocable views are optional under a hard ceiling.
            // An exported copy could strand a different in-flight read.
            if budget.accountant().is_some() {
                return Err(Arc::new(vortex_err!("optional alignment declined")));
            }
            Some(
                budget
                    .try_reserve_resident_bytes(bytes.len())
                    .ok_or_else(|| Arc::new(vortex_err!("optional alignment declined")))?,
            )
        } else if retain
            && budget.accountant().is_none()
            && DetachPolicy::should_detach(bytes.len(), host.len())
        {
            budget.try_reserve_resident_bytes(bytes.len())
        } else {
            None
        };
        let buffer = if let Some(permit) = grant {
            permit.attach(ByteBuffer::copy_from_aligned(bytes, alignment))
        } else {
            host.slice_ref_with_alignment(bytes, alignment)
        };
        Ok(BufferHandle::new_host(buffer))
    }

    fn slice_member(
        &self,
        parent: &BufferHandle,
        parent_len: usize,
        phys_read: ByteRead,
        member: ByteRead,
        alignment: Alignment,
        usage: SliceUse,
    ) -> SharedVortexResult<BufferHandle> {
        if let SliceUse::Detached(buffer) = usage {
            return Ok(buffer);
        }
        let range = match (phys_read, member) {
            (
                ByteRead::Range {
                    byte_offset: phys_off,
                    ..
                },
                ByteRead::Range {
                    byte_offset: mem_off,
                    len_bytes: mem_len,
                    ..
                },
            ) => {
                let rel_start = usize::try_from(mem_off.saturating_sub(phys_off)).unwrap_or(0);
                let rel_end = rel_start.saturating_add(mem_len as usize);
                if rel_end > parent_len {
                    return Err(Arc::new(vortex_err!(
                        "Short physical read: needed {}..{}, got {} bytes",
                        rel_start,
                        rel_end,
                        parent_len
                    )));
                }
                rel_start..rel_end
            }
            (ByteRead::Suffix { .. }, ByteRead::Suffix { len_bytes: len }) => {
                let req_len = (len as usize).min(parent_len);
                parent_len - req_len..parent_len
            }
            _ => {
                return Err(Arc::new(vortex_err!(
                    "Mismatched physical {:?} vs member {:?}",
                    phys_read,
                    member
                )));
            }
        };
        if parent.is_on_device() {
            if range.len() == parent_len {
                return Ok(parent.clone());
            }
            return CallbackPanicGuard::invoke(|| parent.slice(range))
                .ok_or_else(|| Arc::new(vortex_err!("device slice failed")));
        }
        if matches!(usage, SliceUse::Shared) {
            let bytes = parent.as_host();
            let sub = &bytes.as_slice()[range];
            if !alignment.is_ptr_aligned(sub.as_ptr()) {
                return Err(Arc::new(vortex_err!("retained slice needs realignment")));
            }
            return Ok(BufferHandle::new_host(
                bytes.slice_ref_with_alignment(sub, alignment),
            ));
        }
        if !matches!(usage, SliceUse::Independent) {
            // Preserve the natural view first. The live subscribers decide
            // whether a stronger alignment still warrants a copy.
            let alignment = match parent.as_host_opt() {
                Some(host)
                    if host.alignment() < alignment
                        || !alignment.is_ptr_aligned(host.as_slice()[range.clone()].as_ptr()) =>
                {
                    Alignment::new(1)
                }
                _ => alignment,
            };
            return self.delivery_slice(
                parent,
                range,
                alignment,
                matches!(usage, SliceUse::Retained),
            );
        }
        // Independent cache members have acquired a dedicated grant.
        let host = parent.as_host();
        let buffer = ByteBuffer::copy_from_aligned(&host.as_slice()[range], alignment);
        Ok(BufferHandle::new_host(buffer))
    }
}
