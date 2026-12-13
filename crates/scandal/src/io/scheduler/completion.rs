//! Physical read completion (`IoScheduler::complete`), Detach-on-Retain slicing, and scope cleanup.

use crate::sync::Callbacks;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use smallvec::{SmallVec, smallvec};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{SharedVortexResult, vortex_err};

use crate::budget::DetachPolicy;
use crate::io::object::ObjectId;
use crate::io::scope::ScopeId;
use crate::io::types::{ByteRead, PhysicalReadId, Priority, ReadResult};

mod delivery;
mod retention;
#[cfg(test)]
mod tests;

use self::delivery::Deliveries;
use self::retention::Interest;
use super::Settlement;
use super::demand::{Demand, DemandKey, EntryState};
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
        let mut demand = shard.sub_shards[index].demand.lock();
        let Demand {
            entries,
            in_flight,
            retired,
            ..
        } = &mut *demand;
        let Some(group) = in_flight.get_mut(&seq) else {
            return *retired;
        };
        if group
            .members
            .iter()
            .any(|key| entries.get(key).is_some_and(|entry| entry.needs_flight()))
        {
            return false;
        }
        for key in group.members.drain(..) {
            entries.remove(&key);
        }
        true
    }

    // Removal is the exactly-once boundary, including a duplicate completion
    // after a cancellation acknowledgement. Never wake a driver under this lock.
    fn complete_retired(&self, id: PhysicalReadId, result: SharedVortexResult<ReadResult>) {
        let reservation = self.retired_reads.lock().remove(&id);
        let _ack = reservation.map(|r| r.acknowledge(self, None));
        let _ = Callbacks::invoke(|| drop(result));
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
        if self.may_have_waiting_demand(1) {
            self.notify_driver();
        }
    }

    /// Completes an in-flight [`PhysicalReadId`], slicing member ranges with **Detach-on-Retain**
    /// (`slice_len * 4 < parent_len`, `R4`, `S9`) when retaining into `EntryState::Held` and
    /// delivering completions in batched per-session calls (`R12`, `S2`).
    pub fn complete(&self, id: PhysicalReadId, result: SharedVortexResult<ReadResult>) {
        let object_id = id.object();
        let read_seq = id.read_seq();
        let sub_idx = (read_seq as usize) & (super::NUM_SUB_SHARDS - 1);

        // Keep `has_pending_io()` true across slicing + completion delivery so no concurrent
        // worker observes `in_flight_reads == 0` before its batch/inbox waiter has been woken.
        let _callbacks = Callbacks::enter();
        let _activity = self.activity();

        let Some(shard) = self.shard(object_id) else {
            self.complete_retired(id, result);
            return;
        };

        let stripe = &shard.sub_shards[sub_idx];
        // Measuring a device buffer invokes host code.
        let measured = result
            .as_ref()
            .map_or(Some(0), |read| Callbacks::invoke(|| read.bytes.len()));
        let len = measured.unwrap_or_default();
        let device_result = result.as_ref().ok().map(|read| read.bytes.is_on_device());
        let (group, interest, conflict, invalid) = {
            let mut demand = stripe.demand.lock();
            let Some(group) = demand.in_flight.remove(&read_seq) else {
                drop(demand);
                self.complete_retired(id, result);
                return;
            };
            let mismatch = device_result == Some(group.placement.is_host());
            // An invalid response cannot establish a file extent.
            let supplied = result.as_ref().ok().and_then(|r| r.object_len);
            let valid = |extent| group.physical_read.accepts(len, extent);
            let mut conflict = match &result {
                Ok(read) => read.check_extent(shard.object_len()).is_err(),
                Err(error) => ReadResult::conflicts(error),
            };
            let invalid = if measured.is_none() {
                Some(vortex_err!("device measurement failed"))
            } else if mismatch {
                Some(vortex_err!(
                    "host returned a buffer on the wrong memory placement"
                ))
            } else if !valid(supplied) {
                Some(vortex_err!("invalid response extent for {:?}", object_id))
            } else if supplied.is_some_and(|size| !shard.accept_length(size)) {
                conflict = true;
                Some(vortex_err!(
                    "conflicting length for registered object {:?}",
                    object_id
                ))
            } else {
                None
            };
            let extent = shard.object_len();
            let invalid = invalid.or_else(|| {
                (!valid(extent)).then(|| vortex_err!("invalid response extent for {:?}", object_id))
            });
            let interest = result.as_ref().ok().and_then(|_| {
                // A short range can fail a required member. No cache transaction
                // may refund the grant before settlement of such failures.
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
                Interest::snapshot(&group, &demand, len, extent)
            });
            (group, interest, conflict, invalid)
        };
        let mut ack = group.reservation.acknowledge(self, Some(&shard));
        // A rejected payload can re-enter the driver from its destructor.
        // Keep it until the failed sinks and siblings have been retired.
        let mut rejected = None;
        let mut result = match (result, invalid) {
            (Ok(read), Some(error)) => {
                rejected = Some(read);
                Err(Arc::new(error))
            }
            (result, _) => result,
        };
        let publication = result.as_mut().ok().and_then(|read| ack.publish_host(read));
        let mut retention = match (interest, &result) {
            (Some(interest), Ok(read)) => Some(interest.acquire(
                self,
                group.physical_read,
                &group.members,
                &read.bytes,
                publication.is_some(),
            )),
            _ => None,
        };
        let mut deliveries = Deliveries::new(self);
        let mut superseded = super::demand::DeferredCacheDrops::default();
        {
            let mut demand = self.retained.edit(
                &shard,
                sub_idx,
                stripe.demand.lock(),
                &mut superseded,
                self.budget(),
            );
            if demand.retired {
                drop(demand);
                drop(retention);
                let _ = Callbacks::invoke(|| drop((rejected, result)));
                return;
            }

            // Recheck the complete set after unlocked cache admission.
            // Publishing even a compatible sibling can pin the full slab
            // while the same batch waits for a stronger late subscriber.
            let retry = publication.is_some()
                && result.as_ref().is_ok_and(|read| {
                    Deliveries::needs_aligned_read(
                        &demand,
                        group.physical_read,
                        &group.members,
                        read,
                    )
                });
            for (index, key) in group.members.into_iter().enumerate() {
                let Some(mut entry) = demand.entries.remove(&key) else {
                    continue;
                };
                // A failure in extra bytes must not fail required work.
                // Keep the original sinks and acquire fresh credit through
                // ordinary dispatch. Without a range index entry this seed
                // must run alone, so its next result is terminal.
                let reopen = if retry {
                    let Some(priority) = entry.live_priority().filter(|p| *p != Priority::Prefetch)
                    else {
                        deliveries.decline(entry.fetches);
                        continue;
                    };
                    Some(priority)
                } else if !conflict
                    && (group.speculative_span
                        || (publication.is_some()
                            && group.physical_read.len() > key.0.len()
                            && self.budget().is_some_and(|b| b.accountant().is_some())))
                {
                    deliveries.isolate_required(
                        group.physical_read,
                        group.speculative_span,
                        result.is_ok().then_some(len),
                        key,
                        &mut entry,
                    )
                } else {
                    None
                };
                if let Some(priority) = reopen {
                    let previous = entry.reopen(Some(demand.seeds.insert(key, priority)));
                    debug_assert!(matches!(previous, EntryState::InFlight));
                    demand.entries.insert(key, entry);
                    continue;
                }
                if let Some(cache) = &mut retention {
                    entry.commit_retention();
                    cache.observe(key.0, &entry);
                }
                let fetches = std::mem::take(&mut entry.fetches);
                if !fetches.is_empty() {
                    entry
                        .retainers
                        .retain(|r| !fetches.iter().any(|fetch| r.consumed_by(fetch.scope_id)));
                }
                let held = retention
                    .as_mut()
                    .is_some_and(|cache| cache.publish_member(index, &mut entry, &mut ack));
                if !fetches.is_empty() {
                    deliveries.push(key.0, &entry, fetches);
                }
                if held {
                    if key.1.is_host()
                        && let EntryState::Held { buffer, .. } = &entry.state
                    {
                        demand.retained += buffer.len();
                    }
                    demand.entries.insert(key, entry);
                }
            }
            if !retry && let Some(cache) = &mut retention {
                cache.publish_slab(self, &mut demand, &mut superseded);
            }

            self.reconcile(&shard, sub_idx, &demand);
        }
        // No provisional cache grant may compete with required fan-out.
        drop(retention);
        drop(superseded);
        let settlement = deliveries.settle(self, group.physical_read, len, result);
        let _ = Callbacks::invoke(|| drop(rejected));
        drop(ack);
        // A synchronous wake can immediately consume the final alias.
        // Bridge the transition with runnable interest, so no producer
        // copy survives into the consumer's wake.
        let _handoff = publication
            .as_ref()
            .and_then(|_| self.budget()?.consumer_turn());
        drop(publication);
        settlement.notify(Some(self));
    }

    pub(in crate::io) fn drop_scope(
        &self,
        scope_id: ScopeId,
        objects: impl IntoIterator<Item = ObjectId>,
        exact: Option<DemandKey>,
        settlement: &mut Settlement,
    ) {
        for obj_id in objects {
            let Some(shard) = self.shard(obj_id) else {
                continue;
            };
            let stripes = match exact {
                Some((read, _)) => {
                    let index = shard.sub_shard_for_read(read);
                    index..index + 1
                }
                None => 0..shard.sub_shards.len(),
            };
            for index in stripes {
                let sub = &shard.sub_shards[index];
                let mut demand = self.retained.edit(
                    &shard,
                    index,
                    sub.demand.lock(),
                    &mut settlement.deferred,
                    self.budget(),
                );

                let keys: SmallVec<[DemandKey; 1]> = match exact {
                    Some(key) => smallvec![key],
                    None => demand.entries.keys().copied().collect(),
                };
                for key in keys {
                    let (changed, lost_consumers) =
                        Self::withdraw(&mut demand, key, &mut settlement.deferred, |entry| {
                            entry.remove_scope(scope_id, &mut settlement.cancelled)
                        });
                    settlement.orphaned |= lost_consumers;
                    settlement.driver_changed |= changed;
                }
                self.reconcile(&shard, index, &demand);
                settlement.driver_changed |=
                    self.withdraw_slabs(&mut demand, scope_id, None, &mut settlement.deferred);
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
        Callbacks::invoke(|| {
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
                    .try_reserve_cached_external(bytes.len())
                    .ok_or_else(|| Arc::new(vortex_err!("optional alignment declined")))?,
            )
        } else if retain
            && budget.accountant().is_none()
            && DetachPolicy::should_detach(bytes.len(), host.len())
        {
            budget.try_reserve_cached_external(bytes.len())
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
                    offset: phys_off, ..
                },
                ByteRead::Range {
                    offset: mem_off,
                    len: mem_len,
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
            (ByteRead::Suffix { .. }, ByteRead::Suffix { len }) => {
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
            return Callbacks::invoke(|| parent.slice(range))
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
            // Preserve the natural view first. The live waiters decide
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
        let buffer = if range.len() < parent_len {
            ByteBuffer::copy_from_aligned(&host.as_slice()[range], alignment)
        } else {
            DetachPolicy::slice_host(host, range, alignment, false)
        };
        Ok(BufferHandle::new_host(buffer))
    }
}
