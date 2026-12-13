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
use crate::io::types::{ByteRead, PhysicalReadId, ReadResult};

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
        drop(result);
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
        let len = result.as_ref().map_or(0, |read| read.bytes.len());
        let device_result = result.as_ref().ok().map(|read| read.bytes.is_on_device());
        let (group, interest, conflict, short_suffix, mismatch) = {
            let mut demand = stripe.demand.lock();
            let Some(group) = demand.in_flight.remove(&read_seq) else {
                if demand.retired {
                    drop(demand);
                    self.complete_retired(id, result);
                }
                return;
            };
            let mismatch = device_result == Some(group.placement.is_host());
            let conflict = result
                .as_ref()
                .ok()
                .filter(|_| !mismatch)
                .and_then(|r| r.object_len)
                .is_some_and(|len| !shard.accept_length(len));
            let extent = shard.object_len();
            let short_suffix = matches!(group.physical_read, ByteRead::Suffix { .. })
                && extent.is_some_and(|total| {
                    (len as u64) < total.min(group.physical_read.len() as u64)
                });
            let interest = result.as_ref().ok().and_then(|_| {
                // A short range can fail a required member. No cache transaction
                // may refund the grant before settlement of such failures.
                if mismatch
                    || conflict
                    || short_suffix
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
            (group, interest, conflict, short_suffix, mismatch)
        };
        let mut ack = group.reservation.acknowledge(self, Some(&shard));
        let mut result = result.and_then(|read| {
            if mismatch && self.budget().is_some_and(|b| b.accountant().is_some()) {
                Err(Arc::new(vortex_err!(
                    "host returned a buffer on the wrong memory placement"
                )))
            } else if len > group.physical_read.len() {
                Err(Arc::new(vortex_err!(
                    "read returned more than its admitted range"
                )))
            } else if conflict {
                Err(Arc::new(vortex_err!(
                    "conflicting length for registered object {:?}",
                    object_id
                )))
            } else if short_suffix {
                Err(Arc::new(vortex_err!(
                    "short suffix for registered object {:?}",
                    object_id
                )))
            } else {
                Ok(read)
            }
        });

        // A synchronous budget callback may unregister, withdraw, or join.
        // Keep every member visible as InFlight until we take the sinks below.
        // A metered host read changes owners without releasing and buying
        // the same credit again. Even a short suffix retains the full grant.
        let publication = if let Ok(read) = &mut result
            && let Some(bytes) = read.bytes.as_host_opt()
            && !bytes.is_empty()
            && let Some(permit) = ack.charge.permit.take_if(|p| p.placement().is_host())
        {
            let (buffer, publication) = permit.publish(bytes.clone());
            read.bytes = BufferHandle::new_host(buffer);
            Some(publication)
        } else {
            None
        };
        // Device retention still has a distinct cache grant. Return the
        // device transfer permit first, preserving its existing contract.
        if !group.placement.is_host() && interest.is_some() && result.is_ok() {
            drop(ack.charge.permit.take());
        }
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
        let mut deliveries = Deliveries::default();
        {
            let mut demand = stripe.demand.lock();
            if demand.retired {
                drop(demand);
                drop(retention);
                return;
            }
            let had_cache = demand.has_host_cache();
            for (index, key) in group.members.into_iter().enumerate() {
                let Some(mut entry) = demand.entries.remove(&key) else {
                    continue;
                };
                // A failure in extra bytes must not fail required work.
                // Keep the original sinks and acquire fresh credit through
                // ordinary dispatch. Without a range index entry this seed
                // must run alone, so its next result is terminal.
                if !conflict
                    && (group.speculative_span
                        || (publication.is_some()
                            && group.physical_read.len() > key.0.len()
                            && self.budget().is_some_and(|b| b.accountant().is_some())))
                    && let Some(priority) = deliveries.isolate_required(
                        group.physical_read,
                        group.speculative_span,
                        result.is_ok().then_some(len),
                        key,
                        &mut entry,
                    )
                {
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
                    .is_some_and(|cache| cache.publish_member(self, index, key, &mut entry));
                if !fetches.is_empty() {
                    deliveries.push(key.0, &entry, fetches);
                }
                if held {
                    demand.held_host_count += usize::from(key.1.is_host());
                    demand.entries.insert(key, entry);
                }
            }
            if let Some(cache) = &mut retention {
                cache.publish_slab(self, &mut demand);
            }
            self.cache_transition(&shard, sub_idx, had_cache, demand.has_host_cache());
            self.reconcile(&shard, sub_idx, &demand);
        }
        let settlement = deliveries.settle(self, group.physical_read, result);
        drop(retention);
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
                let mut demand = sub.demand.lock();
                let had_cache = demand.has_host_cache();
                let keys: SmallVec<[DemandKey; 1]> = match exact {
                    Some(key) => smallvec![key],
                    None => demand.entries.keys().copied().collect(),
                };
                let mut dropped_held_bytes = 0usize;
                for key in keys {
                    let (changed, freed_host, lost_consumers) =
                        Self::withdraw(&mut demand, key, &mut settlement.deferred, |entry| {
                            entry.remove_scope(scope_id, &mut settlement.cancelled)
                        });
                    settlement.orphaned |= lost_consumers;
                    settlement.driver_changed |= changed;
                    if freed_host > 0 {
                        dropped_held_bytes = dropped_held_bytes.saturating_add(freed_host);
                    }
                }
                self.reconcile(&shard, index, &demand);
                if dropped_held_bytes > 0 {
                    self.held_host_bytes
                        .0
                        .fetch_sub(dropped_held_bytes, Ordering::Relaxed);
                }
                settlement.driver_changed |=
                    self.withdraw_slabs(&mut demand, scope_id, None, &mut settlement.deferred);
                self.cache_transition(&shard, index, had_cache, demand.has_host_cache());
            }
        }
    }

    pub(super) fn aligned_handle(
        &self,
        buffer: BufferHandle,
        alignment: Alignment,
    ) -> SharedVortexResult<BufferHandle> {
        if buffer.is_aligned_to(alignment) {
            Ok(buffer)
        } else if !buffer.is_on_device() {
            self.delivery_slice(&buffer, 0..buffer.len(), alignment, false)
        } else {
            buffer.ensure_aligned(alignment).map_err(Arc::new)
        }
    }

    // All cache hits and fan-out use the same copy decision. Optional
    // detachment can fall back to a funded alias. Alignment cannot.
    pub(super) fn delivery_slice(
        &self,
        parent: &BufferHandle,
        range: Range<usize>,
        alignment: Alignment,
        retain: bool,
    ) -> SharedVortexResult<BufferHandle> {
        let Some(host) = parent.as_host_opt() else {
            return Ok(parent.slice(range));
        };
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
            self.with_reclaim(bytes.len(), || budget.reserve_copy(bytes.len()).map(Some))
                .map_err(Arc::new)?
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
        phys_read: ByteRead,
        member: ByteRead,
        alignment: Alignment,
        usage: SliceUse,
    ) -> SharedVortexResult<BufferHandle> {
        let parent_len = parent.len();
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
            return self.delivery_slice(
                parent,
                range,
                alignment,
                matches!(usage, SliceUse::Retained),
            );
        }
        // Independent cache members have acquired a dedicated grant.
        if let Some(host) = parent.as_host_opt() {
            let buffer = if range.len() < parent_len {
                ByteBuffer::copy_from_aligned(&host.as_slice()[range], alignment)
            } else {
                DetachPolicy::slice_host(host, range, alignment, false)
            };
            Ok(BufferHandle::new_host(buffer))
        } else {
            Ok(parent.slice(range))
        }
    }
}
