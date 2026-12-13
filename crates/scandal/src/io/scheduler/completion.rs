//! Physical read completion (`IoScheduler::complete`), Detach-on-Retain slicing, and scope cleanup.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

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
    Transient,
    Retained,
    Independent,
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
    fn complete_retired(&self, id: PhysicalReadId) {
        let reservation = self.retired_reads.lock().remove(&id);
        if let Some(reservation) = reservation {
            let owner = reservation.release(self);
            self.wake_after_release(owner, None);
        }
    }

    // Only the current generation can have dispatchable seeds. A release
    // racing unregister can find its replacement even on the live group path.
    fn wake_after_release(&self, owner: Option<ObjectId>, live: Option<&Arc<ObjectShard>>) {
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
            let seeded = shard.seeded_mask.load(Ordering::Acquire);
            let pioneer = shard.pioneer_mask.load(Ordering::Acquire) & seeded;
            for mut mask in [pioneer, seeded & !pioneer] {
                while mask != 0 {
                    let index = mask.trailing_zeros() as usize;
                    mask &= mask - 1;
                    self.enqueue_formable(shard, index);
                }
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
        struct CompletingGuard<'a>(&'a AtomicUsize);
        impl Drop for CompletingGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        self.forming_reads.0.fetch_add(1, Ordering::AcqRel);
        let _completing = CompletingGuard(&self.forming_reads.0);

        let Some(shard) = self.shard(object_id) else {
            self.complete_retired(id);
            return;
        };

        let stripe = &shard.sub_shards[sub_idx];
        let len = result.as_ref().map_or(0, |read| read.bytes.len());
        let (group, interest, conflict, short_suffix) = {
            let mut demand = stripe.demand.lock();
            let Some(group) = demand.in_flight.remove(&read_seq) else {
                if demand.retired {
                    drop(demand);
                    self.complete_retired(id);
                }
                return;
            };
            let conflict = result
                .as_ref()
                .ok()
                .and_then(|r| r.object_len)
                .is_some_and(|len| !shard.accept_length(len));
            let extent = shard.object_len();
            let short_suffix = matches!(group.physical_read, ByteRead::Suffix { .. })
                && extent.is_some_and(|total| {
                    (len as u64) < total.min(group.physical_read.len() as u64)
                });
            let interest = result.as_ref().ok().and_then(|read| {
                // A short range can fail a required member. No cache transaction
                // may refund the grant before settlement of such failures.
                if conflict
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
                Interest::snapshot(
                    &group,
                    &demand,
                    len,
                    read.object_len.or_else(|| shard.object_len()),
                )
            });
            (group, interest, conflict, short_suffix)
        };
        let result = if conflict {
            Err(Arc::new(vortex_err!(
                "conflicting length for registered object {:?}",
                object_id
            )))
        } else if short_suffix && result.is_ok() {
            Err(Arc::new(vortex_err!(
                "short suffix for registered object {:?}",
                object_id
            )))
        } else {
            result
        };

        // A synchronous budget callback may unregister, withdraw, or join.
        // Keep every member visible as InFlight until we take the sinks below.
        // Refund for cache admission on success. On a transport failure,
        // retire the wave first so a budget wake cannot dispatch its siblings.
        let mut reservation = Some(group.reservation);
        let owner = reservation
            .take_if(|_| interest.is_some() && result.is_ok())
            .and_then(|r| r.release(self));
        let mut retention = match (interest, &result) {
            (Some(interest), Ok(read)) => {
                Some(interest.acquire(self, group.physical_read, &group.members, &read.bytes))
            }
            _ => None,
        };
        let mut deliveries = Deliveries::default();
        {
            let mut demand = stripe.demand.lock();
            if demand.retired {
                drop(demand);
                drop(retention);
                self.wake_after_release(
                    owner.or_else(|| reservation.and_then(|r| r.release(self))),
                    Some(&shard),
                );
                return;
            }
            let had_cache = demand.has_host_cache();
            let mut reissued = false;
            for (index, key) in group.members.into_iter().enumerate() {
                let Some(mut entry) = demand.entries.remove(&key) else {
                    continue;
                };
                // A failure in extra bytes must not fail required work.
                // Keep the original sinks and acquire fresh credit through
                // ordinary dispatch. Without a range index entry this seed
                // must run alone, so its next result is terminal.
                if !conflict
                    && group.speculative_span
                    && key.0 != group.physical_read
                    && let Some(priority) = deliveries.isolate_required(
                        group.physical_read,
                        result.is_ok().then_some(len),
                        key,
                        &mut entry,
                    )
                {
                    let seq = self.next_seed_seq.0.fetch_add(1, Ordering::Relaxed);
                    entry.state = EntryState::Wanted {
                        seed_key: Some((priority, seq)),
                    };
                    demand.seeds[priority as usize].push_back((seq, key));
                    demand.entries.insert(key, entry);
                    reissued = true;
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
            shard.update_seed_masks(
                sub_idx,
                demand.has_seeds(),
                !demand.seeds[Priority::Pioneer as usize].is_empty(),
            );
            // Pair publication with a racing slot release, as in dispatch.
            if reissued && shard.slots.should_requeue(&shard) {
                self.enqueue_formable(&shard, sub_idx);
            }
        }
        let settlement = deliveries.settle(group.physical_read, result);
        let owner = owner.or_else(|| reservation.and_then(|r| r.release(self)));
        drop(retention);
        settlement.notify(Some(self));
        self.wake_after_release(owner, Some(&shard));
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
        buffer: BufferHandle,
        alignment: Alignment,
    ) -> SharedVortexResult<BufferHandle> {
        if buffer.is_aligned_to(alignment) {
            Ok(buffer)
        } else {
            buffer.ensure_aligned(alignment).map_err(Arc::new)
        }
    }

    fn slice_member(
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
        if let Some(host) = parent.as_host_opt() {
            let buffer = if matches!(usage, SliceUse::Independent) && range.len() < parent_len {
                ByteBuffer::copy_from_aligned(&host.as_slice()[range], alignment)
            } else {
                DetachPolicy::slice_host(
                    host,
                    range,
                    alignment,
                    matches!(usage, SliceUse::Retained),
                )
            };
            Ok(BufferHandle::new_host(buffer))
        } else {
            Ok(parent.slice(range))
        }
    }
}
