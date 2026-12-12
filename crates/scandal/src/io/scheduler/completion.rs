//! Physical read completion (`IoScheduler::complete`), Detach-on-Retain slicing, and scope cleanup.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{SharedVortexResult, vortex_err};

use crate::budget::DetachPolicy;
use crate::io::object::ObjectId;
use crate::io::scope::ScopeId;
use crate::io::session::CompletionSink;
use crate::io::types::{
    ByteRead, Completion, MemoryPlacement, PhysicalReadId, Priority, ReadResult,
};

mod delivery;
mod retention;
#[cfg(test)]
mod tests;

use self::delivery::Deliveries;
use self::retention::Interest;
use super::demand::{DeferredCacheDrops, Demand, DemandKey, EntryState, FetchWaiter};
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
            .any(|key| entries.get(key).is_some_and(|entry| entry.has_consumers()))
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
        let (group, interest) = {
            let mut demand = stripe.demand.lock();
            let Some(group) = demand.in_flight.remove(&read_seq) else {
                if demand.retired {
                    drop(demand);
                    self.complete_retired(id);
                }
                return;
            };
            demand.in_flight_count = demand.in_flight_count.saturating_sub(1);
            let interest = result.as_ref().ok().and_then(|read| {
                Interest::snapshot(
                    &group,
                    &demand,
                    len,
                    read.object_len.or_else(|| shard.object_len()),
                )
            });
            (group, interest)
        };

        // A synchronous budget callback may unregister, withdraw, or join.
        // Keep every member visible as InFlight until we take the sinks below.
        let owner = group.reservation.release(self);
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
                self.wake_after_release(owner, Some(&shard));
                return;
            }
            if let Ok(read) = &result
                && let Some(object_len) = read.object_len
            {
                shard.set_object_len(object_len);
            }

            let had_cache = demand.has_host_cache();
            for (index, key) in group.members.into_iter().enumerate() {
                let Some(mut entry) = demand.entries.remove(&key) else {
                    continue;
                };
                if let Some(cache) = &mut retention {
                    cache.observe(&entry);
                }
                let fetches = std::mem::take(&mut entry.fetches);
                if !fetches.is_empty() {
                    entry
                        .retainers
                        .retain(|r| !fetches.iter().any(|fetch| fetch.scope_id == r.scope));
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
        }
        drop(retention);
        self.wake_after_release(owner, Some(&shard));
        deliveries.finish(group.physical_read, result);
    }

    pub(crate) fn drop_scope(&self, scope_id: ScopeId, objects: &[ObjectId]) {
        let mut withdrawn = Vec::new();
        let mut released = false;
        let mut orphaned = false;
        {
            for &obj_id in objects {
                let Some(shard) = self.shard(obj_id) else {
                    continue;
                };
                for (index, sub) in shard.sub_shards.iter().enumerate() {
                    let mut deferred = DeferredCacheDrops::default();
                    let mut demand = sub.demand.lock();
                    let had_cache = demand.has_host_cache();
                    let keys: Vec<DemandKey> = demand.entries.keys().copied().collect();
                    let mut dropped_held_bytes = 0usize;
                    for key in keys {
                        let (changed, freed_host, lost_consumers) = Self::release_scope_on_entry(
                            &mut demand,
                            key,
                            scope_id,
                            &mut withdrawn,
                            &mut deferred,
                        );
                        orphaned |= lost_consumers;
                        released |= changed;
                        if freed_host > 0 {
                            dropped_held_bytes = dropped_held_bytes.saturating_add(freed_host);
                        }
                    }
                    if dropped_held_bytes > 0 {
                        self.held_host_bytes
                            .0
                            .fetch_sub(dropped_held_bytes, Ordering::Relaxed);
                    }
                    let mut dropped_slab_bytes = 0usize;
                    // Rotate once to preserve lookup order and move out expired slabs.
                    for _ in 0..demand.gap_slabs.len() {
                        let Some(mut slab) = demand.gap_slabs.pop_front() else {
                            break;
                        };
                        slab.scopes.retain(|s| *s != scope_id);
                        if slab.scopes.is_empty() {
                            dropped_slab_bytes =
                                dropped_slab_bytes.saturating_add(slab.buffer.len());
                            deferred.slab(slab);
                        } else {
                            demand.gap_slabs.push_back(slab);
                        }
                    }
                    if dropped_slab_bytes > 0 {
                        self.gap_slab_bytes
                            .0
                            .fetch_sub(dropped_slab_bytes, Ordering::Relaxed);
                        released = true;
                    }
                    self.cache_transition(&shard, index, had_cache, demand.has_host_cache());
                    drop(demand);
                    drop(deferred);
                }
            }
        }
        if orphaned {
            self.notify_orphaned();
        } else if released && self.may_have_waiting_demand(0) {
            let _ = self.driver_queue.notify_all();
        }
        Self::cancel_withdrawn(scope_id, withdrawn);
    }

    /// The demand lock transfers each sink to exactly one of completion,
    /// object retirement or withdrawal. Wakers may reenter the scheduler.
    pub(super) fn cancel_withdrawn(scope_id: ScopeId, withdrawn: Vec<FetchWaiter>) {
        if withdrawn.is_empty() {
            return;
        }
        let mut inboxes = FxHashMap::default();
        let error = Err(Arc::new(vortex_err!("I/O fetch cancelled by {scope_id:?}")));
        for fetch in withdrawn {
            match fetch.sink {
                CompletionSink::Batch { batch, slot } => batch.complete_slot(slot, error.clone()),
                CompletionSink::Inbox(inbox) => {
                    let (_, completions) = inboxes
                        .entry(fetch.session_id)
                        .or_insert_with(|| (inbox, Vec::new()));
                    completions.push(Completion {
                        request_id: fetch.request_id,
                        result: error.clone(),
                    });
                }
            }
        }
        for (inbox, mut completions) in inboxes.into_values() {
            inbox.deliver_batch(&mut completions);
        }
    }

    /// Releases `scope_id` from `key`, returning `(changed, freed_host_held_bytes, orphaned_read)`.
    pub(super) fn release_scope_on_entry(
        demand: &mut Demand,
        key: DemandKey,
        scope_id: ScopeId,
        withdrawn: &mut Vec<FetchWaiter>,
        deferred: &mut DeferredCacheDrops,
    ) -> (bool, usize, bool) {
        let mut orphaned = false;
        let mut changed = false;
        let mut freed_host_held = 0usize;
        let should_remove = if let Some(entry) = demand.entries.get_mut(&key) {
            let was_used = entry.has_consumers();
            entry.retainers.retain(|r| r.scope != scope_id);
            entry.shared_scopes.retain(|s| *s != scope_id);
            let mut index = 0;
            while index < entry.fetches.len() {
                if entry.fetches[index].scope_id == scope_id {
                    withdrawn.push(entry.fetches.swap_remove(index));
                } else {
                    index += 1;
                }
            }

            let unused = !entry.has_consumers();
            match &mut entry.state {
                EntryState::Held { buffer, .. } => {
                    if unused {
                        changed = true;
                        if key.1 == MemoryPlacement::Host {
                            demand.held_host_count -= 1;
                            freed_host_held = buffer.len();
                        }
                    }
                    unused
                }
                EntryState::Wanted { seed_key } => {
                    // Only downgrade a live seed. A previously declined hint
                    // stays passive until a new subscriber requests it.
                    if let Some((priority, sequence)) = *seed_key {
                        let live = entry.live_priority();
                        if live != Some(priority) {
                            changed = true;
                            entry.state = EntryState::Wanted {
                                seed_key: live.map(|next| {
                                    demand.seeds[next as usize].push_back((sequence, key));
                                    (next, sequence)
                                }),
                            };
                        }
                    }
                    unused
                }
                EntryState::InFlight { .. } => {
                    orphaned = was_used && unused;
                    false
                }
            }
        } else {
            false
        };

        if should_remove {
            demand.remove_wanted(key);
            deferred.entry(demand.entries.remove(&key));
        }
        (changed, freed_host_held, orphaned)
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
