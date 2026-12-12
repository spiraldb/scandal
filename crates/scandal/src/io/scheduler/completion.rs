//! Physical read completion (`IoScheduler::complete`), Detach-on-Retain slicing, and scope cleanup.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::Alignment;
use vortex_error::{SharedVortexResult, vortex_err};

use crate::budget::DetachPolicy;
use crate::io::object::ObjectId;
use crate::io::scope::ScopeId;
use crate::io::session::{CompletionSink, SessionId};
use crate::io::types::{
    ByteRead, Completion, MemoryPlacement, PhysicalReadId, Priority, ReadResult,
};

use super::demand::{
    BatchDeliveries, CoalescedSlab, DeferredCacheDrops, Demand, DemandKey, EntryState, FetchWaiter,
    SessionDeliveries,
};
use super::{IoScheduler, ObjectShard};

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

        let mut per_session_deliveries: SessionDeliveries = SmallVec::new();
        let mut per_batch_deliveries: BatchDeliveries = SmallVec::new();
        let owner;

        {
            let mut demand = shard.sub_shards[sub_idx].demand.lock();
            let Some(group) = demand.in_flight.remove(&read_seq) else {
                if demand.retired {
                    drop(demand);
                    self.complete_retired(id);
                }
                return;
            };

            demand.in_flight_count = demand.in_flight_count.saturating_sub(1);
            // Keep entries in flight so new subscribers can still join. Release
            // before attempting to cache slices, since they may need these bytes.
            // A budget waker can synchronously retire the shard while unlocked.
            drop(demand);
            owner = group.reservation.release(self);
            let mut demand = shard.sub_shards[sub_idx].demand.lock();
            if demand.retired {
                drop(demand);
                self.wake_after_release(owner, Some(&shard));
                return;
            }

            if let Ok(read_ok) = &result
                && let Some(discovered_len) = read_ok.object_len
            {
                shard.set_object_len(discovered_len);
            }

            let parent_len = match &result {
                Ok(r) => r.bytes.len(),
                Err(_) => 0,
            };
            // Only copy-detach retained slices when total retained bytes across this `PhysicalRead`
            // are sparse relative to `parent_len` (`S9`: a 4 KiB retained slice never pins a 14 MiB
            // buffer), while dense coalesced `Prefetch` waves slice zero-copy without memcpying!
            let total_retained_bytes: usize = group
                .members
                .iter()
                .filter_map(|k| {
                    let entry = demand.entries.get(k)?;
                    let retained = !entry.shared_scopes.is_empty()
                        || entry
                            .retainers
                            .iter()
                            .any(|s| !entry.fetches.iter().any(|fw| fw.scope_id == *s));
                    retained.then_some(k.0.len())
                })
                .fold(0usize, usize::saturating_add);
            let detach_retained = DetachPolicy::should_detach(total_retained_bytes, parent_len);

            let member_count_hint = group.members.len();
            let mut member_useful_bytes = 0usize;
            let mut retain_as_slab = false;
            let mut slab_scopes: SmallVec<[ScopeId; 2]> = SmallVec::new();
            let mut slab_sessions: SmallVec<[SessionId; 2]> = SmallVec::new();
            for member_key in group.members {
                let (member_read, member_placement) = member_key;
                member_useful_bytes = member_useful_bytes.saturating_add(member_read.len());
                let Some(mut entry) = demand.entries.remove(&member_key) else {
                    continue;
                };
                if !entry.shared_scopes.is_empty() {
                    retain_as_slab = true;
                }
                for fw in &entry.fetches {
                    if !slab_scopes.contains(&fw.scope_id) {
                        slab_scopes.push(fw.scope_id);
                    }
                    if !slab_sessions.contains(&fw.session_id) {
                        slab_sessions.push(fw.session_id);
                    }
                }
                for &sc in &entry.retainers {
                    if !slab_scopes.contains(&sc) {
                        slab_scopes.push(sc);
                    }
                }
                for &sc in &entry.shared_scopes {
                    if !slab_scopes.contains(&sc) {
                        slab_scopes.push(sc);
                    }
                }

                // Prune any one-shot retainers that also fetched in this wave; retain in `Held` if
                // any non-fetching retainer scopes OR multi-consumer `shared_scopes` remain!
                for fw in &entry.fetches {
                    entry.retainers.retain(|s| *s != fw.scope_id);
                }
                let retain_in_held = !entry.retainers.is_empty() || !entry.shared_scopes.is_empty();

                let member_result: SharedVortexResult<BufferHandle> = match &result {
                    Ok(read_ok) => Self::slice_member(
                        &read_ok.bytes,
                        group.physical_read,
                        member_read,
                        entry.alignment,
                        parent_len,
                        retain_in_held && detach_retained,
                    ),
                    Err(err) => Err(Arc::clone(err)),
                };

                for fw in entry.fetches.drain(..) {
                    // Host slicing aligns once for the whole group. A device can
                    // reject an upgrade. Fail only the waiter that requires it.
                    let delivery = match &member_result {
                        Ok(buf) if buf.is_on_device() && !buf.is_aligned_to(fw.alignment) => {
                            Self::aligned_handle(buf.clone(), fw.alignment)
                        }
                        _ => member_result.clone(),
                    };
                    match fw.sink {
                        CompletionSink::Inbox(inbox) => {
                            if let Some((_, _, list)) = per_session_deliveries
                                .iter_mut()
                                .find(|(sid, _, _)| *sid == fw.session_id)
                            {
                                list.push(Completion {
                                    request_id: fw.request_id,
                                    result: delivery,
                                });
                            } else {
                                let mut list = Vec::with_capacity(member_count_hint);
                                list.push(Completion {
                                    request_id: fw.request_id,
                                    result: delivery,
                                });
                                per_session_deliveries.push((fw.session_id, inbox, list));
                            }
                        }
                        CompletionSink::Batch { batch, slot } => {
                            let b_addr = batch.ptr_addr();
                            if let Some((_, _, slots)) = per_batch_deliveries
                                .iter_mut()
                                .find(|(addr, _, _)| *addr == b_addr)
                            {
                                slots.push((slot, delivery));
                            } else {
                                let mut slots = Vec::with_capacity(member_count_hint);
                                slots.push((slot, delivery));
                                per_batch_deliveries.push((b_addr, batch, slots));
                            }
                        }
                    }
                }

                // Retain in `EntryState::Held` if an active `Announce`/`Prefetch` or `shared_scopes`
                // scope still wants it AND `SegmentBudget` allows caching (reclaiming older cached
                // entries on Host if needed, with Detach-on-Retain already applied!).
                // Skip when `retain_as_slab` will retain the Host buffer in `gap_slabs` below,
                // avoiding double-reserving `SegmentBudget` for the same bytes.
                let skip_held_for_slab = group.placement == MemoryPlacement::Host
                    && !slab_scopes.is_empty()
                    && retain_as_slab;
                if retain_in_held
                    && !skip_held_for_slab
                    && let Ok(detached_buf) = member_result
                {
                    let buf_len = detached_buf.len();
                    let permit = match &self.budget {
                        Some(budget) => {
                            let mut p =
                                budget.try_reserve_cached_external_for(buf_len, member_placement);
                            if p.is_none() && member_placement == MemoryPlacement::Host {
                                let (freed, freed_slabs) = demand.evict_held_host_bytes(buf_len);
                                if freed_slabs > 0 {
                                    self.gap_slab_bytes
                                        .0
                                        .fetch_sub(freed_slabs, Ordering::Relaxed);
                                }
                                let freed_held = freed.saturating_sub(freed_slabs);
                                if freed_held > 0 {
                                    self.held_host_bytes
                                        .0
                                        .fetch_sub(freed_held, Ordering::Relaxed);
                                }
                                if freed > 0 {
                                    p = budget
                                        .try_reserve_cached_external_for(buf_len, member_placement);
                                }
                            }
                            p
                        }
                        None => None,
                    };
                    if self.budget.is_none() || permit.is_some() {
                        if member_placement == MemoryPlacement::Host {
                            self.held_host_bytes.0.fetch_add(buf_len, Ordering::Relaxed);
                        }
                        entry.state = EntryState::Held {
                            buffer: detached_buf,
                            _permit: permit,
                        };
                        demand.entries.insert(member_key, entry);
                    }
                }
            }

            // Retain recently completed coalesced Host reads that bridged inter-member gaps,
            // as well as completed `ByteRead::Suffix` / scope-retained tail prefetches, so
            // follow-up waves (e.g. `Dict` codes, projected columns, or footer-adjacent
            // layouts/indexes) hit RAM in 0 syscalls instead of re-reading the same byte range!
            if let Ok(read_ok) = &result
                && group.placement == MemoryPlacement::Host
                && !slab_scopes.is_empty()
                && (read_ok.bytes.len() > member_useful_bytes
                    || retain_as_slab
                    || matches!(group.physical_read, ByteRead::Suffix { .. }))
                && let Some((offset, end)) = match group.physical_read {
                    ByteRead::Range { offset, .. } => offset
                        .checked_add(read_ok.bytes.len() as u64)
                        .map(|end| (offset, end)),
                    ByteRead::Suffix { .. } => shard.object_len().map(|obj_len| {
                        let offset = obj_len.saturating_sub(read_ok.bytes.len() as u64);
                        (offset, obj_len)
                    }),
                }
            {
                // Reclaim superseded earlier slabs owned ONLY by the same `SessionId`(s) behind
                // this sequential frontier (keeping the most recent prior slab per session so
                // double-buffered Wave N+1 completing never evicts Wave N's active slab, and
                // sibling workers sharing `Scan::io_scope` never evict each other's slabs!).
                let mut reclaimed_slab_bytes = 0usize;
                if !slab_sessions.is_empty() {
                    let mut kept_prior_for_session = false;
                    let mut idx = demand.gap_slabs.len();
                    while idx > 0 {
                        idx -= 1;
                        let same_session_behind = {
                            let s = &demand.gap_slabs[idx];
                            s.placement == group.placement
                                && s.end <= offset
                                && !s.sessions.is_empty()
                                && s.sessions.iter().all(|sid| slab_sessions.contains(sid))
                        };
                        if same_session_behind {
                            if !kept_prior_for_session {
                                kept_prior_for_session = true;
                            } else if let Some(evicted) = demand.gap_slabs.remove(idx) {
                                reclaimed_slab_bytes =
                                    reclaimed_slab_bytes.saturating_add(evicted.buffer.len());
                            }
                        }
                    }
                }
                if reclaimed_slab_bytes > 0 {
                    self.gap_slab_bytes
                        .0
                        .fetch_sub(reclaimed_slab_bytes, Ordering::Relaxed);
                }

                let slab_len = read_ok.bytes.len();
                let (can_keep, permit) = match &self.budget {
                    Some(budget) => {
                        let p =
                            budget.try_reserve_cached_external_for(slab_len, MemoryPlacement::Host);
                        (p.is_some(), p)
                    }
                    None => {
                        while demand.gap_slabs.len() >= 2 {
                            if let Some(evicted) = demand.gap_slabs.pop_front() {
                                self.gap_slab_bytes
                                    .0
                                    .fetch_sub(evicted.buffer.len(), Ordering::Relaxed);
                            }
                        }
                        (true, None)
                    }
                };
                if can_keep {
                    self.gap_slab_bytes.0.fetch_add(slab_len, Ordering::Relaxed);
                    demand.gap_slabs.push_back(CoalescedSlab {
                        placement: group.placement,
                        offset,
                        end,
                        buffer: read_ok.bytes.clone(),
                        scopes: slab_scopes,
                        sessions: slab_sessions,
                        _permit: permit,
                    });
                }
            }

            shard.update_seed_masks(
                sub_idx,
                demand.has_seeds(),
                !demand.seeds[Priority::Pioneer as usize].is_empty(),
            );
        }
        self.wake_after_release(owner, Some(&shard));

        // Deliver batched completions outside ALL shard locks!
        for (_, batch, mut slots) in per_batch_deliveries {
            batch.complete_slots(&mut slots);
        }
        for (_, inbox, mut completions) in per_session_deliveries {
            inbox.deliver_batch(&mut completions);
        }
    }

    pub(super) fn evict_held_host_across_shards(
        &self,
        current_id: ObjectId,
        current_sub_idx: usize,
        current_demand: &mut Demand,
        target_bytes: usize,
    ) -> usize {
        let (mut freed, mut freed_slabs) = current_demand.evict_held_host_bytes(target_bytes);
        if freed < target_bytes {
            'outer: for slot in self.shards.iter() {
                let guard = slot.load();
                let Some(shard) = guard.as_ref() else {
                    continue;
                };
                for (s_idx, sub) in shard.sub_shards.iter().enumerate() {
                    if shard.id == current_id && s_idx == current_sub_idx {
                        continue;
                    }
                    if let Some(mut sibling) = sub.demand.try_lock() {
                        let (f, fs) = sibling.evict_held_host_bytes(target_bytes - freed);
                        freed = freed.saturating_add(f);
                        freed_slabs = freed_slabs.saturating_add(fs);
                        if freed >= target_bytes {
                            break 'outer;
                        }
                    }
                }
            }
        }
        if freed_slabs > 0 {
            self.gap_slab_bytes
                .0
                .fetch_sub(freed_slabs, Ordering::Relaxed);
        }
        let freed_held = freed.saturating_sub(freed_slabs);
        if freed_held > 0 {
            self.held_host_bytes
                .0
                .fetch_sub(freed_held, Ordering::Relaxed);
        }
        freed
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
                for sub in &shard.sub_shards {
                    let mut deferred = DeferredCacheDrops::default();
                    let mut demand = sub.demand.lock();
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
            entry.retainers.retain(|s| *s != scope_id);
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
                            freed_host_held = buffer.len();
                        }
                    }
                    unused
                }
                EntryState::Wanted { seed_key } => {
                    if unused {
                        // Wake a driver parked behind admission so it drains the
                        // stale seed and can retire even if no new work arrives.
                        changed = seed_key.take().is_some();
                        true
                    } else {
                        false
                    }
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
            let (read_part, plc_part) = key;
            if let ByteRead::Range { offset, len, .. } = read_part {
                demand.ensure_wanted_sorted();
                if let Ok(pos) = demand
                    .wanted_ranges
                    .binary_search_by_key(&(plc_part, offset, len), |&(p, o, l, _)| (p, o, l))
                {
                    demand.wanted_ranges.remove(pos);
                }
            }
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
        parent_len: usize,
        retain_detached: bool,
    ) -> SharedVortexResult<BufferHandle> {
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
            Ok(BufferHandle::new_host(DetachPolicy::slice_host(
                host,
                range,
                alignment,
                retain_detached,
            )))
        } else {
            Ok(parent.slice(range))
        }
    }
}
