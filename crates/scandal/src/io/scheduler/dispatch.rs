//! Physical read formation (`IoScheduler::take_reads`), budget reservation, and coalescing fallback.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_error::SharedVortexResult;

use crate::budget::SegmentBudget;
use crate::io::session::{CompletionSink, SessionId};
use crate::io::types::{
    ByteRead, CoalesceConfig, Completion, MemoryPlacement, PhysicalRead, PhysicalReadId, Priority,
};

use super::IoScheduler;
use super::demand::{BatchDeliveries, DemandEntry, EntryState, InFlightGroup, SessionDeliveries};

impl IoScheduler {
    /// Pulls up to `max` coalesced [`PhysicalRead`]s ready for execution, respecting per-object
    /// concurrency, global `IoLimits::concurrency`, and `IoLimits::in_flight_bytes` (with Pioneer
    /// priority ordering `(Priority::{Pioneer, Demand, Prefetch}, seq)`).
    pub fn take_reads(&self, max: usize, out: &mut Vec<PhysicalRead>) -> usize {
        self.take_reads_inner(None, max, out)
    }

    /// Pulls up to `max` coalesced [`PhysicalRead`]s whose seed belongs to `session_id`.
    ///
    /// Preserves intra-morsel coalescing on the same object while never stealing another
    /// worker's queued seeds.
    pub fn take_reads_for_session(
        &self,
        session_id: SessionId,
        max: usize,
        out: &mut Vec<PhysicalRead>,
    ) -> usize {
        self.take_reads_inner(Some(session_id), max, out)
    }

    fn take_reads_inner(
        &self,
        session_filter: Option<SessionId>,
        max: usize,
        out: &mut Vec<PhysicalRead>,
    ) -> usize {
        if max == 0 || self.formable_len.0.load(Ordering::Acquire) == 0 {
            return 0;
        }
        struct FormingGuard<'a>(&'a AtomicUsize);
        impl Drop for FormingGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        self.forming_reads.0.fetch_add(1, Ordering::AcqRel);
        let _forming = FormingGuard(&self.forming_reads.0);

        let start_len = out.len();
        let mut rejected_inboxes: SessionDeliveries = SmallVec::new();
        let mut rejected_batches: BatchDeliveries = SmallVec::new();

        // For session-scoped drains (`take_reads_for_session`), snapshot the formable shards
        // instead of popping them so a sibling worker's concurrent drain never observes a
        // transient `formable_len == 0` while its own seeds remain queued on the same shard.
        let mut scoped_shards: SmallVec<[Arc<super::ObjectShard>; 8]> = if session_filter.is_some()
        {
            self.snapshot_formable()
        } else {
            SmallVec::new()
        };
        let mut scoped_idx = 0usize;
        let mut spins_remaining = if session_filter.is_some() {
            scoped_shards.len()
        } else {
            self.formable_len.0.load(Ordering::Acquire)
        };

        while out.len() - start_len < max && spins_remaining > 0 {
            spins_remaining -= 1;

            if self.in_flight_reads.0.load(Ordering::Acquire) >= self.limits.concurrency {
                break;
            }

            let shard = if session_filter.is_some() {
                if scoped_idx >= scoped_shards.len() {
                    break;
                }
                let s = Arc::clone(&scoped_shards[scoped_idx]);
                scoped_idx += 1;
                s
            } else {
                let Some(s) = self.pop_formable() else {
                    break;
                };
                s
            };
            let _ = &mut scoped_shards;

            let mut requeue = false;
            {
                let mut demand = shard.demand.lock();
                while out.len() - start_len < max
                    && demand.in_flight_count < shard.spec.concurrency
                    && self.in_flight_reads.0.load(Ordering::Acquire) < self.limits.concurrency
                {
                    let Some((prio, seed_idx, seq, seed_key)) = (match session_filter {
                        Some(sid) => demand.peek_seed_for_session(sid),
                        None => demand.peek_seed().map(|(p, s, k)| (p, 0, s, k)),
                    }) else {
                        if session_filter.is_some() && demand.has_seeds() {
                            requeue = true;
                        }
                        break;
                    };
                    let (seed_read, seed_placement) = seed_key;

                    // Check BDP byte limit (allow `Pioneer` or first read when `in_flight_reads == 0` through!).
                    if self.limits.in_flight_bytes > 0
                        && prio != Priority::Pioneer
                        && self.in_flight_reads.0.load(Ordering::Acquire) > 0
                        && self
                            .in_flight_bytes
                            .0
                            .load(Ordering::Acquire)
                            .saturating_add(seed_read.len())
                            > self.limits.in_flight_bytes
                    {
                        requeue = true;
                        break;
                    }

                    if seed_idx == 0 {
                        demand.pop_seed_front(prio);
                    } else {
                        demand.pop_seed_at(prio, seed_idx);
                    }

                    let Some(seed_entry) = demand.entries.get(&seed_key) else {
                        continue;
                    };
                    if !matches!(seed_entry.state, EntryState::Wanted { .. }) {
                        continue;
                    }
                    let seed_align = seed_entry.alignment;

                    // Reserve-Before-Dispatch for Device VRAM budgets (and Host RAM budgets when
                    // `SegmentBudget::reserves_host_io()` is enabled, e.g. `ScanRuntime` / `HostMemoryAccountant`)!
                    let seed_has_fetchers = !seed_entry.fetches.is_empty();
                    let mut budget_reserved = false;
                    let mut was_overshoot = false;
                    let seed_len_bytes = seed_read.len();
                    let enforce_host_budget = matches!(seed_placement, MemoryPlacement::Host)
                        && self
                            .budget
                            .as_ref()
                            .is_some_and(SegmentBudget::reserves_host_io);

                    if enforce_host_budget && let Some(budget) = &self.budget {
                        let allow_overshoot = (prio != Priority::Prefetch || seed_has_fetchers)
                            && self.in_flight_reads.0.load(Ordering::Acquire) == 0
                            && budget.in_use_bytes() == 0;
                        let mut reserve_res =
                            budget.try_reserve_host_checked(seed_len_bytes, allow_overshoot);
                        if !matches!(reserve_res, Ok(true)) && budget.external_cached_bytes() > 0 {
                            let _ = self.evict_held_host_across_shards(
                                shard.id,
                                &mut demand,
                                seed_len_bytes,
                            );
                            reserve_res =
                                budget.try_reserve_host_checked(seed_len_bytes, allow_overshoot);
                        }
                        match reserve_res {
                            Ok(true) => {
                                budget_reserved = true;
                                was_overshoot = seed_len_bytes > budget.capacity_bytes();
                            }
                            Ok(false) => {
                                if prio == Priority::Prefetch && !seed_has_fetchers {
                                    if let Some(ent) = demand.entries.get_mut(&seed_key) {
                                        if ent.fetches.is_empty()
                                            && ent.retainers.is_empty()
                                            && ent.shared_scopes.is_empty()
                                        {
                                            demand.entries.remove(&seed_key);
                                            demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                                (ByteRead::range(o, l), p) != seed_key
                                            });
                                        } else {
                                            ent.state = EntryState::Wanted { seed_key: None };
                                        }
                                    }
                                    continue;
                                }
                                demand.seeds[prio as usize].push_front((seq, seed_key));
                                requeue = true;
                                break;
                            }
                            Err(err) => {
                                let shared_err: SharedVortexResult<BufferHandle> =
                                    Err(Arc::new(err));
                                if let Some(mut ent) = demand.entries.remove(&seed_key) {
                                    demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                        (ByteRead::range(o, l), p) != seed_key
                                    });
                                    Self::queue_rejected_fetches(
                                        &mut ent,
                                        &shared_err,
                                        &mut rejected_inboxes,
                                        &mut rejected_batches,
                                    );
                                }
                                continue;
                            }
                        }
                    } else if let MemoryPlacement::Device(dev) = seed_placement
                        && let Some(budget) = &self.budget
                        && budget.device_capacity_bytes(dev).is_some()
                    {
                        let allow_overshoot = (prio != Priority::Prefetch || seed_has_fetchers)
                            && budget.device_in_use_bytes(dev) == 0;
                        if budget.try_reserve_for(seed_len_bytes, seed_placement) {
                            budget_reserved = true;
                        } else if allow_overshoot {
                            budget.force_reserve_for(seed_len_bytes, seed_placement);
                            budget_reserved = true;
                            was_overshoot = true;
                        } else if prio == Priority::Prefetch && !seed_has_fetchers {
                            // Fire-and-forget speculative `Prefetch` never blocks or overshoots: demote or drop.
                            if let Some(ent) = demand.entries.get_mut(&seed_key) {
                                if ent.fetches.is_empty()
                                    && ent.retainers.is_empty()
                                    && ent.shared_scopes.is_empty()
                                {
                                    demand.entries.remove(&seed_key);
                                    demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                        (ByteRead::range(o, l), p) != seed_key
                                    });
                                } else {
                                    ent.state = EntryState::Wanted { seed_key: None };
                                }
                            }
                            continue;
                        } else {
                            // Re-push seed at front of its priority ring and defer until active Device reads complete!
                            demand.seeds[prio as usize].push_front((seq, seed_key));
                            requeue = true;
                            break;
                        }
                    }

                    let coalesce_for_read = if budget_reserved {
                        if was_overshoot {
                            budget_release_if(
                                &self.budget,
                                seed_len_bytes,
                                seed_placement,
                                &mut budget_reserved,
                            );
                            None
                        } else if enforce_host_budget && let Some(budget) = &self.budget {
                            budget.release_for(seed_len_bytes, seed_placement);
                            budget_reserved = false;
                            let cap = budget.capacity_bytes();
                            let used = budget.total_bytes();
                            let free = cap.saturating_sub(used).max(seed_len_bytes);
                            shard.spec.coalesce.map(|c| CoalesceConfig {
                                max_size: c.max_size.min(free as u64),
                                ..c
                            })
                        } else if let MemoryPlacement::Device(dev) = seed_placement
                            && let Some(budget) = &self.budget
                            && let Some(cap) = budget.device_capacity_bytes(dev)
                        {
                            budget.release_for(seed_len_bytes, seed_placement);
                            budget_reserved = false;
                            let used = budget
                                .device_in_use_bytes(dev)
                                .saturating_add(budget.device_cached_bytes(dev));
                            let free = cap.saturating_sub(used).max(seed_len_bytes);
                            shard.spec.coalesce.map(|c| CoalesceConfig {
                                max_size: c.max_size.min(free as u64),
                                ..c
                            })
                        } else {
                            shard.spec.coalesce
                        }
                    } else {
                        shard.spec.coalesce
                    };

                    let (mut phys_byte_read, mut members) = match seed_read {
                        ByteRead::Range { offset, len, .. } => demand.plan_coalesced_range(
                            seed_placement,
                            offset,
                            len,
                            seed_align,
                            coalesce_for_read,
                            session_filter,
                        ),
                        ByteRead::Suffix { len } => (ByteRead::Suffix { len }, vec![seed_key]),
                    };

                    let mut phys_bytes = phys_byte_read.len();
                    if enforce_host_budget
                        && let Some(budget) = &self.budget
                        && !budget_reserved
                    {
                        let allow_overshoot = (prio != Priority::Prefetch || seed_has_fetchers)
                            && self.in_flight_reads.0.load(Ordering::Acquire) == 0
                            && budget.in_use_bytes() == 0;
                        let mut phys_res =
                            budget.try_reserve_host_checked(phys_bytes, allow_overshoot);
                        if !matches!(phys_res, Ok(true)) && budget.external_cached_bytes() > 0 {
                            let _ = self.evict_held_host_across_shards(
                                shard.id,
                                &mut demand,
                                phys_bytes,
                            );
                            phys_res = budget.try_reserve_host_checked(phys_bytes, allow_overshoot);
                        }
                        match phys_res {
                            Ok(true) => {
                                budget_reserved = true;
                            }
                            Ok(false) | Err(_) if members.len() > 1 => {
                                // Coalesced range exceeded external accountant; fall back to uncoalesced seed
                                // (leaving all non-seed neighbors untouched in `EntryState::Wanted` + `wanted_ranges`!).
                                phys_byte_read = seed_read;
                                members = vec![seed_key];
                                phys_bytes = seed_len_bytes;
                                match budget.try_reserve_host_checked(phys_bytes, allow_overshoot) {
                                    Ok(true) => budget_reserved = true,
                                    Ok(false) => {
                                        demand.seeds[prio as usize].push_front((seq, seed_key));
                                        requeue = true;
                                        break;
                                    }
                                    Err(err) => {
                                        let shared_err: SharedVortexResult<BufferHandle> =
                                            Err(Arc::new(err));
                                        if let Some(mut ent) = demand.entries.remove(&seed_key) {
                                            demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                                (ByteRead::range(o, l), p) != seed_key
                                            });
                                            Self::queue_rejected_fetches(
                                                &mut ent,
                                                &shared_err,
                                                &mut rejected_inboxes,
                                                &mut rejected_batches,
                                            );
                                        }
                                        continue;
                                    }
                                }
                            }
                            Ok(false) => {
                                demand.seeds[prio as usize].push_front((seq, seed_key));
                                requeue = true;
                                break;
                            }
                            Err(err) => {
                                let shared_err: SharedVortexResult<BufferHandle> =
                                    Err(Arc::new(err));
                                if let Some(mut ent) = demand.entries.remove(&seed_key) {
                                    demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                        (ByteRead::range(o, l), p) != seed_key
                                    });
                                    Self::queue_rejected_fetches(
                                        &mut ent,
                                        &shared_err,
                                        &mut rejected_inboxes,
                                        &mut rejected_batches,
                                    );
                                }
                                continue;
                            }
                        }
                    } else if let MemoryPlacement::Device(dev) = seed_placement
                        && let Some(budget) = &self.budget
                        && budget.device_capacity_bytes(dev).is_some()
                        && !budget_reserved
                    {
                        let allow_overshoot = (prio != Priority::Prefetch || seed_has_fetchers)
                            && budget.device_in_use_bytes(dev) == 0;
                        if budget.try_reserve_for(phys_bytes, seed_placement) {
                            budget_reserved = true;
                        } else if members.len() > 1 {
                            // Coalesced range exceeded remaining Device VRAM budget; fall back to
                            // uncoalesced `seed_read` (leaving all non-seed neighbors untouched in
                            // `EntryState::Wanted` + `wanted_ranges`!).
                            phys_byte_read = seed_read;
                            members = vec![seed_key];
                            phys_bytes = seed_len_bytes;
                            if budget.try_reserve_for(phys_bytes, seed_placement) {
                                budget_reserved = true;
                            } else if allow_overshoot {
                                budget.force_reserve_for(phys_bytes, seed_placement);
                                budget_reserved = true;
                            } else if prio == Priority::Prefetch && !seed_has_fetchers {
                                if let Some(ent) = demand.entries.get_mut(&seed_key) {
                                    if ent.fetches.is_empty()
                                        && ent.retainers.is_empty()
                                        && ent.shared_scopes.is_empty()
                                    {
                                        demand.entries.remove(&seed_key);
                                        demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                            (ByteRead::range(o, l), p) != seed_key
                                        });
                                    } else {
                                        ent.state = EntryState::Wanted { seed_key: None };
                                    }
                                }
                                continue;
                            } else {
                                demand.seeds[prio as usize].push_front((seq, seed_key));
                                requeue = true;
                                break;
                            }
                        } else if allow_overshoot
                            || (was_overshoot && budget.device_in_use_bytes(dev) == 0)
                        {
                            budget.force_reserve_for(phys_bytes, seed_placement);
                            budget_reserved = true;
                        } else if prio == Priority::Prefetch && !seed_has_fetchers {
                            if let Some(ent) = demand.entries.get_mut(&seed_key) {
                                if ent.fetches.is_empty()
                                    && ent.retainers.is_empty()
                                    && ent.shared_scopes.is_empty()
                                {
                                    demand.entries.remove(&seed_key);
                                    demand.wanted_ranges.retain(|&(p, o, l, _)| {
                                        (ByteRead::range(o, l), p) != seed_key
                                    });
                                } else {
                                    ent.state = EntryState::Wanted { seed_key: None };
                                }
                            }
                            continue;
                        } else {
                            demand.seeds[prio as usize].push_front((seq, seed_key));
                            requeue = true;
                            break;
                        }
                    }

                    let read_seq = demand.next_read_seq;
                    demand.next_read_seq = demand.next_read_seq.wrapping_add(1);
                    let phys_id = PhysicalReadId::pack(shard.id, read_seq);

                    demand.commit_coalesced_members(&members, phys_id);

                    demand.in_flight_count += 1;
                    demand.in_flight.insert(
                        read_seq,
                        InFlightGroup {
                            physical_read: phys_byte_read,
                            placement: seed_placement,
                            byte_len: phys_bytes,
                            budget_reserved,
                            members,
                        },
                    );

                    self.in_flight_reads.0.fetch_add(1, Ordering::AcqRel);
                    self.in_flight_bytes
                        .0
                        .fetch_add(phys_bytes, Ordering::AcqRel);

                    out.push(PhysicalRead {
                        id: phys_id,
                        object: shard.id,
                        identity: shard.spec.identity.clone(),
                        read: phys_byte_read,
                        priority: prio,
                        placement: seed_placement,
                    });
                }

                if session_filter.is_some() {
                    if !demand.has_seeds() {
                        self.remove_formable_if_present(&shard);
                    }
                } else if demand.has_seeds() && demand.in_flight_count < shard.spec.concurrency {
                    requeue = true;
                }
            }

            if session_filter.is_none() && requeue {
                self.enqueue_formable(&shard);
            }
        }

        for (_, batch, mut slots) in rejected_batches {
            batch.complete_slots(&mut slots);
        }
        for (_, inbox, mut completions) in rejected_inboxes {
            inbox.deliver_batch(&mut completions);
        }

        out.len() - start_len
    }

    pub(super) fn queue_rejected_fetches(
        entry: &mut DemandEntry,
        shared_err: &SharedVortexResult<BufferHandle>,
        per_session_deliveries: &mut SessionDeliveries,
        per_batch_deliveries: &mut BatchDeliveries,
    ) {
        for fw in entry.fetches.drain(..) {
            match fw.sink {
                CompletionSink::Inbox(inbox) => {
                    if let Some((_, _, list)) = per_session_deliveries
                        .iter_mut()
                        .find(|(sid, _, _)| *sid == fw.session_id)
                    {
                        list.push(Completion {
                            request_id: fw.request_id,
                            result: shared_err.clone(),
                        });
                    } else {
                        per_session_deliveries.push((
                            fw.session_id,
                            inbox,
                            vec![Completion {
                                request_id: fw.request_id,
                                result: shared_err.clone(),
                            }],
                        ));
                    }
                }
                CompletionSink::Batch { batch, slot } => {
                    let b_addr = batch.ptr_addr();
                    if let Some((_, _, slots)) = per_batch_deliveries
                        .iter_mut()
                        .find(|(addr, _, _)| *addr == b_addr)
                    {
                        slots.push((slot, shared_err.clone()));
                    } else {
                        per_batch_deliveries.push((
                            b_addr,
                            batch,
                            vec![(slot, shared_err.clone())],
                        ));
                    }
                }
            }
        }
    }
}

#[inline]
fn budget_release_if(
    budget: &Option<SegmentBudget>,
    bytes: usize,
    placement: MemoryPlacement,
    reserved: &mut bool,
) {
    if *reserved {
        if let Some(b) = budget {
            b.release_for(bytes, placement);
        }
        *reserved = false;
    }
}
