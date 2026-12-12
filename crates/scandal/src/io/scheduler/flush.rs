//! Swap-buffer `IoSession` flush, `EntryState::Held` & `gap_slabs` zero-I/O hits, and seed promotion.

use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use smallvec::SmallVec;
use vortex_error::vortex_err;

use crate::budget::DetachPolicy;

use crate::io::scope::IoScope;
use crate::io::session::{CompletionSink, IoSession};
use crate::io::types::{ByteRead, IoIntent, MemoryPlacement, Priority};

use super::IoScheduler;
use super::demand::{Demand, DemandEntry, DemandKey, EntryState, FetchWaiter, ImmediateHit};

impl IoScheduler {
    /// Flushes staged submits and releases from `session` into per-object shards using swap-buffers.
    ///
    /// Hits against `EntryState::Held` resolve synchronously into `session` (`0` extra physical I/O!).
    /// Groups consecutive submits targeting the same `ObjectId` into a single `shard.demand.lock()`
    /// acquisition so 5,000-column `ReadBatch` flushes take 1 lock instead of 5,000!
    pub(in crate::io) fn flush(&self, session: &mut IoSession, scope: &IoScope) {
        assert!(
            session.scope_id() == scope.id()
                && Arc::ptr_eq(&self.active_sessions, &session.active_sessions),
            "session flushed through a different I/O scope"
        );
        if session.submits.is_empty() && session.releases.is_empty() {
            return;
        }

        mem::swap(&mut session.submits, &mut session.flushing);
        mem::swap(&mut session.releases, &mut session.releasing);

        let scope_id = session.scope_id();
        let session_id = session.id();
        let mut newly_formable = false;
        let mut orphaned = false;
        let mut withdrawn = Vec::new();

        // 1. Process staged releases grouped by consecutive `ObjectId`.
        if !session.releasing.is_empty() {
            let mut r_idx = 0;
            while r_idx < session.releasing.len() {
                let obj = session.releasing[r_idx].0.object;
                let run_start = r_idx;
                while r_idx < session.releasing.len() && session.releasing[r_idx].0.object == obj {
                    r_idx += 1;
                }
                if let Some(slot) = self.shards.get(obj)
                    && let Some(shard) = slot.load().as_ref()
                {
                    let mut released_held_bytes = 0usize;
                    let mut any_released = false;
                    for &(target, placement) in &session.releasing[run_start..r_idx] {
                        // Discovery may have resolved an earlier suffix to a
                        // different stripe. Withdraw both possible publications.
                        let resolved = target.read.resolve_suffix(shard.object_len());
                        let original = (resolved != target.read).then_some(target.read);
                        for read in std::iter::once(resolved).chain(original) {
                            let stripe = shard.sub_shard_for_read(read);
                            let mut demand = shard.sub_shards[stripe].demand.lock();
                            let (released, freed_host, lost_consumers) =
                                Self::release_scope_on_entry(
                                    &mut demand,
                                    (read, placement),
                                    scope_id,
                                    &mut withdrawn,
                                );
                            orphaned |= lost_consumers;
                            any_released |= released;
                            released_held_bytes = released_held_bytes.saturating_add(freed_host);
                        }
                    }
                    if released_held_bytes > 0 {
                        self.held_host_bytes
                            .0
                            .fetch_sub(released_held_bytes, Ordering::Relaxed);
                    }
                    if any_released && self.may_have_waiting_demand(0) {
                        newly_formable = true;
                    }
                }
            }
            session.releasing.clear();
        }

        // 2. Process staged submits grouped by consecutive `ObjectId` (1 shard lock per object run!).
        if !session.flushing.is_empty() {
            let fetch_cnt = session
                .flushing
                .iter()
                .filter(|(r, _)| r.intent.delivers_completion())
                .count();
            if fetch_cnt > 0 {
                session
                    .flushed_fetches
                    .fetch_add(fetch_cnt, Ordering::Release);
            }
            let mut immediate_hits: SmallVec<[ImmediateHit; 4]> = SmallVec::new();

            let mut idx = 0;

            while idx < session.flushing.len() {
                let obj_id = session.flushing[idx].0.target.object;
                let guard = self.shards.get(obj_id).map(|slot| slot.load());
                let shard_opt = guard.as_deref().and_then(Option::as_ref);
                let object_len = shard_opt.and_then(|shard| shard.object_len());
                let stripe = |read: ByteRead| {
                    shard_opt.map_or(0, |shard| {
                        shard.sub_shard_for_read(read.resolve_suffix(object_len))
                    })
                };
                let sub_idx = stripe(session.flushing[idx].0.target.read);
                let run_start = idx;
                idx += 1;
                while idx < session.flushing.len()
                    && session.flushing[idx].0.target.object == obj_id
                    && stripe(session.flushing[idx].0.target.read) == sub_idx
                {
                    idx += 1;
                }
                let run_end = idx;

                // The slot guard can outlive unregistration. Either the drain will see
                // our fetches under this lock, or we must reject them here.
                let Some((shard, live_demand)) = shard_opt.and_then(|shard| {
                    let demand = shard.sub_shards[sub_idx].demand.lock();
                    (!demand.retired).then_some((shard, demand))
                }) else {
                    for (req, batch_opt) in session.flushing[run_start..run_end].iter_mut() {
                        if req.intent.delivers_completion() {
                            immediate_hits.push((
                                req.request_id,
                                batch_opt.take(),
                                Err(Arc::new(vortex_err!("Unregistered ObjectId {:?}", obj_id))),
                            ));
                        }
                    }
                    continue;
                };

                let mut shard_has_seeds = false;
                {
                    let mut demand = live_demand;
                    // Publish interest under the demand lock. A concurrent scope
                    // clear either drains this insertion or leaves it tracked
                    // for a later clear, including runs in different stripes.
                    scope.record_touched(obj_id);
                    let run_len = run_end - run_start;
                    let has_coalesce = shard.spec.coalesce.is_some();
                    demand.entries.reserve(run_len);
                    if has_coalesce {
                        demand.wanted_ranges.reserve(run_len);
                    }

                    for (req_ref, batch_opt) in session.flushing[run_start..run_end].iter_mut() {
                        let req = *req_ref;
                        let placement = req.placement();
                        if matches!(req.intent, IoIntent::Prefetch)
                            && let Some(budget) = &self.budget
                            && !budget.allows_prefetch_for(req.target.read.len(), placement)
                        {
                            continue;
                        }

                        let norm_read = req.target.read.resolve_suffix(object_len);
                        let req_align = norm_read.alignment();
                        let d_key: DemandKey = (norm_read, placement);

                        let Demand {
                            in_flight_count,
                            entries,
                            wanted_ranges,
                            wanted_sorted,
                            seeds,
                            gap_slabs,
                            ..
                        } = &mut *demand;

                        if let Some(entry) = entries.get_mut(&d_key) {
                            if req_align > entry.alignment {
                                entry.alignment = req_align;
                                if has_coalesce
                                    && let ByteRead::Range { offset, len, .. } = norm_read
                                    && matches!(entry.state, EntryState::Wanted { .. })
                                {
                                    *wanted_sorted = false;
                                    wanted_ranges.push((placement, offset, len, entry.alignment));
                                }
                            }

                            if req.scope_retain() && !entry.shared_scopes.contains(&scope_id) {
                                entry.shared_scopes.push(scope_id);
                            }

                            match &mut entry.state {
                                EntryState::Held { buffer, .. } => {
                                    if req.intent.delivers_completion() {
                                        let buf_clone = buffer.clone();
                                        let should_evict_held = entry.shared_scopes.is_empty()
                                            && (entry.retainers.is_empty()
                                                || (entry.retainers.len() == 1
                                                    && entry.retainers[0] == scope_id));
                                        if should_evict_held {
                                            if placement == MemoryPlacement::Host {
                                                self.held_host_bytes
                                                    .0
                                                    .fetch_sub(buf_clone.len(), Ordering::Relaxed);
                                            }
                                            let _ = entries.remove(&d_key);
                                        } else {
                                            entry.retainers.retain(|s| *s != scope_id);
                                        }
                                        immediate_hits.push((
                                            req.request_id,
                                            batch_opt.take(),
                                            Ok((buf_clone, req_align)),
                                        ));
                                    } else if !entry.retainers.contains(&scope_id) {
                                        entry.retainers.push(scope_id);
                                    }
                                }
                                EntryState::InFlight { .. } => {
                                    if req.intent.delivers_completion() {
                                        let sink = match batch_opt.take() {
                                            Some((batch, slot)) => {
                                                CompletionSink::Batch { batch, slot }
                                            }
                                            None => {
                                                CompletionSink::Inbox(Arc::clone(&session.inbox))
                                            }
                                        };
                                        entry.fetches.push(FetchWaiter {
                                            alignment: req_align,
                                            session_id,
                                            scope_id,
                                            request_id: req.request_id,
                                            sink,
                                        });
                                    } else if !entry.retainers.contains(&scope_id) {
                                        entry.retainers.push(scope_id);
                                    }
                                }
                                EntryState::Wanted { seed_key } => {
                                    if req.intent.delivers_completion() {
                                        let sink = match batch_opt.take() {
                                            Some((batch, slot)) => {
                                                CompletionSink::Batch { batch, slot }
                                            }
                                            None => {
                                                CompletionSink::Inbox(Arc::clone(&session.inbox))
                                            }
                                        };
                                        entry.fetches.push(FetchWaiter {
                                            alignment: req_align,
                                            session_id,
                                            scope_id,
                                            request_id: req.request_id,
                                            sink,
                                        });
                                    } else if !entry.retainers.contains(&scope_id) {
                                        entry.retainers.push(scope_id);
                                    }

                                    if let Some(new_prio) = req.intent.seed_priority() {
                                        let should_upgrade = match *seed_key {
                                            None => true,
                                            Some((old_prio, _)) => new_prio < old_prio,
                                        };
                                        if should_upgrade {
                                            let seq = self
                                                .next_seed_seq
                                                .0
                                                .fetch_add(1, Ordering::Relaxed);
                                            let key = (new_prio, seq);
                                            seeds[new_prio as usize].push_back((seq, d_key));
                                            *seed_key = Some(key);
                                            shard_has_seeds =
                                                *in_flight_count < shard.spec.concurrency;
                                        }
                                    }
                                }
                            }
                        } else {
                            // Fast path: check recently completed coalesced gap slabs before
                            // issuing a second physical read over bytes already read in Wave 1!
                            if req.intent.delivers_completion()
                                && let ByteRead::Range {
                                    offset,
                                    len,
                                    alignment,
                                } = norm_read
                                && let Some(end) = offset.checked_add(u64::from(len))
                                && let Some(slab) = gap_slabs.iter().rev().find(|s| {
                                    s.placement == placement && s.offset <= offset && end <= s.end
                                })
                            {
                                let rel_start = usize::try_from(offset - slab.offset).unwrap_or(0);
                                let rel_end = rel_start.saturating_add(len as usize);
                                if rel_end <= slab.buffer.len() {
                                    let detach = DetachPolicy::should_detach(
                                        len as usize,
                                        slab.buffer.len(),
                                    );
                                    let sliced = DetachPolicy::slice_handle(
                                        &slab.buffer,
                                        rel_start..rel_end,
                                        alignment,
                                        detach,
                                    );
                                    immediate_hits.push((
                                        req.request_id,
                                        batch_opt.take(),
                                        Ok((sliced, alignment)),
                                    ));
                                    continue;
                                }
                            }

                            let seed_key = req.intent.seed_priority().map(|prio| {
                                let seq = self.next_seed_seq.0.fetch_add(1, Ordering::Relaxed);
                                let key = (prio, seq);
                                seeds[prio as usize].push_back((seq, d_key));
                                shard_has_seeds = *in_flight_count < shard.spec.concurrency;
                                key
                            });

                            let mut fetches = SmallVec::new();
                            let mut retainers = SmallVec::new();
                            let mut shared_scopes = SmallVec::new();
                            if req.scope_retain() {
                                shared_scopes.push(scope_id);
                            }
                            if req.intent.delivers_completion() {
                                let sink = match batch_opt.take() {
                                    Some((batch, slot)) => CompletionSink::Batch { batch, slot },
                                    None => CompletionSink::Inbox(Arc::clone(&session.inbox)),
                                };
                                fetches.push(FetchWaiter {
                                    alignment: req_align,
                                    session_id,
                                    scope_id,
                                    request_id: req.request_id,
                                    sink,
                                });
                            } else {
                                retainers.push(scope_id);
                            }

                            if has_coalesce && let ByteRead::Range { offset, len, .. } = norm_read {
                                if let Some(&(last_plc, last_off, last_len, _)) =
                                    wanted_ranges.last()
                                    && (placement, offset, len) < (last_plc, last_off, last_len)
                                {
                                    *wanted_sorted = false;
                                }
                                wanted_ranges.push((placement, offset, len, req_align));
                            }

                            entries.insert(
                                d_key,
                                DemandEntry {
                                    alignment: req_align,
                                    state: EntryState::Wanted { seed_key },
                                    fetches,
                                    retainers,
                                    shared_scopes,
                                },
                            );
                        }
                    }
                    shard.update_seed_masks(
                        sub_idx,
                        demand.has_seeds(),
                        !demand.seeds[Priority::Pioneer as usize].is_empty(),
                    );
                }

                if shard_has_seeds {
                    self.enqueue_formable(shard, sub_idx);
                    newly_formable = true;
                }
            }

            session.flushing.clear();

            for (req_id, batch_slot, res) in immediate_hits {
                // Announcements can raise the demand's alignment without changing
                // its held handle. Check the actual handle, and copy only after
                // releasing the shard lock.
                let res =
                    res.and_then(|(buffer, alignment)| Self::aligned_handle(buffer, alignment));
                session.deliver_immediate(req_id, batch_slot, res);
            }
        }

        if orphaned {
            self.notify_orphaned();
        } else if newly_formable {
            self.notify_driver();
        }
        Self::cancel_withdrawn(scope_id, withdrawn);
    }
}
