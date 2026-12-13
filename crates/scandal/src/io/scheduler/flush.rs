//! Swap-buffer `IoSession` flush, `EntryState::Held` & `gap_slabs` zero-I/O hits, and seed promotion.

use crate::io::read_batch::unclaimed::Extent;
use crate::sync::Callbacks;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use smallvec::SmallVec;
use vortex_error::vortex_err;

use crate::io::scope::{FetchAdmission, IoScope, ScopeId};
use crate::io::session::{Destination, IoSession, SessionRoute};
use crate::io::types::{ByteRead, IoIntent, IoRequest, MemoryPlacement, Priority};

use super::demand::{
    CoalescedSlab, Demand, DemandEntry, DemandKey, EntryState, FetchWaiter, Hint, ImmediateHit,
    Retainer,
};
use super::{IoScheduler, Settlement};

impl IoScheduler {
    /// Flushes staged submits and releases from `session` into per-object shards using swap-buffers.
    ///
    /// Hits against `EntryState::Held` resolve synchronously into `session` (`0` extra physical I/O!).
    /// Groups consecutive submits targeting the same `ObjectId` into a single `shard.demand.lock()`
    /// acquisition so 5,000-column `ReadBatch` flushes take 1 lock instead of 5,000!
    pub(in crate::io) fn flush(
        &self,
        session: &mut IoSession,
        scope: &IoScope,
        generation: Option<ScopeId>,
    ) {
        assert!(
            session.scope_id() == scope.id()
                && Arc::ptr_eq(&self.active_sessions, &session.active_sessions),
            "session flushed through a different I/O scope"
        );
        if session.submits.is_empty() && session.releases.is_empty() {
            return;
        }

        // A release can refund host credit before the first new request.
        // Finish both halves of the swap before propagating a client panic.
        let _callbacks = Callbacks::enter();
        mem::swap(&mut session.submits, &mut session.flushing);
        mem::swap(&mut session.releases, &mut session.releasing);

        let scope_id = generation.unwrap_or_else(|| scope.generation());

        let mut settlement = Settlement::default();
        self.withdraw_targets(
            session.releasing.drain(..),
            Some(scope_id),
            &mut settlement,
            |entry, cancelled| entry.remove_scope(scope_id, cancelled),
        );
        // Old releases close staged siblings before this flush can publish them.
        settlement.drain(Some(self));

        self.publish(
            scope,
            scope_id,
            &session.route,
            &mut session.flushing,
            settlement,
        );
    }

    /// Replays use the same session routing and publication checks, even
    /// when the original session is already staging a different operation.
    pub(in crate::io) fn publish(
        &self,
        scope: &IoScope,
        scope_id: ScopeId,
        route: &SessionRoute,
        submits: &mut Vec<(IoRequest, Destination)>,
        mut settlement: Settlement,
    ) {
        let session_id = route.id;
        let optional = scope.admission != FetchAdmission::Normal;
        // Batch consecutive submissions to the same stripe.
        if !submits.is_empty() {
            let mut fetch_cnt = 0;
            let mut immediate_hits: SmallVec<[ImmediateHit; 4]> = SmallVec::new();

            let mut pending = submits.drain(..);
            while let Some(&(first, _)) = pending.as_slice().first() {
                let obj_id = first.target.object;
                let guard = self.shards.get(obj_id).map(|slot| slot.load());
                let shard_opt = guard.as_deref().and_then(Option::as_ref);
                let object_len = shard_opt.and_then(|shard| shard.object_len());
                let stripe = |read: ByteRead| {
                    shard_opt.map_or(0, |shard| {
                        shard.sub_shard_for_read(read.resolve_suffix(object_len))
                    })
                };
                let sub_idx = stripe(first.target.read);
                let run_len = pending
                    .as_slice()
                    .iter()
                    .take_while(|(req, _)| {
                        req.target.object == obj_id && stripe(req.target.read) == sub_idx
                    })
                    .count();
                let run = pending.by_ref().take(run_len);

                // The slot guard can outlive unregistration. Either the drain will see
                // our fetches under this lock, or we must reject them here.
                let live = shard_opt.and_then(|shard| {
                    let demand = shard.sub_shards[sub_idx].demand.lock();
                    (!demand.retired).then_some((shard, demand))
                });
                let registered = live.is_some();
                let Some((shard, live_demand)) = live.filter(|_| {
                    // Record the same suffix resolution used by this publication,
                    // even if the object length changes before withdrawal.
                    let key = (run_len == 1).then(|| {
                        let req = first;
                        (req.target.read.resolve_suffix(object_len), req.placement())
                    });
                    scope.record_touched(obj_id, key, scope_id)
                }) else {
                    let error = Arc::new(if registered {
                        vortex_err!("I/O scope {:?} cancelled", scope_id)
                    } else {
                        vortex_err!("Unregistered ObjectId {:?}", obj_id)
                    });
                    for (req, destination) in run {
                        if req.intent.delivers_completion() && destination.live() {
                            fetch_cnt += 1;
                            immediate_hits
                                .push((destination.into_sink(route), Err(Arc::clone(&error))));
                        }
                    }
                    continue;
                };

                let mut dispatch_changed = false;
                {
                    let mut demand = self.retained.edit(
                        shard,
                        sub_idx,
                        live_demand,
                        &mut settlement.deferred,
                        self.budget(),
                    );

                    let has_coalesce = shard.spec.coalesce.is_some();
                    demand.entries.reserve(run_len);

                    for (req, destination) in run {
                        // The last consumer either disappeared before this
                        // check or withdraws the published slot under this lock.
                        if !destination.live() {
                            continue;
                        }
                        fetch_cnt += usize::from(req.intent.delivers_completion());
                        let placement = req.placement();
                        let may_seed = scope.admission != FetchAdmission::ExistingOnly;
                        if !may_seed && !req.intent.delivers_completion() {
                            continue;
                        }
                        let norm_read = req.target.read.resolve_suffix(object_len);
                        if req.intent == IoIntent::Prefetch
                            && self.budget.as_ref().is_some_and(|budget| {
                                !budget.allows_prefetch_for(norm_read.len(), placement)
                            })
                        {
                            continue;
                        }

                        let seed_priority = if optional && req.intent.delivers_completion() {
                            Some(Priority::Prefetch)
                        } else {
                            req.intent.seed_priority()
                        };
                        let req_align = norm_read.alignment();
                        let d_key: DemandKey = (norm_read, placement);
                        let hint = Retainer {
                            alignment: req_align,
                            scope: scope_id,
                            hint: match &destination {
                                Destination::Ahead(read) => read.hint(req.intent),
                                _ if req.intent == IoIntent::Prefetch => Hint::Prefetch,
                                _ => Hint::Announce,
                            },
                        };
                        let fetch_priority =
                            seed_priority.filter(|_| req.intent.delivers_completion());
                        let extent = if placement.is_host()
                            && !norm_read.is_empty()
                            && may_seed
                            && matches!(fetch_priority, Some(Priority::Demand | Priority::Pioneer))
                            && self.budget().is_some_and(|b| b.accountant().is_some())
                        {
                            match &destination {
                                Destination::Batch(batch, slot) => batch.extent(*slot),
                                Destination::Session(_) => Extent::Direct,
                                Destination::Ahead(_) => Extent::Flexible,
                            }
                        } else {
                            Extent::Flexible
                        };
                        let exact = extent != Extent::Flexible;
                        let subscriber = |priority, sink| FetchWaiter {
                            priority: may_seed.then_some(priority),
                            extent,
                            live: super::LiveFetch::acquire(&self.pending_fetches),
                            alignment: req_align,
                            session_id,
                            scope_id,
                            retain: req.scope_retain(),
                            sink,
                        };

                        let Demand {
                            retained,
                            entries,
                            wanted_ranges,
                            seeds,
                            gap_slabs,
                            ..
                        } = &mut *demand;

                        // Charge only for starting a new read. A fetch joining an
                        // existing seed, flight or cache hit needs no extra credit.
                        let decline = || {
                            if !optional || !req.intent.delivers_completion() {
                                return false;
                            }
                            let bytes = norm_read.len();
                            let limit = self.limits.in_flight_bytes;
                            scope.admission == FetchAdmission::ExistingOnly
                                || (limit != 0 && bytes > limit)
                                || self.budget.as_ref().is_some_and(|budget| {
                                    !budget.allows_prefetch_for(bytes, placement)
                                })
                        };
                        let refused = |destination: Destination| {
                            (
                                destination.into_sink(route),
                                Err(Arc::new(vortex_err!("optional I/O declined"))),
                            )
                        };
                        if let Some(entry) = entries.get_mut(&d_key) {
                            // Reopen inadequate hits without losing live retainers.
                            if let Some(priority) = fetch_priority
                                && matches!(&entry.state, EntryState::Held { alignment, backing, .. } if (exact && *backing > norm_read.len()) || !self.usable_cache_alignment(d_key,*alignment,0))
                            {
                                if !may_seed || priority == Priority::Prefetch {
                                    immediate_hits.push(refused(destination));
                                    continue;
                                }
                                let held = entry.reopen(None);
                                if let EntryState::Held {
                                    buffer, _permit, ..
                                } = held
                                {
                                    if placement.is_host() {
                                        *retained -= buffer.len();
                                    }
                                    settlement.deferred.buffer(buffer, _permit);
                                }
                            }
                            if matches!(entry.state, EntryState::Wanted { seed_key: None })
                                && decline()
                            {
                                immediate_hits.push(refused(destination));
                                continue;
                            }
                            if req.scope_retain()
                                && (!req.intent.delivers_completion()
                                    || matches!(entry.state, EntryState::Held { .. }))
                                && !entry.shared_scopes.contains(&scope_id)
                            {
                                entry.shared_scopes.push(scope_id);
                            }

                            if !req.intent.delivers_completion() {
                                entry.retain(hint);
                            }
                            match &mut entry.state {
                                EntryState::Held { buffer, .. } => {
                                    if req.intent.delivers_completion() {
                                        let buf_clone = buffer.clone();
                                        let should_evict_held = entry.shared_scopes.is_empty()
                                            && (entry.retainers.is_empty()
                                                || (entry.retainers.len() == 1
                                                    && entry.retainers[0].consumed_by(scope_id)));
                                        if should_evict_held {
                                            if placement == MemoryPlacement::Host {
                                                *retained -= buf_clone.len();
                                            }
                                            settlement.deferred.entry(entries.remove(&d_key));
                                        } else {
                                            entry.retainers.retain(|r| !r.consumed_by(scope_id));
                                        }
                                        immediate_hits.push((
                                            destination.into_sink(route),
                                            Ok((buf_clone, req_align, None)),
                                        ));
                                    }
                                }
                                EntryState::InFlight => {
                                    if let Some(priority) = fetch_priority {
                                        entry.fetches.push(subscriber(
                                            priority,
                                            destination.into_sink(route),
                                        ));
                                    }
                                }
                                EntryState::Wanted { seed_key } => {
                                    if let Some(priority) = fetch_priority {
                                        // A driver can be parked on an idle worker
                                        // even though this exact ticket is queued.
                                        dispatch_changed |=
                                            may_seed && priority != Priority::Prefetch;
                                        entry.fetches.push(subscriber(
                                            priority,
                                            destination.into_sink(route),
                                        ));
                                    }

                                    if let Some(new_prio) = seed_priority.filter(|_| may_seed) {
                                        let should_upgrade = match *seed_key {
                                            None => true,
                                            Some((old_prio, _)) => new_prio < old_prio,
                                        };
                                        if should_upgrade {
                                            seeds.replace(seed_key, d_key, Some(new_prio));
                                            dispatch_changed = true;
                                        }
                                    }
                                }
                            }
                        } else {
                            // Recheck under the lock even for hints. A slab may have arrived
                            // since admission, and a new entry would shadow it on a later fetch.
                            if let Some((index, range)) =
                                CoalescedSlab::lookup(self, gap_slabs, d_key, exact)
                            {
                                let slab = &mut gap_slabs[index];
                                // A retaining consumer can outlive the scope that fetched
                                // the bytes. Register hits just like exact held entries.
                                if req.scope_retain() {
                                    slab.owners.insert((scope_id, norm_read));
                                }
                                let buffer = &slab.buffer;
                                if req.intent.delivers_completion() {
                                    immediate_hits.push((
                                        destination.into_sink(route),
                                        Ok((buffer.clone(), req_align, Some(range))),
                                    ));
                                }
                                continue;
                            }

                            if decline() {
                                immediate_hits.push(refused(destination));
                                continue;
                            }

                            let seed_key = seed_priority.map(|prio| {
                                dispatch_changed = true;
                                seeds.insert(d_key, prio)
                            });

                            let mut fetches = SmallVec::new();
                            let mut retainers = SmallVec::new();
                            let mut shared_scopes = SmallVec::new();
                            if req.scope_retain() && fetch_priority.is_none() {
                                shared_scopes.push(scope_id);
                            }
                            if let Some(priority) = fetch_priority {
                                fetches.push(subscriber(priority, destination.into_sink(route)));
                            } else {
                                retainers.push(hint);
                            }

                            if has_coalesce && let ByteRead::Range { offset, len, .. } = norm_read {
                                wanted_ranges.insert((placement, offset, len));
                            }

                            entries.insert(
                                d_key,
                                DemandEntry {
                                    state: EntryState::Wanted { seed_key },
                                    fetches,
                                    retainers,
                                    shared_scopes,
                                },
                            );
                        }
                    }

                    if dispatch_changed {
                        settlement.driver_changed |= self.reconcile(shard, sub_idx, &demand);
                    }
                }
            }

            if fetch_cnt != 0 {
                route
                    .flushed_fetches
                    .fetch_add(fetch_cnt, Ordering::Release);
            }

            for (sink, res) in immediate_hits {
                // Announcements can raise the demand's alignment without changing
                // its held handle. Check the actual handle, and copy only after
                // releasing the shard lock.
                let res = res.and_then(|(buffer, alignment, range)| match range {
                    Some(range) => self.delivery_slice(&buffer, range, alignment, true),
                    None => self.aligned_handle(&buffer, alignment),
                });
                settlement.queue(session_id, sink, res);
            }
        }

        settlement.finish(Some(self));
    }
}
