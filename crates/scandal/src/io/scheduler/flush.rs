//! Swap-buffer `IoSession` flush, `DemandEntryState::Held` & `gap_slabs` zero-I/O hits, and seed promotion.

use crate::io::read_batch::unclaimed::Extent;
use crate::sync::CallbackPanicGuard;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use smallvec::SmallVec;
use vortex_error::vortex_err;

use crate::io::scope::{IoScope, ScopeId};
use crate::io::session::{Destination, IoSession, SessionRoute, StagedReads};
use crate::io::types::{ByteRead, DispatchPriority, IoIntent, MemoryPlacement, ReadHint};

use super::demand::{
    CoalescedSlab, DemandEntry, DemandEntryState, DemandKey, FetchSubscriber, ImmediateResponse,
    Retainer, RetentionInterest, StripeDemand,
};
use super::{IoScheduler, PendingNotifications};

impl IoScheduler {
    /// Flushes staged submits and releases from `session` into per-object shards using swap-buffers.
    ///
    /// Hits against `DemandEntryState::Held` resolve synchronously into `session` (`0` extra physical I/O!).
    /// Groups consecutive submits targeting the same `ObjectId` into a single `shard.stripe_demand.lock()`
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
        let _callbacks = CallbackPanicGuard::enter();
        mem::swap(&mut session.submits, &mut session.flushing);
        mem::swap(&mut session.releases, &mut session.releasing);

        let scope_id = generation.unwrap_or_else(|| scope.generation());

        let mut notifications = PendingNotifications::default();
        self.withdraw_targets(
            session.releasing.drain(..),
            Some(scope_id),
            &mut notifications,
            |entry, cancelled| entry.remove_scope(scope_id, cancelled),
        );
        // Old releases close staged siblings before this flush can publish them.
        notifications.drain(Some(self));

        self.publish(
            scope,
            scope_id,
            &session.route,
            &mut session.flushing,
            notifications,
        );
    }

    /// Replays use the same session routing and publication checks, even
    /// when the original session is already staging a different operation.
    pub(in crate::io) fn publish(
        &self,
        scope: &IoScope,
        scope_id: ScopeId,
        route: &SessionRoute,
        submits: &mut StagedReads,
        mut notifications: PendingNotifications,
    ) {
        let session_id = route.id;
        // Batch consecutive submissions to the same stripe.
        if !submits.is_empty() {
            let mut fetch_cnt = 0;
            let mut immediate_responses: SmallVec<[ImmediateResponse; 4]> = SmallVec::new();

            let mut pending = submits.drain();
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
                // our subscribers under this lock, or we must reject them here.
                let live = shard_opt.and_then(|shard| {
                    let stripe_demand = shard.sub_shards[sub_idx].stripe_demand.lock();
                    (!stripe_demand.retired).then_some((shard, stripe_demand))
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
                            immediate_responses
                                .push((destination.into_sink(route), Err(Arc::clone(&error))));
                        }
                    }
                    continue;
                };

                let mut dispatch_changed = false;
                {
                    let mut stripe_demand = self.retained_stripes.edit(
                        shard,
                        sub_idx,
                        live_demand,
                        &mut notifications.deferred,
                        self.budget(),
                    );

                    let has_coalesce = shard.spec.coalesce.is_some();
                    stripe_demand.entries.reserve(run_len);

                    for (req, destination) in run {
                        // The last consumer either disappeared before this
                        // check or withdraws the published slot under this lock.
                        if !destination.live() {
                            continue;
                        }
                        let is_fetch = req.intent.delivers_completion();
                        fetch_cnt += usize::from(is_fetch);
                        let placement = req.placement();
                        if !is_fetch && !scope.fetch_policy.accepts_hints() {
                            continue;
                        }
                        let norm_read = req.target.read.resolve_suffix(object_len);
                        if req.intent == IoIntent::Hint(ReadHint::Prefetch)
                            && self.budget.as_ref().is_some_and(|budget| {
                                !budget.allows_prefetch_for(norm_read.len(), placement)
                            })
                        {
                            continue;
                        }

                        let seed_priority = scope.fetch_policy.dispatch_priority(req.intent);
                        let req_align = norm_read.alignment();
                        let d_key: DemandKey = (norm_read, placement);
                        let retainer = |hint| Retainer {
                            alignment: req_align,
                            scope: scope_id,
                            interest: match &destination {
                                Destination::Ahead(read) => read.interest(hint),
                                _ => RetentionInterest::Scope(hint),
                            },
                        };
                        let extent =
                            if self.hard_host(placement) && !norm_read.is_empty() && is_fetch {
                                match &destination {
                                    Destination::Batch(batch, slot) => batch.extent(*slot),
                                    Destination::Session(_) => Extent::Covered,
                                    Destination::Ahead(_) => Extent::Flexible,
                                }
                            } else {
                                Extent::Flexible
                            };
                        let exact = extent != Extent::Flexible;
                        let subscriber = |sink| FetchSubscriber {
                            priority: seed_priority,
                            extent,
                            live: super::PendingFetchGuard::acquire(&self.pending_fetches),
                            alignment: req_align,
                            session_id,
                            scope_id,
                            retain: req.scope_retain(),
                            sink,
                        };

                        let StripeDemand {
                            retained,
                            entries,
                            wanted_ranges,
                            seeds,
                            gap_slabs,
                            ..
                        } = &mut *stripe_demand;

                        // Charge only for starting a new read. A fetch joining an
                        // existing seed, flight or cache hit needs no extra credit.
                        let decline = || match (req.intent, seed_priority) {
                            (IoIntent::Hint(_), _) => false,
                            (IoIntent::Fetch(_), None) => true,
                            (IoIntent::Fetch(_), Some(DispatchPriority::Speculative)) => {
                                let bytes = norm_read.len();
                                let limit = self.limits.in_flight_bytes;
                                (limit != 0 && bytes > limit)
                                    || self.budget.as_ref().is_some_and(|budget| {
                                        !budget.allows_prefetch_for(bytes, placement)
                                    })
                            }
                            (
                                IoIntent::Fetch(_),
                                Some(DispatchPriority::Pioneer | DispatchPriority::Demand),
                            ) => false,
                        };
                        let refused = |destination: Destination| {
                            (
                                destination.into_sink(route),
                                Err(Arc::new(vortex_err!("optional I/O declined"))),
                            )
                        };
                        if let Some(entry) = entries.get_mut(&d_key) {
                            // Reopen inadequate hits without losing live retainers.
                            if is_fetch
                                && matches!(&entry.state, DemandEntryState::Held { alignment, backing_bytes, .. } if !self.cache_fits(d_key,*alignment,0,*backing_bytes,exact))
                            {
                                if !seed_priority.is_some_and(|priority| priority.is_required()) {
                                    immediate_responses.push(refused(destination));
                                    continue;
                                }
                                let held = entry.reopen(None);
                                if let DemandEntryState::Held {
                                    buffer, _permit, ..
                                } = held
                                {
                                    if placement.is_host() {
                                        *retained -= buffer.len();
                                    }
                                    notifications.deferred.buffer(buffer, _permit);
                                }
                            }
                            if matches!(entry.state, DemandEntryState::Wanted { seed_key: None })
                                && decline()
                            {
                                immediate_responses.push(refused(destination));
                                continue;
                            }
                            if req.scope_retain()
                                && (!is_fetch
                                    || matches!(entry.state, DemandEntryState::Held { .. }))
                                && !entry.shared_scopes.contains(&scope_id)
                            {
                                entry.shared_scopes.push(scope_id);
                            }

                            if let IoIntent::Hint(hint) = req.intent {
                                entry.retain(retainer(hint));
                            }
                            match &mut entry.state {
                                DemandEntryState::Held { buffer, .. } => {
                                    if is_fetch {
                                        let buf_clone = buffer.clone();
                                        let should_evict_held = entry.shared_scopes.is_empty()
                                            && (entry.retainers.is_empty()
                                                || (entry.retainers.len() == 1
                                                    && entry.retainers[0].consumed_by(scope_id)));
                                        if should_evict_held {
                                            if placement == MemoryPlacement::Host {
                                                *retained -= buf_clone.len();
                                            }
                                            notifications.deferred.entry(entries.remove(&d_key));
                                        } else {
                                            entry.retainers.retain(|r| !r.consumed_by(scope_id));
                                        }
                                        immediate_responses.push((
                                            destination.into_sink(route),
                                            Ok((buf_clone, req_align, None)),
                                        ));
                                    }
                                }
                                DemandEntryState::InFlight => {
                                    if is_fetch {
                                        entry
                                            .subscribers
                                            .push(subscriber(destination.into_sink(route)));
                                    }
                                }
                                DemandEntryState::Wanted { seed_key } => {
                                    if is_fetch {
                                        // A driver can be parked on an idle worker
                                        // even though this exact seed key is queued.
                                        dispatch_changed |= seed_priority
                                            .is_some_and(|priority| priority.is_required());
                                        entry
                                            .subscribers
                                            .push(subscriber(destination.into_sink(route)));
                                    }

                                    if let Some(new_priority) = seed_priority {
                                        let should_upgrade = match *seed_key {
                                            None => true,
                                            Some((old_priority, _)) => new_priority < old_priority,
                                        };
                                        if should_upgrade {
                                            seeds.replace(seed_key, d_key, Some(new_priority));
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
                                if is_fetch {
                                    immediate_responses.push((
                                        destination.into_sink(route),
                                        Ok((buffer.clone(), req_align, Some(range))),
                                    ));
                                }
                                continue;
                            }

                            if decline() {
                                immediate_responses.push(refused(destination));
                                continue;
                            }

                            let seed_key = seed_priority.map(|priority| {
                                dispatch_changed = true;
                                seeds.insert(d_key, priority)
                            });

                            let mut subscribers = SmallVec::new();
                            let mut retainers = SmallVec::new();
                            let mut shared_scopes = SmallVec::new();
                            if req.scope_retain() && !is_fetch {
                                shared_scopes.push(scope_id);
                            }
                            if is_fetch {
                                subscribers.push(subscriber(destination.into_sink(route)));
                            } else if let IoIntent::Hint(hint) = req.intent {
                                retainers.push(retainer(hint));
                            }

                            if has_coalesce
                                && let ByteRead::Range {
                                    byte_offset: offset,
                                    len_bytes: len,
                                    ..
                                } = norm_read
                            {
                                wanted_ranges.insert((placement, offset, len));
                            }

                            entries.insert(
                                d_key,
                                DemandEntry {
                                    state: DemandEntryState::Wanted { seed_key },
                                    subscribers,
                                    retainers,
                                    shared_scopes,
                                },
                            );
                        }
                    }

                    if dispatch_changed {
                        notifications.driver_changed |=
                            self.reconcile(shard, sub_idx, &mut stripe_demand);
                    }
                }
            }

            if fetch_cnt != 0 {
                route
                    .flushed_fetches
                    .fetch_add(fetch_cnt, Ordering::Release);
            }

            for (sink, res) in immediate_responses {
                // Announcements can raise the demand's alignment without changing
                // its held handle. Check the actual handle, and copy only after
                // releasing the shard lock.
                let res = res.and_then(|(buffer, alignment, range)| match range {
                    Some(range) => self.delivery_slice(&buffer, range, alignment, true),
                    None => self.aligned_handle(&buffer, alignment),
                });
                notifications.queue(session_id, sink, res);
            }
        }

        notifications.finish(Some(self));
    }
}
