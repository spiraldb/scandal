//! Swap-buffer `IoSession` flush, `DemandEntryState::Held` & `gap_slabs` zero-I/O hits, and seed promotion.

use std::mem;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use smallvec::SmallVec;
use vortex_error::vortex_err;

use crate::io::read_batch::unclaimed::Extent;
use crate::io::scope::{IoScope, ScopeId};
use crate::io::session::{Destination, IoSession, SessionRoute, StagedReads};
use crate::io::types::{ByteRead, DispatchPriority, IoIntent, MemoryPlacement, ReadHint};

use crate::sync::CallbackPanicGuard;

use super::demand::{
    CoalescedSlab, DeferredCacheDrops, DemandEntry, DemandEntryState, DemandKey, FetchSubscriber,
    ImmediateResponse, Retainer, RetentionInterest, SlabInterest, StripeDemand,
};
use super::seeds::{SeedKey, SeedQueue};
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
            let mut subscribed = 0;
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
                    scope.record_touched(obj_id, sub_idx, key, scope_id)
                }) else {
                    let error = Arc::new(if registered {
                        vortex_err!("I/O scope {:?} cancelled", scope_id)
                    } else {
                        vortex_err!("Unregistered ObjectId {:?}", obj_id)
                    });
                    for (req, destination) in run {
                        if req.intent.delivers_completion() && destination.live() {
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
                        let extent = self.fetch_extent(d_key, req.intent, &destination);
                        let mut subscriber = |sink| {
                            subscribed += 1;
                            FetchSubscriber {
                                priority: seed_priority,
                                extent,
                                live: super::PendingFetchGuard::acquire(&self.pending_fetches),
                                alignment: req_align,
                                session_id,
                                scope_id,
                                retain: req.scope_retain(),
                                reuse: scope.reuse_reads
                                    && placement.is_host()
                                    && seed_priority.is_some_and(|p| p.is_required()),
                                sink,
                            }
                        };

                        let StripeDemand {
                            retained,
                            entries,
                            wanted_ranges,
                            seeds,
                            gap_slabs,
                            ..
                        } = &mut *stripe_demand;

                        let refused = |destination: Destination| {
                            (
                                destination.into_sink(route),
                                Err(Arc::new(vortex_err!("optional I/O declined"))),
                            )
                        };
                        if let Some(entry) = entries.get_mut(&d_key) {
                            if is_fetch
                                && !self.admit_existing_fetch(
                                    entry,
                                    d_key,
                                    extent,
                                    seed_priority,
                                    retained,
                                    &mut notifications.deferred,
                                )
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
                            if let DemandEntryState::Held { buffer, .. } = &entry.state {
                                if !is_fetch {
                                    continue;
                                }
                                let hit = buffer.clone();
                                if entry.consume_hint_and_check_eviction(scope_id) {
                                    if placement == MemoryPlacement::Host {
                                        *retained -= hit.len();
                                    }
                                    notifications.deferred.entry(entries.remove(&d_key));
                                }
                                immediate_responses.push((
                                    destination.into_sink(route),
                                    Ok((hit, req_align, None)),
                                ));
                                continue;
                            }

                            if is_fetch {
                                entry
                                    .subscribers
                                    .push(subscriber(destination.into_sink(route)));
                            }
                            if let DemandEntryState::Wanted { seed_key } = &mut entry.state {
                                dispatch_changed |=
                                    seeds.promote(seed_key, d_key, seed_priority, req.intent);
                            }
                            continue;
                        }

                        // Recheck under the lock even for hints. A slab may have arrived
                        // since admission, and a new entry would shadow it on a later fetch.
                        if let Some((index, range)) = CoalescedSlab::lookup(
                            self,
                            gap_slabs,
                            d_key,
                            extent != Extent::Flexible,
                        ) {
                            let slab = &mut gap_slabs[index];
                            // A retaining consumer can outlive the scope that fetched
                            // the bytes. Register hits just like exact held entries.
                            if req.scope_retain() {
                                slab.owners
                                    .insert((scope_id, norm_read), SlabInterest::Consumer);
                            } else if is_fetch
                                && let Some(interest) = slab.owners.get_mut(&(scope_id, norm_read))
                            {
                                *interest = SlabInterest::Consumer;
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

                        if is_fetch && !self.admit_new_fetch(d_key, seed_priority) {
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

                    if dispatch_changed {
                        notifications.driver_changed |=
                            self.reconcile(shard, sub_idx, &mut stripe_demand);
                    }
                }
            }

            // Every published fetch now belongs either to a stripe subscriber
            // or to this unlocked delivery list. Account for both before any
            // immediate response can wake its consumer. Hints own neither.
            let fetch_cnt = subscribed + immediate_responses.len();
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

    /// Only nonempty fetches on a metered host constrain the cached backing.
    fn fetch_extent(
        &self,
        (read, placement): DemandKey,
        intent: IoIntent,
        destination: &Destination,
    ) -> Extent {
        if !self.hard_host(placement) || read.is_empty() || !intent.delivers_completion() {
            return Extent::Flexible;
        }
        match destination {
            Destination::Batch(batch, slot) => batch.extent(*slot),
            Destination::Session(_) => Extent::Covered,
            Destination::Ahead(_) => Extent::Flexible,
        }
    }

    /// A fetch joining a seed, flight or cache hit needs no new transfer.
    /// Only a required fetch can reopen an inadequate hit, preserving any
    /// live retainers and deferring the credit refund until after unlock.
    fn admit_existing_fetch(
        &self,
        entry: &mut DemandEntry,
        key: DemandKey,
        extent: Extent,
        priority: Option<DispatchPriority>,
        retained: &mut usize,
        deferred: &mut DeferredCacheDrops,
    ) -> bool {
        match &entry.state {
            DemandEntryState::Wanted { seed_key: None } => self.admit_new_fetch(key, priority),
            DemandEntryState::Wanted { seed_key: Some(_) } | DemandEntryState::InFlight => true,
            DemandEntryState::Held {
                alignment,
                backing_bytes,
                ..
            } => {
                if self.cache_fits(
                    key,
                    *alignment,
                    0,
                    *backing_bytes,
                    extent != Extent::Flexible,
                ) {
                    return true;
                }
                if !priority.is_some_and(|p| p.is_required()) {
                    return false;
                }
                if let DemandEntryState::Held {
                    buffer, _permit, ..
                } = entry.reopen(None)
                {
                    if key.1.is_host() {
                        *retained -= buffer.len();
                    }
                    deferred.buffer(buffer, _permit);
                }
                true
            }
        }
    }

    fn admit_new_fetch(
        &self,
        (read, placement): DemandKey,
        priority: Option<DispatchPriority>,
    ) -> bool {
        match priority {
            None => false,
            Some(DispatchPriority::Pioneer | DispatchPriority::Demand) => true,
            Some(DispatchPriority::Speculative) => {
                let bytes = read.len();
                let limit = self.limits.in_flight_bytes;
                (limit == 0 || bytes <= limit)
                    && self
                        .budget
                        .as_ref()
                        .is_none_or(|budget| budget.allows_prefetch_for(bytes, placement))
            }
        }
    }
}

impl DemandEntry {
    /// A fetch consumes its scope's one-shot hint. If that was the last
    /// interest, the caller can unlink the whole entry without editing it.
    fn consume_hint_and_check_eviction(&mut self, scope: ScopeId) -> bool {
        if self.shared_scopes.is_empty() {
            match self.retainers.as_slice() {
                [] => return true,
                [only] if only.consumed_by(scope) => return true,
                _ => {}
            }
        }
        self.retainers.retain(|r| !r.consumed_by(scope));
        false
    }
}

impl SeedQueue {
    /// Return whether dispatch needs another look. A required fetch can
    /// unblock an idle worker even when its seed is already queued.
    fn promote(
        &mut self,
        current: &mut Option<SeedKey>,
        key: DemandKey,
        priority: Option<DispatchPriority>,
        intent: IoIntent,
    ) -> bool {
        let Some(priority) = priority else {
            return false;
        };
        if current.is_none_or(|(previous, _)| priority < previous) {
            self.replace(current, key, Some(priority));
            return true;
        }
        intent.delivers_completion() && priority.is_required()
    }
}
