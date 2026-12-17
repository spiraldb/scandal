//! A subscription can end with a lease, an explicit release, or an entire
//! scope. Reprice surviving subscribers at the same point in all three cases.

use smallvec::SmallVec;
use std::sync::Arc;

use super::demand::{
    DeferredCacheDrops, DemandEntry, DemandEntryState, DemandKey, FetchSubscriber, StripeDemand,
};
use super::{IoScheduler, ObjectShard, PendingNotifications};
use crate::io::session::{CompletionSink, SessionInbox};
use crate::io::{ByteRead, MemoryPlacement, ReadTarget, ScopeId};

impl DemandEntry {
    pub(super) fn remove_scope(&mut self, scope_id: ScopeId, withdrawn: &mut Vec<FetchSubscriber>) {
        self.retainers.retain(|r| r.scope != scope_id);
        self.shared_scopes.retain(|s| *s != scope_id);
        let mut index = 0;
        while index < self.subscribers.len() {
            if self.subscribers[index].scope_id == scope_id {
                withdrawn.push(self.subscribers.swap_remove(index));
            } else {
                index += 1;
            }
        }
        self.reject_unfunded(withdrawn);
    }

    /// Existing-only subscribers can use a transfer already sent to the host,
    /// but a queued read needs at least one surviving sponsor.
    pub(super) fn reject_unfunded(&mut self, withdrawn: &mut Vec<FetchSubscriber>) {
        if matches!(self.state, DemandEntryState::Wanted { .. })
            && !self.subscribers.is_empty()
            && self.live_priority().is_none()
        {
            debug_assert!(self.subscribers.iter().all(|f| f.priority.is_none()));
            withdrawn.extend(self.subscribers.drain(..));
        }
    }
}

impl IoScheduler {
    pub(in crate::io) fn withdraw_batch(
        &self,
        owner: usize,
        notifications: &mut PendingNotifications,
        targets: impl Iterator<Item = (ReadTarget, MemoryPlacement)>,
    ) {
        self.withdraw_fetches(targets, notifications, |sink| {
            matches!(sink,
                CompletionSink::Batch { batch, .. } if batch.ptr_addr() == owner
            )
        });
    }

    pub(in crate::io) fn withdraw_inbox(
        &self,
        inbox: &Arc<SessionInbox>,
        targets: impl Iterator<Item = (ReadTarget, MemoryPlacement)>,
        notifications: &mut PendingNotifications,
    ) {
        self.withdraw_fetches(targets, notifications, |sink| {
            matches!(sink,
                CompletionSink::Inbox(other,_) if Arc::ptr_eq(inbox,other)
            )
        });
    }

    fn withdraw_fetches(
        &self,
        targets: impl Iterator<Item = (ReadTarget, MemoryPlacement)>,
        notifications: &mut PendingNotifications,
        belongs: impl Fn(&CompletionSink) -> bool,
    ) {
        self.withdraw_interest(notifications, targets, |entry| {
            // A batch sink is weak and a departing session still owns its
            // inbox. Neither removal can run a waker under the stripe lock.
            entry
                .subscribers
                .retain(|subscriber| !belongs(&subscriber.sink));
        });
    }

    /// Logical demand ends here. Completion or cancellation acknowledgement
    /// still owns all charges for transfers which have left the scheduler.
    pub(super) fn withdraw_interest(
        &self,
        notifications: &mut PendingNotifications,
        targets: impl Iterator<Item = (ReadTarget, MemoryPlacement)>,
        mut remove: impl FnMut(&mut DemandEntry),
    ) {
        self.withdraw_targets(targets, None, notifications, |entry, cancelled| {
            remove(entry);
            entry.reject_unfunded(cancelled);
        });
    }

    /// Targeted withdrawal takes time proportional to the subscriptions
    /// being released. Aggregate cache and driver notifications per run.
    pub(super) fn withdraw_targets(
        &self,
        targets: impl Iterator<Item = (ReadTarget, MemoryPlacement)>,
        release_scope: Option<ScopeId>,
        notifications: &mut PendingNotifications,
        mut remove: impl FnMut(&mut DemandEntry, &mut Vec<FetchSubscriber>),
    ) {
        let mut targets = targets.peekable();
        while let Some((first, _)) = targets.peek() {
            let id = first.object;
            let run = std::iter::from_fn(|| targets.next_if(|(t, _)| t.object == id));
            let Some(shard) = self.shard(id) else {
                run.for_each(drop);
                continue;
            };
            // Resolve aliases before locking. Whole-object suffix lookup can
            // itself lock stripe zero. Preserve alias-before-canonical order.
            let mut pending = run.flat_map(|(target, placement)| {
                let extent = shard.object_len();
                let resolved = target.read.resolve_suffix(extent);
                // Prior to discovery a suffix was indexed in stripe zero.
                // Visit aliases before the canonical slab, so a racing
                // completion cannot republish a grant after the last pass.
                let aliases = if release_scope.is_some() {
                    shard.suffix_aliases((resolved, placement), extent)
                } else {
                    SmallVec::from_iter((resolved != target.read).then_some(target.read))
                };
                aliases
                    .into_iter()
                    .chain(std::iter::once(resolved))
                    .map(move |read| (read, placement, read == resolved))
            });
            loop {
                let batch = pending.by_ref().take(16).collect::<SmallVec<[_; 16]>>();
                if batch.is_empty() {
                    break;
                }
                let stripe_of = |read| shard.sub_shard_for_read(read);
                for group in batch.chunk_by(|a, b| stripe_of(a.0) == stripe_of(b.0)) {
                    let stripe = stripe_of(group[0].0);
                    let mut stripe_demand = self.retained_stripes.edit(
                        &shard,
                        stripe,
                        shard.sub_shards[stripe].stripe_demand.lock(),
                        &mut notifications.deferred,
                        self.budget(),
                    );

                    let mut changed = false;
                    for &(read, placement, canonical) in group {
                        let (released, lost) = Self::withdraw(
                            &mut stripe_demand,
                            (read, placement),
                            &mut notifications.deferred,
                            |entry| remove(entry, &mut notifications.cancelled),
                        );
                        if canonical && let Some(scope) = release_scope {
                            notifications.driver_changed |= self.withdraw_slabs(
                                &mut stripe_demand,
                                scope,
                                // A suffix slab may have been published between
                                // choosing the stripe and acquiring its lock.
                                Some((read.resolve_suffix(shard.object_len()), placement)),
                                &mut notifications.deferred,
                            );
                        }
                        changed |= released;
                        notifications.orphaned |= lost;
                    }
                    if changed {
                        self.reconcile(&shard, stripe, &mut stripe_demand);
                        notifications.driver_changed = true;
                    }
                }
            }
        }
    }

    /// Rotation preserves newest-hit order, while the last grant transfers
    /// its backing and permit to the caller for release after unlocking.
    pub(super) fn withdraw_slabs(
        &self,
        stripe_demand: &mut StripeDemand,
        scope: ScopeId,
        key: Option<DemandKey>,
        deferred: &mut DeferredCacheDrops,
    ) -> bool {
        let mut released = 0;
        let slabs = &mut stripe_demand.gap_slabs;
        for _ in 0..slabs.len() {
            let Some(mut slab) = slabs.pop_front() else {
                break;
            };
            match key {
                Some((read, placement)) if slab.placement == placement => {
                    slab.owners.remove(&(scope, read));
                }
                None => slab.owners.retain(|(owner, _), _| *owner != scope),
                _ => {}
            }
            if slab.owners.is_empty() {
                released += slab.buffer.len();
                deferred.slab(slab);
            } else {
                slabs.push_back(slab);
            }
        }
        stripe_demand.retained -= released;
        released > 0
    }

    pub(super) fn withdraw(
        stripe_demand: &mut StripeDemand,
        key: DemandKey,
        deferred: &mut DeferredCacheDrops,
        remove: impl FnOnce(&mut DemandEntry),
    ) -> (bool, bool) {
        let mut orphaned = false;
        let mut changed = false;
        let should_remove = if let Some(entry) = stripe_demand.entries.get_mut(&key) {
            // Passive coalescing interest cannot keep a flight active.
            let was_active =
                matches!(entry.state, DemandEntryState::InFlight) && entry.needs_flight();
            let subscribers = entry.subscribers.len();
            remove(entry);
            let unused = !entry.has_consumers();
            match &mut entry.state {
                DemandEntryState::Held { buffer, .. } => {
                    if unused {
                        changed = true;
                        if key.1 == MemoryPlacement::Host {
                            stripe_demand.retained -= buffer.len();
                        }
                    }
                    unused
                }
                DemandEntryState::Wanted {
                    seed_key: Some((priority, _)),
                } => {
                    // A removed subscriber may have been the only reason
                    // this seed key was waiting for a worker to resume.
                    changed = entry.subscribers.len() != subscribers;
                    // A declined hint stays passive until a new sponsor arrives.
                    let old = *priority;
                    let live = entry.live_priority();
                    if live != Some(old)
                        && let DemandEntryState::Wanted { seed_key } = &mut entry.state
                    {
                        changed = true;
                        stripe_demand.seeds.replace(seed_key, key, live);
                    }
                    unused
                }
                DemandEntryState::Wanted { seed_key: None } => unused,
                DemandEntryState::InFlight => {
                    changed = entry.subscribers.len() != subscribers;
                    orphaned = was_active && !entry.needs_flight();
                    false
                }
            }
        } else {
            false
        };

        if should_remove {
            stripe_demand.remove_wanted(key);
            deferred.entry(stripe_demand.entries.remove(&key));
        }
        (changed, orphaned)
    }
}

impl ObjectShard {
    /// Only explicit releases affect other subscriptions. A nonempty prefix
    /// leaves exactly one possible original length. A whole-object read can
    /// alias any longer unresolved suffix, all of which live in stripe zero.
    fn suffix_aliases(
        &self,
        (read, placement): DemandKey,
        extent: Option<u64>,
    ) -> SmallVec<[ByteRead; 1]> {
        let mut aliases = SmallVec::new();
        if let ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            ..
        } = read
            && let Some(total) = extent
            && offset.checked_add(u64::from(len)) == Some(total)
        {
            if offset > 0 {
                aliases.push(ByteRead::suffix(len));
            } else {
                let stripe_demand = self.sub_shards[0].stripe_demand.lock();
                aliases.extend(
                    stripe_demand
                        .entries
                        .keys()
                        .filter_map(|&(candidate, where_)| {
                            (placement == where_
                                && matches!(candidate, ByteRead::Suffix { .. })
                                && candidate.resolve_suffix(extent) == read)
                                .then_some(candidate)
                        }),
                );
            }
        }
        aliases
    }
}
