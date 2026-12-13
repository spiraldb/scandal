//! A subscription can end with a lease, an explicit release, or an entire
//! scope. Reprice surviving subscribers at the same point in all three cases.

use smallvec::SmallVec;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::demand::{DeferredCacheDrops, Demand, DemandEntry, DemandKey, EntryState, FetchWaiter};
use super::{IoScheduler, ObjectShard, Settlement};
use crate::io::session::{CompletionSink, SessionInbox};
use crate::io::{ByteRead, MemoryPlacement, ReadTarget, ScopeId};

impl DemandEntry {
    pub(super) fn remove_scope(&mut self, scope_id: ScopeId, withdrawn: &mut Vec<FetchWaiter>) {
        self.retainers.retain(|r| r.scope != scope_id);
        self.shared_scopes.retain(|s| *s != scope_id);
        let mut index = 0;
        while index < self.fetches.len() {
            if self.fetches[index].scope_id == scope_id {
                withdrawn.push(self.fetches.swap_remove(index));
            } else {
                index += 1;
            }
        }
        self.reject_unfunded(withdrawn);
    }

    /// Existing-only waiters can use a transfer already sent to the host,
    /// but a queued read needs at least one surviving sponsor.
    pub(super) fn reject_unfunded(&mut self, withdrawn: &mut Vec<FetchWaiter>) {
        if matches!(self.state, EntryState::Wanted { .. })
            && !self.fetches.is_empty()
            && self.live_priority().is_none()
        {
            debug_assert!(self.fetches.iter().all(|f| f.priority.is_none()));
            withdrawn.extend(self.fetches.drain(..));
        }
    }
}

impl IoScheduler {
    pub(in crate::io) fn withdraw_batch(
        &self,
        owner: usize,
        settlement: &mut Settlement,
        targets: impl Iterator<Item = (ReadTarget, MemoryPlacement)>,
    ) {
        self.withdraw_fetches(targets, settlement, |sink| {
            matches!(sink,
                CompletionSink::Batch { batch, .. } if batch.ptr_addr() == owner
            )
        });
    }

    pub(in crate::io) fn withdraw_inbox(
        &self,
        inbox: &Arc<SessionInbox>,
        targets: impl Iterator<Item = (ReadTarget, MemoryPlacement)>,
        settlement: &mut Settlement,
    ) {
        self.withdraw_fetches(targets, settlement, |sink| {
            matches!(sink,
                CompletionSink::Inbox(other,_) if Arc::ptr_eq(inbox,other)
            )
        });
    }

    fn withdraw_fetches(
        &self,
        targets: impl Iterator<Item = (ReadTarget, MemoryPlacement)>,
        settlement: &mut Settlement,
        belongs: impl Fn(&CompletionSink) -> bool,
    ) {
        self.withdraw_interest(settlement, targets, |entry| {
            // A batch sink is weak and a departing session still owns its
            // inbox. Neither removal can run a waker under the stripe lock.
            entry.fetches.retain(|fetch| !belongs(&fetch.sink));
        });
    }

    /// Logical demand ends here. Completion or cancellation acknowledgement
    /// still owns all charges for transfers which have left the scheduler.
    pub(super) fn withdraw_interest(
        &self,
        settlement: &mut Settlement,
        targets: impl Iterator<Item = (ReadTarget, MemoryPlacement)>,
        mut remove: impl FnMut(&mut DemandEntry),
    ) {
        self.withdraw_targets(targets, None, settlement, |entry, cancelled| {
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
        settlement: &mut Settlement,
        mut remove: impl FnMut(&mut DemandEntry, &mut Vec<FetchWaiter>),
    ) {
        let mut targets = targets.peekable();
        while let Some((first, _)) = targets.peek() {
            let id = first.object;
            let mut run = std::iter::from_fn(|| targets.next_if(|(t, _)| t.object == id));
            let Some(shard) = self.shard(id) else {
                run.for_each(drop);
                continue;
            };
            let mut freed_bytes = 0usize;
            for (target, placement) in &mut run {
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
                for read in aliases.into_iter().chain(std::iter::once(resolved)) {
                    let stripe = shard.sub_shard_for_read(read);
                    let mut demand = shard.sub_shards[stripe].demand.lock();
                    let had_cache = demand.has_host_cache();
                    let (released, freed, lost) = Self::withdraw(
                        &mut demand,
                        (read, placement),
                        &mut settlement.deferred,
                        |entry| remove(entry, &mut settlement.cancelled),
                    );
                    if read == resolved
                        && let Some(scope) = release_scope
                    {
                        settlement.driver_changed |= self.withdraw_slabs(
                            &mut demand,
                            scope,
                            // A suffix slab may have been published between
                            // choosing the stripe and acquiring its lock.
                            Some((read.resolve_suffix(shard.object_len()), placement)),
                            &mut settlement.deferred,
                        );
                    }
                    if released {
                        self.reconcile(&shard, stripe, &demand);
                    }
                    self.cache_transition(&shard, stripe, had_cache, demand.has_host_cache());
                    freed_bytes = freed_bytes.saturating_add(freed);
                    settlement.driver_changed |= released;
                    settlement.orphaned |= lost;
                }
            }
            if freed_bytes != 0 {
                self.held_host_bytes
                    .0
                    .fetch_sub(freed_bytes, Ordering::Relaxed);
            }
        }
    }

    /// Rotation preserves newest-hit order, while the last grant transfers
    /// its backing and permit to the caller for release after unlocking.
    pub(super) fn withdraw_slabs(
        &self,
        demand: &mut Demand,
        scope: ScopeId,
        key: Option<DemandKey>,
        deferred: &mut DeferredCacheDrops,
    ) -> bool {
        let mut released = 0;
        let slabs = &mut demand.gap_slabs;
        for _ in 0..slabs.len() {
            let Some(mut slab) = slabs.pop_front() else {
                break;
            };
            match key {
                Some((read, placement)) if slab.placement == placement => {
                    slab.owners.remove(&(scope, read));
                }
                None => slab.owners.retain(|(owner, _)| *owner != scope),
                _ => {}
            }
            if slab.owners.is_empty() {
                released += slab.buffer.len();
                deferred.slab(slab);
            } else {
                slabs.push_back(slab);
            }
        }
        if released > 0 {
            self.gap_slab_bytes.0.fetch_sub(released, Ordering::Relaxed);
        }
        released > 0
    }

    pub(super) fn withdraw(
        demand: &mut Demand,
        key: DemandKey,
        deferred: &mut DeferredCacheDrops,
        remove: impl FnOnce(&mut DemandEntry),
    ) -> (bool, usize, bool) {
        let mut orphaned = false;
        let mut changed = false;
        let mut freed_host_held = 0usize;
        let should_remove = if let Some(entry) = demand.entries.get_mut(&key) {
            // Passive coalescing interest cannot keep a flight active.
            let was_active = matches!(entry.state, EntryState::InFlight) && entry.needs_flight();
            let subscribers = entry.fetches.len();
            remove(entry);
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
                EntryState::Wanted {
                    seed_key: Some((priority, _)),
                } => {
                    // A removed subscriber may have been the only reason
                    // this ticket was waiting for a worker to resume.
                    changed = entry.fetches.len() != subscribers;
                    // A declined hint stays passive until a new sponsor arrives.
                    let old = *priority;
                    let live = entry.live_priority();
                    if live != Some(old)
                        && let EntryState::Wanted { seed_key } = &mut entry.state
                    {
                        changed = true;
                        demand.seeds.replace(seed_key, key, live);
                    }
                    unused
                }
                EntryState::Wanted { seed_key: None } => unused,
                EntryState::InFlight => {
                    orphaned = was_active && !entry.needs_flight();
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
        if let ByteRead::Range { offset, len, .. } = read
            && let Some(total) = extent
            && offset.checked_add(u64::from(len)) == Some(total)
        {
            if offset > 0 {
                aliases.push(ByteRead::suffix(len));
            } else {
                let demand = self.sub_shards[0].demand.lock();
                aliases.extend(demand.entries.keys().filter_map(|&(candidate, where_)| {
                    (placement == where_
                        && matches!(candidate, ByteRead::Suffix { .. })
                        && candidate.resolve_suffix(extent) == read)
                        .then_some(candidate)
                }));
            }
        }
        aliases
    }
}
