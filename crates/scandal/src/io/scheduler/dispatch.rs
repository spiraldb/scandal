//! Physical read formation (`IoScheduler::take_reads`), budget reservation, and coalescing fallback.

use std::collections::BTreeSet;
use std::sync::Arc;

use vortex_error::{VortexError, vortex_err};

use crate::budget::SegmentBudget;
use crate::io::read_batch::BatchSink;
use crate::io::session::SessionId;
use crate::io::types::{DispatchPriority, PhysicalRead};
use crate::sync::{CallbackPanicGuard, Waiter};

use self::offer::{ReadFunding, ReadOffer, RequiredSubscriber};
use super::demand::{DemandEntryState, DemandKey, StripeDemand};
use super::{IoScheduler, PendingNotifications};

mod offer;

#[cfg(test)]
mod tests;

impl IoScheduler {
    /// Low-level driver API. The host must acknowledge every returned ID on
    /// this scheduler, including on early exit. Prefer [`Self::issue_reads`]
    /// or [`Self::issue_owned_reads`] for automatic cancellation.
    ///
    /// Pulls up to `max` coalesced [`PhysicalRead`]s ready for execution, respecting per-object
    /// concurrency, global `IoLimits::concurrency`, and `IoLimits::in_flight_bytes` (with Pioneer
    /// priority ordering `(DispatchPriority, seq)`).
    pub fn take_reads(&self, max: usize, out: &mut Vec<PhysicalRead>) -> usize {
        self.take_raw(None, max, out)
    }

    /// Pulls up to `max` coalesced [`PhysicalRead`]s whose seed belongs to `session_id`.
    ///
    /// Preserves intra-morsel coalescing on the same object while never stealing another
    /// worker's queued seeds. Moving a published batch preserves the issuing
    /// session identity. A driver handling handoffs also drains globally.
    pub fn take_reads_for_session(
        &self,
        session_id: SessionId,
        max: usize,
        out: &mut Vec<PhysicalRead>,
    ) -> usize {
        self.take_raw(Some(session_id), max, out)
    }

    // Even a raw caller cannot accept ownership until dispatch returns
    // successfully. Retain the same guards as structured drivers until then.
    fn take_raw(
        &self,
        session: Option<SessionId>,
        max: usize,
        out: &mut Vec<PhysicalRead>,
    ) -> usize {
        let issued = self.issue_reads(session, max);
        let count = issued.len();
        out.reserve(count);
        for (read, ack) in issued {
            out.push(read);
            ack.into_raw();
        }
        count
    }

    // The mapper runs under the demand lock. It only binds an internal
    // acknowledgement or passes through the descriptor for raw drivers.
    pub(crate) fn take_reads_inner<T>(
        &self,
        session_filter: Option<SessionId>,
        max: usize,
        out: &mut Vec<T>,
        bind: impl Fn(PhysicalRead) -> T,
    ) -> usize {
        if max == 0
            || self.ready_stripes.len() == 0
            || self.in_flight_reads() >= self.limits.concurrency
        {
            return 0;
        }
        let _callbacks = CallbackPanicGuard::enter();
        let _formation = self.read_formation_guard();

        let start_len = out.len();

        let mut rejected = PendingNotifications::default();
        let mut retry_capacity_after_drain = false;
        let mut restored = false;
        let mut waiting_for_memory = false;
        let memory = self.budget().map(crate::budget::SegmentBudget::waiter);
        let mut candidates = self.ready_stripes.candidates();
        let mut invalidated = BTreeSet::new();
        while out.len() - start_len < max && self.in_flight_reads() < self.limits.concurrency {
            let Some((pass, (object, sub_idx), membership)) = candidates.next() else {
                break;
            };
            if invalidated.contains(&(object, sub_idx)) {
                continue;
            }
            let Some(shard) = self.shard(object) else {
                continue;
            };
            let stripe = &shard.sub_shards[sub_idx];
            let mut stripe_demand = stripe.stripe_demand.lock();
            let mut refund = None;
            // Another driver can spend the last credit before funding.
            let mut retry_capacity = true;
            // Count attempts, not just issued reads. A rejection can run
            // a synchronous callback that publishes replacement work.
            let mut after = None;
            let mut attempted = None;
            for turn in 0..stripe_demand.seeds.len() {
                // A page or a preceding host callback may predate the
                // withdrawal and republication of this stripe. Never
                // spend an earlier membership on the replacement.
                if !stripe_demand
                    .position
                    .is_some_and(|p| p.contains(pass, membership))
                {
                    // A stale rank did not miss a slot release. In
                    // particular, repricing a memory-blocked pioneer
                    // must not wake the driver for its old ordinary rank.
                    retry_capacity = false;
                    break;
                }
                if out.len() - start_len >= max
                    || !shard.slots.available(&shard)
                    || self.in_flight_reads() >= self.limits.concurrency
                {
                    break;
                }
                let remaining = (self.limits.in_flight_bytes != 0 && self.in_flight_reads() != 0)
                    .then(|| {
                        self.limits
                            .in_flight_bytes
                            .saturating_sub(self.in_flight_bytes())
                    });
                let Some(mut offer) = ReadOffer::take(
                    &mut stripe_demand,
                    session_filter,
                    remaining,
                    pass,
                    after,
                    shard.spec.coalesce,
                    self,
                ) else {
                    retry_capacity = !stripe_demand.seeds.is_empty() && remaining.is_some();
                    break;
                };
                if turn == 0 {
                    attempted = Some(pass);
                }
                // Idle progress credit exists only to unblock a consumer.
                // No future completion can make this speculative seed fit the window.
                let limit = self.limits.in_flight_bytes;
                let mut refusing = None;
                let mut handoff = false;
                let funding = if offer.seed.priority == DispatchPriority::Speculative
                    && limit != 0
                    && offer.seed.key.0.len() > limit
                {
                    ReadFunding::DeclineSpeculation
                } else if let Some(budget) = offer.budget(self) {
                    // A refusal cannot bind a pull that began while the
                    // host was pricing an earlier wave. Revalidate below.
                    let metered = budget.accountant().is_some();
                    let required = if metered {
                        offer.required_subscriber(&stripe_demand, session_filter)
                    } else {
                        None
                    };
                    let retry = metered && stripe_demand.entries[&offer.seed.key].has_retry();
                    self.reconcile_after_offer(
                        &shard,
                        sub_idx,
                        &mut stripe_demand,
                        attempted.take(),
                    );
                    drop(stripe_demand);
                    let (mut decision, protected) = if retry && required.is_none() {
                        (ReadFunding::Wait, None)
                    } else {
                        offer.fund_outside_stripe(
                            self,
                            budget,
                            session_filter,
                            required.as_ref().map(|(_, subscriber)| subscriber),
                            memory.as_ref(),
                            &mut restored,
                        )
                    };
                    stripe_demand = stripe.stripe_demand.lock();
                    // A grant prices the physical offer. A refusal also
                    // depends on the individual pull whose credit was denied.
                    // Revalidate both before consuming either decision.
                    let refusal =
                        metered && matches!(decision, ReadFunding::Denied(_) | ReadFunding::Wait);
                    let valid = offer.valid(&stripe_demand, session_filter);
                    let current = if valid && refusal {
                        offer.required_subscriber(&stripe_demand, session_filter)
                    } else {
                        None
                    };
                    let changed = refusal
                        && match (&required, &current) {
                            (Some((_, a)), Some((_, b))) => !a.same_pull(b),
                            (None, None) => false,
                            _ => true,
                        };
                    if !valid || changed {
                        // Restore the seed before unlocking. Refund outside
                        // the stripe, since releasing a grant can reenter.
                        invalidated.insert((object, sub_idx));
                        restored |= offer.seed.restore(&mut stripe_demand);
                        if let ReadFunding::Funded(charge) = decision {
                            refund = Some(charge);
                        }
                        break;
                    }
                    if refusal {
                        // A scoped drain cannot settle another session's
                        // refusal. A global driver may have parked while
                        // this offer held the only visible seed key.
                        handoff = session_filter.is_some()
                            && current.is_none()
                            && offer.required_subscriber(&stripe_demand, None).is_some();
                        if matches!(decision, ReadFunding::Denied(_)) {
                            refusing = current
                                .filter(|(_, s)| {
                                    protected.as_ref().is_none_or(|owner| s.owns(owner))
                                })
                                .map(|(i, _)| i);
                            if refusing.is_none() {
                                decision = ReadFunding::Wait;
                            }
                        }
                    }
                    decision
                } else {
                    ReadFunding::Funded(offer.unmetered())
                };
                let charge = match funding {
                    ReadFunding::Funded(charge) => charge,
                    ReadFunding::Wait => {
                        retry_capacity = false;
                        waiting_for_memory = true;
                        // Other placements or smaller requests may still fit.
                        // Restore immediately for a competing driver, but
                        // advance this turn past the blocked operation.
                        after = Some(offer.seed.seed_key());
                        restored |= offer.seed.restore(&mut stripe_demand) && handoff;
                        continue;
                    }
                    ReadFunding::DeclineSpeculation | ReadFunding::Denied(_) => {
                        if let ReadFunding::Denied(error) = funding {
                            restored |= offer.reject_denied(
                                &mut stripe_demand,
                                refusing,
                                error,
                                &mut rejected,
                            );
                        } else {
                            Self::decline_speculation(
                                &mut stripe_demand,
                                offer.seed.key,
                                &mut rejected,
                            );
                        }
                        // An error can withdraw the very next candidate.
                        self.reconcile_after_offer(
                            &shard,
                            sub_idx,
                            &mut stripe_demand,
                            attempted.take(),
                        );
                        drop(stripe_demand);
                        rejected.drain(Some(self));
                        stripe_demand = stripe.stripe_demand.lock();
                        continue;
                    }
                };
                match self.try_admit_read(&shard, charge, offer.can_borrow_bytes()) {
                    Ok(reservation) => {
                        let physical_bytes = offer.read.len();
                        let logical_bytes = offer
                            .member_keys
                            .iter()
                            .fold(0u64, |acc, k| acc.saturating_add(k.0.len()));
                        let waste_bytes = physical_bytes.saturating_sub(logical_bytes);
                        self.record_committed_read(logical_bytes, physical_bytes, waste_bytes);
                        out.push(bind(offer.commit(
                            &mut stripe_demand,
                            &shard,
                            sub_idx,
                            reservation,
                        )));
                    }
                    Err(charge) => {
                        restored |= offer.seed.restore(&mut stripe_demand);
                        refund = Some(charge);
                        break;
                    }
                }
            }
            let pending =
                self.reconcile_after_offer(&shard, sub_idx, &mut stripe_demand, attempted.take());
            drop(stripe_demand);
            drop(refund);
            if retry_capacity && pending {
                retry_capacity_after_drain = true;
            }
        }
        // An offer may have missed a release while it was outside the directory.
        let refund_raced =
            waiting_for_memory && memory.is_some_and(|w| !self.drivers.arm_refund(&w));
        rejected.driver_changed |=
            restored || refund_raced || (retry_capacity_after_drain && self.in_flight_reads() == 0);
        // Wake once after closing all losing interests. A synchronous retry
        // cannot extend the turn that rejected its predecessor.
        rejected.notify(Some(self));

        out.len() - start_len
    }

    /// A declined seed can still be a passive coalescing target. Only
    /// subscribers need a terminal response, delivered after unlocking.
    fn decline_speculation(
        stripe_demand: &mut StripeDemand,
        key: DemandKey,
        rejected: &mut PendingNotifications,
    ) {
        let Some(entry) = stripe_demand.entries.get_mut(&key) else {
            return;
        };
        let previous = entry.reopen(None);
        debug_assert!(matches!(previous, DemandEntryState::Wanted { .. }));
        if !entry.subscribers.is_empty() {
            debug_assert!(
                entry
                    .subscribers
                    .iter()
                    .all(|subscriber| subscriber.priority.is_none())
            );
            rejected.reject(
                entry.subscribers.drain(..),
                Arc::new(vortex_err!("optional I/O declined")),
            );
        }
        if !entry.has_consumers() {
            stripe_demand.entries.remove(&key);
            stripe_demand.remove_wanted(key);
        }
    }
}

impl ReadOffer {
    /// Host accounting and reclamation can reenter the scheduler. Only the
    /// caller can validate the priced offer after retaking the stripe lock.
    fn fund_outside_stripe(
        &mut self,
        scheduler: &IoScheduler,
        budget: &SegmentBudget,
        session: Option<SessionId>,
        required: Option<&RequiredSubscriber>,
        memory: Option<&Waiter>,
        restored: &mut bool,
    ) -> (ReadFunding, Option<BatchSink>) {
        let mut decision = self.try_fund(budget);
        let Some(subscriber) = required else {
            return (decision, None);
        };
        if !matches!(decision, ReadFunding::Denied(_)) || !self.seed.key.1.is_host() {
            return (decision, None);
        }

        let driver = subscriber
            .pull()
            .map(|(batch, wait)| (scheduler, session, batch, wait));
        let (released, protected) = budget.reclaim_unclaimed(driver, || {
            decision = self.try_fund(budget);
            !matches!(decision, ReadFunding::Denied(_))
        });
        // The last slot may have been claimed, or a refund callback may
        // have delivered a new one. Neither permits a stale denial.
        if matches!(decision, ReadFunding::Denied(_))
            && (released || budget.host_can_release() || memory.is_some_and(|w| w.has_advanced()))
        {
            decision = ReadFunding::Wait;
            *restored |= released;
        }
        (decision, protected)
    }

    /// Under the stripe lock, detach the denied sponsor or the whole
    /// unfunded entry. A surviving seed needs another dispatch opportunity.
    fn reject_denied(
        &self,
        demand: &mut StripeDemand,
        refusing: Option<usize>,
        error: VortexError,
        rejected: &mut PendingNotifications,
    ) -> bool {
        let key = self.seed.key;
        let Some(index) = refusing else {
            if let Some(entry) = demand.entries.remove(&key) {
                demand.remove_wanted(key);
                rejected.reject(entry.subscribers, Arc::new(error));
            }
            return false;
        };
        // Reuse withdrawal to reprice surviving sponsors and retire
        // unsupported passive joins.
        self.seed.restore(demand);
        let mut sponsor = None;
        IoScheduler::withdraw(demand, key, &mut rejected.deferred, |entry| {
            sponsor = Some(entry.subscribers.remove(index));
            entry.reject_unfunded(&mut rejected.cancelled);
        });
        rejected.reject(sponsor, Arc::new(error));
        !demand.seeds.is_empty()
    }
}
