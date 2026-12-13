//! Physical read formation (`IoScheduler::take_reads`), budget reservation, and coalescing fallback.

use crate::sync::Callbacks;
use std::collections::BTreeSet;
use std::sync::Arc;

use vortex_error::vortex_err;

use crate::io::session::SessionId;
use crate::io::types::{PhysicalRead, Priority};

use self::offer::{Admission, ReadOffer};
use super::demand::{Demand, DemandKey, EntryState};
use super::{IoScheduler, Settlement};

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
    /// priority ordering `(Priority::{Pioneer, Demand, Prefetch}, seq)`).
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
        if max == 0 || self.ready.len() == 0 {
            return 0;
        }
        let _callbacks = Callbacks::enter();
        let _activity = self.activity();

        let start_len = out.len();

        let mut rejected = Settlement::default();
        let mut retry_capacity_after_drain = false;
        let mut restored = false;
        let mut waiting_for_memory = false;
        let memory = self.budget().map(crate::budget::SegmentBudget::waiter);
        let mut candidates = self.ready.candidates();
        let mut invalidated = BTreeSet::new();
        while out.len() - start_len < max && self.in_flight_reads() < self.limits.concurrency {
            let Some((pass, (object, sub_idx))) = candidates.next() else {
                break;
            };
            if invalidated.contains(&(object, sub_idx)) {
                continue;
            }
            let Some(shard) = self.shard(object) else {
                continue;
            };
            let stripe = &shard.sub_shards[sub_idx];
            let mut demand = stripe.demand.lock();
            let mut refund = None;
            let mut stale = None;
            // Another driver can spend the last credit before admission.
            let mut retry_capacity = true;
            // Count attempts, not just issued reads. A rejection can run
            // a synchronous callback that publishes replacement work.
            let mut after = None;
            for turn in 0..demand.seeds.len() {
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
                    &mut demand,
                    session_filter,
                    remaining,
                    pass,
                    after,
                    shard.spec.coalesce,
                    self,
                ) else {
                    retry_capacity = !demand.seeds.is_empty() && remaining.is_some();
                    break;
                };
                if turn == 0 {
                    self.ready.attempted(pass, (object, sub_idx));
                }
                // Idle progress credit exists only to unblock a consumer.
                // No future completion can make this hint fit the window.
                let limit = self.limits.in_flight_bytes;
                let mut refusing = None;
                let admission = if offer.seed.priority == Priority::Prefetch
                    && limit != 0
                    && offer.seed.key.0.len() > limit
                {
                    Admission::DeclineHint
                } else if let Some(budget) = offer.budget(self) {
                    // A refusal cannot bind a pull that began while the
                    // host was pricing an earlier wave. Revalidate below.
                    let metered = budget.accountant().is_some();
                    let required = if metered {
                        offer.required_by(&demand)
                    } else {
                        None
                    };
                    let recovery = metered && offer.needs_recovery(&demand);
                    let sponsor = required.as_ref().map(|(_, s)| s);
                    // A funding callback can drain, publish or withdraw on this stripe.
                    self.reconcile(&shard, sub_idx, &demand);
                    drop(demand);
                    let mut decision = offer.fund(self, budget, recovery, sponsor);
                    // A paused consumer may have unclaimed input even
                    // after every ordinary cache reference has gone.
                    // Refund callbacks run without any scheduler locks.
                    if matches!(decision, Admission::Denied(_))
                        && required.is_some()
                        && offer.seed.key.1.is_host()
                        && budget.unclaimed().reclaim(budget)
                    {
                        decision = offer.fund(self, budget, recovery, sponsor);
                    }
                    demand = stripe.demand.lock();
                    if !offer.valid(&demand, session_filter) {
                        // A callback changed the dependencies of this offer.
                        // Reprice on the next drain before dispatching a
                        // speculative neighbor in the ordinary pass.
                        invalidated.insert((object, sub_idx));
                        restored |= offer.seed.restore(&mut demand);
                        if let Admission::Funded(charge) = decision {
                            refund = Some(charge);
                        }
                        break;
                    }
                    if metered && matches!(decision, Admission::Denied(_)) {
                        match offer.required_by(&demand) {
                            None => Admission::Wait,
                            Some((index, now))
                                if required.is_some_and(|(_, was)| was.same_pull(&now)) =>
                            {
                                refusing = Some(index);
                                decision
                            }
                            Some(_) => {
                                // This pull may have kicked the driver while
                                // its ticket was temporarily off the queue.
                                restored |= offer.seed.restore(&mut demand);
                                invalidated.insert((object, sub_idx));
                                break;
                            }
                        }
                    } else {
                        decision
                    }
                } else {
                    Admission::Funded(offer.unmetered())
                };
                let mut prepaid = None;
                let charge = match admission {
                    Admission::Prepaid(batch, witness) => {
                        prepaid = Some((batch, witness));
                        offer.unmetered()
                    }
                    Admission::Funded(charge) => charge,
                    Admission::Wait => {
                        retry_capacity = false;
                        waiting_for_memory = true;
                        // Other placements or smaller requests may still fit.
                        // Restore immediately for a competing driver, but
                        // advance this turn past the blocked operation.
                        after = Some(offer.seed.ticket());
                        offer.seed.restore(&mut demand);
                        continue;
                    }
                    Admission::DeclineHint | Admission::Denied(_) => {
                        let key = offer.seed.key;
                        if let Admission::Denied(error) = admission {
                            if let Some(index) = refusing {
                                // Reuse withdrawal to reprice every surviving
                                // sponsor and retire unsupported passive joins.
                                offer.seed.restore(&mut demand);
                                let mut failed = Vec::new();
                                Self::withdraw(&mut demand, key, &mut rejected.deferred, |entry| {
                                    failed.push(entry.fetches.remove(index));
                                    entry.reject_unfunded(&mut failed);
                                });
                                rejected.reject(failed, Arc::new(error));
                                restored |= !demand.seeds.is_empty();
                            } else if let Some(entry) = demand.entries.remove(&key) {
                                demand.remove_wanted(key);
                                rejected.reject(entry.fetches, Arc::new(error));
                            }
                        } else {
                            Self::decline_hint(&mut demand, key, &mut rejected);
                        }
                        // An error can withdraw the very next candidate.
                        self.reconcile(&shard, sub_idx, &demand);
                        drop(demand);
                        rejected.drain();
                        demand = stripe.demand.lock();
                        continue;
                    }
                };
                match self.try_admit_read(&shard, charge, offer.can_borrow_bytes()) {
                    Ok(mut reservation) => {
                        if let Some((batch, witness)) = prepaid {
                            let Some(permit) = batch.spend(&witness, offer.seed.key.0.len()) else {
                                restored |= offer.seed.restore(&mut demand);
                                stale = Some(reservation);
                                break;
                            };
                            reservation.attach(permit);
                        }
                        out.push(bind(offer.commit(
                            &mut demand,
                            &shard,
                            sub_idx,
                            reservation,
                        )));
                    }
                    Err(charge) => {
                        restored |= offer.seed.restore(&mut demand);
                        refund = Some(charge);
                        break;
                    }
                }
            }
            let pending = self.reconcile(&shard, sub_idx, &demand);
            drop(demand);
            drop(refund);
            if let Some(reservation) = stale {
                drop(reservation.acknowledge(self, Some(&shard)));
            }
            if retry_capacity && pending {
                retry_capacity_after_drain = true;
            }
        }
        // All losing interests close during the turn. Wake their owners
        // together so synchronous retries cannot monopolize this drain.
        rejected.notify(Some(self));
        // A concurrent grant may have returned while a provisional
        // ticket was out of the directory. Preserve the budget epoch.
        if restored
            || (retry_capacity_after_drain && self.in_flight_reads() == 0)
            || (waiting_for_memory && memory.is_some_and(|w| w.has_advanced()))
        {
            self.notify_driver();
        }

        out.len() - start_len
    }

    /// A declined seed can still be a passive coalescing target. Only
    /// subscribers need a terminal response, delivered after unlocking.
    fn decline_hint(demand: &mut Demand, key: DemandKey, rejected: &mut Settlement) {
        let Some(entry) = demand.entries.get_mut(&key) else {
            return;
        };
        let previous = entry.reopen(None);
        debug_assert!(matches!(previous, EntryState::Wanted { .. }));
        if !entry.fetches.is_empty() {
            debug_assert!(entry.fetches.iter().all(|fetch| fetch.priority.is_none()));
            rejected.reject(
                entry.fetches.drain(..),
                Arc::new(vortex_err!("optional I/O declined")),
            );
        }
        if !entry.has_consumers() {
            demand.entries.remove(&key);
            demand.remove_wanted(key);
        }
    }
}
