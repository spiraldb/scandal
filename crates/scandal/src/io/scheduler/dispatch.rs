//! Physical read formation (`IoScheduler::take_reads`), budget reservation, and coalescing fallback.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use smallvec::SmallVec;
use vortex_array::buffer::BufferHandle;
use vortex_error::{SharedVortexResult, vortex_err};

use crate::io::session::{CompletionSink, SessionId};
use crate::io::types::{Completion, PhysicalRead, Priority};

use self::offer::{Admission, ReadOffer};
use super::IoScheduler;
use super::demand::{
    BatchDeliveries, Demand, DemandKey, EntryState, FetchWaiter, SessionDeliveries,
};

mod offer;

#[cfg(test)]
mod tests;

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
        let mut scoped_shards = if session_filter.is_some() {
            self.snapshot_formable()
        } else {
            SmallVec::new()
        }
        .into_iter();
        let mut spins_remaining = if session_filter.is_some() {
            scoped_shards.len()
        } else {
            self.formable_len.0.load(Ordering::Acquire)
        };

        // An unavailable high-priority seed must not consume every turn of
        // this drain. Give each other ready stripe a chance before retrying.
        let mut parked = SmallVec::<[(Arc<super::ObjectShard>, usize); 4]>::new();
        let mut retry_parked = false;
        let mut waiting_for_memory = false;
        let memory = self.budget().map(crate::budget::SegmentBudget::waiter);
        while out.len() - start_len < max && spins_remaining > 0 {
            spins_remaining -= 1;

            if self.in_flight_reads.0.load(Ordering::Acquire) >= self.limits.concurrency {
                break;
            }

            let (shard, sub_idx) = if session_filter.is_some() {
                let Some(s) = scoped_shards.next() else {
                    break;
                };
                s
            } else {
                let Some(s) = self.pop_formable() else {
                    break;
                };
                s
            };

            let stripe = &shard.sub_shards[sub_idx];
            let mut demand = stripe.demand.lock();
            let mut refund = None;
            // If another driver spends the last credit between pop and
            // entry, a skipped stripe must still be retried on republication.
            let mut retry_capacity = true;
            while out.len() - start_len < max
                && shard.slots.available(&shard)
                && self.in_flight_reads() < self.limits.concurrency
            {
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
                    shard.spec.coalesce,
                    self,
                ) else {
                    retry_capacity = demand.has_seeds() && remaining.is_some();
                    break;
                };
                // Idle progress credit exists only to unblock a consumer.
                // No future completion can make this hint fit the window.
                let limit = self.limits.in_flight_bytes;
                if offer.seed.priority == Priority::Prefetch
                    && limit != 0
                    && offer.seed.key.0.len() > limit
                {
                    self.decline_hint(
                        &mut demand,
                        offer.seed.key,
                        &mut rejected_inboxes,
                        &mut rejected_batches,
                    );
                    continue;
                }
                // The dense unmetered case stays under one guard. The host
                // may synchronously change demand, release permits, or retire
                // this object during a memory request.
                let charge = if let Some(budget) = offer.budget(self) {
                    drop(demand);
                    let decision = offer.fund(self, budget);
                    demand = stripe.demand.lock();
                    if !offer.valid(&demand, session_filter) {
                        offer.seed.restore(&mut demand);
                        if let Admission::Funded(charge) = decision {
                            refund = Some(charge);
                        }
                        break;
                    }
                    match decision {
                        Admission::Funded(charge) => charge,
                        Admission::Wait => {
                            retry_capacity = false;
                            waiting_for_memory = true;
                            offer.seed.restore(&mut demand);
                            break;
                        }
                        Admission::DeclineHint => {
                            self.decline_hint(
                                &mut demand,
                                offer.seed.key,
                                &mut rejected_inboxes,
                                &mut rejected_batches,
                            );
                            continue;
                        }
                        Admission::Denied(error) => {
                            let key = offer.seed.key;
                            if let Some(entry) = demand.entries.remove(&key) {
                                demand.remove_wanted(key);
                                self.queue_rejected_fetches(
                                    entry.fetches,
                                    &Err(Arc::new(error)),
                                    &mut rejected_inboxes,
                                    &mut rejected_batches,
                                );
                            }
                            continue;
                        }
                    }
                } else {
                    offer.unmetered()
                };
                match self.try_admit_read(&shard, charge, offer.can_borrow_bytes()) {
                    Ok(reservation) => {
                        out.push(offer.commit(&mut demand, &shard, sub_idx, reservation))
                    }
                    Err(charge) => {
                        offer.seed.restore(&mut demand);
                        refund = Some(charge);
                        break;
                    }
                }
            }
            // Coalesced or cancelled tickets can outlive their entries.
            let pending = demand.peek_seed().is_some();
            shard.update_seed_masks(
                sub_idx,
                pending,
                !demand.seeds[Priority::Pioneer as usize].is_empty(),
            );
            if session_filter.is_some() && !pending {
                self.remove_formable_if_present(&shard, sub_idx);
            }
            if pending && shard.slots.should_requeue(&shard) {
                parked.push((Arc::clone(&shard), sub_idx));
            }
            drop(demand);
            drop(refund);
            if retry_capacity && pending {
                retry_parked = true;
            }
        }
        for (shard, index) in parked {
            if shard.seeded_mask.load(Ordering::Acquire) & (1 << index) != 0 {
                self.enqueue_formable(&shard, index);
            }
        }
        // Another driver may have observed the grant return while these
        // stripes were off queue and gone back to sleep on the new epoch.
        if (retry_parked && self.in_flight_reads() == 0)
            || (waiting_for_memory && memory.is_some_and(|w| w.has_advanced()))
        {
            self.notify_driver();
        }

        for (_, batch, mut slots) in rejected_batches {
            batch.complete_slots(&mut slots);
        }
        for (_, inbox, mut completions) in rejected_inboxes {
            inbox.deliver_batch(&mut completions);
        }

        out.len() - start_len
    }

    /// A declined seed can still be a passive coalescing target. Only
    /// subscribers need a terminal response, delivered after unlocking.
    fn decline_hint(
        &self,
        demand: &mut Demand,
        key: DemandKey,
        inboxes: &mut SessionDeliveries,
        batches: &mut BatchDeliveries,
    ) {
        let Some(entry) = demand.entries.get_mut(&key) else {
            return;
        };
        entry.state = EntryState::Wanted { seed_key: None };
        if !entry.fetches.is_empty() {
            debug_assert!(
                entry
                    .fetches
                    .iter()
                    .all(|fetch| fetch.priority == Priority::Prefetch)
            );
            self.queue_rejected_fetches(
                entry.fetches.drain(..),
                &Err(Arc::new(vortex_err!("optional I/O declined"))),
                inboxes,
                batches,
            );
        }
        if !entry.has_consumers() {
            demand.entries.remove(&key);
            demand.remove_wanted(key);
        }
    }

    pub(super) fn queue_rejected_fetches(
        &self,
        fetches: impl IntoIterator<Item = FetchWaiter>,
        shared_err: &SharedVortexResult<BufferHandle>,
        per_session_deliveries: &mut SessionDeliveries,
        per_batch_deliveries: &mut BatchDeliveries,
    ) {
        let mut rejected = 0;
        for fw in fetches {
            rejected += 1;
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
        self.settle_fetches(rejected);
    }
}
