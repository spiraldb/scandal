//! Both kinds of drain visit the same live schedule. Selecting a stripe
//! never hides it from another session. Only taking a seed moves ownership.
//! Lock order is demand then schedule. Iteration releases the schedule
//! before entering demand or calling out to the host.

use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use hashbrown::HashSet;
use parking_lot::Mutex;
use smallvec::SmallVec;

use super::seeds::Pass;
use super::{IoScheduler, ObjectId, ObjectShard, StripeDemand};

type StripeKey = (ObjectId, usize);
type Candidate = (Pass, StripeKey, NonZeroU64);
type StripeRank = (Pass, u64, StripeKey, NonZeroU64);
const PREFIX: usize = 8;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Eligibility {
    Parked,
    Ordinary,
    Pioneer,
}

/// Owned by the stripe under its demand lock. Parking only removes the
/// active ranks, so a full object keeps both positions without a parked list.
#[derive(Clone, Copy)]
pub(super) struct Position {
    age: [u64; 2],
    joined: [Option<NonZeroU64>; 2],
}

impl Position {
    fn eligibility(self) -> Eligibility {
        if self.joined[Pass::Pioneer as usize].is_some() {
            Eligibility::Pioneer
        } else if self.joined[Pass::Ordinary as usize].is_some() {
            Eligibility::Ordinary
        } else {
            Eligibility::Parked
        }
    }

    pub(super) fn contains(self, pass: Pass, id: NonZeroU64) -> bool {
        self.joined[pass as usize] == Some(id)
    }

    fn stripe_rank(self, pass: Pass, stripe_key: StripeKey) -> Option<StripeRank> {
        Some((
            pass,
            self.age[pass as usize],
            stripe_key,
            self.joined[pass as usize]?,
        ))
    }
}

#[derive(Default)]
struct StripeSchedule {
    order: BTreeSet<StripeRank>,
    joined: u64,
    seeded: usize,
    sequence: u64,
}

impl StripeSchedule {
    #[expect(
        clippy::expect_used,
        reason = "exhausting 64-bit membership IDs would alias live drains"
    )]
    fn join(&mut self) -> NonZeroU64 {
        self.joined += 1;
        NonZeroU64::new(self.joined).expect("schedule membership exhausted")
    }

    fn replace(&mut self, old: Option<StripeRank>, new: Option<StripeRank>) {
        if old == new {
            return;
        }
        if let Some(stripe_rank) = old {
            let removed = self.order.remove(&stripe_rank);
            debug_assert!(removed);
        }
        if let Some(stripe_rank) = new {
            let inserted = self.order.insert(stripe_rank);
            debug_assert!(inserted);
        }
    }
}

#[derive(Default)]
pub(super) struct ReadyStripes {
    schedule: Mutex<StripeSchedule>,
    len: AtomicUsize,
    seeded: AtomicUsize,
}

impl ReadyStripes {
    pub(super) fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    pub(super) fn seeded(&self) -> usize {
        self.seeded.load(Ordering::Acquire)
    }

    fn update(
        &self,
        stripe_key: StripeKey,
        position: &mut Option<Position>,
        next: Option<Eligibility>,
        attempted: Option<Pass>,
    ) {
        let old = *position;
        if attempted.is_none() && old.map(Position::eligibility) == next {
            return;
        }
        let mut schedule = self.schedule.lock();
        // A session miss preserves the stripe rank. Apply an offer's age together
        // with its new eligibility, before releasing the demand lock.
        let mut age = old.map_or([schedule.sequence; 2], |p| p.age);
        if let Some(pass) = attempted {
            schedule.sequence += 1;
            age[pass as usize] = schedule.sequence;
        }
        let new = next.map(|eligibility| {
            // Ordinary membership survives promotion and demotion. Only
            // re-entering a pass can grant a new membership in that pass.
            let mut joined = old.map_or([None; 2], |p| p.joined);
            for pass in [Pass::Pioneer, Pass::Ordinary] {
                let active = match pass {
                    Pass::Pioneer => eligibility == Eligibility::Pioneer,
                    Pass::Ordinary => eligibility != Eligibility::Parked,
                };
                let slot = &mut joined[pass as usize];
                if active {
                    slot.get_or_insert_with(|| schedule.join());
                } else {
                    *slot = None;
                }
            }
            Position { age, joined }
        });
        if old.is_none() {
            schedule.seeded += 1;
            self.seeded.store(schedule.seeded, Ordering::Release);
        } else if new.is_none() {
            schedule.seeded -= 1;
            self.seeded.store(schedule.seeded, Ordering::Release);
        }
        for pass in [Pass::Pioneer, Pass::Ordinary] {
            let from = old.and_then(|p| p.stripe_rank(pass, stripe_key));
            let to = new.and_then(|p| p.stripe_rank(pass, stripe_key));
            schedule.replace(from, to);
            if pass == Pass::Ordinary && from.is_some() != to.is_some() {
                if to.is_some() {
                    self.len.fetch_add(1, Ordering::Release);
                } else {
                    self.len.fetch_sub(1, Ordering::Release);
                }
            }
        }
        *position = new;
    }

    /// Freeze membership without copying every stripe. An existing stripe rank
    /// can only move forward within its pass. Once we need a second page,
    /// remember the memberships already visited so concurrent repricing
    /// cannot extend a turn. Each refill finds new members or ends the drain.
    pub(super) fn candidates(&self) -> impl Iterator<Item = Candidate> + '_ {
        let schedule = self.schedule.lock();
        let horizon = schedule.joined;
        let initial_age = schedule.sequence;
        let mut page: SmallVec<[StripeRank; PREFIX]> =
            schedule.order.iter().take(PREFIX).copied().collect();
        let mut more = schedule.order.len() > page.len();
        drop(schedule);

        let mut cursor = 0;
        // Session misses can walk many untouched ranks. Keep their IDs
        // contiguous until we actually encounter concurrent reordering.
        let mut prior = Vec::new();
        let mut reordered: Option<HashSet<NonZeroU64>> = None;
        std::iter::from_fn(move || {
            if cursor == page.len() && more {
                let &last = page.last()?;
                let ids = page.drain(..).map(|(_, _, _, id)| id);
                if let Some(seen) = &mut reordered {
                    seen.extend(ids);
                } else {
                    prior.extend(ids);
                }
                let schedule = self.schedule.lock();
                for &stripe_rank in schedule.order.range((Excluded(last), Unbounded)) {
                    let (_, age, _, id) = stripe_rank;
                    if id.get() > horizon {
                        continue;
                    }
                    if age > initial_age
                        && reordered
                            .get_or_insert_with(|| prior.drain(..).collect())
                            .contains(&id)
                    {
                        continue;
                    }
                    page.push(stripe_rank);
                    if page.len() == PREFIX {
                        break;
                    }
                }
                more = page.len() == PREFIX;
                cursor = 0;
            }
            let &(pass, _, stripe_key, id) = page.get(cursor)?;
            cursor += 1;
            Some((pass, stripe_key, id))
        })
    }
}

impl IoScheduler {
    /// Conservative latency hint for optional probes. Require an issued
    /// transfer, a waiting consumer and room for another transfer. Exclude
    /// queued and forming demand, including seeds parked on an object
    /// slot, because it can coexist with an unrelated orphan transfer.
    pub(crate) fn has_io_overlap(&self) -> bool {
        let issued = self.in_flight_reads();
        if issued == 0 || issued >= self.limits.concurrency {
            return false;
        }
        if self.ready_stripes.seeded() != 0 || self.forming_reads.0.load(Ordering::Acquire) != 0 {
            return false;
        }
        let Some(schedule) = self.ready_stripes.schedule.try_lock() else {
            return false;
        };
        schedule.seeded == 0
            && self.forming_reads.0.load(Ordering::Acquire) == 0
            && self.has_live_io()
    }

    /// Whether unclaimed reads are currently queued or being formed waiting to be dispatched.
    ///
    /// Unlike [`Self::needs_driver`], this returns `false` when the only activity is already-issued
    /// in-flight reads (for example, inline synchronous `pread` calls owned by sibling workers).
    #[must_use]
    pub fn has_queued_reads(&self) -> bool {
        if self.ready_stripes.seeded() != 0 || self.forming_reads.0.load(Ordering::Acquire) != 0 {
            return true;
        }
        let schedule = self.ready_stripes.schedule.lock();
        schedule.seeded != 0 || self.forming_reads.0.load(Ordering::Acquire) != 0
    }

    /// A live subscriber can require a retry, even while another driver
    /// prices or performs its read. Queued hints also need a driver, including
    /// those parked on object slots. Orphaned transfers own their own ack.
    #[must_use]
    pub fn needs_driver(&self) -> bool {
        // An active subscriber alone suffices. When there are none, a
        // provisional hint can still be moving between formation and a seed.
        if self.has_live_io()
            || self.ready_stripes.seeded() != 0
            || self.forming_reads.0.load(Ordering::Acquire) != 0
        {
            return true;
        }
        // A drain publishes its ReadFormationGuard before removing a seed, and
        // republishes any restored seed before retirement. Sample under
        // the schedule lock to include both sides of that handoff.
        let schedule = self.ready_stripes.schedule.lock();
        schedule.seeded != 0
            || self.forming_reads.0.load(Ordering::Acquire) != 0
            || self.has_live_io()
    }

    /// Whether all scheduler transfers have settled after producers stopped.
    /// Take a [`Self::driver_waiter`] before checking when waiting for this
    /// boundary. Consumers and caches can still hold published buffers.
    ///
    /// Check driver demand on both sides of the physical counters. Dispatch
    /// covers a seed with a formation guard until it owns a reservation.
    /// Completion can retire that reservation while its guard still covers
    /// publication and notification. A widened read can also retain extra
    /// transfer bytes independently of the original read slot.
    #[must_use]
    pub fn is_transport_idle(&self) -> bool {
        !self.needs_driver()
            && self.in_flight_reads() == 0
            && self.in_flight_bytes() == 0
            && !self.needs_driver()
    }

    /// The seed mask is a schedule of potential work, including stripes
    /// blocked on object credit. Publish it before the slot-release handshake.
    pub(super) fn reconcile(
        &self,
        shard: &Arc<ObjectShard>,
        index: usize,
        stripe_demand: &mut StripeDemand,
    ) -> bool {
        self.reconcile_after_offer(shard, index, stripe_demand, None)
    }

    pub(super) fn reconcile_after_offer(
        &self,
        shard: &Arc<ObjectShard>,
        index: usize,
        stripe_demand: &mut StripeDemand,
        attempted: Option<Pass>,
    ) -> bool {
        let bit = 1u16 << index;
        let seeded = !stripe_demand.seeds.is_empty();
        let active = if seeded {
            shard.seeded_mask.fetch_or(bit, Ordering::Release);
            shard.slots.should_requeue(shard)
        } else {
            if shard.seeded_mask.fetch_and(!bit, Ordering::AcqRel) & bit == 0 {
                return false;
            }
            false
        };
        let next = if !seeded {
            None
        } else if !active {
            Some(Eligibility::Parked)
        } else if stripe_demand.seeds.has_pioneer() {
            Some(Eligibility::Pioneer)
        } else {
            Some(Eligibility::Ordinary)
        };
        self.ready_stripes.update(
            (shard.id, index),
            &mut stripe_demand.position,
            next,
            attempted,
        );
        active
    }

    pub(super) fn revisit(&self, shard: &Arc<ObjectShard>, index: usize) {
        if shard.seeded_mask.load(Ordering::Acquire) & (1 << index) != 0 {
            let mut stripe_demand = shard.sub_shards[index].stripe_demand.lock();
            self.reconcile(shard, index, &mut stripe_demand);
        }
    }
}

#[cfg(test)]
mod tests;
