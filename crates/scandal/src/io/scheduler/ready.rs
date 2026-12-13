//! Both kinds of drain visit the same live directory. Selecting a stripe
//! never hides it from another session. Only taking a seed moves ownership.
//! Lock order is demand then directory. Iteration releases the directory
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
use super::{Demand, IoScheduler, ObjectId, ObjectShard};

type Key = (ObjectId, usize);
type Candidate = (Pass, Key, NonZeroU64);
type Rank = (Pass, u64, Key, NonZeroU64);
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

    fn rank(self, pass: Pass, key: Key) -> Option<Rank> {
        Some((
            pass,
            self.age[pass as usize],
            key,
            self.joined[pass as usize]?,
        ))
    }
}

#[derive(Default)]
struct Directory {
    order: BTreeSet<Rank>,
    joined: u64,
    seeded: usize,
    sequence: u64,
}

impl Directory {
    #[expect(
        clippy::expect_used,
        reason = "exhausting 64-bit membership IDs would alias live drains"
    )]
    fn join(&mut self) -> NonZeroU64 {
        self.joined += 1;
        NonZeroU64::new(self.joined).expect("directory membership exhausted")
    }

    fn replace(&mut self, old: Option<Rank>, new: Option<Rank>) {
        if old == new {
            return;
        }
        if let Some(rank) = old {
            let removed = self.order.remove(&rank);
            debug_assert!(removed);
        }
        if let Some(rank) = new {
            let inserted = self.order.insert(rank);
            debug_assert!(inserted);
        }
    }
}

#[derive(Default)]
pub(super) struct Ready {
    directory: Mutex<Directory>,
    len: AtomicUsize,
}

impl Ready {
    pub(super) fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    fn update(
        &self,
        key: Key,
        position: &mut Option<Position>,
        next: Option<Eligibility>,
        attempted: Option<Pass>,
    ) {
        let old = *position;
        if attempted.is_none() && old.map(Position::eligibility) == next {
            return;
        }
        let mut directory = self.directory.lock();
        // A session miss preserves the rank. Apply an offer's age together
        // with its new eligibility, before releasing the demand lock.
        let mut age = old.map_or([directory.sequence; 2], |p| p.age);
        if let Some(pass) = attempted {
            directory.sequence += 1;
            age[pass as usize] = directory.sequence;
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
                    slot.get_or_insert_with(|| directory.join());
                } else {
                    *slot = None;
                }
            }
            Position { age, joined }
        });
        if old.is_none() {
            directory.seeded += 1;
        } else if new.is_none() {
            directory.seeded -= 1;
        }
        for pass in [Pass::Pioneer, Pass::Ordinary] {
            let from = old.and_then(|p| p.rank(pass, key));
            let to = new.and_then(|p| p.rank(pass, key));
            directory.replace(from, to);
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

    /// Freeze membership without copying every stripe. An existing rank
    /// can only move forward within its pass. Once we need a second page,
    /// remember the memberships already visited so concurrent repricing
    /// cannot extend a turn. Each refill finds new members or ends the drain.
    pub(super) fn candidates(&self) -> impl Iterator<Item = Candidate> + '_ {
        let directory = self.directory.lock();
        let horizon = directory.joined;
        let initial_age = directory.sequence;
        let mut page: SmallVec<[Rank; PREFIX]> =
            directory.order.iter().take(PREFIX).copied().collect();
        let mut more = directory.order.len() > page.len();
        drop(directory);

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
                let directory = self.directory.lock();
                for &rank in directory.order.range((Excluded(last), Unbounded)) {
                    let (_, age, _, id) = rank;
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
                    page.push(rank);
                    if page.len() == PREFIX {
                        break;
                    }
                }
                more = page.len() == PREFIX;
                cursor = 0;
            }
            let &(pass, _, key, id) = page.get(cursor)?;
            cursor += 1;
            Some((pass, key, id))
        })
    }
}

impl IoScheduler {
    /// A live subscriber can require a retry, even while another driver
    /// prices or performs its read. Queued hints also need a driver, including
    /// those parked on object slots. Orphaned transfers own their own ack.
    #[must_use]
    pub fn needs_driver(&self) -> bool {
        // A drain publishes its Activity before removing a seed, and
        // republishes any restored seed before retirement. Sample under
        // the directory lock to include both sides of that handoff.
        let directory = self.ready.directory.lock();
        directory.seeded != 0
            || self.forming_reads.0.load(Ordering::Acquire) != 0
            || self.has_live_io()
    }

    /// The seed mask is a directory of potential work, including stripes
    /// blocked on object credit. Publish it before the slot-release handshake.
    pub(super) fn reconcile(
        &self,
        shard: &Arc<ObjectShard>,
        index: usize,
        demand: &mut Demand,
    ) -> bool {
        self.reconcile_after_offer(shard, index, demand, None)
    }

    pub(super) fn reconcile_after_offer(
        &self,
        shard: &Arc<ObjectShard>,
        index: usize,
        demand: &mut Demand,
        attempted: Option<Pass>,
    ) -> bool {
        let bit = 1u16 << index;
        let seeded = !demand.seeds.is_empty();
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
        } else if demand.seeds.has_pioneer() {
            Some(Eligibility::Pioneer)
        } else {
            Some(Eligibility::Ordinary)
        };
        self.ready
            .update((shard.id, index), &mut demand.position, next, attempted);
        active
    }

    pub(super) fn revisit(&self, shard: &Arc<ObjectShard>, index: usize) {
        if shard.seeded_mask.load(Ordering::Acquire) & (1 << index) != 0 {
            let mut demand = shard.sub_shards[index].demand.lock();
            self.reconcile(shard, index, &mut demand);
        }
    }
}

#[cfg(test)]
mod tests;
