//! A candidate physical read is a reversible decision. Forming one takes a
//! single seed off its queue. Its demand entry stays visible to subscribers
//! until the offer commits, becomes stale, or returns its place in the queue.

use vortex_error::VortexError;

use crate::budget::segment_budget::Transfer;
use crate::budget::{SegmentBudget, SegmentPermit};
use crate::io::session::SessionId;
use crate::io::types::{
    ByteRead, CoalesceConfig, MemoryPlacement, PhysicalRead, PhysicalReadId, Priority,
};

use super::super::demand::{Demand, DemandKey, EntryState, InFlightGroup};
use super::super::reservation::{ReadCharge, ReadReservation};
use super::super::seeds::{Pass, Ticket};
use super::super::{IoScheduler, ObjectShard};

#[derive(Clone, Copy)]
pub(super) struct Seed {
    pub key: DemandKey,
    pub priority: Priority,
    sequence: u64,
}

impl Seed {
    pub fn ticket(self) -> Ticket {
        (self.priority, self.sequence)
    }

    fn is_current(self, demand: &Demand) -> bool {
        demand.entries.get(&self.key).is_some_and(|entry| matches!(
            entry.state, EntryState::Wanted { seed_key: Some(token) } if token == (self.priority, self.sequence)
        ))
    }

    /// An upgrade, another dispatch, or cancellation may have consumed this
    /// ticket while the executor was obtaining memory.
    pub fn restore(self, demand: &mut Demand) -> bool {
        if self.is_current(demand) {
            demand
                .seeds
                .restore((self.priority, self.sequence), self.key);
            true
        } else {
            false
        }
    }
}

pub(super) enum Admission {
    Funded(ReadCharge),
    Wait,
    DeclineHint,
    Denied(VortexError),
}

pub(super) struct ReadOffer {
    pub seed: Seed,
    read: ByteRead,
    members: Vec<DemandKey>,
    needs_speculative_credit: bool,
}

impl ReadOffer {
    pub fn take(
        demand: &mut Demand,
        session: Option<SessionId>,
        remaining: Option<usize>,
        pass: Pass,
        after: Option<Ticket>,
        coalesce: Option<CoalesceConfig>,
        scheduler: &IoScheduler,
    ) -> Option<Self> {
        let ((priority, sequence), key) = match session {
            Some(id) => demand
                .seeds
                .first_matching(pass, after, |key| demand.entries[&key].seeds_for(id)),
            None => demand.seeds.fitting(pass, after, remaining),
        }?;
        let (read, placement) = key;
        let limit = if priority == Priority::Pioneer {
            None
        } else {
            remaining
        };
        if limit.is_some_and(|free| read.len() > free) {
            return None;
        }
        let alignment = demand.entries.get(&key)?.alignment();
        let seed = Seed {
            key,
            priority,
            sequence,
        };
        demand.seeds.remove((priority, sequence));

        let (read, members) = match read {
            ByteRead::Suffix { .. } => (read, vec![key]),
            ByteRead::Range { offset, len, .. } => {
                let config = coalesce.filter(|_| demand.can_coalesce(key)).map(|mut c| {
                    // Only the first indispensable request can exceed a byte
                    // window. Optional neighbors still have to fit.
                    if scheduler.limits.in_flight_bytes != 0 {
                        c.max_size = c
                            .max_size
                            .min(remaining.unwrap_or(scheduler.limits.in_flight_bytes) as u64);
                    }
                    if let Some(pool) = scheduler.budget() {
                        let free = match placement {
                            MemoryPlacement::Host if pool.reserves_host_io() => {
                                pool.capacity_bytes().saturating_sub(pool.total_bytes())
                            }
                            MemoryPlacement::Host => usize::MAX,
                            MemoryPlacement::Device(dev) => pool
                                .device_capacity_bytes(dev)
                                .unwrap_or(usize::MAX)
                                .saturating_sub(pool.device_in_use_bytes(dev))
                                .saturating_sub(pool.device_cached_bytes(dev)),
                        };
                        c.max_size = c.max_size.min(free as u64);
                    }
                    c
                });
                demand.plan_coalesced_range(placement, offset, len, alignment, config, session)
            }
        };
        // A prefetch joining a required range costs nothing extra. If a
        // distinct speculative neighbor extends it, fund the enlarged span
        // as speculation and fall back to the seed if it does not fit.
        let needs_speculative_credit = priority == Priority::Prefetch
            || (members.len() > 1
                && scheduler.budget().is_some()
                && members[1..].iter().any(|key| {
                    demand
                        .entries
                        .get(key)
                        .is_some_and(|entry| !entry.has_required_seed())
                }));
        Some(Self {
            seed,
            read,
            members,
            needs_speculative_credit,
        })
    }

    pub fn budget<'a>(&self, scheduler: &'a IoScheduler) -> Option<&'a SegmentBudget> {
        scheduler.budget().filter(|b| match self.seed.key.1 {
            MemoryPlacement::Host => b.reserves_host_io(),
            MemoryPlacement::Device(_) => true,
        })
    }

    /// Only a lone pioneer may borrow against the byte window. The
    /// available capacity observed during coalescing can already be stale.
    pub fn can_borrow_bytes(&self) -> bool {
        self.members.len() == 1 && self.seed.priority == Priority::Pioneer
    }

    pub fn unmetered(&self) -> ReadCharge {
        ReadCharge {
            bytes: self.read.len(),
            permit: None,
        }
    }

    /// The physical range is a performance choice. A shortage can strip
    /// neighbors from the offer, never from their own outstanding demand.
    /// Only an indispensable seed can evict cached data or request progress.
    pub fn fund(&mut self, scheduler: &IoScheduler, budget: &SegmentBudget) -> Admission {
        let speculative = self.seed.priority == Priority::Prefetch;
        let placement = self.seed.key.1;
        let granted = |permit: SegmentPermit| {
            Admission::Funded(ReadCharge {
                bytes: permit.bytes(),
                permit: Some(permit),
            })
        };
        if self.members.len() > 1 {
            let optional = if self.needs_speculative_credit {
                Transfer::Prefetch
            } else {
                Transfer::Coalesced
            };
            if let Ok(Some(permit)) = budget.acquire_transfer(self.read.len(), placement, optional)
            {
                return granted(permit);
            }
            self.read = self.members[0].0;
            self.members.truncate(1);
        }
        let bytes = self.read.len();
        let intent = if speculative {
            Transfer::Prefetch
        } else {
            Transfer::Required
        };
        let mut result = budget.acquire_transfer(bytes, placement, intent);
        if let Ok(Some(permit)) = result {
            return granted(permit);
        }
        if speculative {
            return Admission::DeclineHint;
        }
        if placement.is_host() {
            // Index removal does not imply a refund. A consumer may still
            // hold the slab. Bound the pass by the original index weight
            // even if callbacks publish new entries while we reclaim.
            let mut remaining = scheduler.retained_host_bytes();
            let mut target = bytes;
            while remaining != 0 {
                let removed = scheduler.reclaim_cached(target.min(remaining));
                if removed == 0 {
                    break;
                }
                remaining = remaining.saturating_sub(removed);
                result = budget.acquire_transfer(bytes, placement, Transfer::Required);
                if let Ok(Some(permit)) = result {
                    return granted(permit);
                }
                target = target.saturating_mul(2);
            }
        }
        if matches!(result, Ok(None)) {
            result = budget.acquire_transfer(bytes, placement, Transfer::Progress);
        }
        match result {
            Ok(Some(permit)) => granted(permit),
            Ok(None) => Admission::Wait,
            Err(err) => Admission::Denied(err),
        }
    }

    /// The seed's generation protects against cancellation followed by an
    /// identical request. A required neighbor can lose its final subscriber
    /// during funding and leave only a hint. Reprice the span in that case.
    pub fn valid(&self, demand: &Demand, session: Option<SessionId>) -> bool {
        !demand.retired
            && self.seed.is_current(demand)
            && self.members.iter().all(|key| {
                demand.entries.get(key).is_some_and(|entry| {
                    matches!(entry.state, EntryState::Wanted { .. })
                        // Another driver may have failed a mixed read and
                        // requeued this neighbor in isolation during funding.
                        && (self.members.len() == 1 || demand.can_coalesce(*key))
                        && (self.needs_speculative_credit || entry.has_required_seed())
                        && entry.alignment() == key.0.alignment()
                        && (key.1.is_host() || self.read.preserves_alignment(key.0))
                        && session.is_none_or(|id| if *key == self.seed.key {
                            entry.seeds_for(id)
                        } else {
                            entry.has_session(id)
                        })
                })
            })
    }

    pub fn commit(
        self,
        demand: &mut Demand,
        shard: &ObjectShard,
        stripe: usize,
        reservation: ReadReservation,
    ) -> PhysicalRead {
        // Four stripe bits leave 28 sequence bits. Do not reuse a live ID.
        let seq = loop {
            let id = (demand.next_read_seq << 4) | (stripe as u32 & 0xF);
            demand.next_read_seq = demand.next_read_seq.wrapping_add(1);
            if !demand.in_flight.contains_key(&id) {
                break id;
            }
        };
        let id = PhysicalReadId::pack(shard.id, seq);
        let placement = self.seed.key.1;
        let speculative_span = demand.commit_coalesced_members(&self.members);
        demand.in_flight.insert(
            seq,
            InFlightGroup {
                physical_read: self.read,
                placement,
                reservation,
                members: self.members,
                speculative_span,
            },
        );
        PhysicalRead {
            id,
            object: shard.id,
            identity: shard.spec.identity.clone(),
            read: self.read,
            priority: self.seed.priority,
            placement,
        }
    }
}
