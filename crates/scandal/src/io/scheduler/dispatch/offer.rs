//! A candidate physical read is a reversible decision. Forming one takes a
//! single seed off its queue. Its demand entry stays visible to subscribers
//! until the offer commits, becomes stale, or returns its place in the queue.

use crate::io::read_batch::unclaimed::PullSnapshot;
use vortex_error::VortexError;

use crate::budget::segment_budget::TransferPolicy;
use crate::budget::{ActiveBytesPermit, SegmentBudget};
use crate::io::IoRequestId;
use crate::io::read_batch::{BatchSink, BatchSlotId, DemandOrigin};
use crate::io::session::{CompletionSink, SessionId};
use crate::io::types::{
    ByteRead, CoalesceConfig, DispatchPriority, MemoryPlacement, PhysicalRead, PhysicalReadId,
};

use super::super::demand::{
    DemandEntryState, DemandKey, InFlightGroup, ReadMemberKeys, StripeDemand,
};
use super::super::reservation::{PhysicalReadReservation, TransferCharge};
use super::super::seeds::{Pass, SeedKey};
use super::super::{IoScheduler, ObjectShard};

/// A refusal belongs to the requesting subscriber. Physical errors,
/// in contrast, belong to everyone who joined the issued transfer.
pub(super) enum RequiredSubscriber {
    Inbox(SessionId, IoRequestId),
    Batch(BatchSink, BatchSlotId, DemandOrigin),
}

impl RequiredSubscriber {
    pub fn pull(&self) -> Option<(&BatchSink, &PullSnapshot)> {
        match self {
            Self::Batch(batch, _, DemandOrigin::Pull(wait, _)) => Some((batch, wait)),
            _ => None,
        }
    }

    pub fn owns(&self, owner: &BatchSink) -> bool {
        matches!(self,Self::Batch(batch,..) if batch.ptr_addr()==owner.ptr_addr())
    }

    pub fn same_pull(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Inbox(a, x), Self::Inbox(b, y)) => a == b && x == y,
            (Self::Batch(a, x, l), Self::Batch(b, y, r)) => {
                a.ptr_addr() == b.ptr_addr() && x == y && l.same_pull(r)
            }
            _ => false,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Seed {
    pub key: DemandKey,
    pub priority: DispatchPriority,
    sequence: u64,
}

impl Seed {
    /// A refusal of the enlarged range restores the seed's original funding.
    fn transfer_policy(self) -> TransferPolicy {
        match self.priority {
            DispatchPriority::Pioneer | DispatchPriority::Demand => TransferPolicy::Required,
            DispatchPriority::Speculative => TransferPolicy::Speculative,
        }
    }

    /// Price the bytes and alignment in the actual offer. A contained
    /// subscriber neither enlarges a seed nor makes transport errors retryable.
    fn price(self, demand: &StripeDemand, read: ByteRead, members: &[DemandKey]) -> TransferPolicy {
        if members.len() == 1 || !self.priority.is_required() {
            return self.transfer_policy();
        }
        let seed = members[0].0;
        if read == seed && read.alignment() == seed.alignment() {
            return TransferPolicy::Required;
        }
        let required = |key: &DemandKey| demand.entries[key].has_required_seed();
        if members.iter().all(required) {
            return TransferPolicy::OptionalCoalescing;
        }
        // One required request keeps its original offset. Coalescing two
        // required ranges can legitimately align their common start down.
        let mut start = u64::MAX;
        let mut end = 0;
        let mut alignment = seed.alignment();
        let mut count = 0;
        for key in members.iter().filter(|key| required(key)) {
            let Some(span) = key.0.response_range(None) else {
                return TransferPolicy::Speculative;
            };
            count += 1;
            start = start.min(span.start);
            end = end.max(span.end);
            alignment = alignment.max(key.0.alignment());
        }
        let expected_start = start & !(usize::from(alignment) as u64 - 1);
        if count > 1
            && alignment == read.alignment()
            && read.response_range(None) == Some(expected_start..end)
            && crate::kernel::coalesce::covered_by_demand(
                members
                    .iter()
                    .filter_map(|key| key.0.response_range(None).map(|span| (span, required(key)))),
            )
        {
            TransferPolicy::OptionalCoalescing
        } else {
            TransferPolicy::Speculative
        }
    }

    pub fn seed_key(self) -> SeedKey {
        (self.priority, self.sequence)
    }

    fn is_current(self, stripe_demand: &StripeDemand) -> bool {
        stripe_demand.entries.get(&self.key).is_some_and(|entry| matches!(
            entry.state, DemandEntryState::Wanted { seed_key: Some(token) } if token == self.seed_key()
        ))
    }

    /// An upgrade, another dispatch, or cancellation may have consumed this
    /// seed key while the executor was obtaining memory.
    pub fn restore(self, stripe_demand: &mut StripeDemand) -> bool {
        if self.is_current(stripe_demand) {
            stripe_demand.seeds.restore(self.seed_key(), self.key);
            true
        } else {
            false
        }
    }
}

pub(super) enum ReadFunding {
    Funded(TransferCharge),
    Wait,
    DeclineSpeculation,
    Denied(VortexError),
}

pub(super) struct ReadOffer {
    pub seed: Seed,
    read: ByteRead,
    member_keys: ReadMemberKeys,
    transfer_policy: TransferPolicy,
}

impl ReadOffer {
    pub fn take(
        stripe_demand: &mut StripeDemand,
        session: Option<SessionId>,
        remaining: Option<usize>,
        pass: Pass,
        after: Option<SeedKey>,
        coalesce: Option<CoalesceConfig>,
        scheduler: &IoScheduler,
    ) -> Option<Self> {
        let ((priority, sequence), key) = match session {
            Some(id) => stripe_demand
                .seeds
                .first_matching(pass, after, |key| stripe_demand.entries[&key].seeds_for(id)),
            None => stripe_demand.seeds.fitting(pass, after, remaining),
        }?;
        let (read, placement) = key;
        let limit = if priority == DispatchPriority::Pioneer {
            None
        } else {
            remaining
        };
        if limit.is_some_and(|free| read.len() > free) {
            return None;
        }
        let alignment = stripe_demand.entries.get(&key)?.alignment();
        let seed = Seed {
            key,
            priority,
            sequence,
        };
        stripe_demand.seeds.remove((priority, sequence));

        let (read, member_keys) = match read {
            ByteRead::Suffix { .. } => (read, smallvec::smallvec![key]),
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } => {
                let config = coalesce
                    .filter(|_| stripe_demand.can_coalesce(key))
                    .map(|mut c| {
                        // Only the first indispensable request can exceed a byte
                        // window. Optional neighbors still have to fit.
                        if scheduler.limits.in_flight_bytes != 0 {
                            c.max_span_bytes = c
                                .max_span_bytes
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
                                    .saturating_sub(pool.device_active_bytes(dev))
                                    .saturating_sub(pool.device_resident_bytes(dev)),
                            };
                            c.max_span_bytes = c.max_span_bytes.min(free as u64);
                        }
                        c
                    });
                let (physical, member_keys) = stripe_demand
                    .plan_coalesced_range(placement, offset, len, alignment, config, session);
                if scheduler.requires_in_place(placement)
                    && (!stripe_demand.accepts_backing(physical, &member_keys, physical.len())
                        || member_keys.iter().any(|key| {
                            !physical.preserves_alignment(key.0)
                                || stripe_demand.entries[key].has_retry()
                        }))
                {
                    (
                        read.with_alignment(alignment),
                        smallvec::smallvec![member_keys[0]],
                    )
                } else {
                    (physical, member_keys)
                }
            }
        };
        let transfer_policy = seed.price(stripe_demand, read, &member_keys);
        Some(Self {
            seed,
            read,
            member_keys,
            transfer_policy,
        })
    }

    pub fn required_subscriber(
        &self,
        stripe_demand: &StripeDemand,
        session: Option<SessionId>,
    ) -> Option<(usize, RequiredSubscriber)> {
        stripe_demand
            .entries
            .get(&self.seed.key)?
            .subscribers
            .iter()
            .enumerate()
            .filter(|(_, f)| {
                session.is_none_or(|id| id == f.session_id)
                    && f.priority.is_some_and(|priority| priority.is_required())
            })
            .filter_map(|(index, f)| {
                let subscriber = match &f.sink {
                    CompletionSink::Inbox(_, id) => RequiredSubscriber::Inbox(f.session_id, *id),
                    CompletionSink::Batch { batch, slot } => {
                        RequiredSubscriber::Batch(batch.clone(), *slot, batch.demand_origin()?)
                    }
                };
                Some((index, subscriber))
            })
            // A shared dependency of the oldest incomplete retry must
            // be priced for that same pull even when it subscribed last.
            .min_by_key(|(_, s)| match s {
                RequiredSubscriber::Batch(_, _, DemandOrigin::Pull(_, partial)) => {
                    (true, partial.unwrap_or(u64::MAX))
                }
                _ => (false, 0),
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
        matches!(self.transfer_policy, TransferPolicy::Required)
            && self.seed.priority == DispatchPriority::Pioneer
    }

    pub fn unmetered(&self) -> TransferCharge {
        TransferCharge {
            bytes: self.read.len(),
            permit: None,
        }
    }

    /// The physical range is a performance choice. A shortage can strip
    /// neighbors from the offer, never from their own outstanding demand.
    /// Only an indispensable seed can evict cached data or request progress.
    pub fn try_fund(&mut self, budget: &SegmentBudget) -> ReadFunding {
        let placement = self.seed.key.1;
        let granted = |permit: ActiveBytesPermit| {
            ReadFunding::Funded(TransferCharge {
                bytes: permit.bytes(),
                permit: Some(permit),
            })
        };
        if self.member_keys.len() > 1 && !matches!(self.transfer_policy, TransferPolicy::Required) {
            if let Ok(Some(permit)) =
                budget.acquire_transfer(self.read.len(), placement, self.transfer_policy)
            {
                return granted(permit);
            }
            self.read = self.member_keys[0].0;
            self.member_keys.truncate(1);
        }
        let bytes = self.read.len();
        self.transfer_policy = self.seed.transfer_policy();
        match budget.acquire_transfer(bytes, placement, self.transfer_policy) {
            Ok(Some(permit)) => granted(permit),
            _ if matches!(self.transfer_policy, TransferPolicy::Speculative) => {
                ReadFunding::DeclineSpeculation
            }
            Ok(None) => ReadFunding::Wait,
            Err(err) => ReadFunding::Denied(err),
        }
    }

    /// The seed's generation protects against cancellation followed by an
    /// identical request. A required neighbor can lose its final subscriber
    /// during funding and leave only a hint. Reprice the span in that case.
    pub fn valid(&self, stripe_demand: &StripeDemand, session: Option<SessionId>) -> bool {
        !stripe_demand.retired
            && self.seed.is_current(stripe_demand)
            && stripe_demand.accepts_backing(self.read, &self.member_keys, self.read.len())
            && self.member_keys.iter().all(|key| {
                stripe_demand.entries.get(key).is_some_and(|entry| {
                    matches!(entry.state, DemandEntryState::Wanted { .. })
                        // Another driver may have failed a mixed read and
                        // requeued this neighbor in isolation during funding.
                        && (self.member_keys.len() == 1 || stripe_demand.can_coalesce(*key))
                        && entry.alignment() == key.0.alignment()
                        && (key.1.is_host() || self.read.preserves_alignment(key.0))
                        && session.is_none_or(|id| if *key == self.seed.key {
                            entry.seeds_for(id)
                        } else {
                            entry.has_session(id)
                        })
                })
            })
            // Funding can invoke host callbacks that withdraw a sponsor.
            // Revalidate coverage before publishing the priced transfer.
            && self.seed.price(stripe_demand, self.read, &self.member_keys) == self.transfer_policy
    }

    pub(super) fn efficiency_bytes(&self) -> (u64, u64) {
        let byte_len = |read: crate::io::ByteRead| -> u64 {
            match read {
                crate::io::ByteRead::Range { len_bytes, .. }
                | crate::io::ByteRead::Suffix { len_bytes } => u64::from(len_bytes),
            }
        };
        let physical_bytes = byte_len(self.read);
        let logical_bytes = self
            .member_keys
            .iter()
            .fold(0u64, |acc, k| acc.saturating_add(byte_len(k.0)));
        (logical_bytes, physical_bytes)
    }

    pub fn commit(
        self,
        stripe_demand: &mut StripeDemand,
        shard: &ObjectShard,
        stripe: usize,
        reservation: PhysicalReadReservation,
    ) -> PhysicalRead {
        // Four stripe bits leave 28 sequence bits. Do not reuse a live ID.
        let seq = loop {
            let id = (stripe_demand.next_read_seq << 4) | (stripe as u32 & 0xF);
            stripe_demand.next_read_seq = stripe_demand.next_read_seq.wrapping_add(1);
            if !stripe_demand.in_flight.contains_key(&id) {
                break id;
            }
        };
        let id = PhysicalReadId::pack(shard.id, seq);
        let placement = self.seed.key.1;
        stripe_demand.commit_coalesced_members(&self.member_keys);
        let speculative_span = matches!(self.transfer_policy, TransferPolicy::Speculative);
        stripe_demand.in_flight.insert(
            seq,
            InFlightGroup {
                physical_read: self.read,
                placement,
                reservation,
                member_keys: self.member_keys,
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
