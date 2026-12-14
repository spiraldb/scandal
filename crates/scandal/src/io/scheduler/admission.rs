//! Diagnostic view of scheduler demand, physical I/O and retained host data.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::demand::CoalescedSlab;
use super::{DemandEntryState, IoScheduler};
use crate::io::IoRequest;

/// Scheduler-wide gauges across all queries sharing the scheduler.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IoResourceSnapshot {
    /// Distinct logical requests seeded for dispatch. Passive announcements are excluded.
    pub queued_logical_reads: usize,
    /// Requested bytes before coalescing, counting each seeded request once.
    pub queued_logical_bytes: usize,
    /// Physical reads handed to the host and still awaiting completion.
    pub in_flight_reads: usize,
    /// Bytes reserved for those physical reads, including coalesced gaps.
    pub in_flight_bytes: usize,
    /// Host references reclaimable from held slices and coalesced slabs.
    /// These may alias resident segment backing. Eviction need not refund the charge.
    pub reclaimable_host_bytes: usize,
}

#[derive(PartialEq, Eq)]
enum Commitment {
    Pending,
    Resident,
}

impl IoScheduler {
    /// A hint only. Demand can race this lookup and always joins through flush.
    pub(crate) fn read_commitment_hint(&self, request: IoRequest) -> bool {
        self.commitment(request).is_some()
    }

    /// Check availability without slicing or realigning a buffer. Ordinary
    /// demand still handles any eviction between this check and consumption.
    pub(crate) fn read_residency_hint(&self, request: IoRequest) -> bool {
        self.commitment(request) == Some(Commitment::Resident)
    }

    fn commitment(&self, request: IoRequest) -> Option<Commitment> {
        let shard = self.shard(request.target.object)?;
        let read = request.target.read.resolve_suffix(shard.object_len());
        let index = shard.sub_shard_for_read(read);
        let stripe_demand = shard.sub_shards[index].stripe_demand.lock();
        let key = (read, request.placement());
        let exact = self.hard_host(request.placement());
        match stripe_demand.entries.get(&key).map(|entry| &entry.state) {
            Some(DemandEntryState::Wanted { seed_key: None }) => None,
            Some(DemandEntryState::Held {
                alignment,
                backing_bytes,
                ..
            }) => self
                .cache_fits(key, *alignment, 0, *backing_bytes, exact)
                .then_some(Commitment::Resident),
            Some(_) => Some(Commitment::Pending),
            None => CoalescedSlab::lookup(self, &stripe_demand.gap_slabs, key, exact)
                .map(|_| Commitment::Resident),
        }
    }

    /// Samples live resource use for diagnostics. The snapshot can span concurrent transitions.
    /// This visits registered objects and locks only seeded sub-shards, so sample explicitly
    /// outside the dispatch and polling loops.
    #[must_use]
    pub fn resource_snapshot(&self) -> IoResourceSnapshot {
        // The ordered index contains only dispatchable seed keys. A provisional
        // offer is off the queue until admission returns its original seed key.
        let seeded: Vec<_> = self
            .registry
            .read()
            .by_id
            .values()
            .filter_map(|shard| {
                let mask = shard.seeded_mask.load(Ordering::Acquire);
                (mask != 0).then(|| (Arc::clone(shard), mask))
            })
            .collect();
        let mut queued_logical_reads = 0;
        let mut queued_logical_bytes = 0usize;
        for (shard, mask) in seeded {
            for (index, sub) in shard.sub_shards.iter().enumerate() {
                if mask & (1 << index) == 0 {
                    continue;
                }
                let stripe_demand = sub.stripe_demand.lock();
                for (read, _) in stripe_demand.seeds.queued() {
                    queued_logical_reads += 1;
                    queued_logical_bytes = queued_logical_bytes.saturating_add(read.len());
                }
            }
        }
        IoResourceSnapshot {
            queued_logical_reads,
            queued_logical_bytes,
            in_flight_reads: self.in_flight_reads(),
            in_flight_bytes: self.in_flight_bytes(),
            reclaimable_host_bytes: self.retained_stripes.bytes(),
        }
    }
}
