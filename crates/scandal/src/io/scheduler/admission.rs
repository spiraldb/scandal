//! Diagnostic view of scheduler demand, physical I/O and retained host data.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::demand::CoalescedSlab;
use super::{EntryState, IoScheduler};
use crate::io::IoRequest;

/// Scheduler-wide gauges across all queries sharing the scheduler.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IoAdmission {
    /// Distinct logical requests seeded for dispatch. Passive announcements are excluded.
    pub queued_reads: usize,
    /// Requested bytes before coalescing, counting each seeded request once.
    pub queued_bytes: usize,
    /// Physical reads handed to the host and still awaiting completion.
    pub submitted_reads: usize,
    /// Bytes reserved for those physical reads, including coalesced gaps.
    pub submitted_bytes: usize,
    /// Reclaimable host bytes in held slices and coalesced slabs.
    pub retained_bytes: usize,
}

#[derive(PartialEq, Eq)]
enum Commitment {
    Pending,
    Resident,
}

impl IoScheduler {
    /// A hint only. Demand can race this lookup and always joins through flush.
    pub(crate) fn read_is_committed(&self, request: IoRequest) -> bool {
        self.commitment(request).is_some()
    }

    /// Check availability without slicing or realigning a buffer. Ordinary
    /// demand still handles any eviction between this check and consumption.
    pub(crate) fn read_is_resident(&self, request: IoRequest) -> bool {
        self.commitment(request) == Some(Commitment::Resident)
    }

    fn commitment(&self, request: IoRequest) -> Option<Commitment> {
        let shard = self.shard(request.target.object)?;
        let read = request.target.read.resolve_suffix(shard.object_len());
        let index = shard.sub_shard_for_read(read);
        let demand = shard.sub_shards[index].demand.lock();
        let key = (read, request.placement());
        match demand.entries.get(&key).map(|entry| &entry.state) {
            Some(EntryState::Wanted { seed_key: None }) => None,
            Some(EntryState::Held { .. }) => Some(Commitment::Resident),
            Some(_) => Some(Commitment::Pending),
            None => CoalescedSlab::lookup(&demand.gap_slabs, key).map(|_| Commitment::Resident),
        }
    }

    pub(super) fn retained_host_bytes(&self) -> usize {
        self.gap_slab_bytes
            .0
            .load(Ordering::Relaxed)
            .saturating_add(self.held_host_bytes.0.load(Ordering::Relaxed))
    }

    /// Samples live admission for diagnostics. The snapshot can span concurrent transitions.
    /// This visits registered objects and locks only seeded sub-shards, so sample explicitly
    /// outside the dispatch and polling loops.
    #[must_use]
    pub fn admission(&self) -> IoAdmission {
        // Release the registry before taking a demand lock. Seed rings can contain stale
        // copies after promotion or cancellation, so count the canonical entries instead.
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
        let mut queued_reads = 0;
        let mut queued_bytes = 0usize;
        for (shard, mask) in seeded {
            for (index, sub) in shard.sub_shards.iter().enumerate() {
                if mask & (1 << index) == 0 {
                    continue;
                }
                let demand = sub.demand.lock();
                for ((read, _), entry) in &demand.entries {
                    if matches!(entry.state, EntryState::Wanted { seed_key: Some(_) }) {
                        queued_reads += 1;
                        queued_bytes = queued_bytes.saturating_add(read.len());
                    }
                }
            }
        }
        IoAdmission {
            queued_reads,
            queued_bytes,
            submitted_reads: self.in_flight_reads(),
            submitted_bytes: self.in_flight_bytes(),
            retained_bytes: self.retained_host_bytes(),
        }
    }
}
