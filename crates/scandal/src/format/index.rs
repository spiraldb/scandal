//! Telemetry shared by a host engine and the membership indexes formats probe at run time.

use std::sync::atomic::{AtomicU64, Ordering};

/// Counts of run-time membership-index probes and the zones they refuted.
#[derive(Debug, Default)]
pub struct IndexProbeCounters {
    probes: AtomicU64,
    zones_pruned: AtomicU64,
}

/// A snapshot of [`IndexProbeCounters`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexProbeSnapshot {
    /// Index probes that ran.
    pub probes: u64,
    /// Zones the probes proved hold no matching row.
    pub zones_pruned: u64,
}

impl IndexProbeCounters {
    /// Records one probe.
    pub fn record_probe(&self) {
        self.record_probes(1);
    }

    /// Publish the probe count from a completed batch.
    pub fn record_probes(&self, probes: u64) {
        self.probes.fetch_add(probes, Ordering::Relaxed);
    }

    /// Records `zones` zones refuted by a probe.
    pub fn record_pruned(&self, zones: u64) {
        self.zones_pruned.fetch_add(zones, Ordering::Relaxed);
    }

    /// The counts so far.
    #[must_use]
    pub fn snapshot(&self) -> IndexProbeSnapshot {
        IndexProbeSnapshot {
            probes: self.probes.load(Ordering::Acquire),
            zones_pruned: self.zones_pruned.load(Ordering::Acquire),
        }
    }
}
