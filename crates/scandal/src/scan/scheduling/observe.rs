//! Optional execution-local observations of evidence decisions. The host owns
//! collection, timestamps and correlation with physical dispatch.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::{EvidenceAction, EvidenceCostInputs};
use crate::io::ReadTarget;
use crate::kernel::ObjectLatencyProfile;
use crate::plan::{EvidenceCost, IndexEvidence};
use crate::scan::EvidencePolicy;

/// Information available to the optimizer before any evidence read completes.
/// Forced controls can bypass pricing entirely.
#[derive(Clone, Copy, Debug)]
pub struct EvidenceCostSnapshot {
    pub cold_bytes: u64,
    pub profile: ObjectLatencyProfile,
    pub independent_work: bool,
    pub candidate: Option<ReadTarget>,
    pub complete_input: bool,
    /// Estimated room for the probe after allowing for the candidate page.
    pub probe_headroom_bytes: Option<usize>,
}

impl From<EvidenceCostInputs> for EvidenceCostSnapshot {
    fn from(cost_inputs: EvidenceCostInputs) -> Self {
        Self {
            cold_bytes: cost_inputs.cold_bytes,
            profile: cost_inputs.profile,
            independent_work: cost_inputs.independent_work,
            candidate: cost_inputs.overlap.map(|read| read.target),
            complete_input: cost_inputs.complete_input,
            probe_headroom_bytes: cost_inputs.probe_headroom_bytes,
        }
    }
}

/// Each ID identifies one binding within the execution. A decision may never
/// execute if a preceding proof discharges the obligation or the scan stops.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum EvidenceEvent {
    Planned {
        id: u64,
        conjunct: usize,
        generation: Option<u64>,
        field_path: bool,
        policy: EvidencePolicy,
        cost_snapshot: Option<EvidenceCostSnapshot>,
        index: Option<EvidenceCost>,
        zones: Option<EvidenceCost>,
        index_action: EvidenceAction,
        zone_action: EvidenceAction,
    },
    Repriced {
        id: u64,
        cost_snapshot: EvidenceCostSnapshot,
        cost: Option<EvidenceCost>,
        zones: bool,
        action: EvidenceAction,
    },
    /// Completed a deferred vectorized proof evaluation. The same zone
    /// table can serve both rejection and satisfaction.
    ZonesEvaluated {
        id: u64,
        satisfaction_by_slot: bool,
    },
    /// The input is available. Retire this pending optimization and keep its residual.
    InputReady {
        id: u64,
        target: ReadTarget,
    },
    ProbeStarted {
        id: u64,
    },
    /// The index's answer before nullable ancestors or generation scope
    /// restrict the strength of a proof.
    ProbeFinished {
        id: u64,
        rows: Option<u64>,
        exact: bool,
    },
    Armed {
        id: u64,
        target: ReadTarget,
    },
    /// Logical prefetch only. Count bytes at the host's physical dispatch.
    Prefetched {
        id: u64,
        target: ReadTarget,
    },
}

pub(in crate::scan) struct EvidenceObserver {
    next: AtomicU64,
    sink: Box<dyn Fn(EvidenceEvent) + Send + Sync>,
}

impl fmt::Debug for EvidenceObserver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EvidenceObserver").finish_non_exhaustive()
    }
}

impl EvidenceObserver {
    pub(in crate::scan) fn new(sink: impl Fn(EvidenceEvent) + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            next: AtomicU64::new(1),
            sink: Box::new(sink),
        })
    }

    pub(in crate::scan) fn emit(&self, event: EvidenceEvent) {
        (self.sink)(event);
    }

    pub(in crate::scan) fn start(&self, event: impl FnOnce(u64) -> EvidenceEvent) -> u64 {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.emit(event(id));
        id
    }

    pub(in crate::scan) fn finish(&self, id: u64, result: &IndexEvidence) {
        let rows = match result {
            IndexEvidence::Unknown => None,
            IndexEvidence::Candidates(rows) | IndexEvidence::Exact(rows) => Some(rows.len()),
        };
        self.emit(EvidenceEvent::ProbeFinished {
            id,
            rows,
            exact: matches!(result, IndexEvidence::Exact(_)),
        });
    }
}
