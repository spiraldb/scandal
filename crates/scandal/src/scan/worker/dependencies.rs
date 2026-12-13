//! On-demand diagnostics for a blocked driver. No clock or event sink in the poll path.

use super::{PendingNodeTask, ScanWorker, WorkerTask};
use crate::scan::{AdmissionStop, WorkSource};

/// Local dependencies behind the latest poll. Several can be active at once.
/// Counts describe logical work. Physical reads may be shared across workers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerDependencies {
    pub read_batch_count: usize,
    pub metadata_count: usize,
    pub evidence_count: usize,
    pub delete_count: usize,
    pub nested_count: usize,
    pub cache_count: usize,
    pub ready_compute_count: usize,
    pub waiting_for_file_grant: bool,
    pub next_delivery_row: Option<u64>,
    pub runahead_capped: bool,
    /// Most recent successful claim and latest reason for ending admission.
    pub last_source: Option<WorkSource>,
    pub admission_stop: Option<AdmissionStop>,
}

impl ScanWorker {
    /// Inspect scheduling dependencies without advancing the worker or polling a future.
    #[must_use]
    pub fn dependencies(&self) -> WorkerDependencies {
        let deque = self.registration.deque.summary();
        let mut result = WorkerDependencies {
            read_batch_count: deque.pending_count,
            ready_compute_count: deque.ready_count,
            waiting_for_file_grant: self.scheduling.stopped == Some(AdmissionStop::FileGrant),
            next_delivery_row: self
                .registration
                .output
                .order_buffer()
                .map(|buffer| buffer.next_delivery_row()),
            runahead_capped: self.scheduling.stopped == Some(AdmissionStop::Window),
            last_source: self.scheduling.last_source,
            admission_stop: self.scheduling.stopped,
            ..WorkerDependencies::default()
        };
        for slot in &self.slots {
            match slot {
                WorkerTask::AwaitHead(_) => result.nested_count += 1,
                WorkerTask::ReadyCompute { .. } => result.ready_compute_count += 1,
                WorkerTask::PendingEvidence { .. } => result.evidence_count += 1,
                WorkerTask::PendingKv { .. } => result.cache_count += 1,
                WorkerTask::PendingNodeTask { pending, .. } => match pending {
                    PendingNodeTask::Lazy { .. } => result.metadata_count += 1,
                    PendingNodeTask::Delete { .. } => result.delete_count += 1,
                    PendingNodeTask::MorselNested { .. }
                    | PendingNodeTask::NestedFilter { .. }
                    | PendingNodeTask::UnnestElemZones { .. } => result.nested_count += 1,
                },
            }
        }
        result
    }
}
