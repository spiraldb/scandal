//! On-demand diagnostics for a blocked driver. No clock or event sink in the poll path.

use super::{PendingNodeTask, ScanWorker, WorkerSuspension, WorkerTask};
use crate::scan::{SchedulingStopReason, WorkSource};

/// The dependency that caused a worker to park. Any competing wake
/// invalidates the wait, even if the original dependency is still pending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerWaitReason {
    /// The host must return issued compute before this worker can advance.
    HostCompute,
    /// Waiting for peers to finish their reduction phase.
    Reduction,
    /// Waiting for a gap at the head of the ordered output.
    OrderedOutput,
    /// Waiting for local work, a peer handoff or shared input progress.
    Input,
}

/// Local dependencies behind the latest poll. Several can be active at once.
/// Counts describe logical work. Physical reads may be shared across workers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerDependencies {
    pub read_batch_count: usize,
    pub metadata_count: usize,
    pub evidence_count: usize,
    pub delete_count: usize,
    /// Outstanding async leaf reads and early filters, including siblings in one morsel.
    pub async_leaf_count: usize,
    /// Unnest pages waiting for ordered delivery or element-zone evidence.
    pub unnest_count: usize,
    pub cache_count: usize,
    pub ready_compute_count: usize,
    /// Includes executed results still owned by the host.
    pub outstanding_compute_count: usize,
    pub wait_reason: Option<WorkerWaitReason>,
    pub next_delivery_row: Option<u64>,
    /// Most recent successful claim.
    pub last_source: Option<WorkSource>,
    /// Most recent scheduling decision. Some waits bypass scheduling.
    pub stop_reason: Option<SchedulingStopReason>,
}

impl WorkerDependencies {
    /// The scheduler explicitly reported a full pending-open target or permit pool.
    /// A failed optional metadata or prefix claim may instead report the outstanding
    /// feedback or ordered head. Inspect the pool directly for current capacity.
    #[must_use]
    pub const fn waiting_for_expansion_capacity(&self) -> bool {
        matches!(
            self.stop_reason,
            Some(SchedulingStopReason::ExpansionCapacity)
        )
    }

    #[must_use]
    pub const fn runahead_capped(&self) -> bool {
        matches!(self.stop_reason, Some(SchedulingStopReason::Window))
    }
}

impl ScanWorker {
    /// Inspect scheduling dependencies without advancing the worker or polling a future.
    #[must_use]
    pub fn dependencies(&self) -> WorkerDependencies {
        let deque = self.registration.deque.summary();
        let mut result = WorkerDependencies {
            outstanding_compute_count: self.compute_issuer.outstanding(),
            wait_reason: match &self.suspension {
                Some(WorkerSuspension::Park { reason, host, .. }) if !host.has_advanced() => {
                    Some(*reason)
                }
                _ => None,
            },
            read_batch_count: deque.pending_count,
            ready_compute_count: deque.ready_count,
            next_delivery_row: self
                .registration
                .output
                .order_buffer()
                .map(|buffer| buffer.next_delivery_row()),
            last_source: self.scheduling.last_source,
            stop_reason: self.scheduling.stop_reason,
            ..WorkerDependencies::default()
        };
        for slot in self.pipeline.local() {
            result.ready_compute_count += slot.queued_format_jobs();
            match slot {
                WorkerTask::AwaitHead(_) => result.unnest_count += 1,
                WorkerTask::ReadyCompute { .. } => result.ready_compute_count += 1,
                WorkerTask::PendingEvidence { .. } => result.evidence_count += 1,
                WorkerTask::PendingKv { .. } => result.cache_count += 1,
                WorkerTask::PendingNodeTask { pending, .. } => match pending {
                    PendingNodeTask::Lazy { .. } => result.metadata_count += 1,
                    PendingNodeTask::Delete { .. } => result.delete_count += 1,
                    PendingNodeTask::AsyncLeafReads { tasks, .. } => {
                        result.async_leaf_count += tasks.len()
                    }
                    PendingNodeTask::AsyncLeafFilter { .. } => result.async_leaf_count += 1,
                    PendingNodeTask::UnnestElemZones { .. } => result.unnest_count += 1,
                },
            }
        }
        result
    }
}
