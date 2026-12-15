//! A host can retain a future claim without keeping a worker or pump alive.
//! Both join and retirement use the same registry as the stealable deques.

use std::ops::Deref;
use std::sync::Arc;
use vortex_error::{VortexResult, vortex_err};

use super::{Scan, SharedScan, SubtreeRanking};
use crate::budget::segment_budget::InputProgressGuard;
use crate::scan::frontier::{PartitionRun, PendingSubtree};
use crate::scan::steal::WorkerDeque;
use crate::sync::CallbackPanicGuard;

/// A right to resume this execution, including between partition polls.
/// Dropping the final right after the last worker retires cancels any backlog.
/// A bare scan without these rights permits replacement workers indefinitely.
#[must_use]
pub struct ScanLease(Arc<Scan>);

impl Scan {
    /// Successful completion after all workers have handed back their work.
    /// Lease holders may still attach a worker to observe EOF.
    /// Unlike [`Self::shared_work_exhausted`], private work rules out completion.
    /// Returns the execution error on failure or cancellation, so a host
    /// cannot confuse discarded queues with successful completion.
    pub fn is_drained(&self) -> VortexResult<bool> {
        let registry = self.shared_scan.steal_pool.registry.read();
        let drained = registry.deques.is_empty()
            && self.shared_scan.frontier.is_exhausted()
            && self.shared_scan.queued_delivery() == 0;
        // Cancellation publishes its error before discarding queues.
        if self.is_cancelled() {
            return Err(self
                .shared_scan
                .failure()
                .unwrap_or_else(|| vortex_err!("scan cancelled")));
        }
        Ok(drained)
    }

    /// Acquire a lease before publishing a lazy partition or a shared run.
    pub fn acquire_lease(self: &Arc<Self>) -> ScanLease {
        let mut registry = self.shared_scan.steal_pool.registry.write();
        *registry.lease_count.get_or_insert(0) += 1;
        ScanLease(Arc::clone(self))
    }
}

impl ScanLease {
    /// The execution reserved by this lease.
    #[must_use]
    pub fn scan(&self) -> &Arc<Scan> {
        &self.0
    }
}

impl Drop for ScanLease {
    fn drop(&mut self) {
        self.0.shared_scan.retire(Departure::Lease);
    }
}

// A bare Scan is the host's only way to create another worker. Once a
// host opts into explicit participation, only its reserved rights count.
enum Departure<'a> {
    Handle,
    Lease,
    Worker(&'a Arc<WorkerDeque>),
}

impl Drop for Scan {
    fn drop(&mut self) {
        self.shared_scan.retire(Departure::Handle);
    }
}

/// Keeps the deque registered through the entire handoff, including
/// destruction of the worker's private continuations.
pub(in crate::scan) struct WorkerRegistration {
    published_subtree: bool,
    pub(in crate::scan) index: usize,
    pub(in crate::scan) shared_scan: Arc<SharedScan>,
    pub(in crate::scan) deque: Arc<WorkerDeque>,
    // Live from the beginning of Worker::drop through the final registry
    // decision. A synchronous wake cannot see a gap before backlog cleanup.
    pub(in crate::scan) handoff: Option<InputProgressGuard>,
}

impl WorkerRegistration {
    pub(in crate::scan) fn publish(
        &mut self,
        subtree: PendingSubtree,
        ranking: Option<&SubtreeRanking>,
    ) {
        self.published_subtree = true;
        self.frontier.publish(subtree, ranking);
    }

    pub(in crate::scan) fn advance_prefix(&mut self, run: &Arc<PartitionRun>, next: u64) {
        self.published_subtree |= self.frontier.advance_prefix(run, next);
    }

    pub(in crate::scan) fn retry_metadata_load(&mut self, subtree: PendingSubtree) {
        self.published_subtree = true;
        self.frontier.retry_metadata_load(subtree);
    }

    // The publisher owes a fallback, never a worker that merely saw a
    // child it could not admit. Peers can claim it during this turn.
    pub(in crate::scan) fn finish_publication(&mut self) {
        if std::mem::take(&mut self.published_subtree) {
            self.frontier.finish_publication();
        }
    }
}

impl Deref for WorkerRegistration {
    type Target = SharedScan;

    fn deref(&self) -> &Self::Target {
        &self.shared_scan
    }
}

impl Drop for WorkerRegistration {
    fn drop(&mut self) {
        let _callbacks = CallbackPanicGuard::enter();
        self.deque.clear();
        if self.shared_scan.topk_gate.abandon(self.index) {
            self.steal_pool.notify_all();
        }
        self.shared_scan.retire(Departure::Worker(&self.deque));
    }
}

impl SharedScan {
    pub(in crate::scan) fn register(self: &Arc<Self>, cap: usize) -> Option<WorkerRegistration> {
        let (index, deque) = self.steal_pool.try_register(cap)?;
        Some(WorkerRegistration {
            handoff: None,
            published_subtree: false,
            index,
            shared_scan: Arc::clone(self),
            deque,
        })
    }

    pub(super) fn inputs_drained(&self) -> bool {
        self.steal_pool.registry.read().deques.is_empty() && self.frontier.is_exhausted()
    }

    fn retire(&self, departure: Departure<'_>) {
        let _callbacks = CallbackPanicGuard::enter();
        let (drained, cancel) = {
            let mut registry = self.steal_pool.registry.write();
            match departure {
                Departure::Worker(deque) => registry.remove(deque),
                Departure::Lease => {
                    let Some(count) = &mut registry.lease_count else {
                        unreachable!("a lease reserves its scan at construction")
                    };
                    debug_assert_ne!(*count, 0);
                    *count -= 1;
                }
                Departure::Handle => {
                    // Explicit leases keep the handle alive. They
                    // have already retired when its final Arc drops.
                    if let Some(remaining) = registry.lease_count {
                        debug_assert_eq!(remaining, 0);
                        return;
                    }
                    registry.lease_count = Some(0);
                }
            }
            if !registry.deques.is_empty() {
                return;
            }
            let drained = self.frontier.is_exhausted();
            let cancel = registry.lease_count == Some(0)
                && (!drained || self.queued_delivery() > 0)
                && self.request_cancel();
            (drained, cancel)
        };
        // No driver callback, destructor or wake may run under membership.
        if cancel {
            self.discard();
        } else if drained && matches!(departure, Departure::Worker(_)) {
            self.bindings.dictionaries.close();
            self.io_scope.clear();
        }
    }
}
