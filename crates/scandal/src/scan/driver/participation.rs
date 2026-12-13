//! A host can retain a future claim without keeping a worker or pump alive.
//! Both join and retirement use the same registry as the stealable deques.

use std::ops::Deref;
use std::sync::Arc;
use vortex_error::{VortexResult, vortex_err};

use super::{Scan, SharedScan};
use crate::budget::segment_budget::ConsumerTurn;
use crate::scan::steal::WorkerDeque;
use crate::sync::Callbacks;

/// A right to resume this execution, including between partition polls.
/// Dropping the final right after the last worker retires cancels any backlog.
/// A bare scan without these rights permits replacement workers indefinitely.
#[must_use]
pub struct ScanParticipant(Arc<Scan>);

impl Scan {
    /// Successful completion after all workers have handed back their work.
    /// Dormant participants may still attach a worker to observe EOF.
    /// Unlike [`Self::shared_work_exhausted`], private work rules out completion.
    /// Returns the execution error on failure or cancellation, so a host
    /// cannot confuse discarded queues with successful completion.
    pub fn is_drained(&self) -> VortexResult<bool> {
        let members = self.shared_scan.steal_pool.members.read();
        let drained = members.deques.is_empty()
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

    /// Reserve participation before publishing a lazy partition or a shared run.
    pub fn participate(self: &Arc<Self>) -> ScanParticipant {
        let mut members = self.shared_scan.steal_pool.members.write();
        *members.reservations.get_or_insert(0) += 1;
        ScanParticipant(Arc::clone(self))
    }
}

impl ScanParticipant {
    /// The execution reserved by this participant.
    #[must_use]
    pub fn scan(&self) -> &Arc<Scan> {
        &self.0
    }
}

impl Drop for ScanParticipant {
    fn drop(&mut self) {
        self.0.shared_scan.retire(Departure::Participant);
    }
}

// A bare Scan is the host's only way to create another worker. Once a
// host opts into explicit participation, only its reserved rights count.
enum Departure<'a> {
    Handle,
    Participant,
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
    pub(in crate::scan) index: usize,
    pub(in crate::scan) shared_scan: Arc<SharedScan>,
    pub(in crate::scan) deque: Arc<WorkerDeque>,
    // Live from the beginning of Worker::drop through the final registry
    // decision. A synchronous wake cannot see a gap before backlog cleanup.
    pub(in crate::scan) handoff: Option<ConsumerTurn>,
}

impl Deref for WorkerRegistration {
    type Target = SharedScan;

    fn deref(&self) -> &Self::Target {
        &self.shared_scan
    }
}

impl Drop for WorkerRegistration {
    fn drop(&mut self) {
        let _callbacks = Callbacks::enter();
        self.deque.clear();
        self.shared_scan.retire(Departure::Worker(&self.deque));
    }
}

impl SharedScan {
    pub(in crate::scan) fn register(self: &Arc<Self>, cap: usize) -> Option<WorkerRegistration> {
        let (index, deque) = self.steal_pool.try_register(cap)?;
        Some(WorkerRegistration {
            handoff: None,
            index,
            shared_scan: Arc::clone(self),
            deque,
        })
    }

    pub(super) fn inputs_drained(&self) -> bool {
        self.steal_pool.members.read().deques.is_empty() && self.frontier.is_exhausted()
    }

    fn retire(&self, departure: Departure<'_>) {
        let _callbacks = Callbacks::enter();
        let (drained, cancel) = {
            let mut members = self.steal_pool.members.write();
            match departure {
                Departure::Worker(deque) => members.remove(deque),
                Departure::Participant => {
                    let Some(count) = &mut members.reservations else {
                        unreachable!("a participant reserves its scan at construction")
                    };
                    debug_assert_ne!(*count, 0);
                    *count -= 1;
                }
                Departure::Handle => {
                    // Explicit participants keep the handle alive. They
                    // have already retired when its final Arc drops.
                    if let Some(remaining) = members.reservations {
                        debug_assert_eq!(remaining, 0);
                        return;
                    }
                    members.reservations = Some(0);
                }
            }
            if !members.deques.is_empty() {
                return;
            }
            let drained = self.frontier.is_exhausted();
            let cancel = members.reservations == Some(0)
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
