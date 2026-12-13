//! A host can retain a future claim without keeping a worker or pump alive.
//! Both join and retirement use the same registry as the stealable deques.

use std::ops::Deref;
use std::sync::Arc;

use super::{Scan, Work};
use crate::budget::segment_budget::ConsumerTurn;
use crate::scan::steal::WorkerDeque;
use crate::sync::Callbacks;

/// A right to resume this execution, including between partition polls.
/// Dropping the final right after the last worker retires cancels any backlog.
/// A bare scan without these rights permits replacement workers indefinitely.
#[must_use]
pub struct ScanParticipant(Arc<Scan>);

impl Scan {
    /// Reserve participation before publishing a lazy partition or a shared run.
    pub fn participate(self: &Arc<Self>) -> ScanParticipant {
        let mut members = self.work.steal_pool.members.write();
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
        self.0.work.retire(None);
    }
}

/// Keeps the deque registered through the entire handoff, including
/// destruction of the worker's private continuations.
pub(in crate::scan) struct Registration {
    // Live from the beginning of Worker::drop through the final registry
    // decision. A synchronous wake cannot see a gap before backlog cleanup.
    pub(in crate::scan) handoff: Option<ConsumerTurn>,
    pub(in crate::scan) index: usize,
    pub(in crate::scan) run: Arc<Work>,
    pub(in crate::scan) deque: Arc<WorkerDeque>,
}

impl Deref for Registration {
    type Target = Work;

    fn deref(&self) -> &Self::Target {
        &self.run
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let _callbacks = Callbacks::enter();
        self.deque.clear();
        self.run.retire(Some(&self.deque));
    }
}

impl Work {
    pub(in crate::scan) fn register(self: &Arc<Self>, cap: usize) -> Option<Registration> {
        let (index, deque) = self.steal_pool.try_register(cap)?;
        Some(Registration {
            handoff: None,
            index,
            run: Arc::clone(self),
            deque,
        })
    }

    pub(super) fn inputs_drained(&self) -> bool {
        self.steal_pool.members.read().deques.is_empty() && self.frontier.is_exhausted()
    }

    fn retire(&self, worker: Option<&Arc<WorkerDeque>>) {
        let _callbacks = Callbacks::enter();
        let (drained, cancel) = {
            let mut members = self.steal_pool.members.write();
            if let Some(deque) = worker {
                members.remove(deque);
            } else {
                let Some(count) = &mut members.reservations else {
                    unreachable!("a participant reserves its run at construction")
                };
                debug_assert_ne!(*count, 0);
                *count -= 1;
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
        } else if drained && worker.is_some() {
            self.bindings.dictionaries.close();
            self.io_scope.clear();
        }
    }
}
