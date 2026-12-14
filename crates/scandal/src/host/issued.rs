//! Ownership of host operations begins when a read leaves the scheduler.
//! The scheduler keeps the physical credit. Only the host knows when the
//! corresponding operation has finished accessing the resource.

use std::ops::Deref;
use std::sync::Arc;

use vortex_error::{SharedVortexResult, vortex_err};

use crate::io::{IoScheduler, PhysicalRead, PhysicalReadId, PhysicalReadResult, SessionId};

/// A drained batch owns the unconsumed tail, even when a driver panics
/// before starting all reads. Each item transfers its acknowledgement to
/// the host operation. Use [`IoScheduler::issue_reads`] for a borrowed batch or
/// [`IoScheduler::issue_owned_reads`] for independent tasks.
pub type IssuedReads<S> = std::vec::IntoIter<(PhysicalRead, ReadCompletion<S>)>;

impl IoScheduler {
    /// Issue a structured batch. Keep all operations within this borrow.
    pub fn issue_reads(&self, session: Option<SessionId>, max: usize) -> IssuedReads<&Self> {
        issue(self, session, max)
    }

    /// Issue operations that can move to an independent task or worker.
    pub fn issue_owned_reads(
        self: &Arc<Self>,
        session: Option<SessionId>,
        max: usize,
    ) -> IssuedReads<Arc<Self>> {
        issue(Arc::clone(self), session, max)
    }
}

// Only a shared reference or Arc can reach this function. Install a
// guard at commit, before any further admission callbacks. Vec drop glue
// continues retiring the tail even if cancellation wakes a panicking task.
fn issue<S: Deref<Target = IoScheduler> + Clone>(
    scheduler: S,
    session: Option<SessionId>,
    max: usize,
) -> IssuedReads<S> {
    let mut reads = Vec::new();
    scheduler.take_reads_inner(session, max, &mut reads, |read| {
        let ack = ReadCompletion {
            scheduler: scheduler.clone(),
            id: Some(read.id),
        };
        (read, ack)
    });
    reads.into_iter()
}

/// The right and obligation to acknowledge one issued operation.
///
/// Keep this with the actual transport until it finishes or is cancelled.
/// Dropping the token acknowledges cancellation. For detached work, move
/// the token into that work. Dropping its join handle cannot stop it.
#[must_use]
pub struct ReadCompletion<S: Deref<Target = IoScheduler> = Arc<IoScheduler>> {
    scheduler: S,
    id: Option<PhysicalReadId>,
}

impl<S: Deref<Target = IoScheduler>> ReadCompletion<S> {
    /// The scheduler that supplied the read, for observations and cancellation.
    pub fn scheduler(&self) -> &IoScheduler {
        &self.scheduler
    }

    pub(crate) fn into_raw(mut self) {
        self.id = None;
    }

    /// Deliver exactly one result to the original scheduler and physical ID.
    /// Returns the payload length observed during settlement, or zero when
    /// no payload was measured. A device buffer is measured only by the scheduler.
    pub fn complete(mut self, result: SharedVortexResult<PhysicalReadResult>) -> usize {
        // A wake may reenter the scheduler or unwind.
        if let Some(id) = self.id.take() {
            self.scheduler.complete_measured(id, result)
        } else {
            0
        }
    }
}

impl<S: Deref<Target = IoScheduler>> Drop for ReadCompletion<S> {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            cancel(&self.scheduler, id);
        }
    }
}

fn cancel(scheduler: &IoScheduler, id: PhysicalReadId) {
    scheduler.complete(
        id,
        Err(Arc::new(vortex_err!(
            "host read cancelled before completion"
        ))),
    );
}

#[cfg(test)]
mod tests;
