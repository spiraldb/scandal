//! Ownership of host operations begins when a read leaves the scheduler.
//! The scheduler keeps the physical credit. Only the host knows when the
//! corresponding operation has finished accessing the resource.

use std::ops::Deref;
use std::sync::Arc;

use vortex_error::{SharedVortexResult, vortex_err};

use crate::io::{IoScheduler, PhysicalRead, PhysicalReadId, ReadResult, SessionId};

/// A drained batch owns the unconsumed tail, even when a driver panics
/// before starting all reads. Each item transfers its acknowledgement to
/// the host operation. Use [`IoScheduler::issue_reads`] for a borrowed batch or
/// [`IoScheduler::issue_owned_reads`] for independent tasks.
#[must_use]
pub struct IssuedReads<S: Deref<Target = IoScheduler>> {
    scheduler: S,
    pending: Vec<PhysicalRead>,
}

impl IoScheduler {
    /// Issue a structured batch. Keep all operations within this borrow.
    pub fn issue_reads(&self, session: Option<SessionId>, max: usize) -> IssuedReads<&Self> {
        IssuedReads::take(self, session, max)
    }

    /// Issue operations that can move to an independent task or worker.
    pub fn issue_owned_reads(
        self: &Arc<Self>,
        session: Option<SessionId>,
        max: usize,
    ) -> IssuedReads<Arc<Self>> {
        IssuedReads::take(Arc::clone(self), session, max)
    }
}

impl<S: Deref<Target = IoScheduler>> IssuedReads<S> {
    // The only constructors use a shared reference or Arc. Cloning must
    // preserve the issuing scheduler even when read IDs overlap.
    fn take(scheduler: S, session: Option<SessionId>, max: usize) -> Self {
        // Establish the owner before entering admission. A callback could
        // unwind after an earlier reservation has already committed.
        let mut batch = Self {
            scheduler,
            pending: Vec::new(),
        };
        match session {
            Some(id) => batch
                .scheduler
                .take_reads_for_session(id, max, &mut batch.pending),
            None => batch.scheduler.take_reads(max, &mut batch.pending),
        };
        batch.pending.reverse();
        batch
    }

    /// Inspect routing before deciding which executor should own the batch.
    pub fn descriptors(&self) -> impl ExactSizeIterator<Item = &PhysicalRead> {
        self.pending.iter().rev()
    }
}

impl<S: Deref<Target = IoScheduler> + Clone> Iterator for IssuedReads<S> {
    type Item = (PhysicalRead, ReadAck<S>);

    fn next(&mut self) -> Option<Self::Item> {
        let id = self.pending.last()?.id;
        let ack = ReadAck {
            scheduler: self.scheduler.clone(),
            id: Some(id),
        };
        self.pending.pop().map(|read| (read, ack))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.pending.len();
        (n, Some(n))
    }
}

impl<S: Deref<Target = IoScheduler> + Clone> ExactSizeIterator for IssuedReads<S> {}

impl<S: Deref<Target = IoScheduler>> Drop for IssuedReads<S> {
    fn drop(&mut self) {
        for read in self.pending.drain(..) {
            cancel(&self.scheduler, read.id);
        }
    }
}

/// The right and obligation to acknowledge one issued operation.
///
/// Keep this with the actual transport until it finishes or is cancelled.
/// Dropping the token acknowledges cancellation. For detached work, move
/// the token into that work. Dropping its join handle cannot stop it.
#[must_use]
pub struct ReadAck<S: Deref<Target = IoScheduler> = Arc<IoScheduler>> {
    scheduler: S,
    id: Option<PhysicalReadId>,
}

impl<S: Deref<Target = IoScheduler>> ReadAck<S> {
    /// The scheduler that supplied the read, for observations and cancellation.
    pub fn scheduler(&self) -> &IoScheduler {
        &self.scheduler
    }

    /// Deliver exactly one result to the original scheduler and physical ID.
    pub fn complete(mut self, result: SharedVortexResult<ReadResult>) {
        // A wake may reenter the scheduler or unwind.
        if let Some(id) = self.id.take() {
            self.scheduler.complete(id, result);
        }
    }
}

impl<S: Deref<Target = IoScheduler>> Drop for ReadAck<S> {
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
