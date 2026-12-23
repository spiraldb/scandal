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
        issue(self, session, max, false)
    }

    /// Issue operations that can move to an independent task or worker.
    pub fn issue_owned_reads(
        self: &Arc<Self>,
        session: Option<SessionId>,
        max: usize,
    ) -> IssuedReads<Arc<Self>> {
        issue(Arc::clone(self), session, max, false)
    }

    /// Issue operations intended to execute synchronously inline on the calling thread.
    ///
    /// Inline reads count toward [`IoScheduler::in_flight_reads`] and concurrency limits, but
    /// do not increment [`IoScheduler::non_inline_in_flight_reads`] unless promoted via
    /// [`ReadCompletion::promote_to_background`].
    pub fn issue_inline_reads(
        self: &Arc<Self>,
        session: Option<SessionId>,
        max: usize,
    ) -> IssuedReads<Arc<Self>> {
        issue(Arc::clone(self), session, max, true)
    }
}

// Only a shared reference or Arc can reach this function. Install a
// guard at commit, before any further admission callbacks. Vec drop glue
// continues retiring the tail even if cancellation wakes a panicking task.
fn issue<S: Deref<Target = IoScheduler> + Clone>(
    scheduler: S,
    session: Option<SessionId>,
    max: usize,
    inline: bool,
) -> IssuedReads<S> {
    let mut reads = Vec::new();
    scheduler.take_reads_inner(session, max, inline, &mut reads, |read| {
        let ack = ReadCompletion {
            scheduler: scheduler.clone(),
            id: Some(read.id),
            inline,
            promoted_non_inline: false,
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
    inline: bool,
    promoted_non_inline: bool,
}

impl<S: Deref<Target = IoScheduler>> ReadCompletion<S> {
    /// The scheduler that supplied the read, for observations and cancellation.
    pub fn scheduler(&self) -> &IoScheduler {
        &self.scheduler
    }

    /// Promotes an inline read to non-inline/background tracking before handing it off to
    /// asynchronous execution. Idempotent and a no-op for non-inline reads.
    pub fn promote_to_background(&mut self) {
        if self.inline && self.id.is_some() {
            self.inline = false;
            self.promoted_non_inline = true;
            self.scheduler.add_non_inline_in_flight();
        }
    }

    pub(crate) fn into_raw(mut self) {
        debug_assert!(!self.promoted_non_inline);
        self.id = None;
    }

    /// Deliver exactly one result to the original scheduler and physical ID.
    /// Returns the payload length observed during settlement, or zero when
    /// no payload was measured. A device buffer is measured only by the scheduler.
    pub fn complete(mut self, result: SharedVortexResult<PhysicalReadResult>) -> usize {
        // A wake may reenter the scheduler or unwind; `Drop` releases any
        // `promoted_non_inline` count deterministically on return or unwind.
        if let Some(id) = self.id.take() {
            self.scheduler.complete_measured(id, result)
        } else {
            0
        }
    }
}

struct PromotedNonInlineGuard<'a>(&'a IoScheduler);

impl Drop for PromotedNonInlineGuard<'_> {
    fn drop(&mut self) {
        self.0.sub_non_inline_in_flight();
    }
}

impl<S: Deref<Target = IoScheduler>> Drop for ReadCompletion<S> {
    fn drop(&mut self) {
        let _promoted = self
            .promoted_non_inline
            .then(|| PromotedNonInlineGuard(&self.scheduler));
        self.promoted_non_inline = false;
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
