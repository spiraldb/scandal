//! CPU requests belong to the suspended format operation. The future keeps
//! the typed receiver. Only the issuing operator can publish a completed reply.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, OnceLock, Weak};

use futures::channel::oneshot;
use parking_lot::Mutex;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_err};

use super::IoContext;

/// Only the resident fast path uses Inspect. Its caller polls once and
/// falls back to a scheduled operation when the result needs any work.
#[derive(Clone, Debug, Default)]
pub(crate) enum FormatDispatch {
    #[default]
    Inline,
    Inspect,
    Operator(Weak<FormatQueue>),
}

pub(crate) struct FormatJob(Box<dyn FnOnce(&mut ExecutionCtx) -> FormatReply + Send>);
pub(crate) struct FormatReply(Box<dyn FnOnce() + Send>);

impl FormatJob {
    pub(crate) fn run(self, ctx: &mut ExecutionCtx) -> FormatReply {
        (self.0)(ctx)
    }
}

impl FormatReply {
    pub(crate) fn deliver(self) {
        (self.0)();
    }
}

// An operation may poll several independent child futures in one turn.
// There is no lock across a poll, CPU execution or wake.
#[derive(Default)]
pub(crate) struct FormatQueue(OnceLock<Mutex<Inbox>>);

#[derive(Default)]
struct Inbox {
    jobs: VecDeque<FormatJob>,
    // A receiver remains outstanding while its job is off the queue and
    // the host holds either the issued work or the unpublished result.
    receivers: usize,
    // Completion has made the suspended future runnable. Retain its input
    // turn until the next poll takes responsibility for the returned bytes.
    resumed: bool,
}

struct PendingReply(Weak<FormatQueue>);

impl Drop for PendingReply {
    fn drop(&mut self) {
        if let Some(queue) = self.0.upgrade()
            && let Some(inbox) = queue.0.get()
        {
            let mut state = inbox.lock();
            debug_assert_ne!(state.receivers, 0);
            state.receivers -= 1;
        }
    }
}

impl fmt::Debug for FormatQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FormatQueue").finish_non_exhaustive()
    }
}

impl FormatQueue {
    pub(crate) fn take(&self) -> Option<FormatJob> {
        self.0.get()?.lock().jobs.pop_front()
    }

    pub(crate) fn ready(&self) -> usize {
        self.0.get().map_or(0, |inbox| inbox.lock().jobs.len())
    }

    pub(crate) fn awaiting_reply(&self) -> bool {
        self.0
            .get()
            .is_some_and(|inbox| inbox.lock().receivers != 0)
    }

    pub(crate) fn runnable(&self) -> bool {
        self.0.get().is_some_and(|inbox| {
            let state = inbox.lock();
            state.resumed || !state.jobs.is_empty()
        })
    }

    pub(crate) fn before_poll(&self) {
        if let Some(inbox) = self.0.get() {
            inbox.lock().resumed = false;
        }
    }
}

impl IoContext<'_> {
    /// Run an owned CPU kernel without borrowing the format future. The
    /// closure must not block, issue reads or spawn tasks. Retain I/O and
    /// publication in the caller and await the result before using it.
    ///
    /// Operators issue this work through their host compute protocol.
    /// Standalone format calls and split planning execute it inline.
    pub fn compute<T: Send + 'static>(
        &self,
        run: impl FnOnce(&mut ExecutionCtx) -> VortexResult<T> + Send + 'static,
    ) -> impl Future<Output = VortexResult<T>> + Send + 'static {
        let port = self.dispatch.clone();
        async move {
            let weak = match port {
                FormatDispatch::Operator(weak) => weak,
                FormatDispatch::Inline => {
                    let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
                    return run(&mut ctx);
                }
                FormatDispatch::Inspect => return std::future::pending().await,
            };
            let (send, response) = oneshot::channel();
            let queue = weak
                .upgrade()
                .ok_or_else(|| vortex_err!("format operation retired"))?;
            {
                let owner = Arc::downgrade(&queue);
                let mut inbox = queue.0.get_or_init(Default::default).lock();
                inbox.receivers += 1;
                inbox.jobs.push_back(FormatJob(Box::new(move |ctx| {
                    if send.is_canceled() {
                        return FormatReply(Box::new(|| {}));
                    }
                    let result = run(ctx);
                    // Preserve format-specific error policy (including
                    // optional metadata) until the original future resumes.
                    FormatReply(Box::new(move || {
                        if let Some(queue) = owner.upgrade()
                            && let Some(inbox) = queue.0.get()
                        {
                            inbox.lock().resumed = true;
                            let _ = send.send(result);
                        }
                    }))
                })));
            }
            drop(queue);
            let _pending = PendingReply(weak);
            response
                .await
                .map_err(|_| vortex_err!("format computation was abandoned"))?
        }
    }
}
