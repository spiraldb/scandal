//! A format can issue sibling reads eagerly. Only its own poll can
//! request replacement of reclaimed bytes in the original scope.
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::task::Waker;

use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_err};

use crate::budget::SegmentBudget;
use crate::io::Priority;
use crate::io::scheduler::{IoScheduler, Settlement};
use crate::io::scope::{FetchAdmission, IoScope};
use crate::io::session::{IoSession, SessionId};
use crate::sync::{Callbacks, WaitQueue, WaitRegistration, Waiter};

use super::unclaimed::{Claim, InputPull};
use super::{PlacedBuffer, ReadBatch, ReadBatchBuilder, ReadBatchStep};

/// Eager format input. The scope authorizes retries without lending
/// the format a mutable session across a suspension.
#[must_use = "dropping a format batch withdraws its pending dependencies"]
pub struct FormatBatch<'scope> {
    batch: ReadBatch,
    replay: Option<Box<Replay<'scope>>>,
}

struct Replay<'scope> {
    scope: &'scope IoScope,
    budget: &'scope SegmentBudget,
    epoch: u64,
    session: SessionId,
    fetches: Arc<AtomicUsize>,
    pull: Arc<InputPull>,
    bridge: Option<WaitRegistration>,
}

impl Drop for Replay<'_> {
    fn drop(&mut self) {
        self.bridge = None;
        self.pull.pause();
    }
}

impl Replay<'_> {
    fn scheduler(&self) -> &IoScheduler {
        self.scope.scheduler()
    }

    fn arm(&mut self, batch: &ReadBatch) -> Waiter {
        self.bridge = None;
        self.pull.pause();
        let Some(ready) = batch.waiter() else {
            return Waiter::ready();
        };
        let wait = self.budget.input_wait(&Arc::new(WaitQueue::new()));
        let host = wait.waiter();
        let Some(bridge) = ready.register_scoped(Waker::from(wait.clone())) else {
            return Waiter::ready();
        };
        self.bridge = Some(bridge);
        self.pull.park(wait);
        host
    }
}

impl<'scope> FormatBatch<'scope> {
    pub(crate) fn submit(
        scope: &'scope IoScope,
        session: &mut IoSession,
        builder: ReadBatchBuilder,
        priority: Priority,
    ) -> Self {
        let batch = builder.submit_into(session, priority);
        let replay = scope
            .scheduler()
            .budget()
            .filter(|b| {
                b.accountant().is_some()
                    && scope.admission == FetchAdmission::Normal
                    && priority != Priority::Prefetch
            })
            .map(|budget| {
                let pull = Arc::new(InputPull::default());
                batch.bind_pull(&pull, budget.unclaimed());
                let mut replay = Box::new(Replay {
                    scope,
                    budget,
                    epoch: scope.epoch(),
                    session: session.id(),
                    fetches: session.flushed_fetches_counter(),
                    pull,
                    bridge: None,
                });
                let _ = replay.arm(&batch);
                replay
            });
        scope
            .scheduler()
            .flush(session, scope, replay.as_ref().map(|r| r.epoch));
        Self { batch, replay }
    }

    fn poll_entries(&mut self) -> ReadBatchStep<Vec<PlacedBuffer>> {
        let Some(replay) = self.replay.as_mut() else {
            if let Some(waiter) = self.batch.waiter() {
                return ReadBatchStep::Blocked(waiter);
            }
            return ReadBatchStep::Ready(self.batch.take_entries().map_err(Arc::new));
        };
        if !self.batch.is_ready() {
            if let Some(waiter) = replay.pull.pending_waiter() {
                return ReadBatchStep::Blocked(waiter);
            }
            let waiter = replay.arm(&self.batch);
            replay.scheduler().notify_driver();
            return ReadBatchStep::Blocked(waiter);
        }
        let _callbacks = Callbacks::enter();
        let _turn = replay.budget.consumer_turn();
        replay.bridge = None;
        replay.pull.pause();
        let mut submits = Vec::new();
        match self.batch.claim_into(replay.session, &mut submits) {
            Err(err) => ReadBatchStep::Ready(Err(Arc::new(err))),
            Ok(Claim::Ready(entries, _)) => ReadBatchStep::Ready(Ok(entries)),
            Ok(Claim::Restaged { batch, .. }) => {
                self.batch = batch;
                let waiter = replay.arm(&self.batch);
                replay.scheduler().publish(
                    replay.scope,
                    Some(replay.epoch),
                    replay.session,
                    &replay.fetches,
                    &mut submits,
                    Settlement::default(),
                );
                ReadBatchStep::Blocked(waiter)
            }
        }
    }

    /// Take the results once, in original slot order. A blocked result
    /// carries the current wait, including when pressure caused a retry.
    pub fn poll(&mut self) -> ReadBatchStep {
        match self.poll_entries() {
            ReadBatchStep::Blocked(w) => ReadBatchStep::Blocked(w),
            ReadBatchStep::Ready(result) => {
                ReadBatchStep::Ready(result.map(|v| v.into_iter().map(|(_, buf)| buf).collect()))
            }
        }
    }

    pub(crate) async fn entries(mut self) -> VortexResult<Vec<PlacedBuffer>> {
        loop {
            match self.poll_entries() {
                ReadBatchStep::Ready(result) => return result.map_err(|e| vortex_err!("{e}")),
                ReadBatchStep::Blocked(waiter) => waiter.wait().await,
            }
        }
    }

    /// Await the requested inputs, preserving duplicate slots and placement.
    pub async fn wait(self) -> VortexResult<Vec<BufferHandle>> {
        Ok(self
            .entries()
            .await?
            .into_iter()
            .map(|(_, buf)| buf)
            .collect())
    }
}
