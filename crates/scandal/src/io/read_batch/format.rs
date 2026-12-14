//! A format can issue sibling reads eagerly. Only its own poll can
//! request replacement of reclaimed bytes in the original scope.
use parking_lot::Mutex;
use std::sync::{Arc, Weak};
use std::task::Waker;

use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexResult, vortex_err};

use crate::budget::SegmentBudget;
use crate::io::FetchPriority;
use crate::io::scheduler::{IoScheduler, PendingNotifications};
use crate::io::scope::{FetchPolicy, IoScope, ScopeId};
use crate::io::session::{IoSession, SessionRoute, StagedReads};
use crate::sync::{CallbackPanicGuard, WaitQueue, WaitRegistration, Waiter};

use super::unclaimed::BatchClaimResult;
use super::{BatchSink, PlacedBuffer, ReadBatch, ReadBatchBuilder, ReadBatchStep};
use crate::budget::segment_budget::InputWait;

/// A worker-driven format can await several inputs at once. Track only
/// the waves it has polled to Pending. The task carries this set across
/// handoff and child scopes. Only a parked worker lends it a live pull.
#[derive(Debug, Default)]
pub(crate) struct TaskInputs(Mutex<Vec<BatchSink>>);

impl TaskInputs {
    fn blocked(&self, batch: &ReadBatch) {
        let weak = Arc::downgrade(&batch.0);
        let mut inputs = self.0.lock();
        inputs.retain(|sink| sink.0.strong_count() != 0);
        if !inputs.iter().any(|sink| Weak::ptr_eq(&sink.0, &weak)) {
            inputs.push(BatchSink(weak));
        }
    }

    pub(crate) fn sponsor(&self, wait: &Arc<InputWait>) -> bool {
        let mut active = false;
        self.0.lock().retain(|sink| {
            let Some(batch) = sink.0.upgrade() else {
                return false;
            };
            active |= batch.sponsor(wait);
            true
        });
        active
    }
}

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
    task: Option<&'scope TaskInputs>,
    generation: ScopeId,
    route: SessionRoute,
    wait: Option<Arc<InputWait>>,
    bridge: Option<WaitRegistration>,
}

impl Drop for Replay<'_> {
    fn drop(&mut self) {
        self.disarm();
    }
}

impl Replay<'_> {
    fn scheduler(&self) -> &IoScheduler {
        self.scope.scheduler()
    }

    fn disarm(&mut self) {
        self.bridge = None;
        if let Some(wait) = self.wait.take() {
            wait.invalidate();
        }
    }

    fn arm(&mut self, batch: &ReadBatch) -> Waiter {
        self.disarm();
        let Some(ready) = batch.waiter() else {
            return Waiter::ready();
        };
        if let Some(task) = self.task {
            task.blocked(batch);
            return ready;
        }
        let wait = self.budget.input_wait(&Arc::new(WaitQueue::new()));
        let host = wait.waiter();
        let Some(bridge) = ready.register_scoped(Waker::from(wait.clone())) else {
            return Waiter::ready();
        };
        self.bridge = Some(bridge);
        batch.sponsor(&wait);
        self.wait = Some(wait);
        host
    }
}

impl<'scope> FormatBatch<'scope> {
    pub(crate) fn submit(
        scope: &'scope IoScope,
        session: &mut IoSession,
        task: Option<&'scope TaskInputs>,
        builder: ReadBatchBuilder,
        priority: FetchPriority,
    ) -> Self {
        let batch = builder.submit_into(session, priority);
        let replay = scope
            .scheduler()
            .budget()
            .filter(|b| b.accountant().is_some() && scope.fetch_policy == FetchPolicy::Normal)
            .map(|budget| {
                batch.track();
                let mut replay = Box::new(Replay {
                    scope,
                    budget,
                    task,
                    generation: scope.generation(),
                    route: session.route.clone(),
                    wait: None,
                    bridge: None,
                });
                // Standalone callers can drive a batch without a worker.
                // Submission alone never authorizes a worker-side refusal.
                if task.is_none() {
                    let _ = replay.arm(&batch);
                }
                replay
            });
        scope
            .scheduler()
            .flush(session, scope, replay.as_ref().map(|r| r.generation));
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
            if let Some(wait) = replay.wait.as_ref().filter(|w| w.pending()) {
                return ReadBatchStep::Blocked(wait.waiter());
            }
            let waiter = replay.arm(&self.batch);
            if replay.task.is_none() {
                replay.scheduler().notify_driver();
            }
            return ReadBatchStep::Blocked(waiter);
        }
        let _callbacks = CallbackPanicGuard::enter();
        let _turn = replay.budget.input_progress_guard();
        replay.disarm();
        let mut submits = StagedReads::default();
        match self.batch.claim_into(replay.route.id, &mut submits) {
            Err(err) => ReadBatchStep::Ready(Err(Arc::new(err))),
            Ok(BatchClaimResult::Ready(entries, _)) => ReadBatchStep::Ready(Ok(entries)),
            Ok(BatchClaimResult::Restaged { batch, .. }) => {
                self.batch = batch;
                let waiter = replay.arm(&self.batch);
                replay.scheduler().publish(
                    replay.scope,
                    replay.generation,
                    &replay.route,
                    &mut submits,
                    PendingNotifications::default(),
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
