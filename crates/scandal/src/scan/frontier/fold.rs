//! Folds without a safe merge law have one movable cursor and accumulator.
//! The first worker polled takes the cursor. Only a clean boundary between
//! host operations can transfer it to a new driver.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use vortex_error::{VortexResult, vortex_bail};

use super::{Frontier, LazyScoutPermit, PartitionRun};
use crate::scan::{ScanAggState, Step};
use crate::sync::WaitQueue;

#[derive(Debug, Default)]
pub(super) enum FoldOwner {
    #[default]
    Available,
    // Only peers waiting for ownership subscribe here. A scout completion
    // or a grant return cannot make a second driver eligible.
    Active(Option<WaitQueue>),
    Paused(ScanAggState),
    Finished,
    Abandoned,
    Failed,
}

impl FoldOwner {
    pub(super) fn wake_peers(&self) {
        if let Self::Active(Some(queue)) = self {
            queue.notify_all();
        }
    }

    pub(super) fn needs_driver(&self) -> bool {
        matches!(self, Self::Paused(_) | Self::Abandoned)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::scan) enum FoldTurn {
    Independent,
    AwaitOwner,
    Driving,
    Computing,
    Finished,
}

impl FoldTurn {
    pub(in crate::scan) fn before_poll(
        &mut self,
        frontier: &Frontier,
        state: &mut ScanAggState,
    ) -> VortexResult<Option<Step>> {
        match self {
            Self::Independent | Self::Driving => return Ok(None),
            Self::Finished => return Ok(Some(Step::Done)),
            Self::AwaitOwner | Self::Computing => {}
        }
        let mut shared = frontier.state.lock();
        if shared.closed || shared.cancelled {
            return Ok(Some(Step::Done));
        }
        match &mut shared.fold {
            FoldOwner::Active(queue) => {
                let waiter = if *self == Self::Computing {
                    frontier.waiters.waiter()
                } else {
                    queue.get_or_insert_with(WaitQueue::new).waiter()
                };
                return Ok(Some(Step::Blocked(waiter)));
            }
            FoldOwner::Finished => return Ok(Some(Step::Done)),
            FoldOwner::Abandoned | FoldOwner::Failed => {
                shared.fold = FoldOwner::Failed;
                vortex_bail!("Sequential aggregate lost its running state");
            }
            FoldOwner::Paused(previous) => std::mem::swap(state, previous),
            FoldOwner::Available => {}
        }
        shared.fold = FoldOwner::Active(None);
        *self = Self::Driving;
        Ok(None)
    }

    pub(in crate::scan) fn after_poll(
        &mut self,
        frontier: &Frontier,
        step: &VortexResult<Option<Step>>,
    ) {
        if *self != Self::Driving {
            return;
        }
        match step {
            Ok(Some(Step::Compute(_))) => *self = Self::Computing,
            Ok(Some(Step::Done)) => self.release(frontier, FoldOwner::Finished),
            Err(_) => self.release(frontier, FoldOwner::Failed),
            _ => {}
        }
    }

    pub(in crate::scan) fn completed(&mut self, frontier: &Frontier, success: bool) {
        if *self == Self::Computing {
            if success {
                *self = Self::Driving;
                frontier.notify_waiters();
            } else {
                self.release(frontier, FoldOwner::Failed);
            }
        }
    }

    pub(in crate::scan) fn retire(&mut self, frontier: &Frontier, state: &mut ScanAggState) {
        match self {
            Self::Driving => self.release(frontier, FoldOwner::Paused(std::mem::take(state))),
            // The host still holds a consumed input. Never return a prefix
            // that would let another worker silently skip this contribution.
            Self::Computing => self.release(frontier, FoldOwner::Abandoned),
            _ => {}
        }
    }

    fn release(&mut self, frontier: &Frontier, outcome: FoldOwner) {
        *self = Self::Finished;
        let mut shared = frontier.state.lock();
        if shared.closed || shared.cancelled {
            return;
        }
        let previous = std::mem::replace(&mut shared.fold, outcome);
        drop(shared);
        previous.wake_peers();
        frontier.notify_waiters();
    }
}

impl Frontier {
    /// Resume the deepest outstanding child first after an owner handoff.
    pub(crate) fn resume_fold_run(&self) -> Option<Arc<PartitionRun>> {
        let mut shared = self.state.lock();
        shared.runs.retain(|run| run.cursor.remaining() != 0);
        let run = shared.runs.last()?;
        run.owned.store(true, Ordering::Release);
        Some(Arc::clone(run))
    }

    pub(crate) fn begin_fold_child(
        &self,
        run: &PartitionRun,
        index: usize,
    ) -> Option<Option<LazyScoutPermit>> {
        let mut state = self.state.lock();
        let permit = self.reserve(run.needs_grant(index), false)?;
        state.active_scouts += 1;
        Some(permit)
    }
}
