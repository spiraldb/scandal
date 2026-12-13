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
}

impl FoldOwner {
    pub(super) fn wake_peers(&self) {
        if let Self::Active(Some(queue)) = self {
            queue.notify_all();
        }
    }

    pub(super) fn needs_driver(&self) -> bool {
        matches!(self, Self::Paused(_))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::scan) enum FoldTurn {
    Bypass,
    Independent { contributed: bool },
    AwaitOwner,
    Driving,
    // Done is a poll outcome. Ownership transfers only on collection.
    FinalPrefix,
    Finished { contributed: bool },
    Collected,
}

impl FoldTurn {
    pub(in crate::scan) fn before_poll(
        &mut self,
        frontier: &Frontier,
        state: &mut ScanAggState,
    ) -> Option<Step> {
        match self {
            Self::Bypass | Self::Independent { .. } | Self::Driving => return None,
            Self::FinalPrefix | Self::Finished { .. } | Self::Collected => {
                return Some(Step::Done);
            }
            Self::AwaitOwner => {}
        }
        let mut shared = frontier.state.lock();
        if shared.closed || shared.cancelled {
            return Some(Step::Done);
        }
        match &mut shared.fold {
            FoldOwner::Active(queue) => {
                let waiter = queue.get_or_insert_with(WaitQueue::new).waiter();
                return Some(Step::Blocked(waiter));
            }
            FoldOwner::Finished => {
                *self = Self::Finished { contributed: false };
                return Some(Step::Done);
            }
            FoldOwner::Paused(previous) => std::mem::swap(state, previous),
            FoldOwner::Available => {}
        }
        shared.fold = FoldOwner::Active(None);
        *self = Self::Driving;
        None
    }

    pub(in crate::scan) fn collect(&mut self) -> VortexResult<()> {
        match self {
            Self::Finished { .. } | Self::FinalPrefix => *self = Self::Collected,
            Self::Collected => vortex_bail!("worker aggregate state was already collected"),
            _ => vortex_bail!("collect scalar aggregates only after the worker finishes"),
        }
        Ok(())
    }

    pub(in crate::scan) fn contributed(&mut self) {
        if let Self::Independent { contributed, .. } = self {
            *contributed = true;
        }
    }

    pub(in crate::scan) fn finish(&mut self, frontier: &Frontier) {
        match *self {
            Self::Independent { contributed } => *self = Self::Finished { contributed },
            Self::Driving => self.release(frontier, FoldOwner::Finished),
            _ => {}
        }
    }

    pub(in crate::scan) fn retire(&mut self, frontier: &Frontier, state: &mut ScanAggState) {
        match self {
            Self::FinalPrefix | Self::Driving => {
                self.release(frontier, FoldOwner::Paused(std::mem::take(state)))
            }
            _ => {}
        }
    }

    fn release(&mut self, frontier: &Frontier, outcome: FoldOwner) {
        if matches!(outcome, FoldOwner::Finished) {
            *self = Self::FinalPrefix;
        }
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

    pub(crate) fn begin_child(
        self: &Arc<Self>,
        run: &PartitionRun,
        index: usize,
    ) -> Option<(Option<LazyScoutPermit>, super::DiscoveryHold)> {
        let mut state = self.state.lock();
        let permit = self.reserve(
            self.route == super::Route::SequentialFold && run.needs_grant(index),
            false,
        )?;
        Some((permit, self.hold(&mut state)))
    }
}
