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
    Bypass,
    Independent {
        outstanding: usize,
        waiting: bool,
        contributed: bool,
    },
    AwaitOwner,
    Driving,
    Computing,
    // Done is a poll outcome. Ownership transfers only on collection.
    FinalPrefix,
    Finished {
        contributed: bool,
    },
    Collected,
}

impl FoldTurn {
    pub(in crate::scan) fn before_poll(
        &mut self,
        frontier: &Frontier,
        state: &mut ScanAggState,
    ) -> VortexResult<Option<Step>> {
        match self {
            Self::Bypass | Self::Independent { .. } | Self::Driving => return Ok(None),
            Self::FinalPrefix | Self::Finished { .. } | Self::Collected => {
                return Ok(Some(Step::Done));
            }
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
            FoldOwner::Finished => {
                *self = Self::Finished { contributed: false };
                return Ok(Some(Step::Done));
            }
            FoldOwner::Abandoned => {
                vortex_bail!("Sequential aggregate lost its running state");
            }
            FoldOwner::Paused(previous) => std::mem::swap(state, previous),
            FoldOwner::Available => {}
        }
        shared.fold = FoldOwner::Active(None);
        *self = Self::Driving;
        Ok(None)
    }

    pub(in crate::scan) fn collect(&mut self) -> VortexResult<()> {
        match self {
            Self::Finished { .. } | Self::FinalPrefix => *self = Self::Collected,
            Self::Collected => vortex_bail!("worker aggregate state was already collected"),
            _ => vortex_bail!("collect scalar aggregates only after the worker finishes"),
        }
        Ok(())
    }

    pub(in crate::scan) fn can_complete(self) -> bool {
        matches!(
            self,
            Self::Bypass
                | Self::Computing
                | Self::Independent {
                    outstanding: 1..,
                    ..
                }
        )
    }

    pub(in crate::scan) fn contributed(&mut self) {
        if let Self::Independent { contributed, .. } = self {
            *contributed = true;
        }
    }

    pub(in crate::scan) fn after_poll(&mut self, frontier: &Frontier, step: &mut Option<Step>) {
        if let Self::Independent {
            outstanding,
            waiting,
            contributed,
        } = self
        {
            match step {
                Some(Step::Compute(_)) => *outstanding += 1,
                // The host can pipeline several computes. Exhaustion of the
                // frontier alone does not transfer ownership of this partial.
                Some(Step::Done) if *outstanding != 0 => {
                    let shared = frontier.state.lock();
                    if !shared.closed && !shared.cancelled {
                        *waiting = true;
                        *step = Some(Step::Blocked(frontier.waiters.waiter()));
                    }
                }
                Some(Step::Done) => {
                    *self = Self::Finished {
                        contributed: *contributed,
                    }
                }
                _ => {}
            }
            return;
        }
        if *self != Self::Driving {
            return;
        }
        match step {
            Some(Step::Compute(_)) => *self = Self::Computing,
            Some(Step::Done) => self.release(frontier, FoldOwner::Finished),
            _ => {}
        }
    }

    pub(in crate::scan) fn completed(&mut self, frontier: &Frontier) {
        if let Self::Independent {
            outstanding,
            waiting,
            ..
        } = self
        {
            *outstanding -= 1;
            if std::mem::take(waiting) {
                frontier.notify_waiters();
            }
        } else if *self == Self::Computing {
            *self = Self::Driving;
            frontier.notify_waiters();
        }
    }

    pub(in crate::scan) fn retire(&mut self, frontier: &Frontier, state: &mut ScanAggState) {
        match self {
            Self::FinalPrefix | Self::Driving => {
                self.release(frontier, FoldOwner::Paused(std::mem::take(state)))
            }
            // The host still holds a consumed input. Never return a prefix
            // that would let another worker silently skip this contribution.
            Self::Computing => self.release(frontier, FoldOwner::Abandoned),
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
