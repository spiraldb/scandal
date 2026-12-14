//! Reductions that require source order have one movable cursor and accumulator.
//! The first worker polled takes the cursor. Only a clean boundary between
//! host operations can transfer it to a new driver.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use vortex_error::{VortexResult, vortex_bail};

use super::{Frontier, PartitionRun};
use crate::scan::AccumulatorSet;
use crate::scan::compute::ScanWorkerProgress;
use crate::sync::WaitQueue;

#[derive(Debug, Default)]
pub(super) enum OrderedReductionOwner {
    #[default]
    Available,
    // Only peers waiting for ownership subscribe here. A metadata open
    // or a expansion permit return cannot make a second driver eligible.
    Active(Option<WaitQueue>),
    Paused(AccumulatorSet),
    Finished,
}

impl OrderedReductionOwner {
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
pub(in crate::scan) enum WorkerReductionPhase {
    Bypass,
    Independent { contributed: bool },
    AwaitOwner,
    Driving,
    // Done is a poll outcome. Ownership transfers only on collection.
    FinalPrefix,
    Finished { contributed: bool },
    Collected,
}

impl WorkerReductionPhase {
    pub(in crate::scan) fn before_poll(
        &mut self,
        frontier: &Frontier,
        state: &mut AccumulatorSet,
    ) -> Option<ScanWorkerProgress> {
        match self {
            Self::Bypass | Self::Independent { .. } | Self::Driving => return None,
            Self::FinalPrefix | Self::Finished { .. } | Self::Collected => {
                return Some(ScanWorkerProgress::Done);
            }
            Self::AwaitOwner => {}
        }
        let mut shared = frontier.state.lock();
        if shared.closed || shared.cancelled {
            return Some(ScanWorkerProgress::Done);
        }
        match &mut shared.reduction_owner {
            OrderedReductionOwner::Active(queue) => {
                let waiter = queue.get_or_insert_with(WaitQueue::new).waiter();
                return Some(ScanWorkerProgress::Blocked(waiter));
            }
            OrderedReductionOwner::Finished => {
                *self = Self::Finished { contributed: false };
                return Some(ScanWorkerProgress::Done);
            }
            OrderedReductionOwner::Paused(previous) => std::mem::swap(state, previous),
            OrderedReductionOwner::Available => {}
        }
        shared.reduction_owner = OrderedReductionOwner::Active(None);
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
            Self::Driving => self.release(frontier, OrderedReductionOwner::Finished),
            _ => {}
        }
    }

    pub(in crate::scan) fn retire(&mut self, frontier: &Frontier, state: &mut AccumulatorSet) {
        match self {
            Self::FinalPrefix | Self::Driving => self.release(
                frontier,
                OrderedReductionOwner::Paused(std::mem::take(state)),
            ),
            _ => {}
        }
    }

    fn release(&mut self, frontier: &Frontier, outcome: OrderedReductionOwner) {
        if matches!(outcome, OrderedReductionOwner::Finished) {
            *self = Self::FinalPrefix;
        }
        let mut shared = frontier.state.lock();
        if shared.closed || shared.cancelled {
            return;
        }
        let previous = std::mem::replace(&mut shared.reduction_owner, outcome);
        drop(shared);
        previous.wake_peers();
        frontier.notify_waiters();
    }
}

impl Frontier {
    /// Resume the deepest outstanding child first after an owner handoff.
    pub(crate) fn resume_ordered_reduction(&self) -> Option<Arc<PartitionRun>> {
        let mut shared = self.state.lock();
        shared.runs.retain(|run| run.cursor.remaining() != 0);
        let run = shared.runs.last()?;
        run.owned.store(true, Ordering::Release);
        Some(Arc::clone(run))
    }
}
