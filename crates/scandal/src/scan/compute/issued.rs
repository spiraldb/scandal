//! Only the handoff to a host creates a completion obligation. Its owner
//! is the issuing worker, even when another worker originally planned it.
use std::fmt;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexError, VortexResult, vortex_err};

use super::{ComputeTask, Computed, ReadyCompute};
use crate::budget::segment_budget::ConsumerTurn;
use crate::scan::driver::Work;

// The worker and its outstanding tickets are the only strong references.
// Keep this private. Workers can be retired and their host IDs reused.
struct Origin {
    run: Weak<Work>,
    // Only issued work carrying host input can release a grant. One
    // outstanding consumer is sufficient until the host returns its last
    // task. Retirement revokes this right even if a host keeps a ticket.
    turn: Mutex<Option<ConsumerTurn>>,
}

impl Origin {
    fn end_turn(&self) {
        let turn = self.turn.lock().take();
        drop(turn);
    }
    fn abandon(&self) {
        self.end_turn();
        if let Some(run) = self.run.upgrade() {
            run.fail_input(vortex_err!("worker lost an outstanding computation"));
        }
    }
}

pub(in crate::scan) struct Issuer(Arc<Origin>);

impl Issuer {
    pub(in crate::scan) fn new(run: &Arc<Work>) -> Self {
        Self(Arc::new(Origin {
            run: Arc::downgrade(run),
            turn: Mutex::new(None),
        }))
    }

    pub(in crate::scan) fn pending(&self) -> bool {
        Arc::strong_count(&self.0) > 1
    }

    pub(in crate::scan) fn retire(&self) {
        if self.pending() {
            self.0.abandon();
        }
    }

    pub(in crate::scan) fn issue(&self, task: ReadyCompute) -> ComputeWork {
        ComputeWork {
            ticket: Ticket(Some(Arc::clone(&self.0))),
            task,
        }
    }

    pub(in crate::scan) fn handoff(&self, work: &ComputeWork, turn: Option<ConsumerTurn>) {
        if let Some(turn) = turn
            && match &work.task.inner {
                ComputeTask::Lease(lease) => lease.bufs.has_host_input(),
                ComputeTask::Partial(_) => true,
            }
        {
            let old = self.0.turn.lock().replace(turn);
            drop(old);
        }
    }

    pub(in crate::scan) fn accept(
        &self,
        mut result: ComputeResult,
    ) -> VortexResult<(Computed, Option<ConsumerTurn>)> {
        if !result
            .ticket
            .0
            .as_ref()
            .is_some_and(|origin| Arc::ptr_eq(origin, &self.0))
        {
            return Err(result
                .ticket
                .fail(vortex_err!("compute result belongs to a different worker")));
        }
        result.ticket.0.take();
        let turn = if !self.pending() {
            self.0.turn.lock().take()
        } else {
            None
        };
        Ok((result.value, turn))
    }
}

struct Ticket(Option<Arc<Origin>>);

impl Ticket {
    fn fail(&mut self, error: VortexError) -> VortexError {
        let cause = match self.0.as_ref().and_then(|origin| origin.run.upgrade()) {
            Some(run) => run.fail_input(error),
            None => error,
        };
        if let Some(origin) = self.0.take() {
            origin.end_turn();
        }
        cause
    }

    fn finish(mut self, result: VortexResult<Computed>) -> VortexResult<ComputeResult> {
        match result {
            Ok(value) => Ok(ComputeResult {
                ticket: self,
                value,
            }),
            Err(error) => Err(self.fail(error)),
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if let Some(origin) = &self.0 {
            origin.abandon();
        }
    }
}

/// A pure CPU operation issued by [`crate::scan::Worker::poll`]. Return
/// its result to the same worker. Losing required work fails the scan.
/// On a local execution error poll the issuing worker for the scan outcome.
/// A concurrent LIMIT can close input while committed output remains.
#[must_use]
pub struct ComputeWork {
    ticket: Ticket,
    task: ReadyCompute,
}

impl fmt::Debug for ComputeWork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.task.fmt(f)
    }
}

impl ComputeWork {
    /// Whether execution can unlock another I/O wave.
    pub const fn unlocks_io(&self) -> bool {
        self.task.unlocks_io()
    }

    /// Logical starting row of the lease.
    pub const fn row_start(&self) -> u64 {
        self.task.row_start()
    }

    /// Execute using the scan's session.
    pub fn execute(self) -> VortexResult<ComputeResult> {
        self.ticket.finish(self.task.execute())
    }

    /// Execute with a reusable context.
    pub fn execute_with(self, ctx: &mut ExecutionCtx) -> VortexResult<ComputeResult> {
        self.ticket.finish(self.task.execute_with(ctx))
    }
}

/// A completed operation awaiting [`crate::scan::Worker::complete`].
#[must_use]
pub struct ComputeResult {
    ticket: Ticket,
    value: Computed,
}

impl fmt::Debug for ComputeResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeResult").finish_non_exhaustive()
    }
}
