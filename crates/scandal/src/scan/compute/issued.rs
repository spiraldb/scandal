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
use crate::sync::Callbacks;

// The worker and its outstanding tickets are the only strong references.
// Keep this private. Workers can be retired and their host IDs reused.
struct Origin {
    run: Weak<Work>,
    // Only externally issued tasks carrying host input keep this turn
    // alive. The origin can revoke it on retirement or lost work.
    input: Mutex<Weak<Offloaded>>,
}

pub(in crate::scan) struct Offloaded(Mutex<Option<ConsumerTurn>>);

impl Origin {
    fn end_turn(&self) {
        let input = self.input.lock().upgrade();
        if let Some(input) = input {
            let turn = input.0.lock().take();
            drop(turn);
        }
    }
    fn abandon(&self) {
        let _callbacks = Callbacks::enter();
        if let Some(run) = self.run.upgrade() {
            run.fail_input(vortex_err!("worker lost an outstanding computation"));
        }
        self.end_turn();
    }
}

pub(in crate::scan) struct Issuer(Arc<Origin>);

impl Issuer {
    pub(in crate::scan) fn new(run: &Arc<Work>) -> Self {
        Self(Arc::new(Origin {
            run: Arc::downgrade(run),
            input: Mutex::default(),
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
            ticket: Ticket {
                origin: Some(Arc::clone(&self.0)),
                input: None,
            },
            task,
        }
    }

    pub(in crate::scan) fn handoff(&self, work: &mut ComputeWork, turn: Option<ConsumerTurn>) {
        if let Some(turn) = turn
            && match &work.task.inner {
                ComputeTask::Lease(lease) => lease.bufs.has_host_input(),
                ComputeTask::Partial(partial) => partial.input_bytes != 0,
            }
        {
            let mut current = self.0.input.lock();
            work.ticket.input = Some(if let Some(input) = current.upgrade() {
                input
            } else {
                let input = Arc::new(Offloaded(Mutex::new(Some(turn))));
                *current = Arc::downgrade(&input);
                input
            });
        }
    }

    pub(in crate::scan) fn accept(
        &self,
        mut result: ComputeResult,
    ) -> VortexResult<(Computed, Option<Arc<Offloaded>>)> {
        if !result
            .ticket
            .origin
            .as_ref()
            .is_some_and(|origin| Arc::ptr_eq(origin, &self.0))
        {
            drop(result.value);
            return Err(result
                .ticket
                .fail(vortex_err!("compute result belongs to a different worker")));
        }
        result.ticket.origin.take();
        Ok((result.value, result.ticket.input.take()))
    }

    pub(in crate::scan) fn stop(&self) {
        self.0.end_turn();
    }
}

struct Ticket {
    origin: Option<Arc<Origin>>,
    input: Option<Arc<Offloaded>>,
}

impl Ticket {
    fn fail(&mut self, error: VortexError) -> VortexError {
        let _callbacks = Callbacks::enter();
        let cause = match self.origin.as_ref().and_then(|origin| origin.run.upgrade()) {
            Some(run) => run.fail_input(error),
            None => error,
        };
        if let Some(origin) = self.origin.take() {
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
        if let Some(origin) = &self.origin {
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
    // Releasing the ticket can synchronously wake a memory waiter.
    // Discard the task's inputs before relinquishing its consumer turn.
    task: ReadyCompute,
    ticket: Ticket,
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
    value: Computed,
    ticket: Ticket,
}

impl fmt::Debug for ComputeResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeResult").finish_non_exhaustive()
    }
}
