//! Each issued task carries a completion obligation owned by the issuing worker,
//! even when a different worker originally planned it.
use std::fmt;
use std::sync::{Arc, Weak};

use vortex_array::ExecutionCtx;
use vortex_error::{VortexError, VortexResult, vortex_err};

use super::{ComputeOutput, ComputeTask, ReadyCompute};
use crate::budget::segment_budget::InputProgressGuard;
use crate::scan::driver::{DeferredInputProgressGuard, SharedScan};
use crate::sync::CallbackPanicGuard;

// The worker and its outstanding completions are the only strong references.
// Keep this private. Workers can be retired and their host IDs reused.
struct ComputeOrigin {
    shared_scan: Weak<SharedScan>,
}

impl ComputeOrigin {
    fn abandon(&self) {
        let _callbacks = CallbackPanicGuard::enter();
        if let Some(shared_scan) = self.shared_scan.upgrade() {
            shared_scan.fail_input(vortex_err!("worker lost an outstanding computation"));
        }
    }
}

pub(in crate::scan) struct ComputeIssuer(Arc<ComputeOrigin>);

impl ComputeIssuer {
    pub(in crate::scan) fn new(shared_scan: &Arc<SharedScan>) -> Self {
        Self(Arc::new(ComputeOrigin {
            shared_scan: Arc::downgrade(shared_scan),
        }))
    }

    pub(in crate::scan) fn pending(&self) -> bool {
        self.outstanding() != 0
    }

    /// Every outstanding job (including an unaccepted result) owns one
    /// reference. The issuer owns the only other reference.
    pub(in crate::scan) fn outstanding(&self) -> usize {
        Arc::strong_count(&self.0) - 1
    }

    pub(in crate::scan) fn retire(&self) {
        if self.pending() {
            self.0.abandon();
        }
    }

    pub(in crate::scan) fn issue(&self, ready: ReadyCompute) -> ScanWork {
        ScanWork {
            completion: ComputeCompletion {
                origin: Some(Arc::clone(&self.0)),
                input: None,
            },
            ready,
        }
    }

    pub(in crate::scan) fn accept(&self, mut result: ScanResult) -> VortexResult<ComputeOutput> {
        if !result
            .completion
            .origin
            .as_ref()
            .is_some_and(|origin| Arc::ptr_eq(origin, &self.0))
        {
            drop(result.output);
            return Err(result
                .completion
                .fail(vortex_err!("compute result belongs to a different worker")));
        }
        result.completion.origin.take();
        Ok(result.output)
    }
}

struct ComputeCompletion {
    origin: Option<Arc<ComputeOrigin>>,
    input: Option<Arc<DeferredInputProgressGuard>>,
}

impl ComputeCompletion {
    fn fail(&mut self, error: VortexError) -> VortexError {
        let _callbacks = CallbackPanicGuard::enter();
        let cause = match self
            .origin
            .as_ref()
            .and_then(|origin| origin.shared_scan.upgrade())
        {
            Some(shared_scan) => shared_scan.fail_input(error),
            None => error,
        };
        self.origin.take();
        cause
    }

    fn finish(mut self, result: VortexResult<ComputeOutput>) -> VortexResult<ScanResult> {
        match result {
            Ok(output) => Ok(ScanResult {
                completion: self,
                output,
            }),
            Err(error) => Err(self.fail(error)),
        }
    }
}

impl Drop for ComputeCompletion {
    fn drop(&mut self) {
        if let Some(origin) = &self.origin {
            origin.abandon();
        }
    }
}

/// A pure CPU operation issued by [`crate::operator::scan::ScanWorker::step`]. Return
/// its result to the same worker. Losing required work fails the scan.
/// On a local execution error poll the issuing worker for the scan outcome.
/// A concurrent LIMIT can close input while committed output remains.
#[must_use]
pub(crate) struct ScanWork {
    // Releasing the completion can synchronously wake a memory waiter.
    // Discard the task's inputs before relinquishing its consumer turn.
    ready: ReadyCompute,
    completion: ComputeCompletion,
}

impl fmt::Debug for ScanWork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanWork")
            .field("ready", &self.ready)
            .finish_non_exhaustive()
    }
}

impl ScanWork {
    pub(in crate::scan) fn handoff(
        &mut self,
        shared_scan: &SharedScan,
        turn: Option<InputProgressGuard>,
    ) {
        // Nested projections and aggregates may retain host memory through
        // encoded arrays even when they have no raw buffers.
        self.completion.input = turn.and_then(|turn| shared_scan.defer(turn));
    }

    /// Whether execution can unlock another I/O wave.
    pub const fn unlocks_io(&self) -> bool {
        self.ready.unlocks_io()
    }

    /// Logical starting row of the morsel.
    pub fn delivery_row_start(&self) -> Option<u64> {
        match &self.ready.task {
            ComputeTask::Format(..) | ComputeTask::Merge(_) => None,
            ComputeTask::Summary(task) => task
                .subtree
                .subtree_context
                .row_placement
                .delivery_row_range()
                .map(|span| span.start),
            // An unordered lazy result can be probed before its extent is known.
            ComputeTask::Cache(task) => task.continuation.delivery_row_start(),
            _ => Some(self.ready.delivery_row_start()),
        }
    }

    /// Execute using the scan's session.
    pub fn execute(self) -> VortexResult<ScanResult> {
        self.completion.finish(self.ready.execute())
    }

    /// Execute with a reusable context.
    pub fn execute_with(self, ctx: &mut ExecutionCtx) -> VortexResult<ScanResult> {
        self.completion.finish(self.ready.execute_with(ctx))
    }
}

/// A completed operation awaiting [`crate::operator::scan::ScanWorker::complete`].
#[must_use]
pub(crate) struct ScanResult {
    output: ComputeOutput,
    completion: ComputeCompletion,
}

impl fmt::Debug for ScanResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanResult").finish_non_exhaustive()
    }
}
