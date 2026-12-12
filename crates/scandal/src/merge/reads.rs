//! Scope-owned reads shared across a page cut. The scheduler owns all
//! buffers and may evict a held target when admission needs the space.

use std::ops::ControlFlow;
use std::sync::Arc;
use vortex_error::{VortexResult, vortex_err};

use crate::io::{
    IoRequest, IoScheduler, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use crate::plan::ReadBuffers;
use crate::sync::Waiter;

#[derive(Debug)]
pub(super) struct Pending<T> {
    pub work: T,
    batch: ReadBatch,
    targets: Vec<ReadTarget>,
}

impl<T> Pending<T> {
    pub fn poll(&mut self) -> VortexResult<ControlFlow<Waiter, ReadBuffers>> {
        match self.batch.poll() {
            ReadBatchStep::Blocked(waiter) => Ok(ControlFlow::Break(waiter)),
            ReadBatchStep::Ready(result) => {
                let handles = result.map_err(|e| vortex_err!("{e}"))?;
                Ok(ControlFlow::Continue(ReadBuffers::from_entries(
                    self.targets.drain(..).zip(handles).collect(),
                )))
            }
        }
    }
}

/// A scope owns the whole physical read, including coalesced gaps.
/// Reuse the session buffers after releasing the preceding generation.
#[derive(Debug)]
pub(super) struct ReadScope {
    pub scope: IoScope,
    pub session: IoSession,
}

impl ReadScope {
    pub fn new(scheduler: &Arc<IoScheduler>) -> Self {
        let scope = scheduler.scope();
        let session = scope.session();
        Self { scope, session }
    }
}

/// Keep a separate generation for keys and for winning payloads. Install
/// the successor before releasing the old scope so slab hits can transfer
/// ownership under the scheduler lock. Neither phase retains past its next
/// submission, even with no memory budget or with one object per page.
#[derive(Debug, Default)]
pub(super) struct PageReads {
    active: Option<Box<ReadScope>>,
}

impl PageReads {
    pub fn submit<T>(
        &mut self,
        next: &mut Box<ReadScope>,
        work: T,
        requests: Vec<IoRequest>,
        reuse: bool,
    ) -> Pending<T> {
        let mut builder = ReadBatchBuilder::with_capacity(requests.len());
        let mut targets = Vec::with_capacity(requests.len());
        let scheduler = next.scope.scheduler();
        // The budget controls physical retention and can always reclaim
        // these buffers. Without one, limit reuse to this one wave, even
        // when a single flat segment spans many logical pages.
        let mut remaining = scheduler
            .budget()
            .map_or(usize::MAX, |b| b.capacity_bytes() / 8);
        for request in requests {
            let target = request.target;
            let bytes = target.read.len();
            let retain = reuse && bytes <= remaining;
            if retain {
                remaining -= bytes;
            }
            builder.add_fetch_retained(target, retain);
            targets.push(target);
        }
        let batch = next.session.submit_batch(builder, Priority::Demand);
        next.scope.flush(&mut next.session);
        if targets.is_empty() {
            if let Some(active) = &self.active {
                active.scope.clear();
            }
        } else {
            let active = self
                .active
                .get_or_insert_with(|| Box::new(ReadScope::new(scheduler)));
            active.scope.clear();
            std::mem::swap(active, next);
        }
        Pending {
            work,
            batch,
            targets,
        }
    }
}
