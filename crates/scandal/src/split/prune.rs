//! Miri-sound `PinnedNodeFuture` and sans-IO `EvidenceSource` + `Blueprint` pruning driver for `Splitter`.

use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use vortex_array::ExecutionCtx;
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::compile::{Blueprint, EvidenceEvaluator};
use crate::io::{IoScheduler, IoScope, IoSession};
use crate::plan::{
    EvidenceCost, EvidenceSource, IndexEvidence, IoCx, PreparedIndex, RowSet, ZoneBounds,
};

struct TaskStorage<T: ?Sized + 'static, Arg> {
    owner: Arc<T>,
    arg: Arg,
    session: IoSession,
    scope: Arc<IoScope>,
    scheduler: Arc<IoScheduler>,
}

struct InitAbortGuard<T: ?Sized + 'static, Arg> {
    io_cx: *mut IoCx<'static>,
    storage: *mut TaskStorage<T, Arg>,
}

impl<T: ?Sized + 'static, Arg> Drop for InitAbortGuard<T, Arg> {
    fn drop(&mut self) {
        if !self.io_cx.is_null() {
            // SAFETY: `self.io_cx` was allocated via `Box::into_raw` and no `BoxFuture` holds it.
            unsafe {
                drop(Box::from_raw(self.io_cx));
            }
            self.io_cx = std::ptr::null_mut();
        }
        if !self.storage.is_null() {
            // SAFETY: `self.io_cx` was dropped above, so zero borrows into `self.storage` remain.
            unsafe {
                drop(Box::from_raw(self.storage));
            }
            self.storage = std::ptr::null_mut();
        }
    }
}

/// Self-contained heap-pinned async plug-in task (`LazyNode::expand`, `EvidenceSource::*`, `DeleteSource::*`).
///
/// Each `PinnedNodeFuture` owns its own heap-allocated `TaskStorage` (including an independent
/// `IoScope` and `IoSession` so concurrent frontier slots never alias `&mut IoSession`) and a
/// heap-allocated `IoCx`, torn down strictly in reverse borrow order (`fut` -> `io_cx` -> `storage`).
pub(crate) struct PinnedNodeFuture<
    T: Send + Sync + ?Sized + 'static,
    Arg: Send + Sync + 'static,
    Out: Send + 'static,
> {
    fut: Option<BoxFuture<'static, Out>>,
    io_cx: *mut IoCx<'static>,
    storage: *mut TaskStorage<T, Arg>,
    flushed_fetches: Arc<std::sync::atomic::AtomicUsize>,
}

// SAFETY: `T: Send + Sync`, `Arg: Send + Sync`, `BoxFuture<'static, Out>: Send`, and each instance
// uniquely owns its heap `IoCx` and `TaskStorage` (including its dedicated `IoSession` + `IoScope`).
unsafe impl<T: Send + Sync + ?Sized + 'static, Arg: Send + Sync + 'static, Out: Send + 'static> Send
    for PinnedNodeFuture<T, Arg, Out>
{
}

impl<
    T: Send + Sync + std::fmt::Debug + ?Sized + 'static,
    Arg: Send + Sync + 'static,
    Out: Send + 'static,
> std::fmt::Debug for PinnedNodeFuture<T, Arg, Out>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedNodeFuture")
            .field("active", &self.fut.is_some())
            .finish_non_exhaustive()
    }
}

impl<T: Send + Sync + ?Sized + 'static, Arg: Send + Sync + 'static, Out: Send + 'static>
    PinnedNodeFuture<T, Arg, Out>
{
    pub(crate) fn new<F>(owner: Arc<T>, arg: Arg, scheduler: &Arc<IoScheduler>, make_fut: F) -> Self
    where
        F: FnOnce(&'static T, &'static Arg, &'static mut IoCx<'static>) -> BoxFuture<'static, Out>,
    {
        let scope = Arc::new(scheduler.scope());
        Self::new_in_scope(owner, arg, scheduler, scope, make_fut)
    }

    pub(crate) fn new_in_scope<F>(
        owner: Arc<T>,
        arg: Arg,
        scheduler: &Arc<IoScheduler>,
        scope: Arc<IoScope>,
        make_fut: F,
    ) -> Self
    where
        F: FnOnce(&'static T, &'static Arg, &'static mut IoCx<'static>) -> BoxFuture<'static, Out>,
    {
        match Self::try_new_in_scope(owner, arg, scheduler, scope, |o, a, io| {
            Some(make_fut(o, a, io))
        }) {
            Some(this) => this,
            None => unreachable!("infallible make_fut always returns Some"),
        }
    }

    pub(crate) fn try_new<F>(
        owner: Arc<T>,
        arg: Arg,
        scheduler: &Arc<IoScheduler>,
        make_fut: F,
    ) -> Option<Self>
    where
        F: FnOnce(
            &'static T,
            &'static Arg,
            &'static mut IoCx<'static>,
        ) -> Option<BoxFuture<'static, Out>>,
    {
        let scope = Arc::new(scheduler.scope());
        Self::try_new_in_scope(owner, arg, scheduler, scope, make_fut)
    }

    pub(crate) fn try_new_in_scope<F>(
        owner: Arc<T>,
        arg: Arg,
        scheduler: &Arc<IoScheduler>,
        scope: Arc<IoScope>,
        make_fut: F,
    ) -> Option<Self>
    where
        F: FnOnce(
            &'static T,
            &'static Arg,
            &'static mut IoCx<'static>,
        ) -> Option<BoxFuture<'static, Out>>,
    {
        let session = scheduler.session(scope.as_ref());
        let flushed_fetches = session.flushed_fetches_counter();
        let storage_ptr = Box::into_raw(Box::new(TaskStorage {
            owner,
            arg,
            scheduler: Arc::clone(scheduler),
            scope,
            session,
        }));
        let mut guard = InitAbortGuard {
            io_cx: std::ptr::null_mut(),
            storage: storage_ptr,
        };

        // SAFETY: `storage_ptr` is a valid, uniquely-owned heap allocation; the 5 field projections
        // below are pairwise disjoint (`owner`, `arg`, `scheduler`, `session`, `scope`) and never
        // move or retag until `Drop` runs *after* `fut` and `io_cx` are destroyed.
        let (owner_ref, arg_ref, sched_ref, sess_mut, scope_ref) = unsafe {
            (
                (*storage_ptr).owner.as_ref(),
                &(*storage_ptr).arg,
                &(*storage_ptr).scheduler,
                &mut (*storage_ptr).session,
                (*storage_ptr).scope.as_ref(),
            )
        };

        let io_cx_ptr = Box::into_raw(Box::new(IoCx::new(sched_ref, sess_mut, Some(scope_ref))));
        guard.io_cx = io_cx_ptr;

        // SAFETY: `io_cx_ptr` is uniquely owned on the heap and outlives `fut`.
        let io_cx_mut: &'static mut IoCx<'static> = unsafe { &mut *io_cx_ptr };
        let fut = make_fut(owner_ref, arg_ref, io_cx_mut)?;

        // Disarm panic guard now that `Self` takes ownership of all three allocations.
        guard.io_cx = std::ptr::null_mut();
        guard.storage = std::ptr::null_mut();

        Some(Self {
            fut: Some(fut),
            io_cx: io_cx_ptr,
            storage: storage_ptr,
            flushed_fetches,
        })
    }

    #[inline]
    pub(crate) fn flushed_fetches(&self) -> usize {
        self.flushed_fetches
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Out> {
        let Some(fut) = self.fut.as_mut() else {
            return Poll::Pending;
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(out) => {
                self.teardown();
                Poll::Ready(out)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn teardown(&mut self) {
        // 1. Drop `BoxFuture` first while `io_cx` and `storage` are still live.
        self.fut = None;
        // 2. Drop `IoCx` second while `storage` (`scheduler`, `session`, `scope`) is still live.
        if !self.io_cx.is_null() {
            // SAFETY: `self.fut` was dropped in step 1, so no reference to `*self.io_cx` remains.
            unsafe {
                drop(Box::from_raw(self.io_cx));
            }
            self.io_cx = std::ptr::null_mut();
        }
        // 3. Drop `TaskStorage` last (`session` -> `scope` -> `scheduler` -> `arg` -> `owner`).
        if !self.storage.is_null() {
            // SAFETY: Both `self.fut` and `self.io_cx` were dropped above; zero borrows remain.
            unsafe {
                drop(Box::from_raw(self.storage));
            }
            self.storage = std::ptr::null_mut();
        }
    }
}

impl<T: Send + Sync + ?Sized + 'static, Arg: Send + Sync + 'static, Out: Send + 'static> Drop
    for PinnedNodeFuture<T, Arg, Out>
{
    fn drop(&mut self) {
        self.teardown();
    }
}

#[derive(Debug)]
enum PrunePhase {
    EvalFalsify {
        c_idx: usize,
        task:
            PinnedNodeFuture<dyn EvidenceSource, (BoundExpression, ZoneBounds), VortexResult<Mask>>,
    },
    EvalIndex {
        c_idx: usize,
        #[allow(clippy::type_complexity)]
        task: PinnedNodeFuture<
            dyn EvidenceSource,
            (Option<Arc<dyn PreparedIndex>>, BoundExpression, Range<u64>),
            VortexResult<IndexEvidence>,
        >,
    },
}

/// Sans-IO state machine evaluating `Blueprint::conjuncts` against an `EvidenceSource`.
#[derive(Debug)]
pub(crate) struct IndexedPruneDriver {
    evidence: Arc<dyn EvidenceSource>,
    total_rows: u64,
    bounds: ZoneBounds,
    blueprint: Arc<Blueprint>,
    live: Vec<bool>,
    phase: Option<PrunePhase>,
}

impl IndexedPruneDriver {
    pub(crate) fn start(
        evidence: Arc<dyn EvidenceSource>,
        total_rows: u64,
        blueprint: Arc<Blueprint>,
        scheduler: &Arc<IoScheduler>,
    ) -> Self {
        let bounds = evidence.zone_bounds();
        let nzones = bounds.len();
        let mut driver = Self {
            evidence,
            total_rows,
            bounds,
            blueprint,
            live: vec![true; nzones],
            phase: None,
        };
        if nzones > 0 {
            driver.advance_conjunct(0, scheduler);
        }
        driver
    }

    pub(crate) fn num_zones(&self) -> usize {
        self.bounds.len()
    }

    /// Polls active `EvidenceSource` futures; returns `Poll::Ready(Ok(Some(surviving_runs)))` when
    /// partial zones survive, `Poll::Ready(Ok(None))` when all zones survive unpruned, or
    /// `Poll::Ready(Ok(Some(vec![])))` when 100% of zones are pruned.
    pub(crate) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        scheduler: &Arc<IoScheduler>,
    ) -> Poll<VortexResult<Option<Vec<Range<u64>>>>> {
        let nzones = self.bounds.len();
        if nzones == 0 {
            return Poll::Ready(Ok(Some(Vec::new())));
        }

        loop {
            let Some(mut phase) = self.phase.take() else {
                return Poll::Ready(Ok(self.finalize_runs()));
            };

            match &mut phase {
                PrunePhase::EvalFalsify { c_idx, task } => match task.poll(cx) {
                    Poll::Ready(Ok(falsified_mask)) => {
                        let n = nzones.min(falsified_mask.len());
                        for (z, live) in self.live.iter_mut().enumerate().take(n) {
                            if falsified_mask.value(z) {
                                *live = false;
                            }
                        }
                        if self.live.iter().all(|&b| !b) {
                            return Poll::Ready(Ok(Some(Vec::new())));
                        }
                        let cur_c = *c_idx;
                        if !self.maybe_start_index(cur_c, scheduler) {
                            self.advance_conjunct(cur_c + 1, scheduler);
                        }
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => {
                        self.phase = Some(phase);
                        return Poll::Pending;
                    }
                },
                PrunePhase::EvalIndex { c_idx, task } => match task.poll(cx) {
                    Poll::Ready(Ok(ev)) => {
                        if let IndexEvidence::Candidates(cand) | IndexEvidence::Exact(cand) = ev {
                            for (z, is_live) in self.live.iter_mut().enumerate() {
                                if *is_live
                                    && let Some(r) = self.bounds.range(z)
                                    && cand.intersect(&RowSet::from_range(r)).is_empty()
                                {
                                    *is_live = false;
                                }
                            }
                            if self.live.iter().all(|&b| !b) {
                                return Poll::Ready(Ok(Some(Vec::new())));
                            }
                        }
                        let next_c = *c_idx + 1;
                        self.advance_conjunct(next_c, scheduler);
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => {
                        self.phase = Some(phase);
                        return Poll::Pending;
                    }
                },
            }
        }
    }

    fn advance_conjunct(&mut self, mut c_idx: usize, scheduler: &Arc<IoScheduler>) {
        while c_idx < self.blueprint.conjuncts.len() {
            if let Some(proof) = &self.blueprint.conjuncts[c_idx].falsify_proof {
                let ev = Arc::clone(&self.evidence);
                let arg = (proof.clone(), self.bounds.clone());
                let task = PinnedNodeFuture::new(ev, arg, scheduler, |src, (pf, bnds), io_cx| {
                    Box::pin(async move {
                        let mut exec_ctx =
                            ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
                        EvidenceEvaluator::eval_proof(pf, src, bnds, io_cx, &mut exec_ctx).await
                    })
                });
                self.phase = Some(PrunePhase::EvalFalsify { c_idx, task });
                return;
            }
            if self.maybe_start_index(c_idx, scheduler) {
                return;
            }
            c_idx += 1;
        }
        self.phase = None;
    }

    fn maybe_start_index(&mut self, c_idx: usize, scheduler: &Arc<IoScheduler>) -> bool {
        let Some(conj) = self.blueprint.conjuncts.get(c_idx) else {
            return false;
        };
        let prepared: Option<Arc<dyn PreparedIndex>> = match self.evidence.prepare_index(conj) {
            Some((EvidenceCost::InMemory, idx)) => Some(Arc::from(idx)),
            Some(_) => return false,
            None => {
                if self.evidence.index_cost(&conj.eval) != Some(EvidenceCost::InMemory) {
                    return false;
                }
                None
            }
        };
        let ev = Arc::clone(&self.evidence);
        let arg = (prepared, conj.eval.clone(), 0..self.total_rows);
        let task = PinnedNodeFuture::new(ev, arg, scheduler, |src, (prep, ce, rr), io_cx| {
            if let Some(idx) = prep {
                idx.eval(rr.clone(), io_cx)
            } else {
                src.eval_index(ce, rr.clone(), io_cx)
            }
        });
        self.phase = Some(PrunePhase::EvalIndex { c_idx, task });
        true
    }

    fn finalize_runs(&mut self) -> Option<Vec<Range<u64>>> {
        if self.live.iter().all(|&b| b) {
            return None;
        }
        let mut runs: Vec<Range<u64>> = Vec::new();
        for (z, &is_live) in self.live.iter().enumerate() {
            if !is_live {
                continue;
            }
            if let Some(r) = self.bounds.range(z)
                && r.start < r.end
            {
                if let Some(last) = runs.last_mut()
                    && last.end == r.start
                {
                    last.end = r.end;
                } else {
                    runs.push(r);
                }
            }
        }
        Some(runs)
    }
}
