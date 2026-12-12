//! Poll only woken format tasks. A completion can unlock further reads
//! for its own selection while unrelated flat and nested fields are pending.
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use futures::stream::{FuturesUnordered, StreamExt};
use rustc_hash::FxHashSet;
use vortex_array::ArrayRef;
use vortex_error::VortexResult;

use crate::io::IoScope;
use crate::plan::NodeTask;
use crate::scan::compute::NestedCacheKey;
use crate::sync::{WaitRegistration, Waiter};

use super::{Dependencies, ProbeWake, Reads, Selection};

#[derive(Debug)]
struct NestedRead {
    index: usize,
    key: Option<NestedCacheKey>,
    task: NodeTask<VortexResult<ArrayRef>>,
    submitted: Arc<AtomicUsize>,
}

impl Future for NestedRead {
    type Output = (usize, NestedCacheKey, VortexResult<ArrayRef>);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let before = self.task.flushed_fetches();
        let result = self.task.poll(cx);
        let delta = self.task.flushed_fetches() - before;
        if delta > 0 {
            self.submitted.fetch_add(delta, Ordering::Relaxed);
        }
        result.map(|arr| {
            (
                self.index,
                self.key.take().expect("nested task completed once"),
                arr,
            )
        })
    }
}

#[derive(Debug, Default)]
pub(super) struct Deferred {
    pub(super) reads: Reads,
    pub(super) dirty: FxHashSet<usize>,
    tasks: FuturesUnordered<NestedRead>,
    submitted: Arc<AtomicUsize>,
    wake: Arc<ProbeWake>,
    ordinary_wait: Option<WaitRegistration>,
    list_wait: Option<WaitRegistration>,
}

impl Deferred {
    pub(super) fn schedule(
        &mut self,
        index: usize,
        selection: &mut Selection,
        deps: Dependencies,
        scope: &IoScope,
    ) {
        let stage = selection.stage.get_or_insert_with(Box::default);
        stage.lists = deps.lists;
        debug_assert_eq!(stage.pending_metadata, 0);
        for (path, rows, masks, node) in deps.nested {
            // A path identifies one row/mask demand within a single immutable
            // binding. Revisiting a sibling must not start that demand twice.
            if !stage.active.insert(path.clone()) {
                continue;
            }
            if path.in_list_metadata() {
                stage.pending_metadata += 1;
            }
            let task = NodeTask::new_in_scope(
                Arc::clone(node.arc()),
                (rows.clone(), masks.clone()),
                Arc::new(scope.child()),
                |node, (rows, masks), io| node.execute(rows, masks, io),
            );
            self.tasks.push(NestedRead {
                index,
                key: Some((path, rows, masks)),
                task,
                submitted: Arc::clone(&self.submitted),
            });
        }
        // A partitioned offset column can deliver a completion per page.
        // Rewalk this selection once per coordinate level, not once per page.
        if stage.lists && stage.pending_metadata == 0 {
            self.dirty.insert(index);
        }
    }

    pub(super) fn poll_nested(
        &mut self,
        selections: &mut [Selection],
        submitted: &mut usize,
    ) -> VortexResult<()> {
        let waker = Waker::from(Arc::clone(&self.wake));
        let mut cx = Context::from_waker(&waker);
        loop {
            let next = self.tasks.poll_next_unpin(&mut cx);
            *submitted += self.submitted.swap(0, Ordering::Relaxed);
            let Poll::Ready(Some((index, key, result))) = next else {
                return Ok(());
            };
            let stage = selections[index]
                .stage
                .as_mut()
                .expect("format task belongs to a staged selection");
            let removed = stage.active.remove(&key.0);
            debug_assert!(removed, "each completion retires an outstanding path");
            if key.0.in_list_metadata() {
                debug_assert!(stage.pending_metadata > 0);
                stage.pending_metadata -= 1;
                if stage.pending_metadata == 0 && stage.lists {
                    self.dirty.insert(index);
                }
            }
            stage.state.insert_nested(key, result?);
        }
    }

    pub(super) fn is_idle(&self) -> bool {
        self.tasks.is_empty() && self.dirty.is_empty()
    }
    pub(super) fn waiter(&self) -> Waiter {
        self.wake.0.waiter()
    }

    pub(super) fn bridge(&mut self, ordinary: Option<&Waiter>, list: Option<&Waiter>) {
        let register = |waiter: &Waiter| {
            let registration = waiter.register_scoped(Waker::from(Arc::clone(&self.wake)));
            if registration.is_none() {
                self.wake.0.notify_all();
            }
            registration
        };
        self.ordinary_wait = ordinary.and_then(register);
        self.list_wait = list.and_then(register);
    }
}
