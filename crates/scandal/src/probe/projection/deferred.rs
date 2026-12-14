//! Poll only woken format tasks. A completion can unlock further reads
//! for its own selection while other leaves are pending.
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use futures::stream::{FuturesUnordered, StreamExt};
use rustc_hash::FxHashSet;
use vortex_array::ArrayRef;
use vortex_error::{VortexResult, vortex_err};

use crate::io::IoScope;
use crate::plan::NodeTask;
use crate::scan::compute::AsyncLeafCacheKey;
use crate::sync::{WaitQueue, WaitRegistration, Waiter};

use super::{Dependencies, ProbeSelection, Reads};

#[derive(Debug)]
struct AsyncLeafRead {
    index: usize,
    key: Option<AsyncLeafCacheKey>,
    task: NodeTask<ArrayRef>,
    submitted: Arc<AtomicUsize>,
}

impl Future for AsyncLeafRead {
    type Output = VortexResult<(usize, AsyncLeafCacheKey, ArrayRef)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let before = self.task.flushed_fetches();
        let result = self.task.poll(cx);
        let delta = self.task.flushed_fetches() - before;
        if delta > 0 {
            self.submitted.fetch_add(delta, Ordering::Relaxed);
        }
        result.map(|arr| {
            let key = self
                .key
                .take()
                .ok_or_else(|| vortex_err!("async leaf read completed twice"))?;
            Ok((self.index, key, arr?))
        })
    }
}

#[derive(Debug, Default)]
pub(super) struct Deferred {
    pub(super) compute: Arc<crate::plan::FormatQueue>,
    pub(super) reads: Reads,
    pub(super) dirty: FxHashSet<usize>,
    tasks: FuturesUnordered<AsyncLeafRead>,
    submitted: Arc<AtomicUsize>,
    wake: Arc<WaitQueue>,
    ordinary_wait: Option<WaitRegistration>,
    list_wait: Option<WaitRegistration>,
}

impl Deferred {
    pub(super) fn schedule(
        &mut self,
        index: usize,
        selection: &mut ProbeSelection,
        deps: Dependencies,
        scope: &IoScope,
    ) {
        let decode = selection.decode.get_or_insert_with(Box::default);
        decode.lists = deps.lists;
        debug_assert_eq!(decode.pending_metadata, 0);
        for ((path, rows, masks), node) in deps.async_leaves {
            // A path identifies one row/mask demand within a single immutable
            // binding. Revisiting a sibling must not start that demand twice.
            if !decode.active.insert(path.clone()) {
                continue;
            }
            if path.in_list_metadata() {
                decode.pending_metadata += 1;
            }
            let mut child = scope.child();
            child.format_dispatch =
                crate::plan::FormatDispatch::Operator(Arc::downgrade(&self.compute));
            let task = NodeTask::new_in_scope(
                node,
                (rows.clone(), masks.clone()),
                Arc::new(child),
                |node, (rows, masks), io| node.execute(rows, masks, io),
            );
            self.tasks.push(AsyncLeafRead {
                index,
                key: Some((path, rows, masks)),
                task,
                submitted: Arc::clone(&self.submitted),
            });
        }
        // A partitioned offset column can deliver a completion per page.
        // Rewalk this selection once per coordinate level, not once per page.
        if decode.lists && decode.pending_metadata == 0 {
            self.dirty.insert(index);
        }
    }

    pub(super) fn poll_async_leaves(
        &mut self,
        selections: &mut [ProbeSelection],
        submitted: &mut usize,
    ) -> VortexResult<()> {
        let waker = Waker::from(Arc::clone(&self.wake));
        let mut cx = Context::from_waker(&waker);
        loop {
            let next = self.tasks.poll_next_unpin(&mut cx);
            *submitted += self.submitted.swap(0, Ordering::Relaxed);
            let Poll::Ready(Some(completed)) = next else {
                return Ok(());
            };
            let (index, key, array) = completed?;
            let decode = selections[index]
                .decode
                .as_mut()
                .ok_or_else(|| vortex_err!("async leaf read lost its decode cache"))?;
            let removed = decode.active.remove(&key.0);
            debug_assert!(removed, "each completion retires an outstanding path");
            if key.0.in_list_metadata() {
                debug_assert!(decode.pending_metadata > 0);
                decode.pending_metadata -= 1;
                if decode.pending_metadata == 0 && decode.lists {
                    self.dirty.insert(index);
                }
            }
            decode.decode_cache.insert_async_leaf(key, array);
        }
    }

    pub(super) fn is_idle(&self) -> bool {
        self.tasks.is_empty() && self.dirty.is_empty()
    }
    pub(super) fn waiter(&self) -> Waiter {
        self.wake.waiter()
    }

    pub(super) fn bridge(&mut self, ordinary: Option<&Waiter>, list: Option<&Waiter>) {
        let register = |waiter: &Waiter| {
            let registration = waiter.register_scoped(Waker::from(Arc::clone(&self.wake)));
            if registration.is_none() {
                self.wake.notify_all();
            }
            registration
        };
        self.ordinary_wait = ordinary.and_then(register);
        self.list_wait = list.and_then(register);
    }
}
