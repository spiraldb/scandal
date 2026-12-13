use super::IoScheduler;
use super::demand::{BatchDeliveries, DeferredCacheDrops, FetchWaiter, SessionDeliveries};
use crate::io::session::{CompletionSink, SessionId};
use crate::io::types::Completion;
use crate::sync::Callbacks;
use crate::sync::WaitQueue;
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use std::hash::Hash;
use std::sync::Arc;
use vortex_array::buffer::BufferHandle;
use vortex_error::{SharedVortexResult, VortexError, vortex_err};
/// One settlement owns all wakeups and deferred releases caused by an event.
/// It holds no locks. Drain before returning physical credit, then notify.
#[must_use]
#[derive(Default)]
pub(in crate::io) struct Settlement {
    pub(in crate::io) wakes: SmallVec<[WaitQueue; 2]>,
    pub(super) cancelled: Vec<FetchWaiter>,
    pub(super) deferred: DeferredCacheDrops,
    pub(super) orphaned: bool,
    pub(super) driver_changed: bool,
    sessions: SessionDeliveries,
    batches: BatchDeliveries,
    session_index: FxHashMap<SessionId, usize>,
    batch_index: FxHashMap<usize, usize>,
}

impl Settlement {
    pub(in crate::io) fn protect(&mut self, budget: &crate::budget::SegmentBudget) {
        self.deferred.protect(Some(budget));
    }

    pub(in crate::io) fn defer(&mut self, buffer: BufferHandle) {
        self.deferred.buffer(buffer, None);
    }

    pub(in crate::io) fn discard(&mut self, completions: Vec<Completion>) {
        for done in completions {
            if let Ok(buffer) = done.result {
                self.defer(buffer);
            }
        }
    }

    pub(super) fn reject(
        &mut self,
        fetches: impl IntoIterator<Item = FetchWaiter>,
        error: Arc<VortexError>,
    ) {
        for fetch in fetches {
            self.push(fetch, Err(Arc::clone(&error)));
        }
    }
    pub(super) fn push(&mut self, fetch: FetchWaiter, delivery: SharedVortexResult<BufferHandle>) {
        drop(fetch.live);
        self.queue(fetch.session_id, fetch.sink, delivery);
    }

    pub(in crate::io) fn queue(
        &mut self,
        session_id: SessionId,
        sink: CompletionSink,
        delivery: SharedVortexResult<BufferHandle>,
    ) {
        match sink {
            CompletionSink::Inbox(inbox, request_id) => {
                let index = Self::index(&mut self.session_index, &self.sessions, session_id);
                if index == self.sessions.len() {
                    self.sessions.push((session_id, inbox, Vec::new()));
                }
                self.sessions[index].2.push(Completion {
                    request_id,
                    result: delivery,
                });
            }
            CompletionSink::Batch { batch, slot } => {
                let key = batch.ptr_addr();
                let index = Self::index(&mut self.batch_index, &self.batches, key);
                if index == self.batches.len() {
                    self.batches.push((key, batch, SmallVec::new()));
                }
                self.batches[index].2.push((slot, delivery));
            }
        }
    }

    /// A withdrawn sponsor can invalidate another operation. Follow those
    /// edges iteratively. Each batch can retire its owned slots only once.
    pub(super) fn drain(&mut self, scheduler: Option<&IoScheduler>) {
        // A pump following a shared transfer may now be able to retire.
        // Include terminal deliveries even if their sinks disappeared.
        let resolved =
            !(self.cancelled.is_empty() && self.batches.is_empty() && self.sessions.is_empty());
        while !self.cancelled.is_empty() || !self.batches.is_empty() {
            if !self.cancelled.is_empty() {
                let cancelled = std::mem::take(&mut self.cancelled);
                self.reject(cancelled, Arc::new(vortex_err!("I/O fetch cancelled")));
            }
            self.batch_index.clear();
            for (_, batch, slots) in std::mem::take(&mut self.batches) {
                batch.settle(&slots, self);
                // A declined delivery or wake-only slot may own the final
                // copy grant. Reentrant refunds must see every sibling closed.
                for (_, result) in slots {
                    if let Ok(buffer) = result {
                        self.defer(buffer);
                    }
                }
            }
        }
        self.session_index.clear();
        for (_, inbox, completions) in std::mem::take(&mut self.sessions) {
            inbox.deliver_batch(completions, self);
        }
        self.driver_changed |= resolved && scheduler.is_some_and(|io| !io.has_live_io());
        // Disposal-only aliases leave before the publishing producer
        // retires. They cannot justify rejecting an unrelated hard claim.
        std::mem::take(&mut self.deferred).dispose(scheduler.and_then(IoScheduler::budget));
    }

    pub(in crate::io) fn finish(mut self, scheduler: Option<&IoScheduler>) {
        let _callbacks = Callbacks::enter();
        self.drain(scheduler);
        self.notify(scheduler);
    }

    pub(super) fn notify(self, scheduler: Option<&IoScheduler>) {
        debug_assert!(self.batches.is_empty() && self.cancelled.is_empty());

        for queue in self.wakes {
            let _ = queue.notify_all();
        }
        if let Some(io) = scheduler {
            if self.orphaned {
                io.notify_orphaned();
            } else if self.driver_changed {
                io.notify_driver();
            }
        }
    }

    // Two inline sinks cover the common case. For wider fan-out, index only
    // overflow sinks and allocate in proportion to actual deliveries.
    fn index<K: Copy + Eq + Hash, S, T>(
        overflow: &mut FxHashMap<K, usize>,
        groups: &[(K, S, T)],
        key: K,
    ) -> usize {
        if let Some(index) = groups.iter().take(2).position(|group| group.0 == key) {
            return index;
        }
        if groups.len() < 2 {
            return groups.len();
        }
        *overflow.entry(key).or_insert(groups.len())
    }
}
