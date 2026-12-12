//! Worker-local swap-buffer `IoSession` staging submits, withdrawals, and batched completions (`PR #12594`, `R12`).

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_array::buffer::BufferHandle;
use vortex_error::{SharedVortexResult, vortex_err};

use crate::sync::{WaitQueue, Waiter};

use super::read_batch::{BatchSink, BatchSlotId, ReadBatch, ReadBatchBuilder};
use super::scheduler::{InterestSink, IoScheduler};
use super::scope::ScopeId;
use super::types::{
    Completion, IoIntent, IoRequest, IoRequestId, MemoryPlacement, Priority, ReadTarget,
};

/// Direct target for a `Fetch` request: either a standalone session inbox or a slot in a [`ReadBatch`].
#[derive(Clone, Debug)]
pub(super) enum CompletionSink {
    Inbox(Arc<SessionInbox>),
    Batch { batch: BatchSink, slot: BatchSlotId },
}

/// Only explicit session requests belong to the scope itself. A staged
/// batch or hint is a weak producer until publication under the stripe lock.
#[derive(Debug, Default)]
pub(crate) enum Destination {
    #[default]
    Session,
    Batch(BatchSink, BatchSlotId),
    Ahead(InterestSink),
}

impl Destination {
    pub(super) fn live(&self) -> bool {
        match self {
            Self::Session => true,
            Self::Batch(sink, _) => sink.is_live(),
            Self::Ahead(sink) => sink.live(),
        }
    }

    pub(super) fn take_batch(&mut self) -> Option<(BatchSink, BatchSlotId)> {
        if matches!(self, Self::Batch(..))
            && let Self::Batch(batch, slot) = std::mem::take(self)
        {
            return Some((batch, slot));
        }
        None
    }
}

/// Shared completion inbox populated in batched `deliver()` calls by `IoScheduler::complete`.
pub(crate) struct SessionInbox {
    arrived: Mutex<Vec<Completion>>,
    queue: WaitQueue,
}

impl fmt::Debug for SessionInbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionInbox").finish_non_exhaustive()
    }
}

impl SessionInbox {
    pub(crate) fn new() -> Self {
        Self {
            arrived: Mutex::new(Vec::new()),
            queue: WaitQueue::new(),
        }
    }

    /// Delivers standalone session completions in one lock acquisition and wakes once!
    pub(crate) fn deliver_batch(&self, completions: &mut Vec<Completion>) {
        if completions.is_empty() {
            return;
        }
        {
            let mut arrived = self.arrived.lock();
            arrived.append(completions);
        }
        let _ = self.queue.notify_all();
    }
}

/// Unique identifier for a worker `IoSession`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionId(pub u32);

/// Worker-local swap-buffer I/O session (`DESIGN.md` §4.1, `PR #12594`).
///
/// Stages `submits` and `releases` locally with zero atomic/mutex overhead per request, then
/// swaps them into `flushing` / `releasing` inside `IoScope::flush(&mut session)` so vector
/// capacities are recycled across morsels (~0 steady-state allocations!).
pub struct IoSession {
    pub(super) scheduler: Weak<IoScheduler>,
    id: SessionId,
    scope_id: ScopeId,
    next_req_seq: u64,
    pub(crate) inbox: Arc<SessionInbox>,
    // Only inbox requests belong to this session. A batch can be moved
    // to another worker without transferring the producing session.
    direct: FxHashMap<IoRequestId, (ReadTarget, MemoryPlacement)>,
    pub(crate) submits: Vec<(IoRequest, Destination)>,
    pub(super) flushing: Vec<(IoRequest, Destination)>,
    pub(crate) releases: Vec<(ReadTarget, MemoryPlacement)>,
    pub(crate) releasing: Vec<(ReadTarget, MemoryPlacement)>,
    pub(crate) local_ready: Vec<Completion>,
    bytes_held: Arc<AtomicUsize>,
    pub(crate) flushed_fetches: Arc<AtomicUsize>,
    pub(super) active_sessions: Arc<AtomicUsize>,
}

impl Drop for IoSession {
    fn drop(&mut self) {
        self.active_sessions.fetch_sub(1, Ordering::AcqRel);
        if !self.direct.is_empty() {
            if let Some(io) = self.scheduler.upgrade() {
                io.withdraw_inbox(&self.inbox, self.direct.values().copied());
            }
            let _ = self.inbox.queue.notify_all();
        }
        // Published slots follow the consumer. Only this session can settle
        // batches that never made it to a flush.
        let mut cancelled = None;
        for (_, sink) in self.submits.drain(..) {
            if let Destination::Batch(batch, slot) = sink {
                let error = cancelled
                    .get_or_insert_with(|| Arc::new(vortex_err!("unpublished batch cancelled")));
                batch.complete_slot(slot, Err(Arc::clone(error)));
            }
        }
    }
}

impl fmt::Debug for IoSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoSession")
            .field("id", &self.id)
            .field("scope_id", &self.scope_id)
            .field("staged_submits", &self.submits.len())
            .field("staged_releases", &self.releases.len())
            .field("bytes_held", &self.bytes_held())
            .finish()
    }
}

impl IoSession {
    pub(crate) fn new(
        scheduler: Weak<IoScheduler>,
        id: SessionId,
        scope_id: ScopeId,
        active_sessions: Arc<AtomicUsize>,
    ) -> Self {
        active_sessions.fetch_add(1, Ordering::AcqRel);
        Self {
            scheduler,
            id,
            scope_id,
            next_req_seq: 1,
            inbox: Arc::new(SessionInbox::new()),
            direct: FxHashMap::default(),
            submits: Vec::with_capacity(32),
            flushing: Vec::with_capacity(32),
            releases: Vec::with_capacity(32),
            releasing: Vec::with_capacity(32),
            local_ready: Vec::new(),
            bytes_held: Arc::new(AtomicUsize::new(0)),
            flushed_fetches: Arc::new(AtomicUsize::new(0)),
            active_sessions,
        }
    }

    #[inline]
    pub(crate) fn flushed_fetches_counter(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.flushed_fetches)
    }

    /// Unique identifier of this session.
    #[inline]
    #[must_use]
    pub const fn id(&self) -> SessionId {
        self.id
    }

    /// Owning `ScopeId` for RAII interest cleanup.
    #[inline]
    #[must_use]
    pub const fn scope_id(&self) -> ScopeId {
        self.scope_id
    }

    /// Allocates a fresh session-unique `IoRequestId` (bits `61..40` carry 22-bit `SessionId` /
    /// `DeviceId`, keeping bit 62 clear for `SCOPE_RETAIN_TAG`).
    #[inline]
    pub fn next_request_id(&mut self) -> IoRequestId {
        let seq = self.next_req_seq;
        self.next_req_seq = self.next_req_seq.wrapping_add(1);
        IoRequestId((((self.id.0 as u64) & 0x003F_FFFF) << 40) | (seq & 0x00FF_FFFF_FFFF))
    }

    /// Direct fetches follow this session's inbox until completion or drop.
    /// Explicit announcements and prefetches remain scope-owned.
    /// Stages a single `IoRequest` into the local submit buffer (zero locks).
    #[inline]
    pub fn submit(&mut self, target: ReadTarget, intent: IoIntent) -> IoRequestId {
        self.submit_placed(target, intent, MemoryPlacement::Host)
    }

    /// Direct fetches follow this session's inbox until completion or drop.
    /// Explicit announcements and prefetches remain scope-owned.
    /// Stages a single `IoRequest` targeting `placement` (`Host` or `Device(DeviceId)`) into the
    /// local submit buffer (zero locks).
    #[inline]
    pub fn submit_placed(
        &mut self,
        target: ReadTarget,
        intent: IoIntent,
        placement: MemoryPlacement,
    ) -> IoRequestId {
        let req = IoRequest::new(self.next_request_id(), target, intent).with_placement(placement);
        let request_id = req.request_id;
        if intent.delivers_completion() {
            self.direct.insert(request_id, (target, placement));
        }
        self.submits.push((req, Destination::Session));
        request_id
    }

    /// Stages an entire [`ReadBatchBuilder`] (`Fetch` reads at `priority` + sibling `Announce` hints,
    /// preserving per-slot `retain_in_scope` flags) into a single-allocation [`ReadBatch`] for $O(1)$
    /// completion wake (`R12`, `S2`) with zero side-map allocations!
    pub fn submit_batch(&mut self, builder: ReadBatchBuilder, priority: Priority) -> ReadBatch {
        builder.submit_into(self, priority)
    }

    /// Withdraw published interest in this host target for the whole scope on
    /// the next flush. Outstanding fetches receive a cancellation error.
    /// Releases are processed before new submissions in the same flush.
    #[inline]
    pub fn release(&mut self, target: ReadTarget) {
        self.release_placed(target, MemoryPlacement::Host);
    }

    /// Like [`Self::release`] for the specified placement.
    #[inline]
    pub fn release_placed(&mut self, target: ReadTarget, placement: MemoryPlacement) {
        self.releases.push((target, placement));
    }

    /// Drains all arrived completions (both immediate `EntryState::Held` hits from `flush` and
    /// asynchronous physical read deliveries) into `out`.
    pub fn poll_completions(&mut self, out: &mut Vec<Completion>) -> usize {
        let before = out.len();
        out.append(&mut self.local_ready);
        {
            let mut arrived = self.inbox.arrived.lock();
            out.append(&mut *arrived);
        }
        for completion in &out[before..] {
            self.direct.remove(&completion.request_id);
        }
        out.len() - before
    }

    /// Returns an epoch-checked [`Waiter`] notified when new completions arrive in this session.
    #[must_use]
    pub fn waiter(&self) -> Waiter {
        self.inbox.queue.waiter()
    }

    /// Bytes currently accounted as held by this session.
    #[inline]
    #[must_use]
    pub fn bytes_held(&self) -> usize {
        self.bytes_held.load(Ordering::Acquire)
    }

    /// Increments session-held byte accounting.
    #[inline]
    pub fn add_bytes_held(&self, bytes: usize) {
        self.bytes_held.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Decrements session-held byte accounting.
    #[inline]
    pub fn sub_bytes_held(&self, bytes: usize) {
        let mut cur = self.bytes_held.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(bytes);
            match self.bytes_held.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    pub(super) fn deliver_immediate(
        &mut self,
        request_id: IoRequestId,
        batch_slot: Option<(BatchSink, BatchSlotId)>,
        result: SharedVortexResult<BufferHandle>,
    ) {
        if let Some((batch, slot)) = batch_slot {
            batch.complete_slot(slot, result);
        } else {
            self.local_ready.push(Completion { request_id, result });
            if self.local_ready.len() == 1 {
                let _ = self.inbox.queue.notify_all();
            }
        }
    }
}
