//! Worker-local swap-buffer `IoSession` staging submits, withdrawals, and batched responses (`PR #12594`, `R12`).

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use vortex_error::vortex_err;

use crate::budget::SegmentBudget;
use crate::sync::WaitQueue;

use super::read_batch::{BatchSink, BatchSlotId};
use super::scheduler::{InterestSink, IoScheduler, PendingNotifications};
use super::scope::ScopeId;
use super::types::{
    IoIntent, IoRequest, IoRequestId, IoResponse, MemoryPlacement, ReadHint, ReadTarget,
};

/// Direct target for a `Fetch` request: either a standalone session inbox or a slot in a [`super::ReadBatch`].
#[derive(Clone, Debug)]
pub(super) enum CompletionSink {
    Inbox(Arc<SessionInbox>, IoRequestId),
    Batch { batch: BatchSink, slot: BatchSlotId },
}

/// Only explicit session requests belong to the scope itself. A staged
/// batch or hint is a weak producer until publication under the stripe lock.
#[derive(Debug)]
pub(super) enum Destination {
    Session(IoRequestId),
    Batch(BatchSink, BatchSlotId),
    Ahead(InterestSink),
}

impl Destination {
    pub(super) fn live(&self) -> bool {
        match self {
            Self::Session(..) => true,
            Self::Batch(sink, _) => sink.is_live(),
            Self::Ahead(sink) => sink.live(),
        }
    }

    pub(super) fn into_sink(self, route: &SessionRoute) -> CompletionSink {
        match self {
            Self::Session(id) => CompletionSink::Inbox(Arc::clone(&route.inbox), id),
            Self::Batch(batch, slot) => CompletionSink::Batch { batch, slot },
            Self::Ahead(_) => unreachable!("a hint has no completion"),
        }
    }
}

/// Sessions and format replays publish through the same batch staging path.
/// Keep the raw pairs private so only fetches can acquire a batch slot.
#[derive(Default)]
pub(super) struct StagedReads(Vec<(IoRequest, Destination)>);

impl StagedReads {
    pub(super) fn reserve(&mut self, additional: usize) {
        self.0.reserve(additional);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn push_batch(&mut self, req: IoRequest, sink: BatchSink, slot: BatchSlotId) {
        assert!(
            req.intent.delivers_completion(),
            "batch slots require fetches"
        );
        self.0.push((req, Destination::Batch(sink, slot)));
    }

    pub(super) fn drain(&mut self) -> std::vec::Drain<'_, (IoRequest, Destination)> {
        self.0.drain(..)
    }
}

/// Shared completion inbox populated in batched `deliver()` calls by `IoScheduler::complete`.
pub(crate) struct SessionInbox {
    // Only the session can take the inbox. A producer already detached
    // from the demand table can still race the final withdrawal.
    arrived: Mutex<Option<Vec<IoResponse>>>,
    pub(super) queue: WaitQueue,
}

impl fmt::Debug for SessionInbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionInbox").finish_non_exhaustive()
    }
}

impl SessionInbox {
    pub(crate) fn new() -> Self {
        Self {
            arrived: Mutex::new(Some(Vec::new())),
            queue: WaitQueue::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.arrived.lock().as_ref().is_none_or(Vec::is_empty)
    }

    fn close(&self, notifications: &mut PendingNotifications) {
        let arrived = self.arrived.lock().take();
        if let Some(arrived) = arrived {
            notifications.discard(arrived);
        }
        notifications.wakes.push(self.queue.clone());
    }

    /// Publication and withdrawal have a single order. Both paths return
    /// discarded grants through the caller's unlocked notifications.
    pub(super) fn deliver_batch(
        &self,
        mut responses: Vec<IoResponse>,
        notifications: &mut PendingNotifications,
    ) {
        let mut inbox = self.arrived.lock();
        if let Some(arrived) = inbox.as_mut() {
            arrived.append(&mut responses);
            notifications.wakes.push(self.queue.clone());
        } else {
            drop(inbox);
            notifications.discard(responses);
        }
    }
}

/// Unique identifier for a worker `IoSession`.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionId(pub u64);

/// A batch can publish a replacement on its original route without
/// borrowing the session's staging buffers or owning its inbox lifetime.
#[derive(Clone)]
pub(super) struct SessionRoute {
    pub(super) id: SessionId,
    pub(super) inbox: Arc<SessionInbox>,
    pub(super) flushed_fetches: Arc<AtomicUsize>,
}

/// Worker-local swap-buffer I/O session (`DESIGN.md` §4.1, `PR #12594`).
///
/// Stages `submits` and `releases` locally with zero atomic/mutex overhead per request, then
/// swaps them into `flushing` / `releasing` inside `IoScope::flush(&mut session)` so vector
/// capacities are recycled across morsels (~0 steady-state allocations!).
pub struct IoSession {
    pub(super) scheduler: Weak<IoScheduler>,
    pub(super) budget: Option<SegmentBudget>,
    pub(super) route: SessionRoute,
    scope_id: ScopeId,
    next_req_seq: u64,
    // Only inbox requests belong to this session. A batch can be moved
    // to another worker without transferring the producing session.
    direct: FxHashMap<IoRequestId, (ReadTarget, MemoryPlacement)>,
    pub(super) submits: StagedReads,
    pub(super) flushing: StagedReads,
    pub(crate) releases: Vec<(ReadTarget, MemoryPlacement)>,
    pub(crate) releasing: Vec<(ReadTarget, MemoryPlacement)>,
    pub(super) active_sessions: Arc<AtomicUsize>,
}

impl Drop for IoSession {
    fn drop(&mut self) {
        self.active_sessions.fetch_sub(1, Ordering::AcqRel);
        if self.direct.is_empty() && self.submits.is_empty() {
            return;
        }
        let io = self.scheduler.upgrade();
        let mut notifications = PendingNotifications::default();
        if !self.direct.is_empty() {
            if let Some(budget) = &self.budget {
                notifications.protect(budget);
            }
            if let Some(io) = &io {
                io.withdraw_inbox(
                    &self.route.inbox,
                    self.direct.values().copied(),
                    &mut notifications,
                );
            }
            self.route.inbox.close(&mut notifications);
        }
        // Published slots follow the consumer. Only this session can settle
        // batches that never made it to a flush.
        let mut cancelled = None;
        for (_, sink) in self.submits.drain() {
            if let Destination::Batch(batch, slot) = sink {
                let error = cancelled
                    .get_or_insert_with(|| Arc::new(vortex_err!("unpublished batch cancelled")));
                notifications.queue(
                    self.route.id,
                    CompletionSink::Batch { batch, slot },
                    Err(Arc::clone(error)),
                );
            }
        }
        notifications.finish(io.as_deref());
    }
}

impl fmt::Debug for IoSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoSession")
            .field("id", &self.route.id)
            .field("scope_id", &self.scope_id)
            .field("staged_submits", &self.submits.len())
            .field("staged_releases", &self.releases.len())
            .finish()
    }
}

impl IoSession {
    pub(crate) fn new(
        scheduler: &Arc<IoScheduler>,
        id: SessionId,
        scope_id: ScopeId,
        active_sessions: Arc<AtomicUsize>,
    ) -> Self {
        active_sessions.fetch_add(1, Ordering::AcqRel);
        Self {
            scheduler: Arc::downgrade(scheduler),
            budget: scheduler
                .budget()
                .filter(|b| b.accountant().is_some())
                .cloned(),
            route: SessionRoute {
                id,
                inbox: Arc::new(SessionInbox::new()),
                flushed_fetches: Arc::new(AtomicUsize::new(0)),
            },
            scope_id,
            next_req_seq: 1,
            direct: FxHashMap::default(),
            submits: StagedReads(Vec::with_capacity(32)),
            flushing: StagedReads(Vec::with_capacity(32)),
            releases: Vec::with_capacity(32),
            releasing: Vec::with_capacity(32),
            active_sessions,
        }
    }

    #[inline]
    pub(crate) fn flushed_fetches_counter(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.route.flushed_fetches)
    }

    /// Unique identifier of this session.
    #[inline]
    #[must_use]
    pub const fn id(&self) -> SessionId {
        self.route.id
    }

    /// Owning `ScopeId` for RAII interest cleanup.
    #[inline]
    #[must_use]
    pub const fn scope_id(&self) -> ScopeId {
        self.scope_id
    }

    /// Allocate a correlation ID within this session. It carries no read policy.
    #[inline]
    pub fn next_request_id(&mut self) -> IoRequestId {
        let seq = self.next_req_seq;
        assert_ne!(seq, u64::MAX, "I/O session sequence exhausted");
        self.next_req_seq = seq + 1;
        IoRequestId(seq)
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
        self.stage_direct(IoRequest::new(target, intent).with_placement(placement))
    }

    /// Preserve placement and shared retention without subscribing for a response.
    pub(crate) fn announce(&mut self, mut req: IoRequest) {
        req.intent = IoIntent::Hint(ReadHint::Announce);
        self.stage_direct(req);
    }

    fn stage_direct(&mut self, req: IoRequest) -> IoRequestId {
        let request_id = self.next_request_id();
        if req.intent.delivers_completion() {
            self.direct
                .insert(request_id, (req.target, req.placement()));
        }
        self.submits.0.push((req, Destination::Session(request_id)));
        request_id
    }

    /// Read-ahead interest belongs only to the continuation.
    pub(super) fn stage_ahead(&mut self, req: IoRequest, hint: ReadHint, sink: InterestSink) {
        let hint = IoRequest::new(req.target, IoIntent::Hint(hint)).with_placement(req.placement());
        self.submits.0.push((hint, Destination::Ahead(sink)));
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

    /// Drains all arrived responses (both immediate `DemandEntryState::Held` hits from `flush` and
    /// asynchronous physical read deliveries) into `out`.
    pub fn poll_completions(&mut self, out: &mut Vec<IoResponse>) -> usize {
        let before = out.len();
        {
            let mut arrived = self.route.inbox.arrived.lock();
            if let Some(arrived) = arrived.as_mut() {
                out.append(arrived);
            }
        }
        for response in &out[before..] {
            self.direct.remove(&response.request_id);
        }
        out.len() - before
    }
}
