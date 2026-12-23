//! RAII `IoScope` tracking touched objects for automatic `Announce`/`Held` interest cleanup (`PR #12594`, `R20`).

#[cfg(all(loom, feature = "loom"))]
pub(super) use loom::sync::atomic::AtomicUsize as DecodeCredit;
use std::fmt;
use std::sync::Arc;
#[cfg(not(all(loom, feature = "loom")))]
pub(super) use std::sync::atomic::AtomicUsize as DecodeCredit;

use hashbrown::HashMap;
use parking_lot::Mutex;
use rustc_hash::FxBuildHasher;
use vortex_error::VortexResult;

use super::object::{ObjectId, ObjectSpec};
use super::read_batch::{ReadBatch, ReadBatchBuilder, TaskInputs};
use super::scheduler::{IoScheduler, PendingNotifications};
use super::session::IoSession;
use super::types::{
    ByteRead, DispatchPriority, FetchPriority, IoIntent, MemoryPlacement, ReadHint,
};
use crate::sync::Waiter;

/// Registers an object with the host serving a particular execution.
///
/// Implementations must only update in-memory state. Opening the object or
/// issuing reads belongs to the host's I/O driver. An object can be bound
/// concurrently and repeatedly, including when reusing cached metadata.
pub trait ObjectBinding: Send + Sync + fmt::Debug + 'static {
    /// Return an ID on `scheduler` whose reads the host is ready to serve.
    /// Return an error if the object cannot be served by this execution.
    fn bind(&self, scheduler: &Arc<IoScheduler>, object: &ObjectSpec) -> VortexResult<ObjectId>;
}

/// Compact identifier for an [`IoScope`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct ScopeId(pub u64);

// None permanently closes publication. Empty scopes can be reused after clear.
type Interests = Arc<Mutex<Option<Generation>>>;

// The public scope identity is stable for session routing. Its current
// demand owner changes on clear, so the old withdrawal cannot delete a
// concurrent new publication, even when it names the same physical key.
struct Generation {
    id: ScopeId,
    keys: Touched,
    metadata: Option<Box<MetadataHints>>,
}

mod metadata;
use metadata::MetadataHints;

type Members = HashMap<ScopeId, Interests, FxBuildHasher>;

/// Keep one exact key inline. Wider scans track just the publication stripes
/// per object, independent of page count. Suffixes can change address after
/// discovery, so never recompute the publication stripe at teardown.
#[derive(Default)]
enum Touched {
    #[default]
    Empty,
    One(ObjectId, usize, (ByteRead, MemoryPlacement)),
    Stripes(HashMap<ObjectId, u16, FxBuildHasher>),
}

impl Touched {
    fn object_count(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One(..) => 1,
            Self::Stripes(objects) => objects.len(),
        }
    }

    fn record(
        &mut self,
        object: ObjectId,
        stripe: usize,
        key: Option<(ByteRead, MemoryPlacement)>,
    ) {
        match (&mut *self, key) {
            (Self::Empty, Some(key)) => *self = Self::One(object, stripe, key),
            (Self::One(id, index, first), Some(key))
                if *id == object && *index == stripe && *first == key => {}
            (Self::Stripes(objects), _) => {
                *objects.entry(object).or_default() |= 1 << stripe;
            }
            _ => {
                let mut objects = HashMap::with_hasher(FxBuildHasher);
                if let Self::One(id, index, _) = self {
                    objects.insert(*id, 1u16 << *index);
                }
                *objects.entry(object).or_default() |= 1 << stripe;
                *self = Self::Stripes(objects);
            }
        }
    }

    fn withdraw(
        self,
        scheduler: &IoScheduler,
        id: ScopeId,
        notifications: &mut PendingNotifications,
    ) {
        match self {
            Self::Empty => {}
            Self::One(object, stripe, key) => {
                scheduler.drop_scope(id, [(object, 1 << stripe)], Some(key), notifications)
            }
            Self::Stripes(objects) => scheduler.drop_scope(id, objects, None, notifications),
        }
    }
}

/// Only registration, scope drop and cancellation take the group lock.
/// Published reads continue to synchronize through their own scope.
struct CancellationGroup {
    root: Interests,
    children: Mutex<Option<Members>>,
}

/// Which fetches a scope may publish when it flushes a session.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FetchPolicy {
    Normal,
    Speculative,
    ExistingOnly,
}

impl FetchPolicy {
    pub(super) const fn accepts_hints(self) -> bool {
        !matches!(self, Self::ExistingOnly)
    }

    /// Lack of a seed does not remove a fetch's subscription.
    pub(super) const fn dispatch_priority(self, intent: IoIntent) -> Option<DispatchPriority> {
        match (self, intent) {
            (Self::ExistingOnly, _) | (_, IoIntent::Hint(ReadHint::Announce)) => None,
            (_, IoIntent::Hint(ReadHint::Prefetch)) | (Self::Speculative, IoIntent::Fetch(_)) => {
                Some(DispatchPriority::Speculative)
            }
            (Self::Normal, IoIntent::Fetch(FetchPriority::Pioneer)) => {
                Some(DispatchPriority::Pioneer)
            }
            (Self::Normal, IoIntent::Fetch(FetchPriority::Normal)) => {
                Some(DispatchPriority::Demand)
            }
        }
    }
}

/// RAII scope tracking every `ObjectId` touched by sessions under a morsel, worker, or scan (`R20`).
///
/// When an `IoScope` drops (e.g., morsel completion, `LIMIT` early stop, or worker cancellation),
/// it automatically walks only the touched `ObjectShard`s to purge leftover `Announce`, `Prefetch`,
/// and `DemandEntryState::Held` buffers — preventing leaked pinned memory (`S9`).
pub struct IoScope {
    id: ScopeId,
    pub(super) fetch_policy: FetchPolicy,
    pub(super) reuse_reads: bool,
    scheduler: Arc<IoScheduler>,
    binding: Option<Arc<dyn ObjectBinding>>,
    pub(super) expected_workers: usize,
    pub(super) decode_credit: Option<Arc<DecodeCredit>>,
    pub(crate) format_dispatch: crate::plan::FormatDispatch,
    pub(crate) task_inputs: Option<Arc<TaskInputs>>,
    touched: Interests,
    group: Option<Arc<CancellationGroup>>,
}

impl fmt::Debug for IoScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoScope")
            .field("id", &self.id)
            .field(
                "touched_objects",
                &self
                    .touched
                    .lock()
                    .as_ref()
                    .map_or(0, |g| g.keys.object_count()),
            )
            .finish()
    }
}

impl IoScope {
    pub(crate) fn new(id: ScopeId, scheduler: Arc<IoScheduler>) -> Self {
        Self {
            id,
            scheduler,
            binding: None,
            // A standalone decoder has the full pipeline to itself.
            expected_workers: 1,
            decode_credit: None,
            task_inputs: None,
            format_dispatch: Default::default(),
            fetch_policy: FetchPolicy::Normal,
            reuse_reads: false,
            touched: Arc::new(Mutex::new(Some(Generation {
                id,
                keys: Touched::Empty,
                metadata: None,
            }))),
            group: None,
        }
    }

    /// Let sibling workers reuse recent required host transfers. Children
    /// inherit this policy but still withdraw their own interests independently.
    pub fn enable_read_reuse(&mut self) {
        self.reuse_reads = true;
    }

    /// Builder variant of [`Self::enable_read_reuse`].
    #[must_use]
    pub fn with_read_reuse(mut self) -> Self {
        self.reuse_reads = true;
        self
    }

    /// Use the host's object registry for operations in this scope and its children.
    #[must_use]
    pub fn with_object_binding(mut self, binding: Arc<dyn ObjectBinding>) -> Self {
        self.binding = Some(binding);
        self
    }

    pub(crate) fn with_decode_limits(mut self, workers: usize, lookahead: Option<usize>) -> Self {
        self.expected_workers = workers.max(1);
        self.decode_credit = lookahead.map(|bytes| Arc::new(DecodeCredit::new(bytes)));
        self
    }

    pub(crate) fn with_cancellation_group(mut self) -> Self {
        // Allocate the table only on the first child.
        self.group = Some(Arc::new(CancellationGroup {
            root: Arc::clone(&self.touched),
            children: Mutex::new(Some(Members::with_hasher(FxBuildHasher))),
        }));
        self
    }

    /// A racing child either appears in the snapshot or starts closed.
    /// Release both locks before withdrawing interests and waking consumers.
    pub(crate) fn cancel_group(&self) {
        let Some(group) = &self.group else {
            self.clear();
            return;
        };
        let Some(children) = group.children.lock().take() else {
            return;
        };
        // Close every scope before any withdrawal can re-enter a sibling
        // through a wake callback.
        let withdrawals = std::iter::once(group.root.clone())
            .chain(children.into_values())
            .filter_map(|touched| touched.lock().take().map(|g| (g.id, g.keys)))
            .collect::<Vec<_>>();
        let mut notifications = PendingNotifications::default();
        for (id, keys) in withdrawals {
            keys.withdraw(&self.scheduler, id, &mut notifications);
        }
        notifications.finish(Some(&self.scheduler));
    }

    /// A child clears independently and inherits scan cancellation.
    #[must_use]
    pub fn child(&self) -> Self {
        let mut child = self.scheduler.scope();
        child.binding.clone_from(&self.binding);
        child.expected_workers = self.expected_workers;
        child.decode_credit.clone_from(&self.decode_credit);
        child.fetch_policy = self.fetch_policy;
        child.reuse_reads = self.reuse_reads;
        child.format_dispatch.clone_from(&self.format_dispatch);
        child.task_inputs.clone_from(&self.task_inputs);
        if let Some(group) = &self.group {
            child.group = Some(Arc::clone(group));
            if let Some(members) = group.children.lock().as_mut() {
                members.insert(child.id, Arc::clone(&child.touched));
            } else {
                child.touched.lock().take();
            }
        }
        child
    }

    /// All descendant sessions must settle their fetches on speculative
    /// credit, including direct batch submissions and nested operations.
    pub(crate) fn speculative_child(&self) -> Self {
        let mut child = self.child();
        if child.fetch_policy == FetchPolicy::Normal {
            child.fetch_policy = FetchPolicy::Speculative;
        }
        child
    }

    /// Subscribe to an existing fetch or retained result. If the original
    /// interest goes away before flush, fail the slot without seeding I/O.
    pub(crate) fn subscribing_child(&self) -> Self {
        let mut child = self.child();
        child.fetch_policy = FetchPolicy::ExistingOnly;
        child
    }

    pub(crate) fn bind_object(&self, object: &ObjectSpec) -> VortexResult<ObjectId> {
        match &self.binding {
            Some(binding) => binding.bind(&self.scheduler, object),
            None => {
                let id = self.scheduler.register(object.clone());
                if let Some(size) = object.object_len_bytes {
                    self.scheduler.check_object_len(id, size)?;
                }
                Ok(id)
            }
        }
    }

    /// Identifier of this scope.
    #[inline]
    #[must_use]
    pub const fn id(&self) -> ScopeId {
        self.id
    }

    /// Parent scheduler handle.
    #[inline]
    #[must_use]
    pub const fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.scheduler
    }

    /// Create a session for this scope. Its requests are withdrawn when the
    /// scope is cleared, even if the session or its completion handles survive.
    #[must_use]
    pub fn session(&self) -> IoSession {
        self.scheduler.session(self)
    }

    /// Publish the full batch before handing out its waitable consumer.
    pub fn submit_batch(
        &self,
        session: &mut IoSession,
        builder: ReadBatchBuilder,
        priority: FetchPriority,
    ) -> ReadBatch {
        let batch = builder.submit_into(session, priority);
        self.flush(session);
        batch
    }

    /// Publish staged inbox requests and observe their completion epoch.
    /// An immediate hit or an undrained completion makes the waiter ready.
    #[must_use]
    pub fn inbox_waiter(&self, session: &mut IoSession) -> Waiter {
        self.flush(session);
        let waiter = session.route.inbox.queue.waiter();
        if session.route.inbox.is_empty() {
            waiter
        } else {
            Waiter::ready()
        }
    }

    /// Publish staged requests and releases. Tracking cancellation is mandatory.
    /// Retention of fetched bytes is a separate, per-request choice.
    ///
    /// # Panics
    /// Panics if the session belongs to a different scope.
    pub fn flush(&self, session: &mut IoSession) {
        self.scheduler.flush(session, self, None);
    }

    pub(super) fn generation(&self) -> ScopeId {
        self.touched.lock().as_ref().map_or(self.id, |g| g.id)
    }

    /// Called under the stripe demand lock. Cancellation either observes
    /// this registration and withdraws the run, or prevents publication.
    pub(super) fn record_touched(
        &self,
        object: ObjectId,
        stripe: usize,
        key: Option<(ByteRead, MemoryPlacement)>,
        generation: ScopeId,
    ) -> bool {
        let mut touched = self.touched.lock();
        let Some(objects) = touched.as_mut() else {
            return false;
        };
        if objects.id != generation {
            return false;
        }
        objects.keys.record(object, stripe, key);
        true
    }

    /// Synchronously purges all `Announce`, `Prefetch`, `DemandEntryState::Held`, and gap-slab interests
    /// recorded under this scope and fails outstanding published fetches.
    pub fn clear(&self) {
        let previous = self.rotate();
        self.retire(previous);
    }

    fn rotate(&self) -> Option<Generation> {
        self.touched.lock().as_mut().map(|g| {
            std::mem::replace(
                g,
                Generation {
                    id: ScopeId(self.scheduler.allocate_owner()),
                    keys: Touched::Empty,
                    metadata: None,
                },
            )
        })
    }

    fn retire(&self, previous: Option<Generation>) {
        if let Some(Generation { id, keys, .. }) = previous {
            let mut notifications = PendingNotifications::default();
            keys.withdraw(&self.scheduler, id, &mut notifications);
            notifications.finish(Some(&self.scheduler));
        }
    }
}

impl Drop for IoScope {
    fn drop(&mut self) {
        let previous = self.touched.lock().take();
        self.retire(previous);
        if let Some(group) = &self.group
            && let Some(members) = group.children.lock().as_mut()
        {
            members.remove(&self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::{PhysicalReadResult, ReadBatchStep, ReadTarget};
    use vortex_array::buffer::BufferHandle;
    use vortex_buffer::ByteBuffer;

    #[test]
    fn delayed_cleanup_cannot_cancel_a_new_subscriber_on_the_same_key() {
        for issued in [true, false] {
            let io = Arc::new(IoScheduler::default());
            let scope = io.scope().with_cancellation_group();
            let child = scope.child();
            let target = ReadTarget::new(
                io.register(ObjectSpec::nvme("generation", Some(4))),
                ByteRead::range(0, 4),
            );
            let mut session = child.session();
            let mut submit = || {
                let mut b = ReadBatchBuilder::default();
                b.add_fetch(target);
                child.submit_batch(&mut session, b, FetchPriority::Normal)
            };
            let old = submit();
            let flight = issued.then(|| io.issue_reads(None, 1).next().unwrap());
            // Interleave a new flush after clear's linearization point
            // but before its first stripe withdrawal.
            let previous = child.rotate();
            let fresh = submit();
            child.retire(previous);
            assert!(matches!(old.poll(), ReadBatchStep::Ready(Err(_))));
            assert_eq!(fresh.remaining(), 1);
            let (_, ack) = flight.unwrap_or_else(|| io.issue_reads(None, 1).next().unwrap());
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(8, 4)),
                None,
            )));
            assert!(matches!(fresh.poll(), ReadBatchStep::Ready(Ok(_))));
            let last = submit();
            scope.cancel_group();
            assert!(matches!(last.poll(), ReadBatchStep::Ready(Err(_))));
            assert!(!io.has_pending_io());
        }
    }
}
