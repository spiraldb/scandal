//! RAII `IoScope` tracking touched objects for automatic `Announce`/`Held` interest cleanup (`PR #12594`, `R20`).

use std::fmt;
use std::sync::Arc;

use hashbrown::HashSet;
use parking_lot::Mutex;
use rustc_hash::FxBuildHasher;

use super::object::ObjectId;
use super::scheduler::IoScheduler;

/// Compact identifier for an [`IoScope`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct ScopeId(pub u32);

/// RAII scope tracking every `ObjectId` touched by sessions under a morsel, worker, or scan (`R20`).
///
/// When an `IoScope` drops (e.g., morsel completion, `LIMIT` early stop, or worker cancellation),
/// it automatically walks only the touched `ObjectShard`s to purge leftover `Announce`, `Prefetch`,
/// and `EntryState::Held` buffers — preventing leaked pinned memory (`S9`).
pub struct IoScope {
    id: ScopeId,
    scheduler: Arc<IoScheduler>,
    touched: Mutex<HashSet<ObjectId, FxBuildHasher>>,
}

impl fmt::Debug for IoScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoScope")
            .field("id", &self.id)
            .field("touched_objects", &self.touched.lock().len())
            .finish()
    }
}

impl IoScope {
    pub(crate) fn new(id: ScopeId, scheduler: Arc<IoScheduler>) -> Self {
        Self {
            id,
            scheduler,
            touched: Mutex::new(HashSet::with_hasher(FxBuildHasher)),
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
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.scheduler
    }

    /// Records that `object` had interests registered under this scope.
    pub fn record_touched(&self, object: ObjectId) {
        self.touched.lock().insert(object);
    }

    /// Synchronously purges all `Announce`, `Prefetch`, `EntryState::Held`, and gap-slab interests
    /// recorded under this scope without waiting for all `Arc<IoScope>` clones to drop.
    pub fn clear(&self) {
        let objects: Vec<ObjectId> = self.touched.lock().drain().collect();
        if !objects.is_empty() {
            self.scheduler.drop_scope(self.id, &objects);
        }
    }
}

impl Drop for IoScope {
    fn drop(&mut self) {
        let objects: Vec<ObjectId> = self.touched.get_mut().drain().collect();
        if !objects.is_empty() {
            self.scheduler.drop_scope(self.id, &objects);
        }
    }
}
