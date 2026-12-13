//! Freeze a group of required reads and related passive hints.

use super::{BatchSlotId, ReadBatch};
use crate::io::scheduler::ReadAheadLease;
use crate::io::{
    FetchPriority, IoIntent, IoRequest, IoSession, MemoryPlacement, ReadHint, ReadTarget,
};

/// Builder staging `Fetch` slots and sibling `Announce` hints for a single [`ReadBatch`].
#[derive(Debug, Default)]
pub struct ReadBatchBuilder {
    fetches: Vec<(ReadTarget, MemoryPlacement, bool)>,
    announces: Vec<IoRequest>,
}

impl ReadBatchBuilder {
    /// Creates a `ReadBatchBuilder` pre-sized for `fetch_cap` active reads.
    #[must_use]
    pub fn with_capacity(fetch_cap: usize) -> Self {
        Self {
            fetches: Vec::with_capacity(fetch_cap),
            announces: Vec::new(),
        }
    }

    /// Adds a required `Fetch` read (defaulting to [`MemoryPlacement::Host`]) and returns its O(1)
    /// [`BatchSlotId`] index inside the batch.
    pub fn add_fetch(&mut self, target: ReadTarget) -> BatchSlotId {
        self.add_fetch_placed_opts(target, MemoryPlacement::Host, false)
    }

    /// Adds a required `Fetch` read with optional scope-shared `DemandEntryState::Held` retention.
    pub fn add_fetch_retained(&mut self, target: ReadTarget, retain_in_scope: bool) -> BatchSlotId {
        self.add_fetch_placed_opts(target, MemoryPlacement::Host, retain_in_scope)
    }

    /// Adds a required `Fetch` read with explicit [`MemoryPlacement`] (`Host` or `Device(DeviceId)`).
    pub fn add_fetch_placed(
        &mut self,
        target: ReadTarget,
        placement: MemoryPlacement,
    ) -> BatchSlotId {
        self.add_fetch_placed_opts(target, placement, false)
    }

    /// Adds a required `Fetch` read with explicit [`MemoryPlacement`] and scope-shared retention flag.
    pub fn add_fetch_placed_opts(
        &mut self,
        target: ReadTarget,
        placement: MemoryPlacement,
        retain_in_scope: bool,
    ) -> BatchSlotId {
        let idx = self.fetches.len();
        self.fetches.push((target, placement, retain_in_scope));
        BatchSlotId(idx)
    }

    /// Submits all staged `Fetch` reads (preserving per-slot `retain_in_scope` flags) and sibling
    /// `Announce` hints into `session` at `priority`, returning the owning [`ReadBatch`].
    pub(crate) fn submit_into(self, session: &mut IoSession, priority: FetchPriority) -> ReadBatch {
        let batch = ReadBatch::stage(session, priority, self.fetches.into_iter());
        if !self.announces.is_empty()
            && let Some(io) = session.scheduler.upgrade()
        {
            return batch.with_hints(Some(ReadAheadLease::stage_with_hints(
                &io,
                session,
                &self.announces,
                0,
            )));
        }
        batch
    }

    /// Adds a coalescing-only `IoIntent::Hint(ReadHint::Announce)` hint (occupies zero completion slots).
    pub fn add_announce(&mut self, target: ReadTarget) {
        self.add_announce_placed(target, MemoryPlacement::Host);
    }

    /// Adds a coalescing-only `IoIntent::Hint(ReadHint::Announce)` hint with explicit [`MemoryPlacement`].
    pub fn add_announce_placed(&mut self, target: ReadTarget, placement: MemoryPlacement) {
        self.announces.push(
            IoRequest::new(target, IoIntent::Hint(ReadHint::Announce)).with_placement(placement),
        );
    }

    /// Number of active `Fetch` reads staged.
    #[must_use]
    pub fn fetch_len(&self) -> usize {
        self.fetches.len()
    }
}
