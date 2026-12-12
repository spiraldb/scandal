//! Freeze a group of required reads and related passive hints.

use super::{BatchSlotId, ReadBatch};
use crate::io::scheduler::ReadAhead;
use crate::io::{
    IoIntent, IoRequest, IoRequestId, IoSession, MemoryPlacement, Priority, ReadTarget,
};

/// Builder staging `Fetch` slots and sibling `Announce` hints for a single [`ReadBatch`].
#[derive(Debug, Default)]
pub struct ReadBatchBuilder {
    fetches: Vec<ReadTarget>,
    fetch_placements: Vec<MemoryPlacement>,
    fetch_retains: Vec<bool>,
    announces: Vec<ReadTarget>,
    announce_placements: Vec<MemoryPlacement>,
}

impl ReadBatchBuilder {
    /// Creates a `ReadBatchBuilder` pre-sized for `fetch_cap` active reads.
    #[must_use]
    pub fn with_capacity(fetch_cap: usize) -> Self {
        Self {
            fetches: Vec::with_capacity(fetch_cap),
            fetch_placements: Vec::with_capacity(fetch_cap),
            fetch_retains: Vec::with_capacity(fetch_cap),
            announces: Vec::new(),
            announce_placements: Vec::new(),
        }
    }

    /// Adds a required `Fetch` read (defaulting to [`MemoryPlacement::Host`]) and returns its O(1)
    /// [`BatchSlotId`] index inside the batch.
    pub fn add_fetch(&mut self, target: ReadTarget) -> BatchSlotId {
        self.add_fetch_placed_opts(target, MemoryPlacement::Host, false)
    }

    /// Adds a required `Fetch` read with optional scope-shared `EntryState::Held` retention.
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
        let idx = u32::try_from(self.fetches.len()).unwrap_or(u32::MAX);
        self.fetches.push(target);
        self.fetch_placements.push(placement);
        self.fetch_retains.push(retain_in_scope);
        BatchSlotId(idx)
    }

    /// Submits all staged `Fetch` reads (preserving per-slot `retain_in_scope` flags) and sibling
    /// `Announce` hints into `session` at `priority`, returning the single-allocation [`ReadBatch`].
    pub fn submit_into(self, session: &mut IoSession, priority: Priority) -> ReadBatch {
        let fetches = self
            .fetches
            .into_iter()
            .zip(self.fetch_placements)
            .zip(self.fetch_retains)
            .map(|((target, placement), retain)| (target, placement, retain));
        let mut batch = ReadBatch::stage(session, priority, fetches);
        if !self.announces.is_empty()
            && let Some(io) = session.scheduler.upgrade()
        {
            let hints = self
                .announces
                .into_iter()
                .zip(self.announce_placements)
                .map(|(target, placement)| {
                    IoRequest::new(IoRequestId(0), target, IoIntent::Announce)
                        .with_placement(placement)
                })
                .collect::<Vec<_>>();
            batch.hints = Some(ReadAhead::stage_with_hints(&io, session, &hints, 0));
        }
        batch
    }

    /// Adds a coalescing-only `IoIntent::Announce` hint (occupies zero completion slots).
    pub fn add_announce(&mut self, target: ReadTarget) {
        self.add_announce_placed(target, MemoryPlacement::Host);
    }

    /// Adds a coalescing-only `IoIntent::Announce` hint with explicit [`MemoryPlacement`].
    pub fn add_announce_placed(&mut self, target: ReadTarget, placement: MemoryPlacement) {
        self.announces.push(target);
        self.announce_placements.push(placement);
    }

    /// Number of active `Fetch` reads staged.
    #[must_use]
    pub fn fetch_len(&self) -> usize {
        self.fetches.len()
    }

    /// Borrowed slice of staged `Fetch` targets.
    #[must_use]
    pub fn fetches(&self) -> &[ReadTarget] {
        &self.fetches
    }

    /// Borrowed slice of staged `Announce` targets.
    #[must_use]
    pub fn announces(&self) -> &[ReadTarget] {
        &self.announces
    }

    /// Consumes staged descriptors and allocates the single-alloc [`ReadBatch`] alongside raw target vectors.
    pub fn build_parts(self) -> (ReadBatch, Vec<ReadTarget>, Vec<ReadTarget>) {
        let batch = ReadBatch::with_slots(self.fetches.len());
        (batch, self.fetches, self.announces)
    }
}
