//! The admission calculation is independent of how the host drives work.
//! An exclusive owner can pass exact occupancy. Concurrent workers use
//! disjoint shares of a common limit and count their own occupied slots.

#[derive(Clone, Copy, Debug)]
pub struct Window {
    pub(crate) slots: usize,
    pub(crate) bytes: usize,
}

impl Window {
    #[must_use]
    pub const fn new(slots: usize, bytes: usize) -> Self {
        Self { slots, bytes }
    }

    #[must_use]
    pub const fn has_slot(self, active: usize) -> bool {
        active < self.slots
    }

    /// A grant includes queued and in-flight work. Never admit on integer overflow.
    #[must_use]
    pub fn admits(self, active: usize, retained: usize, cost: usize) -> bool {
        self.has_slot(active) && retained.checked_add(cost).is_some_and(|n| n <= self.bytes)
    }

    /// Bound a separate metadata wave independently of speculative payloads.
    /// The host's byte budget remains the hard upper bound.
    #[must_use]
    pub fn discovery_bytes(self, active: usize, retained: usize, estimate: usize) -> usize {
        if !self.admits(active, retained, estimate) {
            return 0;
        }
        self.slots.saturating_mul(estimate).min(self.bytes)
    }
}
