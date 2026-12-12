//! Sorted `KeyStream` over `KeyRunEncoder` (`R9`, `R10`).

use std::collections::VecDeque;

use vortex_error::VortexResult;

use crate::kernel::{KeyRun, KeyRunEncoder, SortOrder};

pub use crate::kernel::{KeyEncode, ProbeKey};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum KeyStreamPhase {
    Active,
    Exhausted,
}

/// Sorted key stream for [`super::SortedProbe`] with cross-batch RLE deduplication (`KeyRunEncoder`).
#[derive(Debug)]
pub struct KeyStream<K> {
    encoder: KeyRunEncoder<K>,
    pending: VecDeque<KeyRun<K>>,
    order: SortOrder,
    phase: KeyStreamPhase,
    duplicates_collapsed: u64,
}

impl<K: ProbeKey> KeyStream<K> {
    /// Creates a new `KeyStream` with default ascending SQL sort order.
    #[must_use]
    pub fn new() -> Self {
        Self::with_order(SortOrder::ascending_sql())
    }

    /// Creates a new `KeyStream` ordered according to `order`.
    #[must_use]
    pub fn with_order(order: SortOrder) -> Self {
        Self {
            encoder: KeyRunEncoder::new(),
            pending: VecDeque::new(),
            order,
            phase: KeyStreamPhase::Active,
            duplicates_collapsed: 0,
        }
    }

    /// Pushes a sorted batch of probe keys, holding the trailing run across batch boundaries (`R9`).
    pub fn push_keys(&mut self, keys: &[K]) -> VortexResult<()> {
        let order = self.order;
        let mut flushed = Vec::new();
        self.encoder
            .push_batch(keys, |a, b| a.cmp_order(b, order), &mut flushed)?;
        for run in flushed {
            self.duplicates_collapsed = self
                .duplicates_collapsed
                .saturating_add(run.probe_count.saturating_sub(1));
            self.pending.push_back(run);
        }
        Ok(())
    }

    /// Flushes the held trailing key run and marks the key stream as exhausted.
    pub fn finish_keys(&mut self) {
        if let Some(last) = self.encoder.finish() {
            self.duplicates_collapsed = self
                .duplicates_collapsed
                .saturating_add(last.probe_count.saturating_sub(1));
            self.pending.push_back(last);
        }
        self.phase = KeyStreamPhase::Exhausted;
    }

    pub(super) fn abort(&mut self) {
        let _ = self.encoder.finish();
        self.pending.clear();
        self.phase = KeyStreamPhase::Exhausted;
    }

    /// Drains all currently ready `KeyRun`s.
    pub fn drain_runs(&mut self) -> Vec<KeyRun<K>> {
        self.pending.drain(..).collect()
    }

    /// Drains up to `max_keys` ready `KeyRun`s for bounded-wave `KeyOrdered` probing (`R9`).
    pub fn drain_wave(&mut self, max_keys: usize) -> Vec<KeyRun<K>> {
        let n = max_keys.max(1).min(self.pending.len());
        self.pending.drain(..n).collect()
    }

    /// Returns `true` if one or more completed `KeyRun`s are ready to probe.
    #[must_use]
    pub fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Returns `true` if `finish_keys()` has been called and all `KeyRun`s have been drained.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.phase == KeyStreamPhase::Exhausted && self.pending.is_empty()
    }

    /// Total duplicate probe keys collapsed into runs so far.
    #[must_use]
    pub const fn duplicates_collapsed(&self) -> u64 {
        self.duplicates_collapsed
    }

    /// Peeks at the currently held trailing run (awaiting next batch or `finish_keys()`).
    #[must_use]
    pub const fn held_trailing(&self) -> Option<&KeyRun<K>> {
        self.encoder.held_trailing()
    }
}

impl<K: ProbeKey> Default for KeyStream<K> {
    fn default() -> Self {
        Self::new()
    }
}
