//! Sorted `KeyStream` wrapper over `KeyRunEncoder`.

use crate::kernel::{KeyRun, KeyRunEncoder};

/// Sorted key stream for `SemiJoin` with RLE encoding.
#[derive(Debug)]
pub struct KeyStream<K> {
    encoder: KeyRunEncoder<K>,
    pending: Vec<KeyRun<K>>,
    exhausted: bool,
}

impl<K: Ord + Clone> KeyStream<K> {
    /// Creates a new `KeyStream`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            encoder: KeyRunEncoder::new(),
            pending: Vec::new(),
            exhausted: false,
        }
    }

    /// Pushes a sorted batch of probe keys, collapsing cross-batch duplicates.
    pub fn push_keys(&mut self, keys: &[K]) -> vortex_error::VortexResult<()> {
        self.encoder.push_batch(keys, Ord::cmp, &mut self.pending)
    }

    /// Flushes the trailing held run and marks the stream as exhausted.
    pub fn finish_keys(&mut self) {
        if let Some(last) = self.encoder.finish() {
            self.pending.push(last);
        }
        self.exhausted = true;
    }

    /// Drains all ready `KeyRun`s.
    pub fn drain_runs(&mut self) -> Vec<KeyRun<K>> {
        std::mem::take(&mut self.pending)
    }

    /// Returns `true` if the stream is exhausted and no pending runs remain.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.exhausted && self.pending.is_empty()
    }
}

impl<K: Ord + Clone> Default for KeyStream<K> {
    fn default() -> Self {
        Self::new()
    }
}
