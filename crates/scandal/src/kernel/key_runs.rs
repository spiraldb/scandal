//! `KeyRunEncoder`: RLE-collapsing streaming probe-key encoder (`R9`, `S8`).
//!
//! Collapses consecutive duplicate sorted probe keys into `(key, probe_start, probe_count)` runs
//! while **holding back the trailing run across batch boundaries** until either a strictly greater
//! key arrives in a subsequent batch or `finish()` is called. Prevents cross-batch duplicate keys
//! from corrupting `FilterOnly` / `WithProbeOrdinal` `SortedProbe` semantics or blowing up `Frontier`.

use std::cmp::Ordering;

use vortex_error::{VortexResult, vortex_bail};

/// Single deduplicated run of identical probe keys across input batches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyRun<K> {
    /// Representative unique key for this run.
    pub key: K,
    /// Ordinal of the first probe row belonging to this run across the entire stream.
    pub probe_start: u64,
    /// Number of consecutive duplicate probe rows collapsed into this run (`>= 1`).
    pub probe_count: u64,
}

/// Explicit state machine of `KeyRunEncoder` (`AGENTS.md` #3: zero loose `bool` + `Option` combos!).
#[derive(Clone, Debug, PartialEq, Eq)]
enum EncoderState<K> {
    /// Fresh stream prior to any key arrival.
    Empty,
    /// Actively accumulating runs; `trailing` holds the open run at the end of the latest batch.
    Holding {
        trailing: KeyRun<K>,
        next_ordinal: u64,
    },
    /// Stream has been finalized via `finish()`; no further `push_batch` calls are permitted.
    Finished { total_ordinals: u64 },
}

/// Streaming RLE key-run encoder for `SortedProbe::push_input` / `finish_input`.
#[derive(Clone, Debug)]
pub struct KeyRunEncoder<K> {
    state: EncoderState<K>,
}

impl<K> Default for KeyRunEncoder<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K> KeyRunEncoder<K> {
    /// Creates a new `KeyRunEncoder` in the `Empty` state.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            state: EncoderState::Empty,
        }
    }

    /// Returns the total number of probe ordinals ingested so far (including any held trailing run).
    #[must_use]
    pub const fn total_ingested(&self) -> u64 {
        match &self.state {
            EncoderState::Empty => 0,
            EncoderState::Holding { next_ordinal, .. } => *next_ordinal,
            EncoderState::Finished { total_ordinals } => *total_ordinals,
        }
    }

    /// Peeks at the currently held trailing run (if any) without flushing it.
    #[must_use]
    pub const fn held_trailing(&self) -> Option<&KeyRun<K>> {
        match &self.state {
            EncoderState::Holding { trailing, .. } => Some(trailing),
            EncoderState::Empty | EncoderState::Finished { .. } => None,
        }
    }

    /// Returns `true` if `finish()` has been called.
    #[must_use]
    pub const fn is_finished(&self) -> bool {
        matches!(self.state, EncoderState::Finished { .. })
    }
}

impl<K: Clone> KeyRunEncoder<K> {
    /// Pushes a sorted batch of keys ordered by `cmp`, appending completed runs to `out` and
    /// holding back the final run of the batch until the next batch or `finish()`.
    ///
    /// # Errors
    /// Returns an error if called after `finish()` or if `batch` violates monotonic `cmp` order
    /// (either internally or relative to the held trailing key from the previous batch).
    pub fn push_batch<F>(
        &mut self,
        batch: &[K],
        mut cmp: F,
        out: &mut Vec<KeyRun<K>>,
    ) -> VortexResult<()>
    where
        F: FnMut(&K, &K) -> Ordering,
    {
        if matches!(self.state, EncoderState::Finished { .. }) {
            vortex_bail!("KeyRunEncoder::push_batch called after finish()");
        }
        let Some((first, rest)) = batch.split_first() else {
            return Ok(());
        };

        let (mut current, mut next_ordinal) =
            match std::mem::replace(&mut self.state, EncoderState::Empty) {
                EncoderState::Empty => (
                    KeyRun {
                        key: first.clone(),
                        probe_start: 0,
                        probe_count: 1,
                    },
                    1u64,
                ),
                EncoderState::Holding {
                    mut trailing,
                    next_ordinal,
                } => {
                    match cmp(&trailing.key, first) {
                        Ordering::Equal => {
                            trailing.probe_count += 1;
                            (trailing, next_ordinal + 1)
                        }
                        Ordering::Less => {
                            out.push(trailing);
                            (
                                KeyRun {
                                    key: first.clone(),
                                    probe_start: next_ordinal,
                                    probe_count: 1,
                                },
                                next_ordinal + 1,
                            )
                        }
                        Ordering::Greater => {
                            // Restore state before returning error.
                            self.state = EncoderState::Holding {
                                trailing,
                                next_ordinal,
                            };
                            vortex_bail!("Unsorted key across batch boundary in KeyRunEncoder");
                        }
                    }
                }
                EncoderState::Finished { total_ordinals } => {
                    self.state = EncoderState::Finished { total_ordinals };
                    vortex_bail!("KeyRunEncoder::push_batch called after finish()");
                }
            };

        for item in rest {
            match cmp(&current.key, item) {
                Ordering::Equal => {
                    current.probe_count += 1;
                    next_ordinal += 1;
                }
                Ordering::Less => {
                    out.push(current);
                    current = KeyRun {
                        key: item.clone(),
                        probe_start: next_ordinal,
                        probe_count: 1,
                    };
                    next_ordinal += 1;
                }
                Ordering::Greater => {
                    self.state = EncoderState::Holding {
                        trailing: current,
                        next_ordinal,
                    };
                    vortex_bail!("Unsorted key within batch in KeyRunEncoder");
                }
            }
        }

        self.state = EncoderState::Holding {
            trailing: current,
            next_ordinal,
        };
        Ok(())
    }

    /// Finalizes the key stream, flushing and returning the held trailing `KeyRun` if present.
    pub fn finish(&mut self) -> Option<KeyRun<K>> {
        match std::mem::replace(&mut self.state, EncoderState::Empty) {
            EncoderState::Empty => {
                self.state = EncoderState::Finished { total_ordinals: 0 };
                None
            }
            EncoderState::Holding {
                trailing,
                next_ordinal,
            } => {
                self.state = EncoderState::Finished {
                    total_ordinals: next_ordinal,
                };
                Some(trailing)
            }
            EncoderState::Finished { total_ordinals } => {
                self.state = EncoderState::Finished { total_ordinals };
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collapses_cross_batch_duplicates_and_rejects_unsorted() -> VortexResult<()> {
        let mut enc = KeyRunEncoder::new();
        let mut emitted = Vec::new();

        // Batch 1: [10, 10, 20] -> emits (10, 0, 2), holds (20, 2, 1)
        enc.push_batch(&[10i64, 10, 20], i64::cmp, &mut emitted)?;
        assert_eq!(
            emitted,
            vec![KeyRun {
                key: 10,
                probe_start: 0,
                probe_count: 2
            }]
        );
        assert_eq!(
            enc.held_trailing(),
            Some(&KeyRun {
                key: 20,
                probe_start: 2,
                probe_count: 1
            })
        );

        // Batch 2: all duplicates of 20! [20, 20, 20] -> emits nothing yet, holds (20, 2, 4)!
        enc.push_batch(&[20, 20, 20], i64::cmp, &mut emitted)?;
        assert_eq!(emitted.len(), 1);
        assert_eq!(
            enc.held_trailing(),
            Some(&KeyRun {
                key: 20,
                probe_start: 2,
                probe_count: 4
            })
        );

        // Batch 3: [20, 35, 40, 40] -> flushes (20, 2, 5) and (35, 7, 1), holds (40, 8, 2)
        enc.push_batch(&[20, 35, 40, 40], i64::cmp, &mut emitted)?;
        assert_eq!(emitted.len(), 3);
        assert_eq!(
            emitted[1],
            KeyRun {
                key: 20,
                probe_start: 2,
                probe_count: 5
            }
        );
        assert_eq!(
            emitted[2],
            KeyRun {
                key: 35,
                probe_start: 7,
                probe_count: 1
            }
        );

        // Unsorted batch [39] (< held 40) must error cleanly without losing held state!
        assert!(enc.push_batch(&[39], i64::cmp, &mut emitted).is_err());

        // Finish flushes final held run (40, 8, 2).
        let tail = enc.finish();
        assert_eq!(
            tail,
            Some(KeyRun {
                key: 40,
                probe_start: 8,
                probe_count: 2
            })
        );
        assert!(enc.is_finished());
        assert_eq!(enc.total_ingested(), 10);
        assert!(enc.finish().is_none());
        Ok(())
    }
}
