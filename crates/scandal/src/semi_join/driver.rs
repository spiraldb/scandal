//! Driver 2 (`SemiJoin`): sorted key-stream probing over `Plan`.

use std::sync::Arc;

use vortex_error::VortexResult;

use crate::kernel::{NullsOrder, SortDirection, SortOrder};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{EvalCx, KeySlice, Plan, ReadBuffers};

use super::file_cursor::FileCursor;
use super::key_stream::KeyStream;
use super::state::{ProbeProgress, SemiJoinState};

/// Trait for encoding sorted probe keys into little-endian bytes for `KeySlice`.
pub trait KeyEncode {
    fn encode_le(&self, out: &mut Vec<u8>);
}

impl KeyEncode for i32 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for i64 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for u32 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

impl KeyEncode for u64 {
    fn encode_le(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }
}

/// Driver 2: sorted `SemiJoin` over `Plan`.
#[derive(Debug)]
pub struct SemiJoin<K = i64> {
    plan: Arc<Plan>,
    cursor: FileCursor,
    keys: KeyStream<K>,
    state: SemiJoinState,
    canonical_slots: CanonicalSlots,
    col_cache: ColumnCache,
}

impl<K: Ord + Clone + KeyEncode> SemiJoin<K> {
    /// Creates a new `SemiJoin` driver over `plan`.
    #[must_use]
    pub fn new(plan: Arc<Plan>) -> Self {
        Self {
            plan,
            cursor: FileCursor::new(),
            keys: KeyStream::new(),
            state: SemiJoinState::NeedKeys,
            canonical_slots: CanonicalSlots::new(),
            col_cache: ColumnCache::new(),
        }
    }

    /// Pushes a sorted batch of probe keys into the `KeyStream`.
    pub fn push_keys(&mut self, keys: &[K]) -> VortexResult<()> {
        self.keys.push_keys(keys)?;
        self.state = SemiJoinState::Probing;
        Ok(())
    }

    /// Marks the probe key stream as exhausted.
    pub fn finish_keys(&mut self) {
        self.keys.finish_keys();
        self.state = SemiJoinState::Probing;
    }

    /// Returns the current `SemiJoinState`.
    #[must_use]
    pub fn state(&self) -> SemiJoinState {
        self.state
    }

    /// Returns the `FileCursor`.
    #[must_use]
    pub fn cursor(&self) -> FileCursor {
        self.cursor
    }

    /// Returns the `Plan`.
    #[must_use]
    pub fn plan(&self) -> &Arc<Plan> {
        &self.plan
    }

    /// Advances `SemiJoin` by one step.
    pub fn step(&mut self) -> VortexResult<ProbeProgress> {
        match self.state {
            SemiJoinState::NeedKeys => {
                if self.keys.is_done() {
                    self.state = SemiJoinState::Done;
                    Ok(ProbeProgress::Done)
                } else {
                    Ok(ProbeProgress::NeedKeys {
                        seek_hint: self.cursor.seek_hint,
                    })
                }
            }
            SemiJoinState::Probing => {
                let runs = self.keys.drain_runs();
                if runs.is_empty() {
                    if self.keys.is_done() {
                        self.state = SemiJoinState::Done;
                        return Ok(ProbeProgress::Done);
                    }
                    self.state = SemiJoinState::NeedKeys;
                    return Ok(ProbeProgress::NeedKeys {
                        seek_hint: self.cursor.seek_hint,
                    });
                }
                if let Plan::Leaf(leaf) = self.plan.as_ref() {
                    let order = SortOrder {
                        direction: SortDirection::Ascending,
                        nulls: NullsOrder::Last,
                        null_eq: false,
                        nan_eq: false,
                    };
                    let bufs = ReadBuffers::empty();
                    let mut key_bytes = Vec::with_capacity(runs.len() * 8);
                    for r in &runs {
                        r.key.encode_le(&mut key_bytes);
                    }
                    let key_slice = KeySlice {
                        data: &key_bytes,
                        len: runs.len(),
                    };
                    if let Some(res) = leaf.probe_sorted(&key_slice, &order, &bufs) {
                        let matched = res?;
                        if !matched.is_empty() {
                            let mut cx = EvalCx::new(&self.canonical_slots, &mut self.col_cache);
                            let arr = leaf.decode(&matched, &bufs, &mut cx)?;
                            self.cursor.seek_hint =
                                self.cursor.seek_hint.saturating_add(matched.len());
                            if self.keys.is_done() {
                                self.state = SemiJoinState::Done;
                            } else {
                                self.state = SemiJoinState::NeedKeys;
                            }
                            return Ok(ProbeProgress::Batch(arr));
                        }
                    }
                }
                if self.keys.is_done() {
                    self.state = SemiJoinState::Done;
                    Ok(ProbeProgress::Done)
                } else {
                    self.state = SemiJoinState::NeedKeys;
                    Ok(ProbeProgress::NeedKeys {
                        seek_hint: self.cursor.seek_hint,
                    })
                }
            }
            SemiJoinState::Done => Ok(ProbeProgress::Done),
        }
    }
}
