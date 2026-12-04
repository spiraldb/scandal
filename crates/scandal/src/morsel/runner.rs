//! `MorselRunner`: 5-stage adaptive execution loop with EWMA `(conjunct_id, plan_shape_hash)` ordering.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;
use rustc_hash::FxHashMap;

use crate::compile::Blueprint;
use crate::kernel::Evidence;
use crate::plan::{Chunking, RowSet, RowSpace};

use super::canonical_slots::CanonicalSlots;
use super::col_cache::ColumnCache;
use super::state::MorselState;

/// Lock-free / RwLock-sharded EWMA cost-per-elimination tracker keyed by `(conjunct_id, plan_shape_hash)`.
#[derive(Debug, Default)]
pub struct ConjunctEwmaTable {
    entries: RwLock<FxHashMap<(usize, u64), AtomicU64>>,
}

impl ConjunctEwmaTable {
    /// Creates a new `ConjunctEwmaTable`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Updates the EWMA score (`cost_ns / elimination_rate`) for `(conjunct_id, shape_hash)`.
    pub fn record(&self, conjunct_id: usize, shape_hash: u64, cost_ns: u64, selectivity_ppm: u64) {
        let elim_ppm = 1_000_000_u64.saturating_sub(selectivity_ppm).max(1);
        let sample = cost_ns.saturating_mul(1_000_000) / elim_ppm;
        if let Some(entry) = self.entries.read().get(&(conjunct_id, shape_hash)) {
            let prev = entry.load(Ordering::Relaxed);
            let next = (prev * 3 + sample) / 4;
            entry.store(next, Ordering::Relaxed);
            return;
        }
        let mut guard = self.entries.write();
        let entry = guard
            .entry((conjunct_id, shape_hash))
            .or_insert_with(|| AtomicU64::new(sample));
        let prev = entry.load(Ordering::Relaxed);
        let next = (prev * 3 + sample) / 4;
        entry.store(next, Ordering::Relaxed);
    }

    /// Returns the EWMA score for `(conjunct_id, shape_hash)`, or `u64::MAX` if unseen.
    #[must_use]
    pub fn score(&self, conjunct_id: usize, shape_hash: u64) -> u64 {
        self.entries
            .read()
            .get(&(conjunct_id, shape_hash))
            .map_or(u64::MAX, |a| a.load(Ordering::Relaxed))
    }

    /// Returns conjunct indices sorted by ascending EWMA `cost / elimination_rate`.
    #[must_use]
    pub fn ordered_conjuncts(&self, num_conjuncts: usize, shape_hash: u64) -> Vec<usize> {
        let mut indices: Vec<usize> = (0..num_conjuncts).collect();
        let guard = self.entries.read();
        indices.sort_by_key(|&id| {
            guard
                .get(&(id, shape_hash))
                .map_or(0, |a| a.load(Ordering::Relaxed))
        });
        indices
    }
}

/// Adaptive 5-stage morsel execution runner.
#[derive(Debug)]
pub struct MorselRunner {
    blueprint: Arc<Blueprint>,
    canonical_slots: Arc<CanonicalSlots>,
    col_cache: ColumnCache,
    chunking: Chunking,
    evidence: Evidence,
    state: MorselState,
}

impl MorselRunner {
    /// Creates a new `MorselRunner` for `initial_rows`.
    #[must_use]
    pub fn new(
        blueprint: Arc<Blueprint>,
        canonical_slots: Arc<CanonicalSlots>,
        chunking: Chunking,
        initial_rows: RowSet,
    ) -> Self {
        let evidence = Evidence::new(blueprint.conjuncts.len());
        Self {
            blueprint,
            canonical_slots,
            col_cache: ColumnCache::new(),
            chunking,
            evidence,
            state: MorselState::Init {
                live_rows: initial_rows,
            },
        }
    }

    /// Returns the current `MorselState`.
    #[must_use]
    pub fn state(&self) -> &MorselState {
        &self.state
    }

    /// Returns the shared `CanonicalSlots`.
    #[must_use]
    pub fn canonical_slots(&self) -> &Arc<CanonicalSlots> {
        &self.canonical_slots
    }

    /// Returns a mutable reference to the morsel-local `ColumnCache`.
    pub fn col_cache_mut(&mut self) -> &mut ColumnCache {
        &mut self.col_cache
    }

    /// Returns a mutable reference to the morsel `Evidence`.
    pub fn evidence_mut(&mut self) -> &mut Evidence {
        &mut self.evidence
    }

    /// Returns the `Blueprint`.
    #[must_use]
    pub fn blueprint(&self) -> &Arc<Blueprint> {
        &self.blueprint
    }

    /// Returns the configured `Chunking`.
    #[must_use]
    pub fn chunking(&self) -> Chunking {
        self.chunking
    }

    /// Advances the `MorselState` machine by one step.
    pub fn step(&mut self) {
        self.state = match &self.state {
            MorselState::Init { live_rows } => {
                if live_rows.is_empty() {
                    MorselState::Done
                } else {
                    MorselState::CheckDeletes {
                        live_rows: live_rows.clone(),
                    }
                }
            }
            MorselState::CheckDeletes { live_rows } => {
                if live_rows.is_empty() {
                    MorselState::Done
                } else if !self.blueprint.aggregates.is_empty()
                    && self.blueprint.row_space == RowSpace::Dense
                    && self.evidence.all_satisfied(live_rows)
                {
                    MorselState::TryZoneAgg {
                        live_rows: live_rows.clone(),
                    }
                } else if self.blueprint.conjuncts.is_empty() {
                    MorselState::Sink {
                        live_rows: live_rows.clone(),
                    }
                } else {
                    MorselState::AwaitIo {
                        live_rows: live_rows.clone(),
                        conjunct_idx: 0,
                    }
                }
            }
            MorselState::TryZoneAgg { live_rows } => {
                if self.blueprint.conjuncts.is_empty() {
                    MorselState::Sink {
                        live_rows: live_rows.clone(),
                    }
                } else {
                    MorselState::AwaitIo {
                        live_rows: live_rows.clone(),
                        conjunct_idx: 0,
                    }
                }
            }
            MorselState::AwaitIo {
                live_rows,
                conjunct_idx,
            } => MorselState::Eval {
                live_rows: live_rows.clone(),
                conjunct_idx: *conjunct_idx,
            },
            MorselState::Eval {
                live_rows,
                conjunct_idx,
            } => {
                let next_idx = conjunct_idx + 1;
                if live_rows.is_empty() {
                    MorselState::Done
                } else if next_idx < self.blueprint.conjuncts.len() {
                    MorselState::AwaitIo {
                        live_rows: live_rows.clone(),
                        conjunct_idx: next_idx,
                    }
                } else {
                    MorselState::Sink {
                        live_rows: live_rows.clone(),
                    }
                }
            }
            MorselState::Sink { .. } | MorselState::Done => MorselState::Done,
        };
    }
}
