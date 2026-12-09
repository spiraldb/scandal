//! `MorselRunner`: 5-stage adaptive execution loop with EWMA `(conjunct_id, plan_shape_hash)` ordering.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::{Mutex, RwLock};
use rustc_hash::FxHashMap;

use crate::compile::Blueprint;
use crate::kernel::Evidence;
use crate::plan::{Chunking, RowSet};

use super::canonical_slots::CanonicalSlots;
use super::col_cache::ColumnCache;
use super::state::MorselState;

/// Pass-rate threshold (`40.0%` = `400,000` ppm) at or above which an advisory dynamic conjunct
/// is treated as unselective (since upstream operators already re-apply advisory dynamic filters,
/// evaluating them inside the scan only pays off when low selectivity skips substantial payload work).
pub const UNSELECTIVE_DYNAMIC_PPM: u64 = 400_000;

/// Consecutive unselective morsel evaluations at the current `dyn_gen` required before entering
/// exponential skip backoff.
pub const UNSELECTIVE_DYNAMIC_WARMUP: u32 = 4;

/// Maximum number of morsels skipped between periodic re-probes at an unchanged `dyn_gen`.
pub const MAX_DYNAMIC_SKIP_BACKOFF: u32 = 32;

#[derive(Clone, Copy, Debug, Default)]
struct DynamicBailoutState {
    initialized: bool,
    dyn_gen: u64,
    unselective_streak: u32,
    current_backoff: u32,
    remaining_skips: u32,
}

/// Lock-free / RwLock-sharded EWMA cost-per-elimination and selectivity tracker keyed by
/// `(conjunct_id, plan_shape_hash)`, plus adaptive exponential backoff with periodic and
/// `dyn_gen`-triggered re-probing for advisory dynamic conjuncts.
#[derive(Debug, Default)]
pub struct ConjunctEwmaTable {
    entries: RwLock<FxHashMap<(usize, u64), (AtomicU64, AtomicU64)>>,
    dynamic_bailout: Mutex<Vec<DynamicBailoutState>>,
}

impl ConjunctEwmaTable {
    /// Creates a new `ConjunctEwmaTable`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Updates the EWMA score (`cost_ns / elimination_rate`) and pass-rate (`selectivity_ppm`)
    /// for `(conjunct_id, shape_hash)`.
    pub fn record(&self, conjunct_id: usize, shape_hash: u64, cost_ns: u64, selectivity_ppm: u64) {
        let elim_ppm = 1_000_000_u64.saturating_sub(selectivity_ppm).max(1);
        let sample = cost_ns.saturating_mul(1_000_000) / elim_ppm;
        let sel_clamped = selectivity_ppm.min(1_000_000);
        if let Some((score_atom, sel_atom)) = self.entries.read().get(&(conjunct_id, shape_hash)) {
            let prev = score_atom.load(Ordering::Relaxed);
            score_atom.store((prev * 3 + sample) / 4, Ordering::Relaxed);
            let prev_sel = sel_atom.load(Ordering::Relaxed);
            sel_atom.store((prev_sel * 3 + sel_clamped) / 4, Ordering::Relaxed);
            return;
        }
        let mut guard = self.entries.write();
        let (score_atom, sel_atom) = guard
            .entry((conjunct_id, shape_hash))
            .or_insert_with(|| (AtomicU64::new(sample), AtomicU64::new(sel_clamped)));
        let prev = score_atom.load(Ordering::Relaxed);
        score_atom.store((prev * 3 + sample) / 4, Ordering::Relaxed);
        let prev_sel = sel_atom.load(Ordering::Relaxed);
        sel_atom.store((prev_sel * 3 + sel_clamped) / 4, Ordering::Relaxed);
    }

    /// Clears EWMA cost/selectivity entries for `conjunct_id` (used when `dyn_gen` advances so
    /// newly tightened dynamic predicates immediately recover ordering priority).
    pub fn reset_conjunct(&self, conjunct_id: usize) {
        self.entries
            .write()
            .retain(|&(cid, _), _| cid != conjunct_id);
    }

    /// Decides whether an **advisory** dynamic conjunct (`conjunct_id` at live `cur_dyn_gen`)
    /// should skip evaluation on the current morsel.
    ///
    /// - Immediately resets backoff + EWMA and returns `false` (evaluate) whenever `cur_dyn_gen`
    ///   advances.
    /// - Evaluates during warmup (`< UNSELECTIVE_DYNAMIC_WARMUP` consecutive unselective morsels).
    /// - Once unselective, skips `1, 2, 4, 8, 16, 32` morsels exponentially, returning `false`
    ///   (evaluate) on each periodic re-probe boundary so skewed data distributions recover
    ///   without requiring a `dyn_gen` bump.
    pub fn should_skip_advisory_dynamic(&self, conjunct_id: usize, cur_dyn_gen: u64) -> bool {
        let mut reset_ewma = false;
        let skip = {
            let mut guard = self.dynamic_bailout.lock();
            if guard.len() <= conjunct_id {
                guard.resize(conjunct_id + 1, DynamicBailoutState::default());
            }
            let st = &mut guard[conjunct_id];
            if !st.initialized || st.dyn_gen != cur_dyn_gen {
                reset_ewma = st.initialized && st.dyn_gen != cur_dyn_gen;
                *st = DynamicBailoutState {
                    initialized: true,
                    dyn_gen: cur_dyn_gen,
                    unselective_streak: 0,
                    current_backoff: 0,
                    remaining_skips: 0,
                };
                false
            } else if st.unselective_streak < UNSELECTIVE_DYNAMIC_WARMUP {
                false
            } else if st.remaining_skips > 0 {
                st.remaining_skips -= 1;
                true
            } else {
                // Periodic re-probe morsel: pre-arm the next doubled skip window (if the probe
                // finds `< UNSELECTIVE_DYNAMIC_PPM`, `record_dynamic_selectivity` zeroes it!).
                let next_backoff = st
                    .current_backoff
                    .max(1)
                    .saturating_mul(2)
                    .min(MAX_DYNAMIC_SKIP_BACKOFF);
                st.current_backoff = next_backoff;
                st.remaining_skips = next_backoff;
                false
            }
        };
        if reset_ewma {
            self.reset_conjunct(conjunct_id);
        }
        skip
    }

    /// Records the observed pass-rate (`selectivity_ppm` in `0..=1_000_000`) of evaluating a
    /// dynamic conjunct at `observed_dyn_gen`.
    pub fn record_dynamic_selectivity(
        &self,
        conjunct_id: usize,
        observed_dyn_gen: u64,
        selectivity_ppm: u64,
    ) {
        let mut reset_ewma = false;
        {
            let mut guard = self.dynamic_bailout.lock();
            if guard.len() <= conjunct_id {
                guard.resize(conjunct_id + 1, DynamicBailoutState::default());
            }
            let st = &mut guard[conjunct_id];
            if !st.initialized {
                st.initialized = true;
                st.dyn_gen = observed_dyn_gen;
            } else if observed_dyn_gen < st.dyn_gen {
                return;
            } else if observed_dyn_gen > st.dyn_gen {
                reset_ewma = true;
                *st = DynamicBailoutState {
                    initialized: true,
                    dyn_gen: observed_dyn_gen,
                    unselective_streak: 0,
                    current_backoff: 0,
                    remaining_skips: 0,
                };
            }

            let ewma_unselective = reset_ewma
                || self
                    .selectivity_ppm(conjunct_id, 0)
                    .is_none_or(|ewma_sel| ewma_sel >= UNSELECTIVE_DYNAMIC_PPM);
            if selectivity_ppm >= UNSELECTIVE_DYNAMIC_PPM && ewma_unselective {
                let prev_streak = st.unselective_streak;
                st.unselective_streak = st.unselective_streak.saturating_add(1);
                if prev_streak < UNSELECTIVE_DYNAMIC_WARMUP
                    && st.unselective_streak >= UNSELECTIVE_DYNAMIC_WARMUP
                {
                    st.current_backoff = 1;
                    st.remaining_skips = 1;
                }
            } else {
                st.unselective_streak = 0;
                st.current_backoff = 0;
                st.remaining_skips = 0;
            }
        }
        if reset_ewma {
            self.reset_conjunct(conjunct_id);
        }
    }

    /// Returns the EWMA score for `(conjunct_id, shape_hash)`, or `u64::MAX` if unseen.
    #[must_use]
    pub fn score(&self, conjunct_id: usize, shape_hash: u64) -> u64 {
        self.entries
            .read()
            .get(&(conjunct_id, shape_hash))
            .map_or(u64::MAX, |(a, _)| a.load(Ordering::Relaxed))
    }

    /// Returns the EWMA pass-rate in parts-per-million `[0..=1_000_000]`, or `None` if unseen.
    #[must_use]
    pub fn selectivity_ppm(&self, conjunct_id: usize, shape_hash: u64) -> Option<u64> {
        self.entries
            .read()
            .get(&(conjunct_id, shape_hash))
            .map(|(_, s)| s.load(Ordering::Relaxed))
    }

    /// Returns conjunct indices sorted by ascending EWMA `cost / elimination_rate`.
    ///
    /// Unseen conjuncts receive a neutral prior (`2_000`, equivalent to 50% elimination at 1-col
    /// cost `1_000`), so proven high-elimination killers (`score < 2_000`) always stay in front
    /// while proven no-ops (`100%` pass, `score = 1_000_000_000`) sink behind unseen conjuncts.
    #[must_use]
    pub fn ordered_conjuncts(&self, num_conjuncts: usize, shape_hash: u64) -> Vec<usize> {
        const UNSEEN_PRIOR_SCORE: u64 = 2_000;
        let mut indices: Vec<usize> = (0..num_conjuncts).collect();
        let guard = self.entries.read();
        indices.sort_by_key(|&id| {
            guard
                .get(&(id, shape_hash))
                .map_or(UNSEEN_PRIOR_SCORE, |(a, _)| a.load(Ordering::Relaxed))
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
                } else if self.blueprint.is_aggregate() && self.evidence.all_satisfied(live_rows) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advisory_dynamic_skips_moderate_pass_rates_while_evaluating_selective_filters() {
        let ewma = ConjunctEwmaTable::new();

        // 50% pass rate (>= 40% UNSELECTIVE_DYNAMIC_PPM) enters exponential skip backoff after warmup.
        for _ in 0..UNSELECTIVE_DYNAMIC_WARMUP {
            assert!(!ewma.should_skip_advisory_dynamic(0, 1));
            ewma.record(0, 0, 1_000, 500_000);
            ewma.record_dynamic_selectivity(0, 1, 500_000);
        }
        assert!(ewma.should_skip_advisory_dynamic(0, 1));

        // 5% pass rate (< 40% UNSELECTIVE_DYNAMIC_PPM, e.g. Q17/Q18) never enters skip backoff.
        for _ in 0..(UNSELECTIVE_DYNAMIC_WARMUP * 3) {
            assert!(!ewma.should_skip_advisory_dynamic(1, 1));
            ewma.record(1, 0, 1_000, 50_000);
            ewma.record_dynamic_selectivity(1, 1, 50_000);
        }
        assert!(!ewma.should_skip_advisory_dynamic(1, 1));
    }
}
