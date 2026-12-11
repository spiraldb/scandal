//! Lock-free EWMA `(conjunct_id, plan_shape_hash)` ordering and advisory dynamic bailout.

use std::sync::atomic::{AtomicU64, Ordering};
/// is treated as unselective (since upstream operators already re-apply advisory dynamic filters,
/// evaluating them inside the scan only pays off when low selectivity skips substantial payload work).
pub const UNSELECTIVE_DYNAMIC_PPM: u64 = 400_000;

/// Consecutive unselective morsel evaluations at the current `dyn_gen` required before entering
/// exponential skip backoff.
pub const UNSELECTIVE_DYNAMIC_WARMUP: u32 = 4;

/// Maximum number of morsels skipped between periodic re-probes at an unchanged `dyn_gen`.
pub const MAX_DYNAMIC_SKIP_BACKOFF: u32 = 32;

const EWMA_SLOTS: usize = 256;
const EWMA_PROBE_LEN: usize = 4;
const MAX_TRACKED_CONJUNCTS: usize = 64;

#[repr(align(64))]
#[derive(Debug, Default)]
struct EwmaSlot {
    /// `0` = empty; otherwise `((conjunct_id + 1) << 48) | (shape_hash & 0x0000_FFFF_FFFF_FFFF)`.
    tag: AtomicU64,
    score: AtomicU64,
    selectivity_ppm: AtomicU64,
    samples: AtomicU64,
}

#[repr(align(64))]
#[derive(Debug, Default)]
struct AtomicDynamicBailout {
    /// `0` = uninitialized; otherwise `dyn_gen + 1`.
    dyn_gen_plus_one: AtomicU64,
    /// Packed `(unselective_streak: u16, current_backoff: u16, remaining_skips: u16)`.
    counters: AtomicU64,
}

impl AtomicDynamicBailout {
    #[inline]
    fn pack(streak: u16, backoff: u16, skips: u16) -> u64 {
        u64::from(streak) | (u64::from(backoff) << 16) | (u64::from(skips) << 32)
    }

    #[inline]
    fn unpack(v: u64) -> (u16, u16, u16) {
        (
            (v & 0xFFFF) as u16,
            ((v >> 16) & 0xFFFF) as u16,
            ((v >> 32) & 0xFFFF) as u16,
        )
    }
}

const EMPTY_TAG: u64 = 0;
const CLAIMING_TAG: u64 = u64::MAX;
const TOMBSTONE_TAG: u64 = u64::MAX - 1;

/// Lock-free cache-line-padded EWMA cost-per-elimination and selectivity tracker keyed by
/// `(conjunct_id, plan_shape_hash)`, plus adaptive exponential backoff with periodic and
/// `dyn_gen`-triggered re-probing for advisory dynamic conjuncts.
#[derive(Debug)]
pub struct ConjunctEwmaTable {
    entries: Box<[EwmaSlot; EWMA_SLOTS]>,
    dynamic_bailout: Box<[AtomicDynamicBailout; MAX_TRACKED_CONJUNCTS]>,
}

impl Default for ConjunctEwmaTable {
    fn default() -> Self {
        Self::new()
    }
}

impl ConjunctEwmaTable {
    /// Creates a new `ConjunctEwmaTable`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            entries: Box::new(std::array::from_fn(|_| EwmaSlot::default())),
            dynamic_bailout: Box::new(std::array::from_fn(|_| AtomicDynamicBailout::default())),
        }
    }

    #[inline]
    fn make_tag(conjunct_id: usize, shape_hash: u64) -> u64 {
        let cid = ((conjunct_id as u64).saturating_add(1)).min(0xFFFE);
        (cid << 48) | (shape_hash & 0x0000_FFFF_FFFF_FFFF)
    }

    #[inline]
    fn bucket_start(conjunct_id: usize, shape_hash: u64) -> usize {
        let mixed = shape_hash
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .wrapping_add(conjunct_id as u64);
        (mixed as usize) & (EWMA_SLOTS - 1)
    }

    #[inline]
    fn find_slot(&self, conjunct_id: usize, shape_hash: u64) -> Option<&EwmaSlot> {
        let tag = Self::make_tag(conjunct_id, shape_hash);
        let start = Self::bucket_start(conjunct_id, shape_hash);
        for probe in 0..EWMA_PROBE_LEN {
            let slot = &self.entries[(start + probe) & (EWMA_SLOTS - 1)];
            let cur = slot.tag.load(Ordering::Acquire);
            if cur == tag {
                return Some(slot);
            }
            if cur == EMPTY_TAG {
                return None;
            }
        }
        None
    }

    /// Updates the EWMA score (`cost_ns / elimination_rate`) and pass-rate (`selectivity_ppm`)
    /// for `(conjunct_id, shape_hash)`.
    pub fn record(&self, conjunct_id: usize, shape_hash: u64, cost_ns: u64, selectivity_ppm: u64) {
        let elim_ppm = 1_000_000_u64.saturating_sub(selectivity_ppm).max(1);
        let sample = cost_ns.saturating_mul(1_000_000) / elim_ppm;
        let sel_clamped = selectivity_ppm.min(1_000_000);
        let tag = Self::make_tag(conjunct_id, shape_hash);
        let start = Self::bucket_start(conjunct_id, shape_hash);

        for probe in 0..EWMA_PROBE_LEN {
            let slot = &self.entries[(start + probe) & (EWMA_SLOTS - 1)];
            let cur = slot.tag.load(Ordering::Acquire);
            if cur == tag {
                let s = slot.samples.fetch_add(1, Ordering::Relaxed);
                if s >= 32 && (s & 15) != 0 {
                    return;
                }
                let prev = slot.score.load(Ordering::Relaxed);
                slot.score.store((prev * 3 + sample) / 4, Ordering::Relaxed);
                let prev_sel = slot.selectivity_ppm.load(Ordering::Relaxed);
                slot.selectivity_ppm
                    .store((prev_sel * 3 + sel_clamped) / 4, Ordering::Relaxed);
                return;
            }
            if (cur == EMPTY_TAG || cur == TOMBSTONE_TAG)
                && slot
                    .tag
                    .compare_exchange(cur, CLAIMING_TAG, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                slot.score.store(sample, Ordering::Relaxed);
                slot.selectivity_ppm.store(sel_clamped, Ordering::Relaxed);
                slot.samples.store(1, Ordering::Relaxed);
                slot.tag.store(tag, Ordering::Release);
                return;
            }
        }
    }

    /// Clears EWMA cost/selectivity entries for `conjunct_id` (used when `dyn_gen` advances so
    /// newly tightened dynamic predicates immediately recover ordering priority).
    pub fn reset_conjunct(&self, conjunct_id: usize) {
        let cid_prefix = ((conjunct_id as u64).saturating_add(1)).min(0xFFFE);
        for slot in self.entries.iter() {
            let cur = slot.tag.load(Ordering::Relaxed);
            if cur != EMPTY_TAG
                && cur != TOMBSTONE_TAG
                && cur != CLAIMING_TAG
                && (cur >> 48) == cid_prefix
            {
                slot.tag.store(TOMBSTONE_TAG, Ordering::Release);
            }
        }
    }

    /// Decides whether an **advisory** dynamic conjunct (`conjunct_id` at live `cur_dyn_gen`)
    /// should skip evaluation on the current morsel.
    pub fn should_skip_advisory_dynamic(&self, conjunct_id: usize, cur_dyn_gen: u64) -> bool {
        let Some(st) = self.dynamic_bailout.get(conjunct_id) else {
            return false;
        };
        let target_gen = cur_dyn_gen.saturating_add(1);
        let mut prev_gen = st.dyn_gen_plus_one.load(Ordering::Acquire);
        while target_gen > prev_gen {
            match st.dyn_gen_plus_one.compare_exchange_weak(
                prev_gen,
                target_gen,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    st.counters.store(0, Ordering::Relaxed);
                    if prev_gen != 0 {
                        self.reset_conjunct(conjunct_id);
                    }
                    return false;
                }
                Err(actual) => prev_gen = actual,
            }
        }
        if target_gen < prev_gen {
            return false;
        }

        let mut cur = st.counters.load(Ordering::Relaxed);
        loop {
            let (streak, backoff, skips) = AtomicDynamicBailout::unpack(cur);
            if u32::from(streak) < UNSELECTIVE_DYNAMIC_WARMUP {
                return false;
            }
            let (next, should_skip) = if skips > 0 {
                (AtomicDynamicBailout::pack(streak, backoff, skips - 1), true)
            } else {
                let next_backoff = u32::from(backoff)
                    .max(1)
                    .saturating_mul(2)
                    .min(MAX_DYNAMIC_SKIP_BACKOFF) as u16;
                (
                    AtomicDynamicBailout::pack(streak, next_backoff, next_backoff),
                    false,
                )
            };
            match st
                .counters
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return should_skip,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Advances the tracked dynamic generation for `conjunct_id` and resets its EWMA/bailout
    /// counters immediately so stale pass-rates never misguide the first morsel of a new gen.
    pub fn advance_dyn_gen(&self, conjunct_id: usize, cur_dyn_gen: u64) {
        let Some(st) = self.dynamic_bailout.get(conjunct_id) else {
            return;
        };
        let target_gen = cur_dyn_gen.saturating_add(1);
        let prev_gen = st.dyn_gen_plus_one.load(Ordering::Acquire);
        if target_gen > prev_gen {
            st.counters.store(0, Ordering::Relaxed);
            st.dyn_gen_plus_one.store(target_gen, Ordering::Release);
            if let Some(entry) = self.entries.get(conjunct_id) {
                entry.score.store(0, Ordering::Relaxed);
                entry.selectivity_ppm.store(0, Ordering::Relaxed);
                entry.samples.store(0, Ordering::Relaxed);
            }
        }
    }

    /// Records the observed pass-rate (`selectivity_ppm` in `0..=1_000_000`) of evaluating a
    /// dynamic conjunct at `observed_dyn_gen`.
    pub fn record_dynamic_selectivity(
        &self,
        conjunct_id: usize,
        observed_dyn_gen: u64,
        selectivity_ppm: u64,
    ) {
        let Some(st) = self.dynamic_bailout.get(conjunct_id) else {
            return;
        };
        let target_gen = observed_dyn_gen.saturating_add(1);
        let mut reset_ewma = false;
        let prev_gen = st.dyn_gen_plus_one.load(Ordering::Acquire);
        if prev_gen == 0 {
            st.dyn_gen_plus_one.store(target_gen, Ordering::Release);
        } else if target_gen < prev_gen {
            return;
        } else if target_gen > prev_gen {
            reset_ewma = true;
            st.counters.store(0, Ordering::Relaxed);
            st.dyn_gen_plus_one.store(target_gen, Ordering::Release);
        }

        let ewma_unselective = reset_ewma
            || self
                .selectivity_ppm(conjunct_id, 0)
                .is_none_or(|ewma_sel| ewma_sel >= UNSELECTIVE_DYNAMIC_PPM);

        let mut cur = st.counters.load(Ordering::Relaxed);
        loop {
            let (streak, backoff, skips) = AtomicDynamicBailout::unpack(cur);
            let next = if selectivity_ppm >= UNSELECTIVE_DYNAMIC_PPM && ewma_unselective {
                let next_streak = streak.saturating_add(1);
                if u32::from(streak) < UNSELECTIVE_DYNAMIC_WARMUP
                    && u32::from(next_streak) >= UNSELECTIVE_DYNAMIC_WARMUP
                {
                    AtomicDynamicBailout::pack(next_streak, 1, 1)
                } else {
                    AtomicDynamicBailout::pack(next_streak, backoff, skips)
                }
            } else {
                AtomicDynamicBailout::pack(0, 0, 0)
            };
            match st
                .counters
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        if reset_ewma {
            self.reset_conjunct(conjunct_id);
        }
    }

    /// Returns the EWMA score for `(conjunct_id, shape_hash)`, or `u64::MAX` if unseen.
    #[must_use]
    pub fn score(&self, conjunct_id: usize, shape_hash: u64) -> u64 {
        self.find_slot(conjunct_id, shape_hash)
            .map_or(u64::MAX, |s| s.score.load(Ordering::Relaxed))
    }

    /// Returns the EWMA pass-rate in parts-per-million `[0..=1_000_000]`, or `None` if unseen.
    #[must_use]
    pub fn selectivity_ppm(&self, conjunct_id: usize, shape_hash: u64) -> Option<u64> {
        self.find_slot(conjunct_id, shape_hash)
            .map(|s| s.selectivity_ppm.load(Ordering::Relaxed))
    }

    /// Returns conjunct indices sorted by ascending EWMA `cost / elimination_rate`.
    ///
    /// Unseen conjuncts receive a neutral prior (`2_000`, equivalent to 50% elimination at 1-col
    /// cost `1_000`), so proven high-elimination killers (`score < 2_000`) always stay in front
    /// while proven no-ops (`100%` pass, `score = 1_000_000_000`) sink behind unseen conjuncts.
    #[must_use]
    pub fn ordered_conjuncts(
        &self,
        num_conjuncts: usize,
        shape_hash: u64,
    ) -> smallvec::SmallVec<[usize; 8]> {
        self.ordered_conjuncts_with_priors(num_conjuncts, shape_hash, &[])
    }

    /// Like [`Self::ordered_conjuncts`], but uses per-conjunct structural cold-start priors
    /// (`priors[id]`, falling back to `2_000`) when a conjunct has no EWMA observations yet.
    #[must_use]
    pub fn ordered_conjuncts_with_priors(
        &self,
        num_conjuncts: usize,
        shape_hash: u64,
        priors: &[u64],
    ) -> smallvec::SmallVec<[usize; 8]> {
        const UNSEEN_PRIOR_SCORE: u64 = 2_000;
        let mut indices: smallvec::SmallVec<[usize; 8]> = (0..num_conjuncts).collect();
        indices.sort_by_key(|&id| {
            let prior = priors.get(id).copied().unwrap_or(UNSEEN_PRIOR_SCORE);
            self.find_slot(id, shape_hash)
                .map_or(prior, |s| s.score.load(Ordering::Relaxed))
        });
        indices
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
