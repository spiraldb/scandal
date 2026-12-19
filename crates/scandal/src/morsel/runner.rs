//! One estimate per compiled conjunct. Only exact evaluations train the order.
//! Time predicates on the incoming selection so that an earlier, correlated
//! term cannot make a cheaper predicate appear useless on its survivors.

use parking_lot::Mutex;
use smallvec::SmallVec;

use crate::plan::ColumnSelection;

const SAMPLE_INTERVAL: usize = 16;
const PPM: u64 = 1_000_000;

#[derive(Debug, Default, Clone, Copy)]
struct Estimate {
    generation: u64,
    samples: usize,
    since_timing: usize,
    last_trial: usize,
    work: f64,
    // These timed observations cover the incoming rows. The overall
    // pass estimate below also includes survivors of earlier predicates.
    incoming_pass: f64,
    pass: f64,
    low_yield_streak: u8,
    backoff: u8,
    skips: u8,
}

impl Estimate {
    fn reset_for_generation(&mut self, generation: u64) {
        *self = Self {
            generation,
            // Per-row evaluation cost depends on the operator/column, not the dynamic
            // literal. Preserve `work` so predicate ordering does not forget expensive
            // dynamic terms when the cutoff tightens.
            work: self.work,
            ..Self::default()
        };
    }

    fn observe(&mut self, generation: u64, work: Option<f64>, pass: f64) {
        if generation < self.generation {
            return;
        }
        if generation > self.generation {
            self.reset_for_generation(generation);
        }
        if let Some(work) = work {
            if self.work == 0.0 || self.since_timing >= SAMPLE_INTERVAL {
                self.work = work;
                self.incoming_pass = pass;
            } else {
                self.work = (3.0 * self.work + work) / 4.0;
                self.incoming_pass = (3.0 * self.incoming_pass + pass) / 4.0;
            }
            self.since_timing = 0;
        } else {
            self.since_timing = self.since_timing.saturating_add(1);
        }
        self.pass = if self.samples == 0 {
            pass
        } else {
            (3.0 * self.pass + pass) / 4.0
        };
        self.samples = self.samples.saturating_add(1);
        if pass >= 0.999 {
            self.low_yield_streak = self.low_yield_streak.saturating_add(1);
        } else {
            self.low_yield_streak = 0;
            self.backoff = 0;
            self.skips = 0;
        }
    }
}

#[derive(Debug, Default)]
#[repr(align(128))]
struct EstimateSlot(Mutex<Estimate>);

/// Shared estimates for one fixed set of predicate slots. Sampling and
/// scheduling are advisory. Contended samples can be dropped.
#[derive(Debug)]
pub struct ConjunctEwmaTable {
    entries: Box<[EstimateSlot]>,
}

impl ConjunctEwmaTable {
    /// Starts with equal costs and the original predicate order.
    pub fn new(count: usize) -> Self {
        Self {
            entries: (0..count).map(|_| EstimateSlot::default()).collect(),
        }
    }

    pub(crate) fn wants_sample(&self, idx: usize) -> bool {
        self.entries
            .get(idx)
            .and_then(|slot| slot.0.try_lock())
            .is_some_and(|e| {
                e.work == 0.0 || e.samples < 8 || e.since_timing >= SAMPLE_INTERVAL - 1
            })
    }

    pub(crate) fn finish(
        &self,
        idx: usize,
        generation: u64,
        elapsed_ns: Option<u64>,
        rows: u64,
        passed: u64,
    ) {
        if rows == 0 {
            return;
        }
        debug_assert!(passed <= rows);
        let work = elapsed_ns.map(|ns| ns.max(1) as f64 / rows as f64);
        if let Some(mut e) = self.entries.get(idx).and_then(|slot| slot.0.try_lock()) {
            e.observe(generation, work, passed as f64 / rows as f64);
        }
    }

    /// Replay an observed per-input-row cost and pass rate in parts per million.
    pub fn record(&self, idx: usize, generation: u64, work: u64, pass_ppm: u64) {
        if let Some(mut e) = self.entries.get(idx).and_then(|slot| slot.0.try_lock()) {
            e.observe(
                generation,
                Some(work.max(1) as f64),
                pass_ppm.min(PPM) as f64 / PPM as f64,
            );
        }
    }

    pub(crate) fn advance_dyn_gen(&self, idx: usize, generation: u64) {
        if let Some(slot) = self.entries.get(idx) {
            let mut e = slot.0.lock();
            if generation > e.generation {
                e.reset_for_generation(generation);
            }
        }
    }

    /// Estimated fraction passing an exact evaluation, in parts per million.
    pub fn selectivity_ppm(&self, idx: usize) -> Option<u64> {
        let e = self.entries.get(idx)?.0.try_lock()?;
        #[allow(clippy::cast_possible_truncation, reason = "pass is bounded to [0, 1]")]
        (e.samples > 0).then(|| (e.pass * PPM as f64).round() as u64)
    }

    /// Stable order by work per rejected row for equally wide inputs.
    pub fn ordered_conjuncts(&self, count: usize) -> SmallVec<[usize; 8]> {
        self.order_by_inputs(count, |_| 1)
    }

    pub(crate) fn order_for(&self, columns: &[ColumnSelection]) -> SmallVec<[usize; 8]> {
        self.order_by_inputs(columns.len(), |idx| {
            let mask = &columns[idx];
            mask.indices()
                .map(<[_]>::len)
                .or_else(|| mask.field_masks().map(<[_]>::len))
                .unwrap_or(1)
        })
    }

    fn order_by_inputs(
        &self,
        count: usize,
        inputs: impl Fn(usize) -> usize,
    ) -> SmallVec<[usize; 8]> {
        if count <= 1 {
            return (0..count).collect();
        }
        // Estimate unmeasured work in the same units as measured work.
        // Give unseen terms the best observed cost per input and assume
        // they can reject every row. A proven short circuit keeps its place.
        let mut unit = f64::INFINITY;
        let mut scores: SmallVec<[_; 8]> = (0..count)
            .map(|idx| {
                let width = inputs(idx).max(1) as f64;
                let e = self
                    .entries
                    .get(idx)
                    .and_then(|slot| slot.0.try_lock())
                    .map(|e| *e)
                    .unwrap_or_default();
                if e.work > 0.0 {
                    unit = unit.min(e.work / width);
                }
                (idx, width, e)
            })
            .collect();
        let score = |&(_, width, e): &(usize, f64, Estimate)| {
            if !unit.is_finite() {
                // Hosts without a clock only have observed selectivity.
                width / (1.0 - e.pass)
            } else if e.work == 0.0 {
                unit * width
            } else {
                e.work / (1.0 - e.incoming_pass)
            }
        };
        scores.sort_by(|a, b| score(a).total_cmp(&score(b)));
        // A runner-up can otherwise be stuck with an old measurement forever.
        // Offer one trial per interval. Partial proofs can prevent timing
        // even in first place, so an unsuccessful trial must yield the lead.
        if let Some((pos, (idx, _, sample))) = scores
            .iter()
            .enumerate()
            .filter(|(_, (_, _, e))| {
                e.work > 0.0
                    && e.since_timing != 0
                    && e.since_timing.is_multiple_of(SAMPLE_INTERVAL)
            })
            .max_by_key(|(_, (_, _, e))| e.since_timing)
            && pos != 0
            && let Some(mut current) = self.entries[*idx].0.try_lock()
            && current.generation == sample.generation
            && current.samples == sample.samples
            && current.last_trial != sample.samples
        {
            current.last_trial = sample.samples;
            scores[..=pos].rotate_right(1);
        }
        scores.into_iter().map(|(idx, ..)| idx).collect()
    }

    /// We cannot price joins or other work outside the scan. Only back
    /// off when a host-rechecked term repeatedly rejects at most 1 in 1,000 live rows.
    pub(crate) fn should_skip(&self, idx: usize, generation: u64) -> bool {
        let Some(mut e) = self.entries.get(idx).and_then(|slot| slot.0.try_lock()) else {
            return false;
        };
        if e.generation != generation || e.low_yield_streak < 4 {
            return false;
        }
        if e.skips < e.backoff.max(1) {
            e.skips += 1;
            true
        } else {
            e.skips = 0;
            e.backoff = (e.backoff.max(1) * 2).min(32);
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ConjunctEwmaTable;

    #[test]
    fn cold_estimates_use_input_count_until_measured() {
        let history = ConjunctEwmaTable::new(2);
        let order = || history.order_by_inputs(2, |i| [2, 1][i]);
        assert_eq!(order().as_slice(), &[1, 0]);
        history.finish(1, 0, Some(1000), 10, 0);
        // The unseen two-input predicate cannot displace a cheaper term
        // just because one observation is measured in nanoseconds.
        assert_eq!(order().as_slice(), &[1, 0]);
        assert_eq!(history.selectivity_ppm(0), None);
        history.finish(0, 0, Some(100), 10, 5);
        assert_eq!(order().as_slice(), &[0, 1]);
    }

    #[test]
    fn rank_by_work_per_rejection_and_retry_when_the_distribution_changes() {
        let history = ConjunctEwmaTable::new(2);
        // 50% rejection costs 8 ns per rejected row, while the more
        // selective predicate costs 10 ns despite its smaller batch.
        history.finish(0, 7, Some(400), 100, 50);
        history.finish(1, 0, Some(90), 10, 1);
        assert_eq!(history.ordered_conjuncts(2).as_slice(), &[0, 1]);

        for _ in 0..4 {
            assert!(!history.should_skip(0, 7));
            history.finish(0, 7, None, 100, 100);
        }
        assert!(history.should_skip(0, 7));
        assert!(!history.should_skip(0, 7));
        history.finish(0, 7, None, 100, 99);
        assert!(!history.should_skip(0, 7));

        history.advance_dyn_gen(0, 8);
        for _ in 0..4 {
            history.finish(0, 7, Some(400), 100, 100);
        }
        assert_eq!(history.selectivity_ppm(0), None);
        assert!(!history.should_skip(0, 8));
    }

    #[test]
    fn learn_from_incoming_rows_and_revisit_a_stale_leader() {
        let history = ConjunctEwmaTable::new(2);
        history.finish(0, 0, Some(10_000), 1000, 20);
        // The second term rejects nothing on the survivors of the first.
        history.finish(1, 0, None, 20, 20);
        assert_eq!(history.ordered_conjuncts(2).as_slice(), &[1, 0]);
        history.finish(1, 0, Some(1000), 1000, 100);
        for _ in 0..super::SAMPLE_INTERVAL {
            assert_eq!(history.ordered_conjuncts(2).as_slice(), &[1, 0]);
            history.finish(0, 0, None, 100, 100);
            history.finish(1, 0, Some(1000), 1000, 100);
        }
        // Even a wider term can lead again after the distribution changes.
        let order = || history.order_by_inputs(2, |i| [2, 1][i]);
        assert_eq!(order().as_slice(), &[0, 1]);
        assert!(history.wants_sample(0));
        assert_eq!(
            order().as_slice(),
            &[1, 0],
            "another worker already claimed the trial"
        );
        // A partial proof prevents a full sample, even in first place.
        history.finish(0, 0, None, 100, 100);
        assert_eq!(order().as_slice(), &[1, 0]);
        for _ in 1..super::SAMPLE_INTERVAL {
            history.finish(0, 0, None, 100, 100);
        }
        assert_eq!(order().as_slice(), &[0, 1]);
        history.finish(0, 0, Some(500), 1000, 20);
        assert_eq!(order().as_slice(), &[0, 1]);
        history.finish(1, 0, None, 20, 20);
        assert_eq!(order().as_slice(), &[0, 1]);
    }

    #[test]
    fn without_timing_keep_observed_rejection_order() {
        let history = ConjunctEwmaTable::new(2);
        for _ in 0..2 * super::SAMPLE_INTERVAL {
            history.finish(0, 0, None, 1000, 20);
            history.finish(1, 0, None, 20, 20);
            assert_eq!(history.ordered_conjuncts(2).as_slice(), &[0, 1]);
        }
    }

    #[test]
    fn sparse_rejections_back_off_with_bounded_retries() {
        let history = ConjunctEwmaTable::new(1);
        for _ in 0..4 {
            assert!(!history.should_skip(0, 1));
            history.finish(0, 1, None, 1_000, 999);
        }
        for skips in [1, 2, 4, 8, 16, 32, 32] {
            for _ in 0..skips {
                assert!(history.should_skip(0, 1));
            }
            assert!(!history.should_skip(0, 1));
            history.finish(0, 1, None, 2_000, 1_999);
        }
        history.advance_dyn_gen(0, 2);
        history.finish(0, 1, None, 1_000, 999);
        for _ in 0..8 {
            assert!(!history.should_skip(0, 2));
            history.finish(0, 2, None, 999, 998);
        }
    }

    #[test]
    fn advance_dyn_gen_preserves_work_estimate_for_ordering() {
        let history = ConjunctEwmaTable::new(2);
        // Conjunct 0 is an expensive dynamic predicate (100 ns/row), conjunct 1 is cheap (1 ns/row).
        history.finish(0, 1, Some(100_000), 1_000, 500);
        history.finish(1, 0, Some(1_000), 1_000, 100);
        assert_eq!(history.ordered_conjuncts(2).as_slice(), &[1, 0]);

        // Advance the dynamic predicate's generation (cutoff tightened).
        history.advance_dyn_gen(0, 2);
        assert_eq!(history.selectivity_ppm(0), None);
        assert!(history.wants_sample(0));
        // Cheap static conjunct MUST still lead because `ewma.work` was preserved.
        assert_eq!(history.ordered_conjuncts(2).as_slice(), &[1, 0]);
        // Same holds when a new generation arrives via `finish` without `advance_dyn_gen`.
        history.finish(0, 3, None, 1_000, 500);
        assert_eq!(history.ordered_conjuncts(2).as_slice(), &[1, 0]);
    }
}
