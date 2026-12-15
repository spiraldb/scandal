//! One estimate per compiled conjunct. Only exact evaluations train the order.

use parking_lot::Mutex;
use smallvec::SmallVec;

const PPM: u64 = 1_000_000;

#[derive(Debug, Default, Clone, Copy)]
struct Estimate {
    generation: u64,
    samples: usize,
    work: f64,
    pass: f64,
    no_rejections: u8,
    backoff: u8,
    skips: u8,
}

impl Estimate {
    fn observe(&mut self, generation: u64, work: Option<f64>, pass: f64) {
        if generation < self.generation {
            return;
        }
        if generation > self.generation {
            *self = Self {
                generation,
                ..Self::default()
            };
        }
        if let Some(work) = work {
            self.work = if self.work == 0.0 {
                work
            } else {
                (3.0 * self.work + work) / 4.0
            };
        }
        self.pass = if self.samples == 0 {
            pass
        } else {
            (3.0 * self.pass + pass) / 4.0
        };
        self.samples = self.samples.saturating_add(1);
        if pass == 1.0 {
            self.no_rejections = self.no_rejections.saturating_add(1);
        } else {
            self.no_rejections = 0;
            self.backoff = 0;
            self.skips = 0;
        }
    }

    // Unknown work gets one equal unit in an untimed scan. Try unobserved
    // terms first so a short circuit cannot permanently hide a cheaper one.
    fn score(self) -> f64 {
        if self.samples == 0 {
            return 0.0;
        }
        let work = if self.work == 0.0 { 1.0 } else { self.work };
        work / (1.0 - self.pass)
    }
}

/// Shared estimates for one fixed set of predicate slots. Sampling and
/// scheduling are advisory. Contended samples can be dropped.
#[derive(Debug)]
pub struct ConjunctEwmaTable {
    entries: Box<[Mutex<Estimate>]>,
}

impl ConjunctEwmaTable {
    /// Starts with equal costs and the original predicate order.
    pub fn new(count: usize) -> Self {
        Self {
            entries: (0..count).map(|_| Mutex::default()).collect(),
        }
    }

    pub(crate) fn wants_sample(&self, idx: usize) -> bool {
        self.entries
            .get(idx)
            .and_then(Mutex::try_lock)
            .is_some_and(|e| e.samples < 8 || e.samples.is_multiple_of(16))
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
        if let Some(mut e) = self.entries.get(idx).and_then(Mutex::try_lock) {
            e.observe(generation, work, passed as f64 / rows as f64);
        }
    }

    /// Replay an observed per-input-row cost and pass rate in parts per million.
    pub fn record(&self, idx: usize, generation: u64, work: u64, pass_ppm: u64) {
        if let Some(mut e) = self.entries.get(idx).and_then(Mutex::try_lock) {
            e.observe(
                generation,
                Some(work.max(1) as f64),
                pass_ppm.min(PPM) as f64 / PPM as f64,
            );
        }
    }

    pub(crate) fn advance_dyn_gen(&self, idx: usize, generation: u64) {
        if let Some(slot) = self.entries.get(idx) {
            let mut e = slot.lock();
            if generation > e.generation {
                *e = Estimate {
                    generation,
                    ..Estimate::default()
                };
            }
        }
    }

    /// Estimated fraction passing an exact evaluation, in parts per million.
    pub fn selectivity_ppm(&self, idx: usize) -> Option<u64> {
        let e = self.entries.get(idx)?.try_lock()?;
        #[allow(clippy::cast_possible_truncation, reason = "pass is bounded to [0, 1]")]
        (e.samples > 0).then(|| (e.pass * PPM as f64).round() as u64)
    }

    /// Stable order by measured work per rejected row.
    pub fn ordered_conjuncts(&self, count: usize) -> SmallVec<[usize; 8]> {
        if count <= 1 {
            return (0..count).collect();
        }
        let mut scores: SmallVec<[_; 8]> = (0..count)
            .map(|i| {
                let score = self
                    .entries
                    .get(i)
                    .and_then(Mutex::try_lock)
                    .map_or(0.0, |e| e.score());
                (i, score)
            })
            .collect();
        scores.sort_by(|a, b| a.1.total_cmp(&b.1));
        scores.into_iter().map(|(i, _)| i).collect()
    }

    /// We cannot price joins or other work outside the scan. Only back
    /// off when a host-rechecked term repeatedly rejects no live rows.
    pub(crate) fn should_skip(&self, idx: usize, generation: u64) -> bool {
        let Some(mut e) = self.entries.get(idx).and_then(Mutex::try_lock) else {
            return false;
        };
        if e.generation != generation || e.no_rejections < 4 {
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
}
