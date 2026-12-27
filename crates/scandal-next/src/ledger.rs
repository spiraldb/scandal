use rustc_hash::FxHashMap;
use std::hash::Hash;

use crate::condition::Generation;
use crate::fields::Path;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    TreeZones,
    ColumnZones,
    Membership,
    Dictionary,
    Refinement,
}

impl<K> Default for Rates<K> {
    fn default() -> Self {
        Self {
            filters: FxHashMap::default(),
            evidence: FxHashMap::default(),
            pages: FxHashMap::default(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Rates<K> {
    filters: FxHashMap<K, Filter>,
    evidence: FxHashMap<(K, Path, Kind), Experience>,
    /// First child width of the last refinement, for estimating page coverage.
    pages: FxHashMap<usize, u64>,
}

#[derive(Default, Clone)]
struct Filter {
    rows: u64,
    rejected: u64,
    empty: u64,
    batches: u64,
    rate: Option<f64>,
    work: scandal_next_core::Work,
    generation: Generation,
}

/// An estimate is conditional on the predicate generation. Keep how
/// often *all* work disappeared separately from the average saving.
#[derive(Default, Clone, Copy)]
struct Experience {
    generation: Generation,
    observations: u32,
    saved: f64,
}

impl Experience {
    fn update(&mut self, fraction: f64) {
        self.observations = self.observations.saturating_add(1);
        let weight = 1.0 / f64::from(self.observations.min(8));
        self.saved += weight * (fraction - self.saved);
    }
}

impl<K: Eq + Hash + Copy> Rates<K> {
    /// The first trial has no observation. A pending trial has zero return
    /// until it finishes, so other stretches go straight to their exact test.
    pub(crate) fn return_on(
        &self,
        goal: K,
        generation: Generation,
        path: &Path,
        kind: Kind,
    ) -> Option<f64> {
        self.evidence
            .get(&(goal, path.clone(), kind))
            .filter(|e| e.generation == generation)
            .map(|e| e.saved)
    }

    pub(crate) fn trial(
        &mut self,
        goal: K,
        generation: Generation,
        path: &Path,
        kind: Kind,
    ) -> bool {
        let key = (goal, path.clone(), kind);
        if self
            .evidence
            .get(&key)
            .is_some_and(|e| e.generation >= generation)
        {
            return false;
        }
        self.evidence.insert(
            key,
            Experience {
                generation,
                ..Default::default()
            },
        );
        true
    }

    pub(crate) fn width(&self, col: usize) -> Option<u64> {
        self.pages.get(&col).copied()
    }
    pub(crate) fn record_width(&mut self, col: usize, width: u64) {
        self.pages.insert(col, width.max(1));
    }

    pub(crate) fn rows(&self, goal: K) -> u64 {
        self.filters.get(&goal).map_or(0, |f| f.rows)
    }

    pub(crate) fn recipe(&self, goal: K) -> Option<(f64, f64)> {
        self.filters.get(&goal)?.work.price()
    }

    pub(crate) fn filter(
        &self,
        goal: K,
        generation: Generation,
    ) -> (Option<f64>, f64, Option<f64>) {
        let inner = self;
        let sample = inner
            .filters
            .get(&goal)
            .filter(|f| f.generation == generation);
        let saved = sample.map_or(0.5, |f| (f.rejected as f64 + 0.5) / (f.rows as f64 + 1.));
        let settled = sample.map(|f| f.empty as f64 / f.batches as f64);
        (sample.and_then(|f| f.rate), saved, settled)
    }

    pub fn observed(
        &mut self,
        key: (K, Generation),
        path: &Path,
        kind: Kind,
        tested: u64,
        decided: u64,
    ) {
        if tested == 0 {
            return;
        }
        let inner = self;
        let entry = inner
            .evidence
            .entry((key.0, path.clone(), kind))
            .or_default();
        if key.1 < entry.generation {
            return;
        }
        if key.1 > entry.generation {
            *entry = Experience {
                generation: key.1,
                ..Default::default()
            }
        }
        entry.update(decided as f64 / tested as f64);
    }

    pub fn filtered(
        &mut self,
        (condition, generation): (K, Generation),
        rows: u64,
        rejected: u64,
        nanos: u64,
    ) {
        let inner = self;
        let entry = inner.filters.entry(condition).or_default();
        if generation < entry.generation {
            return;
        }
        if generation > entry.generation {
            *entry = Filter {
                generation,
                ..Default::default()
            }
        }
        entry.rows += rows;
        entry.rejected += rejected;
        entry.batches += 1;
        entry.empty += u64::from(rows == rejected);
        if rows > 0 && nanos > 0 {
            entry.work.add(rows, nanos);
            let rate = nanos as f64 / rows as f64;
            entry.rate = Some(entry.rate.unwrap_or(rate).min(rate));
        }
    }
}
