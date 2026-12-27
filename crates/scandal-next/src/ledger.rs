use rustc_hash::FxHashMap;
use std::hash::Hash;

use crate::condition::Generation;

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
            pages: FxHashMap::default(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Rates<K> {
    filters: FxHashMap<K, Filter>,
    /// First child width of the last refinement, for estimating page coverage.
    pages: FxHashMap<usize, u64>,
}

#[derive(Default, Clone)]
struct Filter {
    weight: f64,
    cleared: f64,
    rows: u64,
    rejected: u64,
    empty: u64,
    batches: u64,
    rate: Option<f64>,
    work: scandal_next_core::Work,
    generation: Generation,
}

impl<K: Eq + Hash + Copy> Rates<K> {
    /// Compare stretches at the point the condition actually ran.
    pub(crate) fn rejection(&self, goal: K) -> (f64, f64) {
        let Some(f) = self.filters.get(&goal) else { return (0.5, 0.5) };
        // A short residual supplies real row observations even if
        // it says very little about clearing an entire page.
        let cut = (f.rejected as f64 + 0.5) / (f.rows as f64 + 1.);
        let empty = (f.cleared + 0.5) / (f.weight + 1.);
        (cut, empty.min(cut))
    }

    pub(crate) fn sample(&mut self, goal: K, rows: u64, cut: u64, full: u64, ns: u64) {
        self.filtered((goal, 0), rows, cut, ns);
        let f = self.filters.get_mut(&goal).unwrap();
        let original = full.max(1) as f64;
        f.weight += if rows == cut { rows as f64 / original } else { 1. };
        if rows == cut { f.cleared += rows as f64 / original }
    }

    pub(crate) fn width(&self, col: usize) -> Option<u64> {
        self.pages.get(&col).copied()
    }
    pub(crate) fn record_width(&mut self, col: usize, width: u64) {
        self.pages.insert(col, width.max(1));
    }

    pub(crate) fn batches(&self, goal: K) -> u64 {
        self.filters.get(&goal).map_or(0, |f| f.batches)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_on_a_residual_only_counts_for_the_rows_it_saw() {
        let mut book = Rates::default();
        book.sample(0, 65536, 65535, 65536, 1);
        book.sample(1, 1, 1, 65536, 1);
        book.sample(2, 100, 0, 65536, 1);
        let (cut, empty) = book.rejection(2);
        assert!(cut < 0.01 && empty <= cut);
        let a = book.rejection(0).1;
        let b = book.rejection(1).1;
        assert_eq!(a, 0.25);
        book.sample(3, 100, 90, 65536, 1);
        assert_eq!(book.rejection(3).1, a);
        assert!(a > b / 10. && (0.5..0.501).contains(&b));
    }
}
