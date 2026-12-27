use rustc_hash::FxHashMap;
use std::hash::Hash;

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
    cleared: f64,
    rows: u64,
    rejected: u64,
    empty: u64,
    batches: u64,
    rate: Option<f64>,
    units: u64,
    elapsed: u64,
}

impl<K: Eq + Hash + Copy> Rates<K> {
    /// Compare stretches at the point the condition actually ran.
    pub(crate) fn rejection(&self, goal: K) -> (f64, f64) {
        let Some(f) = self.filters.get(&goal) else { return (0.5, 0.5) };
        // A short residual supplies real row observations even if
        // it says very little about clearing an entire page.
        let cut = (f.rejected as f64 + 0.5) / (f.rows as f64 + 1.);
        let empty = (f.cleared + 0.5) / (f.cleared + (f.batches - f.empty) as f64 + 1.);
        (cut, empty.min(cut))
    }

    // Selectivity describes live rows. Work can cover a whole page, or
    // no rows at all when a neighbouring stretch already made the mask.
    pub(crate) fn sample(&mut self, goal: K, rows: u64, cut: u64, full: u64, units: u64, ns: u64) {
        let f = self.filters.entry(goal).or_default();
        f.rows += rows;
        f.rejected += cut;
        f.batches += 1;
        if rows == cut {
            f.empty += 1;
            f.cleared += rows as f64 / full.max(1) as f64;
        }
        if units > 0 && ns > 0 {
            f.units += units;
            f.elapsed += ns;
            let rate = ns as f64 / units as f64;
            f.rate = Some(f.rate.unwrap_or(rate).min(rate));
        }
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

    pub(crate) fn recipe(&self, goal: K) -> f64 {
        self.filters.get(&goal).map_or(0., |f| f.elapsed as f64 / f.units.max(1) as f64)
    }

    pub(crate) fn filter(&self, goal: K) -> (Option<f64>, f64, Option<f64>) {
        let sample = self.filters.get(&goal);
        let settled = sample.map(|f| f.empty as f64 / f.batches as f64);
        (sample.and_then(|f| f.rate), self.rejection(goal).0, settled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_page_work_and_cached_masks_leave_selectivity_on_live_rows() {
        let mut book = Rates::default();
        book.sample(0, 9800, 4900, 65536, 65536, 65536);
        book.sample(0, 9810, 4905, 65536, 0, 100);
        assert_eq!(book.recipe(0), 1.);
        assert_eq!(book.rejection(0).0, 0.5);
    }

    #[test]
    fn empty_on_a_residual_only_counts_for_the_rows_it_saw() {
        let mut book = Rates::default();
        book.sample(0, 65536, 65535, 65536, 1, 1);
        book.sample(1, 1, 1, 65536, 1, 1);
        book.sample(2, 100, 0, 65536, 1, 1);
        let (cut, empty) = book.rejection(2);
        assert!(cut < 0.01 && empty <= cut);
        let a = book.rejection(0).1;
        let b = book.rejection(1).1;
        assert_eq!(a, 0.25);
        book.sample(3, 100, 90, 65536, 1, 1);
        assert_eq!(book.rejection(3).1, a);
        assert!(a > b / 10. && (0.5..0.501).contains(&b));
    }
}
