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

#[derive(Default, Clone, Copy)]
pub(crate) struct Filter {
    version: u64,
    cleared: f64,
    rows: u64,
    rejected: u64,
    empty: u64,
    pub batches: u64,
    rate: Option<f64>,
    units: u64,
    elapsed: u64,
}

impl<K: Eq + Hash + Copy> Rates<K> {
    pub(crate) fn at(&self, goal: K, version: u64) -> Filter {
        self.filters.get(&goal).filter(|f| f.version == version).copied().unwrap_or_default()
    }

    // Selectivity describes live rows. Work can cover a whole page, or
    // no rows at all when a neighbouring stretch already made the mask.
    pub(crate) fn sample(
        &mut self,
        (goal, version): (K, u64),
        rows: u64,
        cut: u64,
        full: u64,
        units: u64,
        ns: u64,
    ) {
        let f = self.filters.entry(goal).or_default();
        if version < f.version {
            return;
        }
        if version > f.version {
            *f = Filter { version, ..Default::default() };
        }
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

}

impl Filter {
    /// Compare stretches at the point the condition actually ran.
    pub(crate) fn rejection(&self) -> (f64, f64) {
        let f = self;
        if f.batches == 0 {
            return (0.5, 0.5);
        };
        // A short residual supplies real row observations even if
        // it says very little about clearing an entire page.
        let cut = (f.rejected as f64 + 0.5) / (f.rows as f64 + 1.);
        let empty = (f.cleared + 0.5) / (f.cleared + (f.batches - f.empty) as f64 + 1.);
        (cut, empty.min(cut))
    }

    pub(crate) fn recipe(&self) -> f64 {
        self.elapsed as f64 / self.units.max(1) as f64
    }

    pub(crate) fn filter(&self) -> (Option<f64>, f64, Option<f64>) {
        let settled = (self.batches > 0).then(|| self.empty as f64 / self.batches as f64);
        (self.rate, self.rejection().0, settled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_page_work_and_cached_masks_leave_selectivity_on_live_rows() {
        let mut book = Rates::default();
        book.sample((0, 0), 9800, 4900, 65536, 65536, 65536);
        book.sample((0, 0), 9810, 4905, 65536, 0, 100);
        assert_eq!(book.at(0, 0).recipe(), 1.);
        assert_eq!(book.at(0, 0).rejection().0, 0.5);
    }

    #[test]
    fn empty_on_a_residual_only_counts_for_the_rows_it_saw() {
        let mut book = Rates::default();
        book.sample((0, 0), 65536, 65535, 65536, 1, 1);
        book.sample((1, 0), 1, 1, 65536, 1, 1);
        book.sample((2, 0), 100, 0, 65536, 1, 1);
        let (cut, empty) = book.at(2, 0).rejection();
        assert!(cut < 0.01 && empty <= cut);
        let a = book.at(0, 0).rejection().1;
        let b = book.at(1, 0).rejection().1;
        assert_eq!(a, 0.25);
        book.sample((3, 0), 100, 90, 65536, 1, 1);
        assert_eq!(book.at(3, 0).rejection().1, a);
        assert!(a > b / 10. && (0.5..0.501).contains(&b));
    }
}
