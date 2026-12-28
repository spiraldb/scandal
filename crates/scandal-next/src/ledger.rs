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

#[derive(Clone, Copy, Default, PartialEq)]
pub(crate) struct History {
    pub version: u64,
    pub hits: f64,
    pub rejects: f64,
    pub trials: u64,
    pub buyers: u64,
    pub last: u64,
    pub cpu: f64,
}

impl History {
    pub fn reserve(&mut self, priced: Self) -> bool {
        if *self != priced {
            return false;
        }
        self.buyers += 1;
        true
    }

    // Until a buyer answers it contributes one miss.
    pub fn rates(self) -> (f64, f64) {
        let n = (self.trials + self.buyers).max(1) as f64;
        (self.hits / n, self.rejects / n)
    }

    // Stretches since the last purchase are opportunities forgone.
    // Express each as the share of a perfect hit left after paying the step.
    // Space probes quadratically in trials, discounted by observed hits.
    // The initial unit of credit buys probe zero.
    pub fn probe(self, batches: u64, saving: f64, risk: f64) -> Option<f64> {
        if risk <= 0. {
            return Some(0.5);
        }
        if self.buyers != 0 || saving <= 0. {
            return None;
        }
        let age = batches.saturating_sub(self.last) as f64;
        let credit = 1. + age * saving / (saving + risk);
        let debt = (self.trials as f64 + 1.).powi(2) / (self.hits + 1.);
        // A marginally funded probe ranks midway between hit and miss.
        // More opportunities can eventually fund even a costly miss.
        (credit >= debt).then_some(credit / (credit + debt))
    }
}

#[derive(Default, Clone, Copy)]
pub(crate) struct Filter {
    pub history: History,
    pub opportunities: u64,
    cleared: f64,
    rows: u64,
    rejected: u64,
    empty: u64,
    rate: Option<f64>,
    units: u64,
    elapsed: u64,
}

impl<K: Eq + Hash + Copy> Rates<K> {
    pub(crate) fn at(&self, goal: K, version: u64) -> Filter {
        self.filters.get(&goal)
            .filter(|f| f.history.version == version)
            .copied()
            .unwrap_or_else(|| {
                let mut f = Filter::default();
                f.history.version = version;
                f
            })
    }

    fn entry(&mut self, goal: K, version: u64) -> Option<&mut Filter> {
        let f = self.filters.entry(goal).or_default();
        if version < f.history.version {
            return None;
        }
        if version > f.history.version {
            *f = Filter::default();
            f.history.version = version;
        }
        Some(f)
    }

    pub fn skip(&mut self, goal: K, version: u64) {
        if let Some(f) = self.entry(goal, version) {
            f.opportunities += 1;
        }
    }

    pub fn reserve(&mut self, goal: K, priced: History) -> bool {
        self.entry(goal, priced.version).is_some_and(|f| f.history.reserve(priced))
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
        let Some(f) = self.entry(goal, version) else { return };
        f.opportunities += 1;
        f.history.buyers = 0;
        f.history.trials += 1;
        f.history.last = f.opportunities;
        f.history.hits += cut as f64 / rows.max(1) as f64;
        f.rows += rows;
        f.rejected += cut;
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
    // Unlike a required term, an untried option gets its prior only
    // through the probe budget. An observed zero stays zero.
    pub fn observed(&self) -> (f64, f64) {
        let cut = self.rejected as f64 / self.rows.max(1) as f64;
        let empty = self.cleared / (self.cleared + (self.history.trials - self.empty) as f64).max(1.);
        (cut, empty.min(cut))
    }

    /// Compare stretches at the point the condition actually ran.
    pub(crate) fn rejection(&self) -> (f64, f64) {
        let f = self;
        if f.history.trials == 0 {
            return (0.5, 0.5);
        };
        // A short residual supplies real row observations even if
        // it says very little about clearing an entire page.
        let cut = (f.rejected as f64 + 0.5) / (f.rows as f64 + 1.);
        let empty = (f.cleared + 0.5) / (f.cleared + (f.history.trials - f.empty) as f64 + 1.);
        (cut, empty.min(cut))
    }

    pub(crate) fn recipe(&self) -> f64 {
        self.elapsed as f64 / self.units.max(1) as f64
    }

    pub(crate) fn filter(&self) -> (Option<f64>, f64, Option<f64>) {
        let settled = (self.history.trials > 0).then(|| self.empty as f64 / self.history.trials as f64);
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
