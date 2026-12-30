use parking_lot::Mutex;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    TreeZones,
    ColumnZones,
    Membership,
    Index,
    Dictionary,
    Refinement,
}

#[derive(Default, Clone)]
pub(crate) struct Ledger(Arc<Mutex<History>>);

/// One reservation per purchase. Subscribers to a shared map own it
/// together. The last cancellation returns it without a sample.
pub(crate) struct Purchase {
    pub index: usize,
    pub version: u64,
    owner: Mutex<Option<Ledger>>,
}

impl Purchase {
    pub fn settle(&self, sample: impl FnOnce(&mut History)) {
        if let Some(rate) = self.owner.lock().take() {
            rate.update(self.version, |h| {
                h.buyers -= 1;
                sample(h)
            });
        }
    }

    pub fn finish(&self, hit: f64, rejected: f64, cpu: u64, age: Option<u64>) {
        self.settle(|h| {
            h.rejects += rejected;
            h.opportunities += u64::from(age.is_none());
            h.record(hit, cpu, 1, age.unwrap_or(h.opportunities));
        });
    }
}

impl Drop for Purchase {
    fn drop(&mut self) {
        if let Some(rate) = self.owner.get_mut() {
            rate.update(self.version, |h| h.buyers -= 1);
        }
    }
}

impl Ledger {
    pub fn reserve(&self, priced: History, index: usize) -> Option<Arc<Purchase>> {
        let mut won = false;
        self.update(priced.version, |h| {
            won = *h == priced;
            h.buyers += u64::from(won);
        });
        won.then(|| {
            Arc::new(Purchase {
                index,
                version: priced.version,
                owner: Mutex::new(Some(self.clone())),
            })
        })
    }

    pub fn get(&self, version: u64) -> History {
        let h = self.0.lock();
        if h.version == version {
            *h
        } else {
            History {
                version,
                ..Default::default()
            }
        }
    }

    fn update(&self, version: u64, f: impl FnOnce(&mut History)) {
        let mut h = self.0.lock();
        if version < h.version {
            return;
        }
        if version > h.version {
            *h = History {
                version,
                ..Default::default()
            }
        }
        f(&mut h);
    }

    pub fn skip(&self, version: u64) {
        self.update(version, |h| h.opportunities += 1);
    }

    pub fn sample(&self, version: u64, rows: u64, cut: u64, full: u64, units: u64, ns: u64) {
        self.update(version, |h| h.sample(rows, cut, full, units, ns));
    }

    // Discount elapsed time and delivered rows together.
    pub fn returned(&self, rows: f64, ns: u64) {
        if rows <= 0. || ns == 0 {
            return;
        }
        let mut h = self.0.lock();
        h.units = h.units * 0.5 + rows;
        h.elapsed = h.elapsed * 0.5 + ns as f64;
        h.full = Some(h.elapsed / h.units);
    }

    // Assembly costs work per input even when it emits no rows.
    pub(crate) fn assembled(&self, rows: u64, emitted: u64, ns: u64) {
        let mut h = self.0.lock();
        h.sample(rows, rows.saturating_sub(emitted), rows, rows, ns);
        h.emitted += emitted;
    }

    pub fn record_width(&self, width: u64) {
        self.0.lock().width = Some(width.max(1));
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct History {
    pub version: u64,
    pub trials: u64,
    pub buyers: u64,
    pub(crate) hits: f64,
    rejects: f64,
    pub(crate) last: u64,
    pub width: Option<u64>,
    pub opportunities: u64,
    cleared: f64,
    rows: u64,
    emitted: u64,
    rejected: u64,
    empty: u64,
    full: Option<f64>,
    selected: Option<f64>,
    units: f64,
    elapsed: f64,
}

impl History {
    pub fn sample(&mut self, rows: u64, cut: u64, full: u64, units: u64, ns: u64) {
        self.opportunities += 1;
        let hit = cut as f64 / rows.max(1) as f64;
        self.record(hit, ns, units, self.opportunities);
        if units > 0 && ns > 0 {
            let best = if rows == full {
                &mut self.full
            } else {
                &mut self.selected
            };
            let rate = ns as f64 / units as f64;
            *best = Some(best.unwrap_or(rate).min(rate));
        }
        self.rows += rows;
        self.rejected += cut;
        if rows == cut {
            self.empty += 1;
            self.cleared += rows as f64 / full.max(1) as f64;
        }
    }

    fn record(&mut self, hit: f64, ns: u64, units: u64, age: u64) {
        self.trials += 1;
        self.hits += hit;
        self.last = self.last.max(age);
        if units > 0 {
            self.elapsed += ns as f64;
            self.units += units as f64;
        }
    }

    // Joining a cold buyer shares its prior. A competing buyer sees a miss.
    pub fn proof(self, joined: bool) -> (f64, f64) {
        if self.trials == 0 && (joined || self.buyers == 0) {
            (0.5, 0.5)
        } else {
            self.rates()
        }
    }
    pub fn rates(self) -> (f64, f64) {
        let n = (self.trials + self.buyers).max(1) as f64;
        (self.hits / n, self.rejects / n)
    }

    // A short residual supplies real row observations even if it
    // says little about clearing a page. Only required tests use a
    // prior. For optional work the probe budget funds exploration.
    pub fn observed(&self) -> (f64, f64) {
        self.estimate(0.)
    }

    pub(crate) fn rejection(&self) -> (f64, f64) {
        self.estimate(1.)
    }

    fn estimate(&self, prior: f64) -> (f64, f64) {
        let fraction = |n: f64, total: f64| (n + prior / 2.) / (total + prior).max(1.);
        let cut = fraction(self.rejected as f64, self.rows as f64);
        let empty = fraction(
            self.cleared,
            self.cleared + (self.trials - self.empty) as f64,
        );
        (cut, empty.min(cut))
    }

    pub(crate) fn mean_ns(&self) -> Option<f64> {
        (self.trials > 0).then(|| self.elapsed / self.trials as f64)
    }

    /// Output rows per input row across completed assemblies.
    pub(crate) fn output_per_row(&self) -> f64 {
        if self.rows == 0 {
            1.
        } else {
            self.emitted as f64 / self.rows as f64
        }
    }

    pub(crate) fn recipe(&self) -> f64 {
        self.elapsed / self.units.max(1.)
    }

    // Borrow the other measurement only until this input has a price.
    pub(crate) fn test_ns(&self, full: bool) -> f64 {
        let rate = if full { self.full } else { self.selected };
        rate.or(self.full).or(self.selected).unwrap_or_default()
    }

    pub(crate) fn filter(&self) -> (Option<f64>, f64, Option<f64>) {
        let settled = (self.trials > 0).then(|| self.empty as f64 / self.trials as f64);
        (self.full, self.rejection().0, settled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_page_work_and_cached_masks_leave_selectivity_on_live_rows() {
        let book: [Ledger; 4] = Default::default();
        book[0].sample(0, 9800, 4900, 65536, 65536, 65536);
        book[0].sample(0, 9810, 4905, 65536, 0, 100);
        assert_eq!(book[0].get(0).recipe(), 1.);
        assert_eq!(book[0].get(0).rejection().0, 0.5);
    }

    #[test]
    fn empty_on_a_residual_only_counts_for_the_rows_it_saw() {
        let book: [Ledger; 4] = Default::default();
        book[0].sample(0, 65536, 65535, 65536, 1, 1);
        book[1].sample(0, 1, 1, 65536, 1, 1);
        book[2].sample(0, 100, 0, 65536, 1, 1);
        let (cut, empty) = book[2].get(0).rejection();
        assert!(cut < 0.01 && empty <= cut);
        let a = book[0].get(0).rejection().1;
        let b = book[1].get(0).rejection().1;
        assert_eq!(a, 0.25);
        book[3].sample(0, 100, 90, 65536, 1, 1);
        assert_eq!(book[3].get(0).rejection().1, a);
        assert!(a > b / 10. && (0.5..0.501).contains(&b));
    }
    #[test]
    fn a_probe_spends_once_and_new_opportunities_fund_recovery() {
        let s = Ledger::default();
        let initial = s.get(0);
        assert!(initial.probe(0, 1., 10.).is_some());
        let b = s.reserve(initial, 0).unwrap();
        assert!(s.reserve(initial, 0).is_none());
        assert!(s.get(0).probe(500, 1., 1.).is_none());
        drop(b);
        let b = s.reserve(initial, 0).unwrap();
        b.finish(0., 0., 100, Some(1));
        let miss = s.get(0);
        assert_eq!(miss.rates(), (0., 0.));
        assert!(miss.probe(2, 1e9, 1.).is_none());
        assert!(miss.probe(7, 1., 1.).is_some());
        s.reserve(miss, 0).unwrap().finish(1., 0.5, 200, Some(7));
        assert_eq!(s.get(0).rates(), (0.5, 0.25));
        let b = s.reserve(s.get(0), 0).unwrap();
        assert_eq!(s.get(0).rates(), (1. / 3., 0.5 / 3.));
        let _next = s.reserve(s.get(1), 0).unwrap();
        b.finish(1., 1., 0, Some(8));
        assert_eq!(s.get(1).rates(), (0., 0.));
    }

    #[test]
    fn a_short_fast_return_does_not_price_later_batches_forever() {
        let host = Ledger::default();
        host.returned(1., 1);
        for _ in 0..10 {
            host.returned(1000., 100_000);
        }
        assert!(host.get(0).filter().0.unwrap() > 90.);
    }
}
