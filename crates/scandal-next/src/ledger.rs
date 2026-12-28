use crate::condition::ConditionId;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Purchase {
    pub id: ConditionId,
    pub version: u64,
}

/// One independent entry per question. Never hold the lock while pricing.
#[derive(Default)]
pub(crate) struct Ledger(Mutex<History>);

/// A layout or element map across a parser restart. Cancelling the
/// owner releases the reservation without teaching a false miss.
pub(crate) struct Probe {
    pub index: usize,
    rate: Option<Arc<Ledger>>,
}

impl Probe {
    pub fn finish(mut self, saved: f64, cpu: u64) {
        self.rate.take().unwrap().update(0, |h| {
            h.opportunities += 1;
            h.record(saved, cpu, 1, h.opportunities);
        });
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        if let Some(rate) = &self.rate {
            rate.update(0, |h| h.buyers -= 1);
        }
    }
}

impl Ledger {
    pub fn start(self: &Arc<Self>, h: History, index: usize) -> Option<Probe> {
        self.reserve(h).then(|| Probe {
            index,
            rate: Some(self.clone()),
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

    pub fn reserve(&self, priced: History) -> bool {
        let mut won = false;
        self.update(priced.version, |h| {
            won = *h == priced;
            h.buyers += u64::from(won);
        });
        won
    }

    pub fn withdraw(&self, buy: Purchase) {
        self.update(buy.version, |h| h.buyers -= 1);
    }

    pub fn skip(&self, version: u64) {
        self.update(version, |h| h.opportunities += 1);
    }

    pub fn observe(&self, buy: Purchase, hit: f64, rejected: f64, cpu: u64, age: u64) {
        self.update(buy.version, |h| {
            h.rejects += rejected;
            h.record(hit, cpu, 1, age);
        });
    }

    pub fn sample(&self, version: u64, rows: u64, cut: u64, full: u64, units: u64, ns: u64) {
        self.update(version, |h| {
            h.opportunities += 1;
            h.record(cut as f64 / rows.max(1) as f64, ns, units, h.opportunities);
            h.rows += rows;
            h.rejected += cut;
            if rows == cut {
                h.empty += 1;
                h.cleared += rows as f64 / full.max(1) as f64;
            }
        });
    }

    // Discount elapsed time and contributing input rows together.
    pub fn returned(&self, rows: f64, ns: u64) {
        if rows <= 0. || ns == 0 {
            return;
        }
        let mut h = self.0.lock();
        h.units = h.units * 0.5 + rows;
        h.elapsed = h.elapsed * 0.5 + ns as f64;
        h.rate = Some(h.elapsed / h.units);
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
    hits: f64,
    rejects: f64,
    last: u64,
    pub width: Option<u64>,
    pub opportunities: u64,
    cleared: f64,
    rows: u64,
    rejected: u64,
    empty: u64,
    rate: Option<f64>,
    units: f64,
    elapsed: f64,
}

impl History {
    fn record(&mut self, hit: f64, ns: u64, units: u64, age: u64) {
        self.buyers = self.buyers.saturating_sub(1);
        self.trials += 1;
        self.hits += hit;
        self.last = self.last.max(age);
        if units > 0 {
            self.elapsed += ns as f64;
            self.units += units as f64;
            let rate = ns as f64 / units as f64;
            self.rate = Some(self.rate.unwrap_or(rate).min(rate));
        }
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

    pub(crate) fn recipe(&self) -> f64 {
        self.elapsed / self.units.max(1.)
    }

    pub(crate) fn filter(&self) -> (Option<f64>, f64, Option<f64>) {
        let settled = (self.trials > 0).then(|| self.empty as f64 / self.trials as f64);
        (self.rate, self.rejection().0, settled)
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
        let b = Purchase {
            id: ConditionId(0),
            version: 0,
        };
        let initial = s.get(0);
        assert!(initial.probe(0, 1., 10.).is_some());
        assert!(s.reserve(initial));
        assert!(!s.reserve(initial));
        assert!(s.get(0).probe(500, 1., 1.).is_none());
        s.withdraw(b);
        assert!(s.reserve(initial));
        s.observe(b, 0., 0., 100, 1);
        let miss = s.get(0);
        assert_eq!(miss.rates(), (0., 0.));
        assert!(miss.probe(2, 1e9, 1.).is_none());
        assert!(miss.probe(7, 1., 1.).is_some());
        assert!(s.reserve(miss));
        s.observe(b, 1., 0.5, 200, 7);
        assert_eq!(s.get(0).rates(), (0.5, 0.25));
        assert!(s.reserve(s.get(0)));
        assert_eq!(s.get(0).rates(), (1. / 3., 0.5 / 3.));
        assert!(s.reserve(s.get(1)));
        s.observe(b, 1., 1., 0, 8);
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
