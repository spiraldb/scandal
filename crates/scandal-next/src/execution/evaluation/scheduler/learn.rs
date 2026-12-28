//! One history per test, column and kind, across files. Only a purchase
//! or its completion publishes a snapshot.
use super::*;

pub(super) use crate::ledger::History;

#[derive(Clone, Copy)]
pub(super) struct Purchase {
    pub id: ConditionId,
    pub version: u64,
}

#[derive(Default)]
pub(super) struct Learn(ArcSwapOption<History>);

impl Learn {
    fn at(old: &Option<Arc<History>>, version: u64) -> History {
        old.as_deref()
            .filter(|h| h.version == version)
            .copied()
            .unwrap_or(History {
                version,
                ..Default::default()
            })
    }

    pub fn get(&self, version: u64) -> History {
        Self::at(&self.0.load(), version)
    }

    fn update(&self, version: u64, change: impl Fn(&mut History) -> bool) -> bool {
        loop {
            let old = self.0.load();
            if old.as_ref().is_some_and(|h| h.version > version) {
                return false;
            }
            let mut h = Self::at(&old, version);
            if !change(&mut h) {
                return false;
            }
            let previous = self.0.compare_and_swap(&old, Some(Arc::new(h)));
            if previous.as_ref().map(Arc::as_ptr) == old.as_ref().map(Arc::as_ptr) {
                return true;
            }
        }
    }

    pub fn reserve(&self, priced: History) -> bool {
        self.update(priced.version, |h| h.reserve(priced))
    }

    pub fn withdraw(&self, buy: Purchase) {
        self.update(buy.version, |h| {
            h.buyers -= 1;
            true
        });
    }

    pub fn observe(&self, buy: Purchase, hit: f64, rejected: f64, cpu: u64, batches: u64) {
        self.update(buy.version, |h| {
            h.buyers -= 1;
            h.trials += 1;
            h.hits += hit;
            h.rejects += rejected;
            h.cpu += (cpu as f64 - h.cpu) / h.trials as f64;
            h.last = h.last.max(batches);
            true
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_probe_spends_once_and_new_opportunities_fund_recovery() {
        let s = Learn::default();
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
}
