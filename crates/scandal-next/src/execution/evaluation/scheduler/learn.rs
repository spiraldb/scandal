//! One independent history per condition, physical input and evidence kind.
//! All files draw on the same expected saving before a result arrives.
use super::*;

#[derive(Clone, Copy, Default)]
pub(super) struct History {
    version: u64,
    hits: f64,
    rejects: f64,
    trials: f64,
    misses: f64,
    partial: f64,
    partial_rejects: f64,
    loss: f64,
    failed: u64,
    credit: f64,
    pending: bool,
    outstanding: f64,
    buyers: usize,
    pub cpu: f64,
}

#[derive(Clone, Copy)]
pub(super) struct Purchase {
    pub id: ConditionId,
    pub version: u64,
    pub weight: f64,
    pub cost: f64,
    pub gain: f64,
    pub retry: bool,
    pub miss: (f64, f64),
}

impl History {
    pub fn p(self) -> f64 {
        (self.hits + 0.5) / (self.trials + 1.)
    }

    pub fn reject(self) -> f64 {
        (self.rejects + 0.5) / (self.trials + 1.)
    }

    // A run of losses, including the cost already committed by other
    // buyers, must fit in the expected saving of a hit.
    pub fn affordable(self, buy: Purchase) -> bool {
        // A prior can fund discovery, never repeated ordinary purchases
        // on a history containing only misses. Until the buyers answer,
        // check that even a run of misses would leave another bet funded.
        let p = (self.hits + 0.5 * (1. - self.trials).max(0.))
            / (self.trials.max(1.) + self.buyers as f64);
        !self.pending && self.loss + self.outstanding < p * buy.gain
    }

    fn release(&mut self, buy: Purchase) {
        if buy.retry {
            self.pending = false;
        } else {
            self.buyers = self.buyers.saturating_sub(1);
            self.outstanding = if self.buyers == 0 { 0. } else { (self.outstanding - buy.cost).max(0.) };
        }
    }

    fn sample(&mut self, buy: Purchase, hit: f64, rejected: f64, cpu: u64) {
        let w = buy.weight;
        let net = hit * buy.gain - buy.cost;
        self.release(buy);
        // Consecutive wins must accumulate, even if one win by itself
        // is not enough to clear the break-even price.
        if buy.retry && net > 0. && self.failed > 0 {
            *self = Self { version: self.version, ..Default::default() };
        }
        self.hits += w * hit;
        self.rejects += w * rejected;
        self.trials += w;
        if self.trials > 0. {
            self.cpu += w * (cpu as f64 - self.cpu) / self.trials;
        }
        if net > 0. {
            self.failed = 0;
            self.misses = 0.;
            self.partial = 0.;
            self.partial_rejects = 0.;
            self.loss = 0.;
        } else {
            self.failed += 1;
            self.misses += w;
            self.partial += w * hit;
            self.partial_rejects += w * rejected;
            self.loss -= net;
            if self.loss > self.p() * buy.gain {
                self.hits = self.partial;
                self.rejects = self.partial_rejects;
                self.trials = self.misses;
            }
        }
    }

    fn retry_price(self) -> f64 {
        // Discovery spends potential saving once. Repeating it requires
        // evidence of a return. At k consecutive losses the next trial
        // costs the next odd credit, earned at the observed hit rate.
        let rate = if self.trials == 0. { 1. } else { self.p() };
        (2. * self.failed as f64 + 1.) / rate
    }

    fn decline(&mut self, cost: f64, gain: f64) -> Option<bool> {
        if self.pending || self.buyers != 0 || gain <= cost || cost <= 0. {
            return None;
        }
        self.credit += ((gain - cost) / cost).min(1.);
        if self.credit < self.retry_price() {
            return Some(false);
        }
        self.credit = 0.;
        self.pending = true;
        Some(true)
    }
}

#[derive(Default)]
pub(super) struct Learn(ArcSwapOption<History>);

impl Learn {
    fn at(old: &Option<Arc<History>>, version: u64) -> History {
        old.as_deref().filter(|h| h.version == version).copied()
            .unwrap_or(History { version, ..Default::default() })
    }
    pub fn get(&self, version: u64) -> History {
        Self::at(&self.0.load(), version)
    }
    // None means no change. In particular a worker seeing a pending
    // retry neither allocates a history nor writes the shared pointer.
    fn update(&self, version: u64, mut change: impl FnMut(&mut History) -> Option<bool>) -> bool {
        loop {
            let old = self.0.load();
            if old.as_ref().is_some_and(|h| h.version > version) { return false }
            let mut h = Self::at(&old, version);
            let Some(result) = change(&mut h) else { return false };
            let previous = self.0.compare_and_swap(&old, Some(Arc::new(h)));
            if previous.as_ref().map(Arc::as_ptr) == old.as_ref().map(Arc::as_ptr) {
                return result;
            }
        }
    }
    pub fn reserve(&self, buy: Purchase) -> bool {
        self.update(buy.version, |h| {
            if !h.affordable(buy) { return None }
            h.buyers += 1;
            h.outstanding += buy.cost;
            Some(true)
        })
    }
    pub fn decline(&self, buy: Purchase) -> bool {
        self.update(buy.version, |h| h.decline(buy.cost, buy.gain))
    }
    /// Another stretch won this table between estimation and purchase.
    /// It will report against its own condition, so release our turn.
    pub fn withdraw(&self, buy: Purchase) {
        self.update(buy.version, |h| {
            h.release(buy);
            if buy.retry { h.credit = h.retry_price(); }
            Some(true)
        });
    }
    pub fn observe(&self, buy: Purchase, hit: f64, rejected: f64, cpu: u64) {
        self.update(buy.version, |h| {
            h.sample(buy, hit, rejected, cpu);
            Some(true)
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn purchase() -> Purchase {
        Purchase { id: ConditionId(0), version: 0, weight: 1., cost: 1., gain: 3., retry: false, miss: (0., 0.) }
    }

    #[test]
    fn retry_costs_odd_credits_and_a_hit_restarts() {
        let s = Learn::default();
        let mut b = purchase();
        assert_eq!(s.get(0).p(), 0.5);
        s.observe(b, 0., 0., 2300);
        assert_eq!(s.get(0).p(), 0.25);
        assert_eq!(s.get(0).cpu, 2300.);
        b.retry = true;
        for k in 1..=10 {
            // With k misses and no hits p = 1/(2k+2).
            let turns = (2*k + 1) * (2*k + 2);
            for _ in 1..turns { assert!(!s.decline(b)); }
            assert!(s.decline(b));
            let pending = s.0.load_full().unwrap();
            for _ in 0..127 { assert!(!s.decline(b)); }
            assert!(Arc::ptr_eq(&pending, &s.0.load_full().unwrap()));
            let hit = f64::from(k == 10);
            s.observe(b, hit, hit, 1000);
        }
        assert_eq!(s.get(0).p(), 0.75);
        assert_eq!(s.get(1).p(), 0.5);
    }

    #[test]
    fn a_lost_purchase_cannot_absorb_future_trials() {
        let s = Learn::default();
        let mut b = purchase();
        b.gain = 1.25;
        b.retry = true;
        for _ in 0..3 { assert!(!s.decline(b)) }
        assert!(s.decline(b));
        assert!(!s.decline(b));
        s.withdraw(b);
        assert!(s.decline(b));
        b.version = 1;
        s.observe(b, 1., 1., 50_000);
        b.version = 0;
        s.observe(b, 0., 0., 100);
        assert_eq!(s.get(1).cpu, 50_000.);
    }

    #[test]
    fn partial_hits_below_break_even_back_off_and_reverse() {
        let mut b = Purchase { cost: 3., gain: 10., ..purchase() };
        let mut h = History::default();
        h.sample(b, 0.01, 0.01, 0);
        assert_eq!(h.p(), 0.255);
        b.retry = true;
        for _ in 1..1000 {
            if h.decline(b.cost, b.gain) == Some(true) {
                h.sample(b, 0.01, 0.01, 0);
            }
        }
        assert_eq!(h.failed, 9);
        b.retry = false;
        let mut h = History::default();
        for _ in 0..500 { h.sample(b, 1., 1., 0); }
        for _ in 0..4 { h.sample(b, 0.01, 0.01, 0); }
        assert!(h.p() < 0.30);
    }

    #[test]
    fn outstanding_buys_and_completed_misses_draw_on_one_saving() {
        let s = Learn::default();
        let b = purchase();
        assert!(s.reserve(b));
        assert!(!s.reserve(b));
        assert!(!s.decline(b));
        s.withdraw(b);
        assert!(s.reserve(b));
        s.observe(b, 0., 0., 25);
        assert!(!s.reserve(Purchase { gain: 1e9, ..b }));
        assert!(s.reserve(Purchase { version: 1, ..b }));
    }

    #[test]
    fn residual_and_reversal() {
        let mut b = purchase();
        let mut h = History::default();
        b.weight = 1. / 65536.;
        h.sample(b, 1., 1., 0);
        assert!((0.5..0.501).contains(&h.p()));
        b.weight = 1.;
        for _ in 0..500 { h.sample(b, 1., 1., 0); }
        for _ in 0..3 { h.sample(b, 0., 0., 0); }
        assert_eq!(h.p(), 0.125);
    }
}
