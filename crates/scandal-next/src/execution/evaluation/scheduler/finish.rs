//! Only the next test is committed. Compare each legal move to the
//! front against the same continuation, preserving the remaining order.
use smallvec::SmallVec;

#[derive(Clone, Copy, Default)]
pub(super) struct Term {
    pub cost: f64,
    pub reject: f64,
    pub cpu: f64,
    pub cut: f64,
    pub guarded: bool,
    pub omitted: bool,
}

impl Term {
    fn then(self, next: Self) -> Self {
        Self {
            cost: self.cost + (1. - self.reject) * next.cost,
            reject: self.reject + (1. - self.reject) * next.reject,
            cpu: self.cpu + (1. - self.cut) * next.cpu,
            cut: self.cut + (1. - self.cut) * next.cut,
            ..self
        }
    }

    pub fn total(self) -> f64 {
        self.cost + self.cpu
    }
}

pub(super) type Bill = SmallVec<[(usize, f64); 2]>;

pub(super) struct Finish<'a> {
    pub terms: &'a [Term],
    shared: &'a [Bill],
    wait: f64,
    best: (usize, f64),
}

impl<'a> Finish<'a> {
    pub fn new(terms: &'a [Term], shared: &'a [Bill], wait: f64) -> Self {
        let mut plan = Self {
            terms,
            shared,
            wait,
            best: (0, 0.),
        };
        plan.best = plan.rank(None);
        plan
    }

    fn rank(&self, change: Option<(usize, Term)>) -> (usize, f64) {
        let term = |i| change.filter(|c| c.0 == i).map_or(self.terms[i], |c| c.1);
        // An optional term joins only as the next move, never in the tail.
        let force = change.filter(|&(i, t)| self.terms[i].omitted && !t.omitted);
        let mut best = (usize::MAX, 0.);
        let mut prefix = Term::default();
        for i in 0..self.terms.len() {
            let t = term(i);
            if t.omitted {
                continue;
            }
            if force.is_some_and(|(k, _)| k != i) {
                if self.shared.is_empty() {
                    prefix = prefix.then(t);
                }
                continue;
            }
            if self.shared.is_empty() {
                // Swapping past the prefix leaves both survival products
                // unchanged. The suffix cancels from the difference in F.
                let original = prefix.then(t);
                let delta = t.then(prefix).total() - original.total();
                if best.0 == usize::MAX || !t.guarded && delta < best.1 {
                    best = (i, delta);
                }
                prefix = original;
            } else if best.0 == usize::MAX || !t.guarded {
                // A move may change the first buyer of an input.
                let mut sum = Term::default();
                for j in std::iter::once(i).chain((0..self.terms.len()).filter(|&j| j != i)) {
                    let mut item = term(j);
                    if item.omitted {
                        continue;
                    }
                    let mut all = !self.shared[j].is_empty();
                    for &(key, ns) in &self.shared[j] {
                        let bought = |k: usize| {
                            !term(k).omitted && self.shared[k].iter().any(|b| b.0 == key)
                        };
                        if j != i && (bought(i) || (0..j).any(bought)) {
                            item.cost -= ns;
                        } else {
                            all = false;
                        }
                    }
                    if all {
                        item.cost -= self.wait
                    }
                    item.cost = item.cost.max(0.);
                    sum = sum.then(item);
                }
                if best.0 == usize::MAX || sum.total() < best.1 {
                    best = (i, sum.total());
                }
            }
        }
        (best.0, best.1 + prefix.total())
    }

    pub fn base(&self) -> (usize, f64) {
        self.best
    }

    pub fn exposed(&self, ready: bool) -> f64 {
        if ready {
            self.terms[self.best.0].total().min(self.wait)
        } else {
            0.
        }
    }

    pub fn changed(&self, i: usize, t: Term) -> f64 {
        self.rank(Some((i, t))).1
    }
}

#[derive(Clone, Copy)]
pub(super) struct Proof {
    pub step: f64,
    pub p: f64,
    pub reject: f64,
    pub residual: f64,
}

impl Proof {
    // Both continuations cover the same population. The exact samples
    // already describe the miss, so mix decisions back only on the side
    // that skips the proof.
    pub fn without(self, plan: &Finish, i: usize) -> f64 {
        let t = plan.terms[i];
        plan.changed(
            i,
            Term {
                reject: self.reject + (1. - self.p) * t.reject,
                cut: self.reject + (1. - self.p) * t.cut,
                ..t
            },
        )
    }

    pub fn after(self, plan: &Finish, i: usize) -> f64 {
        let t = plan.terms[i];
        // The fallback is sampled only where earlier evidence missed.
        // It cannot bound the rejection of the evidence itself.
        let reject = self.reject;
        let miss = Term {
            cost: (self.residual - t.cpu).max(0.),
            cpu: t.cpu,
            ..t
        };
        let mut q = self.step + (1. - self.p) * plan.changed(i, miss);
        if self.p > reject {
            q += (self.p - reject)
                * plan.changed(
                    i,
                    Term {
                        omitted: true,
                        ..Default::default()
                    },
                );
        }
        q
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn term(cost: f64, reject: f64) -> Term {
        Term {
            cost,
            reject,
            ..Default::default()
        }
    }

    #[test]
    fn a_partial_cut_spares_row_work_even_when_both_pages_survive() {
        let mut terms = [
            Term {
                cpu: 100.,
                cut: 0.25,
                ..term(1., 0.)
            },
            Term {
                cpu: 100.,
                cut: 0.75,
                ..term(1000., 0.)
            },
        ];
        assert_eq!(Finish::new(&terms, &[], 0.).base(), (1, 1126.));
        terms[0].reject = 0.25;
        assert_eq!(Finish::new(&terms, &[], 0.).base(), (0, 926.));
    }

    #[test]
    fn a_miss_preserves_the_sampled_conditional_rate() {
        let terms = [term(100., 0.5), term(1000., 0.99)];
        let proof = Proof {
            step: 55.,
            p: 0.5,
            reject: 0.5,
            residual: 100.,
        };
        assert_eq!(Finish::new(&terms, &[], 0.).base(), (0, 600.));
        assert_eq!(proof.after(&Finish::new(&terms, &[], 0.), 0), 355.);
        assert_eq!(proof.without(&Finish::new(&terms, &[], 0.), 0), 350.);
    }

    #[test]
    fn the_first_of_three_range_tests_buys_the_column_once() {
        let terms = [
            term(10., 0.8),
            term(10., 0.8),
            term(10., 0.8),
            term(1., 0.5),
        ];
        let bills = [
            Bill::from_slice(&[(0, 10.)]),
            Bill::from_slice(&[(0, 10.)]),
            Bill::from_slice(&[(0, 10.)]),
            Bill::from_slice(&[(1, 1.)]),
        ];
        let plan = Finish::new(&terms, &bills, 0.);
        assert_eq!(plan.base(), (3, 6.));
        assert_eq!(
            plan.changed(
                0,
                Term {
                    omitted: true,
                    ..Default::default()
                }
            ),
            6.
        );
    }

    #[test]
    fn the_map_leaves_a_shared_column_unpaid_even_on_acceptance() {
        let terms = [term(10.1, 0.5); 2];
        let bills = [Bill::from_slice(&[(0, 10.)]), Bill::from_slice(&[(0, 10.)])];
        let plan = Finish::new(&terms, &bills, 0.1);
        let proof = Proof {
            step: 0.101,
            p: 0.8,
            reject: 0.5,
            residual: 10.1,
        };
        assert_eq!(plan.base(), (0, 10.1));
        assert!((proof.after(&plan, 0) - 5.151).abs() < 1e-12);
    }

    #[test]
    fn the_exact_continuation_does_not_include_its_competing_offer() {
        let terms = [term(10., 0.7), term(1000., 0.5)];
        let plan = Finish::new(&terms, &[], 0.);
        let proof = Proof {
            step: 1.,
            p: 0.3,
            reject: 0.3,
            residual: 10.,
        };
        assert!((plan.base().1 - 310.).abs() < 1e-12);
        assert!((proof.after(&plan, 0) - 218.).abs() < 1e-12);
    }

    #[test]
    fn joining_a_paid_map_cannot_save_cpu_hidden_by_the_read() {
        let paid = Proof {
            step: 0.,
            p: 0.5,
            reject: 0.5,
            residual: 10.,
        };
        let terms = [term(0.001, 1.), term(10., 0.5)];
        let plan = Finish::new(&terms, &[], 30.);
        let (head, base) = plan.base();
        assert_eq!(head, 0);
        assert!(paid.after(&plan, 1) + plan.exposed(true) > base);
    }

    #[test]
    fn a_guard_earns_its_dependents_rejections() {
        let mut terms = [term(1., 0.), term(1., 1.), term(1000., 0.5)];
        terms[1].guarded = true;
        assert_eq!(Finish::new(&terms, &[], 0.).base(), (0, 2.));
        let terms = [term(0.001, 0.5), term(10., 0.6), term(100., 0.5)];
        assert_eq!(Finish::new(&terms, &[], 0.).base().0, 0);
    }

    #[test]
    fn a_pairwise_cycle_has_a_cheaper_move_to_the_front() {
        let terms = [
            Term {
                cpu: 1.,
                cut: 0.5,
                ..term(100., 0.5)
            },
            Term {
                cpu: 100.,
                cut: 0.9,
                ..term(1., 0.)
            },
            Term {
                cpu: 50.,
                cut: 0.4,
                ..term(1., 0.4)
            },
        ];
        let (head, price) = Finish::new(&terms, &[], 0.).base();
        assert_eq!(head, 2);
        assert!((price - 141.9).abs() < 1e-10);
    }

    #[test]
    fn every_head_move_matches_enumeration_through_five_terms() {
        // Independent enumeration. With two survival channels a single
        // pass promises the best head with a stable tail, not a global sort.
        fn visit(
            order: &mut [usize],
            at: usize,
            terms: &[Term],
            shared: bool,
            best: &mut [f64; 7],
        ) {
            if at < order.len() {
                for j in at..order.len() {
                    order.swap(j, at);
                    visit(order, at + 1, terms, shared, best);
                    order.swap(j, at);
                }
                return;
            }
            let (mut pages, mut rows, mut total, mut paid) = (1., 1., 0., false);
            for &i in order.iter() {
                let t = terms[i];
                let prior = || order.iter().take_while(|&&k| k != i);
                if t.guarded && (0..i).any(|j| !prior().any(|&k| k == j)) {
                    return;
                }
                total += pages * (t.cost - f64::from(shared && paid)) + rows * t.cpu;
                paid = true;
                pages *= 1. - t.reject;
                rows *= 1. - t.cut;
            }
            best[0] = best[0].min(total);
            if order[1..].is_sorted() {
                best[1] = best[1].min(total);
                best[2 + order[0]] = total;
            }
        }
        let mut seed = 73u32;
        let mut draw = || {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            f64::from(seed >> 28)
        };
        for n in 1..=5 {
            let bills = vec![Bill::from_slice(&[(0, 1.)]); n];
            for _ in 0..128 {
                let mut terms = (0..n)
                    .map(|_| {
                        let cut = draw() / 16.;
                        Term {
                            cpu: draw(),
                            cut,
                            guarded: draw() == 0.,
                            ..term(draw() + 1., cut * draw() / 16.)
                        }
                    })
                    .collect::<Vec<_>>();
                // Omit a suffix of optional tests from the continuation.
                // Enumerate leaving them all out and each legal insertion.
                let kept = 1 + draw() as usize % n;
                for t in &mut terms[kept..] {
                    t.omitted = true;
                    t.guarded = false;
                }
                for shared in [false, true] {
                    let mut best = [f64::INFINITY; 7];
                    visit(
                        &mut (0..kept).collect::<Vec<_>>(),
                        0,
                        &terms,
                        shared,
                        &mut best,
                    );
                    let plan = Finish::new(&terms, if shared { &bills } else { &[] }, 0.);
                    let (head, f) = plan.base();
                    assert_eq!(f, best[2 + head]);
                    assert_eq!(f, best[1]);
                    assert!(f >= best[0]);
                    if kept <= 2 {
                        assert_eq!(f, best[0]);
                    }
                    let (mut actual, mut expected) = (f, best[1]);
                    for k in kept..n {
                        let mut bids = [f64::INFINITY; 7];
                        let mut order = (0..kept).chain([k]).collect::<Vec<_>>();
                        visit(&mut order, 0, &terms, shared, &mut bids);
                        let cost = plan.changed(k, Term { omitted: false, ..terms[k] });
                        assert_eq!(cost, bids[2 + k]);
                        expected = expected.min(bids[2 + k]);
                        actual = actual.min(cost);
                    }
                    assert_eq!(actual, expected);
                }
            }
        }
    }
}
