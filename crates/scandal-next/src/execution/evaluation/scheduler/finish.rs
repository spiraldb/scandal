//! Expected remaining work. A fallible test depends on the entire
//! preceding prefix. Contract the tail of that prefix while the work
//! it unlocks ranks ahead of the last guard.
use smallvec::SmallVec;

#[derive(Clone, Copy, Default)]
pub(super) struct Term {
    pub cost: f64,
    pub reject: f64,
    pub guarded: bool,
    pub omitted: bool,
}

impl Term {
    fn before(self, b: Self) -> bool {
        self.reject > 0. && (b.reject == 0. || self.cost * b.reject < b.cost * self.reject)
    }

    fn then(self, next: Self) -> Self {
        Self {
            cost: self.cost + (1. - self.reject) * next.cost,
            reject: self.reject + (1. - self.reject) * next.reject,
            ..self
        }
    }
}

type Order = SmallVec<[usize; 8]>;
pub(super) type Bill = SmallVec<[(usize, f64); 2]>;

/// Price the first use of a physical input in execution order. Keep
/// standalone prices for sorting, even for repeated tests of one column.
pub(super) struct Finish<'a> {
    pub terms: &'a [Term],
    order: Order,
    shared: &'a [Bill],
    wait: f64,
    guarded: bool,
}

impl<'a> Finish<'a> {
    pub fn new(terms: &'a [Term], shared: &'a [Bill], wait: f64) -> Self {
        let guarded = terms.iter().any(|t| t.guarded);
        let mut plan = Self {
            terms,
            order: Order::new(),
            shared,
            wait,
            guarded,
        };
        plan.order = plan.rank(None);
        plan
    }

    fn rank(&self, change: Option<(usize, Term)>) -> Order {
        // A miss moves a single test. Only a precedence constraint
        // can change the order of the others.
        if let Some((i, t)) = change
            && !self.guarded
        {
            let mut order = self.order.clone();
            order.retain(|&mut j| j != i);
            if !t.omitted {
                let pos = order.partition_point(|&j| !t.before(self.terms[j]));
                order.insert(pos, i);
            }
            return order;
        }
        let mut order = Order::new();
        let mut blocks = SmallVec::<[(usize, Term); 8]>::new();
        for (i, &original) in self.terms.iter().enumerate() {
            let mut t = change.filter(|c| c.0 == i).map_or(original, |c| c.1);
            if t.omitted {
                continue;
            }
            if t.guarded {
                let mut start = order.len();
                while let Some(&(pos, guard)) = blocks.last()
                    && t.before(guard)
                {
                    blocks.pop();
                    start = pos;
                    t = guard.then(t);
                }
                blocks.push((start, t));
                order.push(i);
            } else if self.guarded {
                let b = blocks.partition_point(|&(_, a)| !t.before(a));
                let pos = blocks.get(b).map_or(order.len(), |v| v.0);
                for (index, _) in &mut blocks[b..] {
                    *index += 1
                }
                blocks.insert(b, (pos, t));
                order.insert(pos, i);
            } else {
                let pos = order.partition_point(|&j| !t.before(self.terms[j]));
                order.insert(pos, i);
            }
        }
        order
    }

    fn cost(&self, order: &[usize], change: Option<(usize, Term)>) -> f64 {
        let mut paid = rustc_hash::FxHashSet::default();
        let mut sum = Term::default();
        for &i in order {
            let mut t = change.filter(|c| c.0 == i).map_or(self.terms[i], |c| c.1);
            if let Some(inputs) = self.shared.get(i) {
                let mut all = !inputs.is_empty();
                for &(slot, ns) in inputs {
                    if paid.insert(slot) {
                        all = false
                    } else {
                        t.cost -= ns
                    }
                }
                if all {
                    t.cost -= self.wait
                }
                t.cost = t.cost.max(0.);
            }
            sum = sum.then(t);
        }
        sum.cost
    }

    pub fn base(&self) -> (usize, f64) {
        (self.order[0], self.cost(&self.order, None))
    }

    /// The read has a buyer. The only extra wait is what we could
    /// have spent running a ready test before joining it.
    pub fn exposed(&self, ready: bool) -> f64 {
        if ready {
            self.terms[self.order[0]].cost.min(self.wait)
        } else {
            0.
        }
    }

    fn changed(&self, i: usize, t: Term) -> f64 {
        let change = Some((i, t));
        self.cost(&self.rank(change), change)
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
    pub fn miss(self, e: f64) -> f64 {
        ((e - self.reject) / (1. - self.p)).clamp(0., 1.)
    }

    pub fn after(self, plan: &Finish, i: usize) -> f64 {
        let e = plan.terms[i].reject;
        // The fallback is sampled only where earlier evidence missed.
        // It cannot bound the rejection of the evidence itself.
        let reject = self.reject;
        let miss = Term {
            cost: self.residual,
            reject: self.miss(e),
            ..Default::default()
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
    fn a_miss_moves_the_residual_behind_the_next_filter() {
        let terms = [term(100., 0.5), term(1000., 0.99)];
        let proof = Proof {
            step: 55.,
            p: 0.5,
            reject: 0.5,
            residual: 100.,
        };
        assert_eq!(Finish::new(&terms, &[], 0.).base(), (0, 600.));
        assert_eq!(proof.after(&Finish::new(&terms, &[], 0.), 0), 555.5);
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
        assert!((proof.after(&plan, 0) - 308.).abs() < 1e-12);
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
}
