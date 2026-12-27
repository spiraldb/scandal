//! Expected remaining work. A fallible test depends on the entire
//! preceding prefix. Contract the tail of that prefix while the work
//! it unlocks ranks ahead of the last guard.
use smallvec::SmallVec;

#[derive(Clone, Copy, Default)]
pub(super) struct Term {
    pub cost: f64,
    pub reject: f64,
    pub guarded: bool,
}

impl Term {
    fn before(self, b: Self) -> bool {
        self.cost * b.reject < b.cost * self.reject
    }

    fn then(self, next: Self) -> Self {
        Self {
            cost: self.cost + (1. - self.reject) * next.cost,
            reject: self.reject + (1. - self.reject) * next.reject,
            guarded: self.guarded,
        }
    }
}

/// Return the first legal step and F. An optional inspection changes
/// just its own obligation. None means the inspection discharged it.
pub(super) fn finish(terms: &[Term], change: Option<(usize, Option<Term>)>) -> (usize, f64) {
    let mut blocks = SmallVec::<[(usize, Term); 8]>::new();
    for (i, &t) in terms.iter().enumerate() {
        let mut k = i;
        let mut term = match change {
            Some((j, None)) if i == j => continue,
            Some((j, Some(after))) if i == j => after,
            _ => t,
        };
        if term.guarded {
            while let Some(&(prev, guard)) = blocks.last() && term.before(guard) {
                blocks.pop();
                k = prev;
                term = guard.then(term);
            }
            blocks.push((k, term));
        } else {
            let pos = blocks.partition_point(|&(_, b)| !term.before(b));
            blocks.insert(pos, (k, term));
        }
    }
    let first = blocks.first().map_or(0, |b| b.0);
    (first, blocks.into_iter().fold(Term::default(), |a, (_, b)| a.then(b)).cost)
}

#[derive(Clone, Copy)]
pub(super) struct Proof {
    pub step: f64,
    pub p: f64,
    pub reject: f64,
    pub residual: f64,
}

impl Proof {
    pub fn effective(self) -> f64 {
        self.step + (1. - self.p) * self.residual
    }

    pub fn after(self, terms: &[Term], i: usize) -> f64 {
        let e = terms[i].reject;
        let reject = self.reject.min(e);
        let miss = Term {
            cost: self.residual,
            reject: ((e - reject) / (1. - self.p)).clamp(0., 1.),
            guarded: false,
        };
        let mut q = self.step + (1. - self.p) * finish(terms, Some((i, Some(miss)))).1;
        if self.p > reject {
            q += (self.p - reject) * finish(terms, Some((i, None))).1;
        }
        q
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn term(cost: f64, reject: f64) -> Term {
        Term { cost, reject, guarded: false }
    }

    #[test]
    fn a_miss_moves_the_residual_behind_the_next_filter() {
        let terms = [term(100., 0.5), term(1000., 0.99)];
        let proof = Proof { step: 55., p: 0.5, reject: 0.5, residual: 100. };
        assert_eq!(finish(&terms, None), (0, 600.));
        assert_eq!(proof.effective(), 105.);
        assert_eq!(proof.after(&terms, 0), 555.5);
    }

    #[test]
    fn a_guard_earns_its_dependents_rejections() {
        let mut terms = [term(1., 0.), term(1., 1.), term(1000., 0.5)];
        terms[1].guarded = true;
        assert_eq!(finish(&terms, None), (0, 2.));
        let terms = [term(0.001, 0.5), term(10., 0.6), term(100., 0.5)];
        assert_eq!(finish(&terms, None).0, 0);
    }
}
