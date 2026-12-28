//! Price an optional step by avoided work. Order the surviving exact tests
//! by their cost per expected cut, paying common inputs once.
use super::*;
use smallvec::SmallVec;

// On a hit a proof can save the exact test. An accepted row still needs
// inputs used by another test. A rejection can save those inputs too.
#[derive(Clone, Copy, Default)]
pub(super) struct Saving {
    pub fixed: f64,
    pub rows: f64,
}

impl Saving {
    pub fn net(
        self, best: Option<f64>, cost: f64, (pages, rows): (f64, f64),
        trial: Option<(History, u64)>,
    ) -> Option<(f64, bool)> {
        let mut gain = self.fixed * pages + self.rows * rows - cost;
        let probe = gain <= 0. && cost > 0.;
        if probe {
            let (history, age) = trial?;
            let full = self.fixed + self.rows;
            gain = history.probe(age, full - cost, cost)? * full - cost;
        }
        ((gain > 0. || cost == 0. && gain == 0.) && best.is_none_or(|b| gain > b))
            .then_some((gain, probe))
    }
}

#[derive(Clone, Default)]
pub(super) struct Test {
    pub inputs: SmallVec<[(usize, f64); 2]>,
    pub wait: f64,
    pub cpu: f64,
    pub reject: f64,
    pub cut: f64,
    pub guarded: bool,
    pub omitted: bool,
}

impl Test {
    pub fn cost(&self) -> f64 {
        self.cpu + self.wait + self.inputs.iter().map(|v| v.1).sum::<f64>()
    }

    pub fn common(&self, other: &Self) -> f64 {
        let mut shared = 0.;
        let mut all = true;
        for &(id, cost) in &self.inputs {
            if other.inputs.iter().any(|v| v.0 == id) { shared += cost } else { all = false }
        }
        if all { shared += self.wait.min(other.wait) }
        shared
    }

    pub fn shares(&self, other: &Self) -> bool {
        self.inputs.iter().any(|a| other.inputs.iter().any(|b| a.0 == b.0))
    }

    pub fn include(&mut self, other: &Self) {
        for &pair in &other.inputs {
            if !self.inputs.iter().any(|v| v.0 == pair.0) {
                self.inputs.push(pair);
            }
        }
        self.wait = self.wait.max(other.wait);
        self.cpu += (1. - self.cut) * other.cpu;
        self.reject += (1. - self.reject) * other.reject;
        self.cut += (1. - self.cut) * other.cut;
    }

    // Fixed work disappears with the page. Evaluation disappears per row.
    // Use the same mix for every candidate so the order is transitive.
    pub fn first(tests: &[Self]) -> Option<usize> {
        let mut groups = SmallVec::<[(usize, Test); 8]>::new();
        for (k, test) in tests.iter().enumerate().filter(|(_, t)| !t.omitted) {
            let mut group = test.clone();
            let mut head = k;
            for j in (0..groups.len()).rev() {
                if group.shares(&groups[j].1) || test.guarded && j == 0 {
                    let (id, mut before) = groups.remove(j);
                    // Compare what each member alone adds. Identical
                    // inputs leave only CPU, a partial overlap leaves I/O.
                    let (a, b) = (&tests[head], &tests[id]);
                    let extra = |x: &Test, y| (x.cost() - x.common(y)).max(0.);
                    if !a.guarded && extra(a, b) * b.cut < extra(b, a) * a.cut {
                        group.include(&before);
                    } else {
                        before.include(&group);
                        group = before;
                        head = id;
                    }
                }
            }
            groups.push((head, group));
        }
        let mut mix = Saving::default();
        for (_, g) in &groups {
            mix.fixed += g.cost() - g.cpu;
            mix.rows += g.cpu;
        }
        // When no test can clear a page, its transfer is unavoidable.
        let fixed = groups.iter().any(|(_, g)| g.reject > 0.);
        let score = |t: &Test| {
            let cut = t.reject * mix.fixed + t.cut * mix.rows;
            let cost = if fixed { t.cost() } else { t.cpu };
            if cut > 0. { cost / cut } else { f64::INFINITY }
        };
        groups.iter().filter(|(_, g)| !g.guarded)
            .min_by(|a, b| score(&a.1).total_cmp(&score(&b.1)).then(a.0.cmp(&b.0)))
            .map(|g| g.0).or_else(|| tests.iter().position(|t| !t.omitted))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test(id: usize, fixed: f64, cpu: f64, reject: f64, cut: f64) -> Test {
        Test {
            inputs: SmallVec::from_slice(&[(id, fixed)]),
            cpu, reject, cut, ..Test::default()
        }
    }

    #[test]
    fn a_partial_cut_spares_row_work_even_when_both_pages_survive() {
        let mut steps = [
            test(0, 1., 100., 0., 0.25),
            test(1, 1000., 100., 0., 0.75),
        ];
        assert_eq!(Test::first(&steps), Some(1));
        steps[0].reject = 0.25;
        assert_eq!(Test::first(&steps), Some(0));
    }

    #[test]
    fn a_miss_preserves_the_sampled_conditional_rate() {
        // The exact step costs 100 where it runs. Its observed rejection
        // on misses cannot also be credited to the proof.
        let exact = test(0, 100., 0., 0.5, 0.5);
        let target = Saving { fixed: exact.cost(), rows: 0. };
        assert_eq!(target.net(None, 55., (0.5, 0.5), None), None);
    }

    #[test]
    fn the_first_of_three_range_tests_buys_the_column_once() {
        let mut steps = vec![test(0, 10., 0., 0.8, 0.8); 3];
        steps.push(test(1, 1., 0., 0.5, 0.5));
        assert_eq!(Test::first(&steps), Some(3));
        steps[0].omitted = true;
        assert_eq!(Test::first(&steps), Some(3));
        steps[3].inputs[0].1 = 6.;
        assert_eq!(Test::first(&steps), Some(1));
    }

    #[test]
    fn the_map_leaves_a_shared_column_unpaid_even_on_acceptance() {
        let exact = test(0, 10.1, 0., 0.5, 0.5);
        let common = exact.common(&exact);
        let saving = Saving { fixed: exact.cost() - common, rows: common };
        let gain = saving.net(None, 0.101, (0.8, 0.5), None).unwrap().0;
        assert!((exact.cost() - gain - 5.151).abs() < 1e-12);
    }

    #[test]
    fn the_exact_continuation_does_not_include_its_competing_offer() {
        let exact = test(0, 10., 0., 0.7, 0.7);
        let tail = test(1, 1000., 0., 0.5, 0.5);
        assert_eq!(Test::first(&[exact.clone(), tail]), Some(0));
        let saving = Saving { fixed: exact.cost(), rows: 0. };
        assert_eq!(saving.net(None, 1., (0.3, 0.3), None), Some((2., false)));
    }

    #[test]
    fn joining_a_paid_map_cannot_save_cpu_hidden_by_the_read() {
        let steps = [test(0, 0., 0.001, 1., 1.), test(1, 10., 0., 0.5, 0.5)];
        assert_eq!(Test::first(&steps), Some(0));
        let saving = Saving { fixed: steps[1].cost(), rows: 0. };
        assert!(saving.net(None, 30., (0.5, 0.5), None).is_none());
    }

    #[test]
    fn a_shared_read_leaves_only_evaluation_to_order() {
        let mut steps = [
            test(0, 1000., 1., 0., 0.01),
            test(0, 1000., 5., 0., 0.99),
        ];
        assert_eq!(Test::first(&steps), Some(1));
        steps[1].inputs.push((1, 500.));
        assert_eq!(Test::first(&steps), Some(0));
        steps[1].inputs.pop();
        steps[1].guarded = true;
        assert_eq!(Test::first(&steps), Some(0));
    }

    #[test]
    fn a_guard_earns_its_dependents_rejections() {
        let mut steps = [
            test(0, 1., 0., 0., 0.),
            test(1, 1., 0., 1., 1.),
            test(2, 1000., 0., 0.5, 0.5),
        ];
        steps[1].guarded = true;
        assert_eq!(Test::first(&steps), Some(0));
        let free = [
            test(0, 0.001, 0., 0.5, 0.5),
            test(1, 10., 0., 0.6, 0.6),
            test(2, 100., 0., 0.5, 0.5),
        ];
        assert_eq!(Test::first(&free), Some(0));
    }

    #[test]
    fn a_pairwise_cycle_has_a_cheaper_move_to_the_front() {
        let steps = [
            test(0, 100., 1., 0.5, 0.5),
            test(1, 1., 100., 0., 0.9),
            test(2, 1., 50., 0.4, 0.4),
        ];
        assert_eq!(Test::first(&steps), Some(2));
    }

    #[test]
    fn every_head_move_matches_enumeration_through_five_terms() {
        // Independent exhaustive oracle for the ratio rule. A shared
        // input is one step, with survival the product of its tests.
        fn visit(order: &mut [usize], at: usize, groups: &[(f64, f64)], best: &mut [f64]) {
            if at < order.len() {
                for j in at..order.len() {
                    order.swap(j, at);
                    visit(order, at + 1, groups, best);
                    order.swap(j, at);
                }
                return;
            }
            let mut cost = 0.;
            for &k in order.iter().rev() {
                cost = groups[k].0 + cost * groups[k].1;
            }
            best[order[0]] = best[order[0]].min(cost);
        }
        let mut seed = 73u32;
        let mut draw = || {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            f64::from(seed >> 28)
        };
        for n in 1..=5 {
            for _ in 0..128 {
                let mut steps = Vec::new();
                let mut groups = Vec::new();
                for i in 0..n {
                    let price = draw() + 1.;
                    let mut survive = 1.;
                    for _ in 0..=draw() as usize % 3 {
                        let cut = draw() / 16.;
                        survive *= 1. - cut;
                        steps.push(test(i, price, 0., cut, cut));
                    }
                    groups.push((price, survive));
                }
                let mut best = vec![f64::INFINITY; n];
                visit(&mut (0..n).collect::<Vec<_>>(), 0, &groups, &mut best);
                let head = steps[Test::first(&steps).unwrap()].inputs[0].0;
                assert!(best.iter().all(|&b| best[head] <= b));
            }
        }
    }
}
