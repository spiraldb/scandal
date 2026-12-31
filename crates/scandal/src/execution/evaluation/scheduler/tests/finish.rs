use super::*;

// The final predicate is advice. The last step is delivery. A proof
// rejects the page, passes its predicate, or leaves a measured miss.
#[derive(Clone, Copy)]
struct Map {
    k: usize,
    cost: f64,
    hit: f64,
    reject: f64,
}

struct Case {
    steps: Vec<Test>,
    map: Map,
}

#[derive(Clone, Copy)]
struct Path {
    paid: u32,
    pages: f64,
    rows: f64,
    map: bool,
}

const ROOT: Path = Path {
    paid: 0,
    pages: 1.,
    rows: 1.,
    map: true,
};

impl Case {
    fn run(&self, mut p: Path, i: usize) -> (f64, Path) {
        let t = &self.steps[i];
        let mut wait = 0.0_f64;
        let mut service = 0.;
        let mut bill = 0.;
        for &(id, price) in &t.inputs {
            if p.paid & (1 << id) == 0 {
                p.paid |= 1 << id;
                bill += price.work;
                wait = wait.max(price.delay);
                service += price.service;
            }
        }
        bill += wait.max(service);
        let cost = p.pages * bill + p.rows * t.cpu;
        let survival = |x| {
            if p.map && self.map.k == i {
                (self.map.hit - self.map.reject) + (1. - self.map.hit) * (1. - x)
            } else {
                1. - x
            }
        };
        p.pages *= survival(t.reject);
        p.rows *= survival(t.cut);
        p.map &= self.map.k != i;
        (cost, p)
    }

    // Enumerate all legal first actions recursively. A rejection has no
    // continuation. Acceptance and miss may choose different orders.
    fn options(&self, left: usize, p: Path) -> Vec<f64> {
        let end = self.steps.len() - 1;
        let mut costs = vec![f64::INFINITY; end + 2];
        let best = |mask, state| {
            self.options(mask, state)
                .into_iter()
                .fold(f64::INFINITY, f64::min)
        };
        for (i, cost) in costs[..end].iter_mut().enumerate() {
            let bit = 1 << i;
            if left & bit == 0 || self.steps[i].guarded && left & (bit - 1) != 0 {
                continue;
            }
            let (charge, next) = self.run(p, i);
            *cost = charge + best(left ^ bit, next);
        }
        if left & ((1 << (end - 1)) - 1) == 0 {
            costs[end] = self.run(p, end).0;
        }
        if p.map {
            let m = self.map;
            let q = Path { map: false, ..p };
            costs[end + 1] = p.pages * m.cost
                + (m.hit - m.reject) * best(left ^ (1 << m.k), q)
                + (1. - m.hit) * best(left, q);
        }
        costs
    }

    fn choose(&self) -> usize {
        let s = &self.steps;
        let a = s.len() - 2;
        let mut order = rank(s, (0..a).collect());
        let base = rest(s, &order, &[], None);
        if insert(s, &mut order, a) >= base {
            order.retain(|&mut i| i != a);
        }
        let m = self.map;
        let ledger = Ledger::default();
        ledger
            .reserve(ledger.get(0), 0)
            .unwrap()
            .finish(m.hit, m.reject, 0, None);
        let saving = gain(s, &order, &[], &[], m.k, (ledger.get(0), 0, false), m.cost);
        let quote =
            |mut path, pass| {
                let mut sum = 0.;
                for &i in &order {
                    if s[i].guarded {
                        assert!((0..i).all(|j| order.iter().position(|&k| k == j)
                            < order.iter().position(|&k| k == i)));
                    }
                    if pass && i == m.k {
                        continue;
                    }
                    let (charge, after) = self.run(path, i);
                    sum += charge;
                    path = after;
                }
                sum
            };
        let miss = Path { map: false, ..ROOT };
        let after =
            m.cost + (1. - m.hit) * quote(miss, false) + (m.hit - m.reject) * quote(miss, true);
        assert!((quote(ROOT, false) - after - saving).abs() < 1e-8);
        if saving > 0. { s.len() } else { order[0] }
    }
}

#[test]
fn compare_with_all_legal_continuations() {
    let mut seed = 0x82db79a126e3u64;
    let mut draw = |n: usize| {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (seed >> 32) as usize % n
    };
    let mut loss = vec![];
    for _ in 0..4000 {
        let n = 2 + draw(4);
        let wait = draw(40) as f64;
        let service = wait / (1 + draw(3)) as f64;
        let prices: Vec<_> = (0..5)
            .map(|_| Cost {
                work: (1 << draw(10)) as f64,
                delay: wait / 2.,
                service,
            })
            .collect();
        let hit = 1 + draw(7);
        let k = draw(n);
        let map = Map {
            k,
            hit: hit as f64 / 8.,
            reject: draw(hit + 1) as f64 / 8.,
            cost: (1 << draw(10)) as f64,
        };
        let mut steps = Vec::new();
        for i in 0..=n {
            let cut = if i == n { 0 } else { draw(9) };
            let mut t = Test {
                guarded: i != k && i < n - 1 && i > 0 && draw(3) == 0,
                cpu: (1 << draw(9)) as f64,
                cut: cut as f64 / 8.,
                reject: draw(cut + 1) as f64 / 8.,
                ..Test::default()
            };
            let id = draw(5);
            t.inputs.push((id, prices[id]));
            if draw(3) == 0 {
                let other = (id + 1 + draw(4)) % 5;
                t.inputs.push((other, prices[other]));
            }
            steps.push(t);
        }
        let case = Case { steps, map };
        let costs = case.options((1 << n) - 1, ROOT);
        let choice = case.choose();
        assert!(costs[choice].is_finite());
        let best = costs.iter().copied().fold(f64::INFINITY, f64::min);
        loss.push(costs[choice] / best - 1.);
    }
    loss.sort_by(f64::total_cmp);
    eprintln!(
        "regret mean {:.5} p99 {:.5} worst {:.5}",
        loss.iter().sum::<f64>() / loss.len() as f64,
        loss[loss.len() * 99 / 100 - 1],
        loss.last().unwrap()
    );
}

fn first(steps: &[Test]) -> usize {
    let mut all = steps.to_vec();
    all.push(Test::default());
    rank(&all, (0..steps.len()).collect())[0]
}
fn test(id: usize, fixed: f64, cpu: f64, reject: f64, cut: f64) -> Test {
    Test {
        inputs: SmallVec::from_slice(&[(id, Cost::work(fixed))]),
        cpu,
        reject,
        cut,
        ..Test::default()
    }
}

#[test]
fn a_partial_cut_spares_row_work_even_when_both_pages_survive() {
    let mut steps = [test(0, 1., 100., 0., 0.25), test(1, 1000., 100., 0., 0.75)];
    assert_eq!(first(&steps), 1);
    steps[0].reject = 0.25;
    assert_eq!(first(&steps), 0);
}

#[test]
fn the_first_of_three_range_tests_buys_the_column_once() {
    let mut steps = vec![test(0, 10., 0., 0.8, 0.8); 3];
    steps.push(test(1, 1., 0., 0.5, 0.5));
    assert_eq!(first(&steps), 3);
    steps.remove(0);
    assert_eq!(first(&steps), 2);
    steps[2].inputs[0].1.work = 6.;
    assert_eq!(first(&steps), 0);
}

#[test]
fn a_shared_read_leaves_only_evaluation_to_order() {
    let mut steps = [test(0, 1000., 1., 0., 0.01), test(0, 1000., 5., 0., 0.99)];
    assert_eq!(first(&steps), 1);
    steps[1].inputs.push((1, Cost::work(500.)));
    // Cutting rows cannot spare a page until a whole rejection is possible.
    assert_eq!(first(&steps), 1);
    steps[0].reject = 0.01;
    assert_eq!(first(&steps), 0);
    steps[1].inputs.pop();
    steps[1].guarded = true;
    assert_eq!(first(&steps), 0);
}

#[test]
fn a_guard_earns_its_dependents_rejections() {
    let mut steps = [
        test(0, 1., 0., 0., 0.),
        test(1, 1., 0., 1., 1.),
        test(2, 1000., 0., 0.5, 0.5),
    ];
    steps[1].guarded = true;
    assert_eq!(first(&steps), 0);
    let free = [
        test(0, 0.001, 0., 0.5, 0.5),
        test(1, 10., 0., 0.6, 0.6),
        test(2, 100., 0., 0.5, 0.5),
    ];
    assert_eq!(first(&free), 0);
}

#[test]
fn a_pairwise_cycle_has_a_cheaper_move_to_the_front() {
    let steps = [
        test(0, 100., 1., 0.5, 0.5),
        test(1, 1., 100., 0., 0.9),
        test(2, 1., 50., 0.4, 0.4),
    ];
    assert_eq!(first(&steps), 2);
}

#[test]
fn shares_require_a_shorter_scan_even_with_an_idle_seat() {
    // Another lane saves 60 on the piece, but only 30 on the scan.
    assert_eq!(shares(8, 120., 90., 5., 1, 25.), 1);
    assert_eq!(shares(8, 120., 89., 5., 1, 25.), 2);
    // Two host batches are already necessary. A third must pay its way.
    assert_eq!(shares(8, 120., 15., 5., 2, 60.), 2);
    assert_eq!(shares(8, 120., 15., 5., 1, 60.), 1);
}

#[test]
fn partial_sharing_changes_the_first_condition() {
    let mut a = test(0, 10., 150., 0.5, 0.5);
    a.inputs[0].1 = Cost {
        work: 10.,
        delay: 100.,
        service: 100.,
    };
    let mut b = a.clone();
    b.cpu = 10.;
    b.inputs.push((
        1,
        Cost {
            work: 120.,
            ..a.inputs[0].1
        },
    ));
    let steps = [a, b];
    assert_eq!(rest(&steps, &[0, 1], &[], None), 375.);
    assert_eq!(rest(&steps, &[1, 0], &[], None), 415.);
    assert_eq!(first(&steps), 0);
}

#[test]
fn prepayment_leaves_only_the_unpaid_makers_delay() {
    let mut step = test(0, 7., 0., 0., 0.);
    for (key, delay) in [(1, 80.), (2, 30.)] {
        step.inputs.push((
            key,
            Cost {
                delay,
                ..Default::default()
            },
        ));
    }
    let steps = [step];
    assert_eq!(rest(&steps, &[0], &[1], None), 37.);
    assert_eq!(rest(&steps, &[0], &[1, 2], None), 7.);
}
