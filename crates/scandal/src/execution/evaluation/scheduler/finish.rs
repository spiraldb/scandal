//! An order ends in delivery. Each input is paid at its first use.
use super::*;
use smallvec::SmallVec;

pub(super) type Order = SmallVec<[usize; 8]>;

// Independent inputs share the longest delay, but each fresh read
// occupies its own share of the reader pool. Decode work has neither.
#[derive(Clone, Copy, Default)]
pub(super) struct Cost {
    pub work: f64,
    pub delay: f64,
    pub service: f64,
}

impl Cost {
    pub fn work(work: f64) -> Self {
        Self {
            work,
            ..Default::default()
        }
    }

    pub fn latency(self) -> f64 {
        self.delay.max(self.service)
    }

    pub fn total(self) -> f64 {
        self.work + self.latency()
    }
}

#[derive(Clone, Default)]
pub(super) struct Test {
    pub inputs: SmallVec<[(usize, Cost); 2]>,
    pub cpu: f64,
    pub reject: f64,
    pub cut: f64,
    pub guarded: bool,
}

pub(super) fn rest(tests: &[Test], order: &[usize], paid: &[usize], pass: Option<usize>) -> f64 {
    let (mut total, mut pages, mut rows) = (0., 1., 1.);
    let mut seen = SmallVec::<[usize; 16]>::from_slice(paid);
    for &k in order {
        let t = &tests[k];
        let mut unpaid = Cost::default();
        for &(key, cost) in &t.inputs {
            if !seen.contains(&key) {
                seen.push(key);
                unpaid.work += cost.work;
                unpaid.delay = unpaid.delay.max(cost.delay);
                unpaid.service += cost.service;
            }
        }
        total += pages * unpaid.total() + rows * t.cpu;
        if pass != Some(k) {
            pages *= 1. - t.reject;
            rows *= 1. - t.cut;
        }
    }
    total
}

// With disjoint inputs and one survival rate, exchanging neighbours
// orders the whole strip by cost per cut. Otherwise price each insertion.
pub(super) fn rank(tests: &[Test], mut owed: Order) -> Order {
    let mut keys = Order::new();
    let delivery = tests.len() - 1;
    if owed.iter().all(|&k| {
        let t = &tests[k];
        !t.guarded
            && t.reject == t.cut
            && t.inputs.iter().all(|&(id, _)| {
                let fresh = !keys.contains(&id);
                keys.push(id);
                fresh
            })
    }) {
        let score = |k: usize| rest(tests, &[k], &[], None) / tests[k].cut;
        owed.sort_by(|&i, &j| score(i).total_cmp(&score(j)));
        owed.push(delivery);
        return owed;
    }
    let mut order = Order::from_slice(&[delivery]);
    for k in owed {
        insert(tests, &mut order, k);
    }
    order
}

// Insert before delivery. Fallible tests follow every earlier guard.
pub(super) fn insert(tests: &[Test], order: &mut Order, k: usize) -> f64 {
    let last = order.len() - 1;
    order.insert(last, k);
    let mut best = rest(tests, order, &[], None);
    let mut at = last;
    if !tests[k].guarded {
        for i in (0..last).rev() {
            order.swap(i, i + 1);
            let cost = rest(tests, order, &[], None);
            if cost < best {
                best = cost;
                at = i;
            }
        }
        order[..=at].rotate_left(1);
    }
    best
}

// Keep the existing path on ties, including zero gain over doing nothing.
pub(super) fn best<T>(offers: impl Iterator<Item = (f64, T)>) -> Option<T> {
    let (mut saved, mut choice) = (0., None);
    for (gain, item) in offers {
        if gain > saved {
            saved = gain;
            choice = Some(item);
        }
    }
    choice
}

// The scan cannot finish before the workers drain the total work. An
// extra lane always costs dispatch, but only a new batch costs another
// assembly and host turn. Stop on ties.
pub(super) fn shares(
    lanes: usize,
    work: f64,
    floor: f64,
    dispatch: f64,
    batches: usize,
    batch: f64,
) -> usize {
    (1..lanes)
        .find(|&k| {
            let next = (work / (k + 1) as f64).max(floor);
            let extra = if k >= batches { batch } else { 0. };
            work / k as f64 <= next + dispatch + extra
        })
        .unwrap_or(lanes)
}

pub(super) fn refine(coarse: f64, index: f64, fine: f64) -> bool {
    index + fine < coarse
}

#[cfg(feature = "gather")]
impl price::Price {
    // With the layout known, measure work in rows of the same codec.
    // Buy one traversal once separate visits would pay for it.
    pub(crate) fn keep_leaf(rows: u64, separate: u64) -> bool {
        !refine(rows as f64, 0., separate as f64)
    }
}

impl History {
    // Stretches since the last purchase are opportunities forgone.
    // Express each as the share of a perfect hit left after paying the step.
    // Space probes quadratically in trials, discounted by observed hits.
    // The initial unit of credit buys probe zero.
    pub(crate) fn probe(self, batches: u64, saving: f64, risk: f64) -> Option<f64> {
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

// Leave only probes needing a reservation in the optional list.
pub(super) fn advise(
    steps: &mut [Test],
    order: &mut Order,
    optional: &mut SmallVec<[(usize, History); 4]>,
) {
    optional.retain(|&mut (k, h)| {
        let base = rest(steps, order, &[], None);
        if insert(steps, order, k) >= base {
            order.retain(|&mut i| i != k);
            let t = &mut steps[k];
            let cost = rest(std::slice::from_ref(t), &[0], &[], None);
            if let Some(p) = h.probe(h.opportunities, base - cost, cost) {
                t.cut = p;
                t.reject = p;
                if insert(steps, order, k) < base {
                    return true;
                }
                order.retain(|&mut i| i != k);
            }
        }
        false
    });
}

// Exact rates describe misses. Those branches cancel except for prepaid
// inputs. On a rejection the saving ends at the test if it was owed.
// On acceptance remove only the test, leaving all other users to pay.
pub(super) fn gain(
    tests: &[Test],
    order: &[usize],
    paid: &[usize],
    prepaid: &[usize],
    k: usize,
    (h, age, joined): (History, u64, bool),
    cost: f64,
) -> f64 {
    let at = order.iter().position(|&i| i == k);
    let end = at.map_or(order.len(), |i| i + 1);
    let reject = rest(tests, &order[..end], paid, None);
    let (hit, cut) = h.proof(joined);
    let mut saved = cut * reject;
    let after = if prepaid.is_empty() { paid } else { prepaid };
    if !prepaid.is_empty() {
        saved += (1. - hit) * (rest(tests, order, paid, None) - rest(tests, order, prepaid, None));
    }
    if hit > cut && at.is_some() {
        let tail = order.iter().copied().filter(|&i| i != k).collect::<Order>();
        saved +=
            (hit - cut) * (rest(tests, order, paid, Some(k)) - rest(tests, &tail, after, None));
    }
    if !joined
        && saved <= cost
        && let Some(p) = h.probe(age, reject - cost, cost)
    {
        saved = p * reject;
    }
    saved - cost
}

#[cfg(test)]
#[path = "tests/finish.rs"]
mod tests;
