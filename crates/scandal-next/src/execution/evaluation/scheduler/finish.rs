//! An order ends in delivery. Each input is paid at its first use.
use super::*;
use smallvec::SmallVec;

pub(super) type Order = SmallVec<[usize; 8]>;

#[derive(Clone, Default)]
pub(super) struct Test {
    pub inputs: SmallVec<[(usize, f64); 2]>,
    pub wait: f64,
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
        let start = seen.len();
        for &(key, cost) in &t.inputs {
            if !seen.contains(&key) {
                seen.push(key);
                total += pages * cost;
            }
        }
        if seen.len() != start {
            total += pages * t.wait;
        }
        total += rows * t.cpu;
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
