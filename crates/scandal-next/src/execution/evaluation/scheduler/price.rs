//! Price only the first input of each stream. The already installed
//! recipe gives the sample, including its shared domains.
use super::*;
use super::finish::{Bill, Finish, Proof, Term};
use scandal_next_core::link::{Estimate, Remaining};
use smallvec::SmallVec;

enum Next {
    Values(usize),
    Map(usize, Option<usize>),
}

struct Offer {
    k: usize,
    next: Next,
    proof: Proof,
    key: (ConditionId, usize, Kind),
    history: learn::History,
    joined: bool,
}

// The input stream shares transfer and CPU over its visits. A wave
// that depends on evidence can serve at most the visits it covers.
fn per_visit(work: Remaining, link: Estimate, queued: u64, visits: f64, wave: f64) -> f64 {
    let trips = f64::from(work.bytes > 0.) / wave;
    link.cost_ns((work.bytes + work.later) / visits, trips, queued, work.cpu_ns / visits)
}

impl File {
    pub(super) fn pick(
        &self, d: &Scheduler, i: usize, state: &mut Facts, fields: Option<&mut Fields>,
    ) -> Option<usize> {
        let program = &d.program;
        let book = program.rates.load();
        let link = d.io.link.estimate();
        let queued = d.outstanding();
        let request = d.io.traffic.request_ns() / d.workers as f64;
        let tests = &program.query.conditions;
        // A stream pays one exposed wait across its unvisited stretches.
        // A prefix or an explicit selection promises no subsequent visit.
        let stream = !d.prefix && self.selected.is_none();
        let visits = 1. + if stream { self.unvisited.load(Relaxed) as f64 } else { 0. };
        let first = state.1.iter().map(|c| c.0).min().unwrap();
        let required = state.1.iter().any(|&id| {
            let t = tests.get(id);
            !t.is_advice() && !t.must_follow().contains(&first)
        });
        let bounds = state.0.bounds().unwrap();
        let cpu = |goal| book.recipe(goal) / d.workers as f64;
        let mut terms = SmallVec::<[Term; 8]>::new();
        let mut offers = SmallVec::<[Offer; 4]>::new();
        let mut bills = SmallVec::<[Bill; 8]>::new();
        let mut slots = rustc_hash::FxHashSet::default();
        let mut shared = false;
        for (k, &id) in state.1.iter().enumerate() {
            let test = tests.get(id);
            let goal = Goal::Test(id);
            let guarded = test.must_follow().contains(&first);
            let rows = cpu(goal) * state.0.len() as f64;
            let mut work = Remaining::default();
            let mut owned = Bill::new();
            for &col in &test.input.columns {
                let column = &self.cols[col];
                let j = page_at(column, bounds.start);
                if column.2[j].get().is_some() { continue }
                let n = page_at(column, bounds.end - 1) + 1 - j;
                let decode = cpu(Goal::Open(column.0)) * n as f64;
                if decode > 0. {
                    work.cpu_ns += decode;
                    owned.push((column.2.as_ptr() as usize, decode));
                }
                if let Some(input) = self.inputs[col][j].lock().as_ref() {
                    for (s, (a, slot)) in input.args.iter().enumerate() {
                        let key = Arc::as_ptr(slot) as usize;
                        if slot.get().is_none() && !slot.any_waiter(|_| true) && !owned.iter().any(|v| v.0 == key) {
                            let count = if s < input.direct { n } else { 1 };
                            let bytes = f64::from(a.span.len) * count as f64;
                            work.bytes += bytes;
                            let share = if s < input.direct {
                                work.later += bytes * (visits - 1.);
                                bytes
                            } else {
                                bytes / visits
                            };
                            let setup = if s < input.direct { request * count as f64 } else { request / visits };
                            work.cpu_ns += setup;
                            owned.push((key, link.cost_ns(share, 0., 0, setup)));
                        }
                    }
                }
            }
            // A hypothetical miss belongs in Proof::after. Once it lands,
            // exact samples already describe the surviving rows. Applying
            // the old forecast again can zero both rates on a cold miss.
            let (cut, reject) = book.rejection(goal);
            let hint = test.is_advice() && required && work.bytes > 0.;
            work.cpu_ns = (work.cpu_ns + rows) * visits;
            let exact = per_visit(work, link, queued, visits, visits);
            let term = Term { cost: (exact - rows).max(0.), cpu: rows, cut, guarded, reject, omitted: hint };
            if !hint {
                for &(key, _) in &owned { shared |= !slots.insert(key) }
            }
            bills.push(owned);
            terms.push(term);
            if fields.is_none() || test.can_fail() || work.bytes == 0. {
                continue;
            }
            for &col in &test.input.columns {
                let column = &self.cols[col];
                let j = page_at(column, bounds.start);
                let slot = self.inputs[col][j].lock();
                let Some(input) = slot.as_ref() else { continue };
                let mut offer = |next, kind, args: &[(Address, Input<VortexResult<Bytes>, Op>)], left: usize, joined: bool| {
                    let key = (id, col, kind);
                    let version = test.generation();
                    let history = d.learning[&key].get(version);
                    let (p, reject) = history.rates();
                    let mut step = Remaining::default();
                    let mut bought = 0.;
                    let mut handling = 0.;
                    if !joined {
                        step.cpu_ns = history.cpu / d.workers as f64;
                        for (addr, cell) in args {
                            if cell.get().is_some() || cell.any_waiter(|_| true) { continue }
                            let bytes = f64::from(addr.span.len);
                            step.bytes += bytes;
                            step.cpu_ns += request;
                            if input.args.iter().any(|(_, s)| Arc::ptr_eq(s, cell)) {
                                bought += bytes;
                                handling += request;
                            }
                        }
                    }
                    let count = 1. + if stream { left as f64 } else { 0. };
                    if matches!(next, Next::Map(_, Some(_))) {
                        for (addr, cell) in &input.args {
                            if cell.get().is_some() || cell.any_waiter(|_| true)
                                || args.iter().any(|(_, s)| Arc::ptr_eq(s, cell)) { continue }
                            let bytes = f64::from(addr.span.len);
                            step.bytes += bytes;
                            step.cpu_ns += request;
                            bought += bytes;
                            handling += request;
                        }
                    }
                    // Overlap buys the first page even on a hit.
                    let (left, wave) = if step.bytes > 0. {
                        (d.after_wave(link), visits.min(count))
                    } else {
                        (queued, visits)
                    };
                    let mut rest = work.after(bought);
                    rest.cpu_ns = (rest.cpu_ns - handling).max(0.);
                    let proof = Proof {
                        step: step.cost(link, queued) / count,
                        p, reject,
                        residual: per_visit(rest, link, left, visits, wave),
                    };
                    offers.push(Offer { k, next, proof, key, history, joined });
                };
                if test.decided_by() == Some(&program.query.columns[col].path)
                    && !test.is_advice() && !program.query.columns[col].dtype.is_struct()
                    && let Some(entries) = input.entries(d)
                {
                    offer(Next::Values(j), Kind::Dictionary, entries, 0, false);
                }
                for (index, table) in self.cold.iter().enumerate() {
                    if table.col != col || table.installed.load(Acquire)
                        || table.kind == Kind::Membership && test.membership().is_none()
                        || !state.0.overlaps_range(table.range.clone())
                    {
                        continue;
                    }
                    let joined = table.buyer.get().is_some();
                    let left = table.left.load(Relaxed);
                    offer(Next::Map(index, None), table.kind, &table.args, left, joined);
                    if !hint && !joined && left > 0 && input.finer.is_none() && !d.prefix
                        && d.reads > 1 && self.selected.is_none()
                    {
                        offer(Next::Map(index, Some(j)), table.kind, &table.args, left, false);
                    }
                }
            }
        }
        let wait = link.cost_ns(0., 1., queued, 0.) / visits;
        let plan = Finish::new(&terms, if shared { &bills } else { &[] }, wait);
        let (head, best) = choose(&plan, &bills, &offers, &book, &d.learning);
        let Some(index) = best else { return Some(head) };
        let Offer { next, key, joined, history, .. } = offers.swap_remove(index);
        let buy = Purchase { id: key.0, version: history.version };
        let fields = fields.unwrap();
        let trial = match next {
            Next::Values(j) => {
                let slot = self.inputs[key.1][j].lock();
                let Some(input) = slot.as_ref() else {
                    d.learning[&key].withdraw(buy);
                    return Some(head);
                };
                let args = input.args[input.direct..].to_vec();
                fields.push(Want::Values(i, args));
                Trial::Entries(buy)
            }
            Next::Map(index, overlap) => {
                let table = &self.cold[index];
                if !joined && table.buyer.set(buy).is_err() {
                    d.learning[&key].withdraw(buy);
                }
                fields.push(Want::Proof(i, index));
                if let Some(j) = overlap {
                    fields.push(Want::Page(table.col, j, false));
                }
                Trial::Map(index)
            }
        };
        *self.strip(i).trial.lock() = Some(trial);
        None
    }
}

fn choose(
    plan: &Finish, bills: &[Bill], offers: &[Offer], book: &Book,
    learning: &FxHashMap<(ConditionId, usize, Kind), Learn>,
) -> (usize, Option<usize>) {
    let (head, base) = plan.base();
    let mut best = None;
    let mut price = base;
    for (index, o) in offers.iter().enumerate() {
        let step = o.proof.step + plan.exposed(o.joined && bills[head].is_empty());
        if step > price { continue }
        let cost = |p: Proof| if plan.terms[o.k].omitted {
            step + (1. - p.reject) * base
        } else {
            let without = if p.p == 0. { base } else { p.without(plan, o.k) };
            base + (Proof { step, ..p }.after(plan, o.k) - without)
        };
        let q = cost(o.proof);
        let risk = (cost(Proof { p: 0., reject: 0., ..o.proof }) - base).max(0.);
        // Rank funded probes at the midpoint between a miss and rejection.
        let bid = if q < base {
            q
        } else if risk == 0. || !o.joined && o.history.probe(book.batches(Goal::Test(o.key.0)), base - step, risk) {
            cost(Proof { p: 0.5, reject: 0.5, ..o.proof })
        } else {
            continue;
        };
        if bid < price || (risk == 0. && bid == price && best.is_none()) {
            best = Some(index);
            price = bid;
        }
    }
    (head, best.filter(|&i| {
        let o = &offers[i];
        o.joined || learning[&o.key].reserve(o.history)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_streams_and_a_map_share_the_same_horizon() {
        let link = Estimate { latency_ns: 30_000_000, bytes_per_s: 1_000_000_000 };
        let stream = |bytes| Remaining { bytes, later: bytes * 99., ..Default::default() };
        let a = stream(1e6);
        let cost = |w: Remaining| per_visit(w, link, 0, 100., 100.);
        let terms = [
            Term { cost: cost(a), reject: 0.5, ..Default::default() },
            Term { cost: cost(stream(10e6)), reject: 0.99, ..Default::default() },
        ];
        let plan = Finish::new(&terms, &[], 300_000.);
        assert_eq!(plan.base(), (0, 6_450_000.));
        // A page-local index exposes an entire additional trip on a miss.
        assert_eq!(per_visit(a, link, 0, 100., 1.), 31_000_000.);
        for (bought, expected) in [(0., 3_525_160.), (1e6, 3_380_160.)] {
            let map = Remaining { bytes: 16_000. + bought, ..Default::default() };
            let proof = Proof {
                step: cost(map), p: 0.5, reject: 0.5, residual: cost(a.after(bought)),
            };
            assert!((proof.after(&plan, 0) - expected).abs() < 1e-6);
        }
    }

    #[test]
    fn a_free_miss_cannot_lock_the_map_out() {
        let id = ConditionId(0);
        let key = (id, 0, Kind::ColumnZones);
        let mut learning = FxHashMap::default();
        learning.insert(key, Learn::default());
        let terms = [Term { cost: 10., ..Default::default() }];
        let plan = Finish::new(&terms, &[], 0.);
        let h = &learning[&key];
        for _ in 0..3 {
            let offer = Offer {
                k: 0, next: Next::Map(0, None), key, history: h.get(0), joined: false,
                proof: Proof { p: 0., reject: 0., step: 0., residual: 10. },
            };
            assert_eq!(choose(&plan, &[], &[offer], &Book::default(), &learning).1, Some(0));
            h.observe(Purchase { id, version: 0 }, 0., 0., 0, 0);
        }
    }
}
