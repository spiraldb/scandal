//! Price only the first input of each stream. The already installed
//! recipe gives the sample, including its shared domains.
use super::finish::{Bill, Finish, Proof, Term};
use super::*;
use scandal_next_core::link::{Estimate, Remaining};
use smallvec::SmallVec;

enum Next {
    Values(Args),
    Map(usize, Option<usize>),
}

struct Offer {
    k: usize,
    next: Next,
    proof: Proof,
    key: (ConditionId, usize, Kind),
    buy: Purchase,
    joined: bool,
}

// The input stream shares transfer and CPU over its visits. A wave
// that depends on evidence can serve at most the visits it covers.
fn per_visit(work: Remaining, link: Estimate, queued: u64, visits: f64, wave: f64) -> f64 {
    let trips = f64::from(work.bytes > 0.) / wave;
    link.cost_ns(
        (work.bytes + work.later) / visits,
        trips,
        queued,
        work.cpu_ns / visits,
    )
}

impl File {
    pub(super) fn pick(
        &self,
        d: &Scheduler,
        i: usize,
        state: &mut Facts,
        fields: Option<&mut Fields>,
    ) -> Option<usize> {
        let program = &d.program;
        let book = program.rates.load();
        let link = d.io.link.estimate();
        let queued = d.outstanding();
        let tests = &program.query.conditions;
        // A stream pays one exposed wait across its unvisited stretches.
        // A prefix or an explicit selection promises no subsequent visit.
        let stream = !d.prefix && self.selected.is_none();
        let visits = 1.
            + if stream {
                self.unvisited.load(Relaxed) as f64
            } else {
                0.
            };
        let span = &self.strips[i].0;
        let width = (span.end - span.start) as f64;
        let first = state.1.iter().map(|c| c.0).min().unwrap();
        let required = state.1.iter().any(|&id| {
            let t = tests.get(id);
            !t.is_advice() && !t.must_follow().contains(&first)
        });
        let bounds = state.0.bounds().unwrap();
        let cpu = |goal| {
            let (setup, each) = book.recipe(goal).unwrap_or_default();
            setup + each * state.0.len() as f64
        };
        let mut terms = SmallVec::<[Term; 8]>::new();
        let mut offers = vec![];
        let mut bills = SmallVec::<[Bill; 8]>::new();
        let mut slots = rustc_hash::FxHashSet::default();
        let mut shared = false;
        for (k, &id) in state.1.iter().enumerate() {
            let test = tests.get(id);
            let goal = Goal::Test(id);
            let guarded = test.must_follow().contains(&first);
            let mut work = Remaining {
                cpu_ns: cpu(goal),
                ..Default::default()
            };
            let mut owned = Bill::new();
            for &col in &test.input.columns {
                let column = &self.cols[col];
                let j = page_at(column, bounds.start);
                if column.2[j].get().is_some() {
                    continue;
                }
                let n = page_at(column, bounds.end - 1) + 1 - j;
                work.cpu_ns += cpu(Goal::Open(column.0));
                if let Some(input) = self.inputs[col][j].lock().as_ref() {
                    for (s, (a, slot)) in input.args.iter().enumerate() {
                        let key = Arc::as_ptr(slot) as usize;
                        if slot.get().is_none()
                            && !slot.any_waiter(|_| true)
                            && !owned.iter().any(|v| v.0 == key)
                        {
                            let count = if s < input.direct { n } else { 1 };
                            let bytes = f64::from(a.span.len) * count as f64;
                            work.bytes += bytes;
                            let share = if s < input.direct {
                                work.later += bytes * (visits - 1.);
                                bytes
                            } else {
                                bytes / visits
                            };
                            owned.push((key, link.cost_ns(share, 0., 0, 0.)));
                        }
                    }
                }
            }
            let (cut, empty) = book.rejection(goal);
            let hint = test.is_advice() && required && work.bytes > 0.;
            work.cpu_ns *= visits;
            let exact = per_visit(work, link, queued, visits, visits);
            let seen = &state.2[id.0 as usize];
            let reject = seen
                .residual
                .unwrap_or(if work.bytes > 0. { empty } else { cut });
            let term = Term {
                cost: exact,
                guarded,
                reject,
                omitted: hint,
            };
            if !hint {
                for &(key, _) in &owned {
                    shared |= !slots.insert(key)
                }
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
                let mut offer = |next,
                                 kind,
                                 args: &[(Address, Input<VortexResult<Bytes>, Op>)],
                                 left: usize,
                                 joined: bool| {
                    let key = (id, col, kind);
                    let version = test.generation();
                    let history = d.learning[&key].get(version);
                    let p = history.p();
                    let mut step = Remaining::default();
                    let mut bought = 0.;
                    if !joined {
                        step.cpu_ns = history.cpu;
                        for (addr, cell) in args {
                            if cell.get().is_some() || cell.any_waiter(|_| true) {
                                continue;
                            }
                            let bytes = f64::from(addr.span.len);
                            step.bytes += bytes;
                            if input.args.iter().any(|(_, s)| Arc::ptr_eq(s, cell)) {
                                bought += bytes;
                            }
                        }
                    }
                    let count = 1. + if stream { left as f64 } else { 0. };
                    if matches!(next, Next::Map(_, Some(_))) {
                        let extra = (Inputs::unread(&input.args) - bought).max(0.);
                        step.bytes += extra;
                        bought += extra;
                    }
                    // Overlap buys the first page even on a hit.
                    let (left, wave) = if step.bytes > 0. {
                        (d.after_wave(link), visits.min(count))
                    } else {
                        (queued, visits)
                    };
                    let proof = Proof {
                        step: step.cost(link, queued) / count,
                        p,
                        reject: history.reject(),
                        residual: per_visit(work.after(bought), link, left, visits, wave),
                    };
                    let buy = Purchase {
                        id,
                        version,
                        weight: state.0.len() as f64 / width,
                        cost: (proof.step + proof.residual - exact).max(0.),
                        gain: proof.residual,
                        retry: false,
                        miss: proof.miss(reject),
                    };
                    offers.push(Offer {
                        k,
                        next,
                        proof,
                        key,
                        buy,
                        joined,
                    });
                };
                if test.decided_by() == Some(&program.query.columns[col].path)
                    && !test.is_advice()
                    && !program.query.columns[col].dtype.is_struct()
                    && let Some(entries) = input.entries(d)
                {
                    offer(
                        Next::Values(entries.to_vec()),
                        Kind::Dictionary,
                        entries,
                        0,
                        false,
                    );
                }
                for (index, table) in self.cold.iter().enumerate() {
                    if table.col != col
                        || table.installed.load(Acquire)
                        || table.kind == Kind::Membership && test.membership().is_none()
                        || !state.0.overlaps_range(table.range.clone())
                    {
                        continue;
                    }
                    let joined = table.buyer.get().is_some();
                    let left = table.left.load(Relaxed);
                    offer(
                        Next::Map(index, None),
                        table.kind,
                        &table.args,
                        left,
                        joined,
                    );
                    if !hint
                        && !joined
                        && left > 0
                        && input.finer.is_none()
                        && !d.prefix
                        && d.reads > 1
                        && self.selected.is_none()
                    {
                        offer(
                            Next::Map(index, Some(j)),
                            table.kind,
                            &table.args,
                            left,
                            false,
                        );
                    }
                }
            }
        }
        let wait = link.cost_ns(0., 1., queued, 0.) / visits;
        let plan = Finish::new(&terms, if shared { &bills } else { &[] }, wait);
        let (head, best) = choose(&plan, &bills, &mut offers, &mut state.2, &d.learning);
        let Some(index) = best else { return Some(head) };
        let Offer { next, key, buy, .. } = offers.swap_remove(index);
        let fields = fields.unwrap();
        let trial = match next {
            Next::Values(args) => {
                fields.push(Want::Values(i, args));
                Trial::Entries(buy)
            }
            Next::Map(index, overlap) => {
                let table = &self.cold[index];
                if table.buyer.set(buy).is_err() && buy.retry {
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
    plan: &Finish,
    bills: &[Bill],
    offers: &mut [Offer],
    seen: &mut [Seen],
    learning: &FxHashMap<(ConditionId, usize, Kind), Learn>,
) -> (usize, Option<usize>) {
    let (head, base) = plan.base();
    let mut best = None;
    let mut price = base;
    for (index, o) in offers.iter_mut().enumerate() {
        let q = if plan.terms[o.k].omitted {
            o.buy.gain = base;
            o.proof.step + (1. - o.proof.reject) * base
        } else {
            if o.k != head {
                o.buy.gain = base - o.proof.step + o.buy.cost;
            }
            o.proof.after(plan, o.k)
        } + plan.exposed(o.joined && bills[head].is_empty());
        if q < price {
            best = Some(index);
            price = q;
        }
    }

    // At perfect rejection only the step remains. Credit once per
    // stretch, even across repeated picks and alternate placements.
    let winner = best.map(|j| offers[j].key);
    for (index, o) in offers.iter_mut().enumerate() {
        if o.joined || Some(o.key) == winner || o.proof.step >= price {
            continue;
        }
        let (id, col, kind) = o.key;
        let history = &mut seen[id.0 as usize].credited;
        if history.contains(&(col, kind)) {
            continue;
        }
        history.push((col, kind));
        let net = (o.buy.gain - o.buy.cost).min(price - o.proof.step);
        let trial = Purchase {
            gain: net + o.buy.cost,
            ..o.buy
        };
        if learning[&o.key].decline(trial) {
            o.buy.retry = true;
            return (head, Some(index));
        }
    }
    (head, best)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_streams_and_a_map_share_the_same_horizon() {
        let link = Estimate {
            latency_ns: 30_000_000,
            bytes_per_s: 1_000_000_000,
        };
        let stream = |bytes| Remaining {
            bytes,
            later: bytes * 99.,
            ..Default::default()
        };
        let a = stream(1e6);
        let cost = |w: Remaining| per_visit(w, link, 0, 100., 100.);
        let terms = [
            Term {
                cost: cost(a),
                reject: 0.5,
                ..Default::default()
            },
            Term {
                cost: cost(stream(10e6)),
                reject: 0.99,
                ..Default::default()
            },
        ];
        let plan = Finish::new(&terms, &[], 300_000.);
        assert_eq!(plan.base(), (0, 6_450_000.));
        // A page-local index exposes an entire additional trip on a miss.
        assert_eq!(per_visit(a, link, 0, 100., 1.), 31_000_000.);
        for (bought, expected) in [(0., 5_456_660.), (1e6, 5_465_110.)] {
            let map = Remaining {
                bytes: 16_000. + bought,
                ..Default::default()
            };
            let proof = Proof {
                step: cost(map),
                p: 0.5,
                reject: 0.5,
                residual: cost(a.after(bought)),
            };
            assert!((proof.after(&plan, 0) - expected).abs() < 1e-6);
        }
    }

    #[test]
    fn even_an_omitted_or_later_condition_can_return_to_regular_use() {
        for (kind, advice, behind) in [
            (Kind::TreeZones, false, false),
            (Kind::ColumnZones, true, false),
            (Kind::ColumnZones, false, true),
            (Kind::Membership, false, true),
            (Kind::Dictionary, false, false),
        ] {
            let id = ConditionId(0);
            let key = (id, 0, kind);
            let mut learning = FxHashMap::default();
            learning.insert(key, Learn::default());
            let h = &learning[&key];
            let terms = [
                Term {
                    cost: if advice { 0.3 } else { 130. },
                    reject: 0.5,
                    omitted: advice,
                    guarded: false,
                },
                Term {
                    cost: if behind { 40. } else { 100. },
                    reject: f64::from(behind),
                    ..Default::default()
                },
            ];
            let plan = Finish::new(&terms, &[], 30.);
            let buy = Purchase {
                id,
                version: 0,
                weight: 1.,
                cost: 30.016,
                gain: terms[0].cost,
                retry: false,
                miss: 0.,
            };
            for _ in 0..3 {
                h.observe(buy, 0., 0., 0);
            }
            let (mut retries, mut regular) = (0, false);
            for _ in 0..32 {
                let p = h.get(0).p();
                let mut offers = [Offer {
                    k: 0,
                    next: Next::Map(0, None),
                    key,
                    buy,
                    joined: false,
                    proof: Proof {
                        p,
                        reject: p,
                        step: buy.cost,
                        residual: buy.gain,
                    },
                }];
                let mut seen = [Seen::default(), Seen::default()];
                let (_, choice) = choose(&plan, &[], &mut offers, &mut seen, &learning);
                if choice.is_none() {
                    continue;
                }
                let b = offers[0].buy;
                if advice {
                    assert_eq!(b.gain, 100.)
                }
                if !b.retry {
                    regular = true;
                    break;
                }
                retries += 1;
                h.observe(b, 1., 1., 0);
            }
            assert!(
                retries > 0 && regular,
                "{kind:?} advice={advice} behind={behind}"
            );
        }
    }
}
