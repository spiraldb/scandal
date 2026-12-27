//! Price only the first input of each stream. The already installed
//! recipe gives the sample, including its shared domains.
use super::*;
use super::finish::{Bill, Finish, Proof, Term};
use scandal_next_core::link::Remaining;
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

impl File {
    pub(super) fn pick(
        &self, d: &Scheduler, i: usize, state: &Facts, fields: Option<&mut Fields>,
    ) -> Option<usize> {
        let program = &d.program;
        let book = program.rates.load();
        let link = d.link.estimate();
        let queued = d.wants.bytes.load(Relaxed);
        let tests = &program.query.conditions;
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
            let mut work = Remaining { cpu_ns: cpu(goal), ..Default::default() };
            let mut owned = Bill::new();
            for &col in &test.input.columns {
                let column = &self.cols[col];
                let j = page_at(column, bounds.start);
                if column.2[j].get().is_some() { continue }
                let n = page_at(column, bounds.end - 1) + 1 - j;
                work.cpu_ns += cpu(Goal::Open(column.0));
                if let Some(input) = self.inputs[col][j].lock().as_ref() {
                    for (s, (a, slot)) in input.args.iter().enumerate() {
                        let key = Arc::as_ptr(slot) as usize;
                        if slot.get().is_none() && !slot.any_waiter(|_| true) && !owned.iter().any(|v| v.0 == key) {
                            let count = if s < input.direct { n } else { 1 };
                            let bytes = f64::from(a.span.len) * count as f64;
                            work.bytes += bytes;
                            owned.push((key, link.cost_ns(bytes, 0., 0, 0.)));
                        }
                    }
                }
            }
            let (cut, empty) = book.rejection(goal);
            let hint = test.is_advice() && required && work.bytes > 0.;
            let exact = work.cost(link, queued);
            let seen = state.2[id.0 as usize];
            let reject = seen.residual.unwrap_or(if work.bytes > 0. { empty } else { cut });
            let term = Term { cost: exact, guarded, reject, omitted: hint };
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
                    let p = history.p();
                    let mut step = Remaining::default();
                    let mut bought = 0.;
                    if !joined {
                        step.cpu_ns = history.cpu;
                        for (addr, cell) in args {
                            if cell.get().is_some() || cell.any_waiter(|_| true) { continue }
                            let bytes = f64::from(addr.span.len);
                            step.bytes += bytes;
                            if input.args.iter().any(|(_, s)| Arc::ptr_eq(s, cell)) {
                                bought += bytes;
                            }
                        }
                    }
                    let more = if joined || d.prefix || self.selected.is_some() { 0. } else { left as f64 };
                    let count = 1. + more;
                    let pages = page_at(column, bounds.end - 1) + 1 - j;
                    let direct = Inputs::unread(&input.args[..input.direct]) * pages as f64;
                    let now = Remaining { later: direct * more, cpu_ns: work.cpu_ns * count, ..work };
                    if matches!(next, Next::Map(_, Some(_))) {
                        let extra = (Inputs::unread(&input.args) - bought).max(0.);
                        step.bytes += extra;
                        bought += extra;
                    }
                    // Amortize the change in F across remaining visits.
                    // An overlap buys the first page even on a hit.
                    let (fee, gain) = now.replace(link, queued, step, bought);
                    let gain = gain / count;
                    let cost = if hint { step.cost(link, queued) / count } else { (fee / count + gain).max(0.) };
                    let proof = Proof {
                        step: (exact + fee / count).max(0.),
                        p, reject: history.reject(), residual: gain,
                    };
                    let buy = Purchase {
                        id, version, weight: state.0.len() as f64 / width, cost, gain,
                        retry: false, miss: proof.miss(reject),
                    };
                    if !hint {
                        terms[k].cost = terms[k].cost.min(proof.effective());
                    }
                    offers.push(Offer { k, next, proof, key, buy, joined });
                };
                if test.decided_by() == Some(&program.query.columns[col].path)
                    && !test.is_advice() && !program.query.columns[col].dtype.is_struct()
                    && let Some(entries) = input.entries(d)
                {
                    offer(Next::Values(entries.to_vec()), Kind::Dictionary, entries, 0, false);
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
                        && d.reads > 1 && d.workers > 1 && self.selected.is_none()
                    {
                        offer(Next::Map(index, Some(j)), table.kind, &table.args, left, false);
                    }
                }
            }
        }
        let wait = link.cost_ns(0., 1., queued, 0.);
        let plan = Finish::new(&terms, if shared { &bills } else { &[] }, wait);
        let (head, base) = plan.base();
        let mut best = None;
        let mut price = base;
        for (index, o) in offers.iter().enumerate() {
            let hint = terms[o.k].omitted;
            let q = if hint {
                o.buy.cost + (1. - o.proof.reject) * base
            } else {
                o.proof.after(&plan, o.k)
            };
            let q = q + plan.exposed(o.joined && bills[head].is_empty());
            let supplies_head = head == o.k && o.proof.effective() <= terms[head].cost
                && o.buy.cost < o.proof.p * o.buy.gain;
            if q < price || q == price && supplies_head {
                best = Some(index);
                price = q;
            }
        }
        let Some(index) = best.or_else(|| {
            // A decline becomes final when the fallback is about to
            // run. Two placements of one map earn only one credit.
            let mut declined = SmallVec::<[_; 2]>::new();
            offers.iter().rposition(|o| {
                if o.k != head || o.joined || o.buy.gain <= o.buy.cost
                    || declined.contains(&o.key) { return false }
                declined.push(o.key);
                d.learning[&o.key].decline(o.buy)
            })
        }) else { return Some(head) };
        let Offer { next, key, mut buy, .. } = offers.swap_remove(index);
        buy.retry = best.is_none();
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
