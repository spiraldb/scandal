//! Price only the first input of each stream. The already installed
//! recipe gives the sample, including its shared domains.
use super::finish::{Bill, Finish, Proof, Term};
use super::*;
use scandal_next_core::link::{Estimate, Remaining};
use smallvec::SmallVec;

type Piece = (Address, Input<VortexResult<Bytes>, Op>);

fn unpaid((_, slot): &Piece) -> bool {
    slot.get().is_none() && !slot.any_waiter(|_| true)
}

pub(super) struct Price {
    link: Estimate,
    queued: u64,
    piece: f64,
    workers: f64,
}

impl Price {
    pub(super) fn new(d: &Scheduler) -> Self {
        let workers = d.workers as f64;
        Self {
            link: d.io.link.estimate(),
            queued: d.outstanding(),
            piece: d.io.traffic.piece_ns() / workers,
            workers,
        }
    }

    // All CPU is in scan ns. Only the remainder after one transfer
    // wave can hide the wait for inputs selected by the proof.
    fn offer(
        &self,
        step: Remaining,
        rest: Remaining,
        visits: f64,
        count: f64,
        rates: (f64, f64),
    ) -> Proof {
        let (left, wave) = if step.bytes > 0. {
            (
                Scheduler::after_wave(self.queued, self.link),
                visits.min(count),
            )
        } else {
            (self.queued, visits)
        };
        Proof {
            step: step.cost(self.link, self.queued) / count,
            residual: per_visit(rest, self.link, left, visits, wave),
            p: rates.0,
            reject: rates.1,
        }
    }

    pub(super) fn wave(&self, args: &[Piece]) -> f64 {
        self.inputs(args.iter().filter(|a| unpaid(a)).map(|a| a.0.span.len))
            .cost(self.link, self.queued)
    }

    fn inputs(&self, sizes: impl Iterator<Item = u32>) -> Remaining {
        let mut work = Remaining::default();
        for size in sizes {
            work.bytes += f64::from(size);
            work.cpu_ns += self.piece;
        }
        work
    }
}

// Price the same union whichever side is shorter to walk. At unit
// width the bitmap itself is the coverage. Count rising edges in words.
fn coverage(span: &Range<u64>, live: &RowSet, width: u64) -> (u64, u64) {
    let n = span.end - span.start;
    if live.is_bitmap() {
        if width == 1
            && let Some(bits) = live.bounds().and_then(|r| live.slice_to_mask(r))
            && let vortex_mask::AllOr::Some(bits) = bits.bit_buffer()
        {
            let mut previous = 0;
            let mut runs = 0;
            for word in bits.chunks().iter_padded() {
                runs += u64::from((word & !((word << 1) | previous)).count_ones());
                previous = word >> 63;
            }
            return (live.len(), runs);
        }
        if n.div_ceil(width) < live.len() {
            let (mut covered, mut runs, mut last) = (0, 0, false);
            let mut start = span.start;
            while start < span.end {
                let end = start.saturating_add(width).min(span.end);
                let hit = live.overlaps_range(start..end);
                if hit {
                    covered += end - start;
                    runs += u64::from(!last);
                }
                last = hit;
                start = end;
            }
            return (covered, runs);
        }
    }
    let (mut through, mut covered, mut runs) = (0, 0, 0u64);
    live.visit_runs(|run| {
        let first = (run.start - span.start) / width * width;
        if through == 0 || first > through { runs += 1 }
        let end = (run.end - span.start).div_ceil(width).saturating_mul(width).min(n);
        covered += end.saturating_sub(first.max(through));
        through = end;
    });
    (covered, runs)
}

impl Inputs {
    // Here the selection is already known. Predict the fine continuation
    // by the covered runs of pages. Adjacent pages take one request.
    pub(super) fn refinement_pays(
        &self,
        d: &Scheduler,
        key: usize,
        span: &Range<u64>,
        live: &RowSet,
        index: impl Iterator<Item = u32>,
    ) -> bool {
        let price = Price::new(d);
        let book = d.program.rates.load();
        let width = book.width(key).unwrap_or(1);
        let n = span.end - span.start;
        let (covered, runs) = coverage(span, live, width);
        let coarse = price.inputs(self.args[..self.direct].iter().filter(|a| unpaid(a)).map(|a| a.0.span.len));
        let mut step = price.inputs(index);
        step.cpu_ns += book.at(Goal::Field(key), 0).recipe() / price.workers;
        let fine = Remaining {
            bytes: coarse.bytes * covered as f64 / n as f64,
            cpu_ns: coarse.cpu_ns * runs as f64,
            ..Default::default()
        };
        let proof = price.offer(step, fine, 1., 1., (0., 0.));
        proof.step + proof.residual < coarse.cost(price.link, price.queued)
    }
}

struct Offer {
    k: usize,
    map: Option<usize>,
    args: Args,
    key: (ConditionId, usize, Kind),
    history: learn::History,
    joined: bool,
    proof: Proof,
    count: f64,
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
        let price = Price::new(d);
        let Price {
            link,
            queued,
            piece: request,
            workers,
        } = price;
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
        let first = state.1.iter().map(|c| c.0).min().unwrap();
        let required = state.1.iter().any(|&id| {
            let t = tests.get(id);
            !t.is_advice() && !t.must_follow().contains(&first)
        });
        let bounds = state.0.bounds().unwrap();
        let cpu = |goal| book.at(goal, 0).recipe() / workers;
        let mut terms = SmallVec::<[Term; 8]>::new();
        let mut streams = SmallVec::<[(usize, Remaining); 8]>::new();
        let mut bills = SmallVec::<[Bill; 8]>::new();
        let mut slots = SmallVec::<[usize; 24]>::new();
        let mut shared = false;
        // A worker can be descheduled between polls. Use the cheaper
        // measured batches, just as for the scan's own handoff.
        let host = book.at(Goal::Host, 0).filter().0;
        let mut optional = SmallVec::<[(usize, crate::ledger::Filter); 4]>::new();
        // A handoff has the same inputs and shared bill as any other
        // continuation. Charge both sides of the handoff per survivor.
        let mut charge = |columns: &[usize], mut term: Term, defer: bool| {
            let mut work = Remaining::default();
            let mut owned = Bill::new();
            for &col in columns {
                let column = &self.cols[col];
                let j = page_at(column, bounds.start);
                if column.2[j].get().is_some() {
                    continue;
                }
                let n = page_at(column, bounds.end - 1) + 1 - j;
                let decode = cpu(Goal::Open(column.0)) * n as f64;
                if decode > 0. {
                    work.cpu_ns += decode;
                    owned.push((column.2.as_ptr() as usize, decode));
                }
                if let Some(input) = self.inputs[col][j].lock().as_ref() {
                    for (s, piece @ (a, slot)) in input.args.iter().enumerate() {
                        let key = Arc::as_ptr(slot) as usize;
                        if unpaid(piece) && !owned.iter().any(|v| v.0 == key) {
                            let local =
                                s < input.direct || !matches!(column.1.shape(), Shape::Dict { .. });
                            let count = if local { n } else { 1 };
                            let bytes = f64::from(a.span.len) * count as f64;
                            work.bytes += bytes;
                            let share = if local {
                                work.later += bytes * (visits - 1.);
                                bytes
                            } else {
                                bytes / visits
                            };
                            let setup = if local {
                                request * count as f64
                            } else {
                                request / visits
                            };
                            work.cpu_ns += setup;
                            owned.push((key, link.cost_ns(share, 0., 0, setup)));
                        }
                    }
                }
            }
            work.cpu_ns = (work.cpu_ns + term.cpu) * visits;
            let exact = per_visit(work, link, queued, visits, visits);
            term.cost = (exact - term.cpu).max(0.);
            for &(key, _) in &owned {
                shared |= slots.contains(&key);
                slots.push(key);
            }
            bills.push(owned);
            term.omitted |= defer && work.bytes > 0.;
            terms.push(term);
            work
        };
        for (k, &id) in state.1.iter().enumerate() {
            let test = tests.get(id);
            let rate = book.at(Goal::Test(id), test.generation());
            // Until both sides have a price, keep trying the test.
            // A measured zero cut cannot save even an unknown host cost.
            let priced = rate.history.trials > 0 && (host.is_some() || rate.observed().0 == 0.);
            let omitted = test.is_advice() && !self.ranked && priced;
            let (cut, reject) = if omitted {
                optional.push((k, rate));
                rate.observed()
            } else {
                rate.rejection()
            };
            let work = charge(&test.input.columns, Term {
                cpu: rate.recipe() / workers * state.0.len() as f64,
                cut,
                reject,
                guarded: test.must_follow().contains(&first),
                omitted,
                ..Default::default()
            }, test.is_advice() && required);
            if fields.is_some() && !test.can_fail() && (work.bytes > 0. || !self.cold.is_empty()) {
                streams.push((k, work));
            }
        }
        if !optional.is_empty() {
            let columns = (0..self.known.len()).collect::<SmallVec<[usize; 8]>>();
            charge(&columns, Term {
                guarded: true,
                cpu: (cpu(Goal::Groups) + host.unwrap_or_default() / workers) * state.0.len() as f64,
                ..Default::default()
            }, false);
        }
        let wait = link.cost_ns(0., 1., queued, 0.) / visits;
        let plan = Finish::new(&terms, if shared { &bills } else { &[] }, wait);
        let (mut head, mut best) = plan.base();
        let mut probe = None;
        let mut paying = SmallVec::<[usize; 4]>::new();
        for (k, rate) in optional {
            let t = terms[k];
            // A profitable test can still be cheaper after a required cut.
            // Commit only the first move and price the survivors again.
            let quote = |cut, reject| plan.rank(Some((k, Term { cut, reject, omitted: false, ..t })));
            let (first, expected) = quote(t.cut, t.reject);
            if expected < plan.base().1 { paying.push(k); }
            if first != k {
                if expected < best {
                    (head, best, probe) = (first, expected, None);
                }
                continue;
            }
            let trial = expected >= plan.base().1;
            if trial && rate.history.buyers != 0 {
                continue;
            }
            if let Some(q) = rate.history.bid(
                plan.base().1, t.total(), rate.opportunities, false, expected, |p| quote(p, p).1,
            ) && q <= best {
                (head, best) = (k, q);
                probe = trial.then_some(rate.history);
            }
        }
        // Two tests can each pay for themselves against delivery. Price
        // their common continuation too, so the cheaper cut can go first.
        if !required && paying.len() > 1 {
            let mut together = terms.clone();
            for k in paying { together[k].omitted = false; }
            let both = Finish::new(&together, if shared { &bills } else { &[] }, wait).base();
            if both.1 < best {
                (head, best, probe) = (both.0, both.1, None);
            }
        }
        let mut offers = Vec::new();
        let mut winner = None;
        let mut pages = SmallVec::<[_; 4]>::new();
        for (k, work) in streams {
            let id = state.1[k];
            let test = tests.get(id);
            for &col in &test.input.columns {
                let column = &self.cols[col];
                let j = page_at(column, bounds.start);
                let slot = self.inputs[col][j].lock();
                let Some(input) = slot.as_ref() else { continue };
                if work.bytes > 0. && input.finer.is_none() && !terms[k].omitted {
                    let page = price.inputs(input.args.iter().filter(|a| unpaid(a)).map(|a| a.0.span.len));
                    pages.push((k, col, j, link.cost_ns(page.bytes, 0., 0, page.cpu_ns)));
                }
                let mut offer = |map: Option<usize>, kind, args: &[Piece], count: f64| {
                    let key = (id, col, kind);
                    let history = d.learning[&key].get(test.generation());
                    let joined = map.is_some_and(|m| self.cold[m].buyer.get().is_some());
                    let mut step = Remaining::default();
                    let mut rest = work;
                    if !joined {
                        step = price.inputs(args.iter().filter(|a| unpaid(a)).map(|a| a.0.span.len));
                        step.cpu_ns += history.cpu / workers;
                        if map.is_none() {
                            rest = rest.after(step.bytes);
                            rest.cpu_ns -= step.cpu_ns - history.cpu / workers;
                        }
                    }
                    if work.bytes == 0. && step.bytes > 0. { return }
                    let proof = price.offer(step, rest, visits, count, history.rates());
                    let ready = joined && bills[head].is_empty();
                    let age = book.at(Goal::Test(id), history.version).opportunities;
                    if let Some(q) = proof.bid(&plan, k, history, age, ready, joined)
                        && (q < best || q == best && winner.is_none())
                    {
                        best = q;
                        winner = Some(offers.len());
                    }
                    offers.push(Offer { k, map, args: args.to_vec(), key, history, joined, proof, count });
                };
                if program.dictionary_column(id) == Some(col) && let Some(entries) = input.entries(d) {
                    let shared = matches!(column.1.shape(), Shape::Dict { .. });
                    offer(None, Kind::Dictionary, entries, if shared { visits } else { 1. });
                }
                for (index, table) in self.cold.iter().enumerate() {
                    if table.col == col && !table.installed.load(Acquire)
                        && (table.kind != Kind::Membership || test.membership().is_some())
                        && state.0.overlaps_range(table.range.clone())
                    {
                        let left = if stream { table.left.load(Relaxed) } else { 0 };
                        offer(Some(index), table.kind, &table.args, 1. + left as f64);
                    }
                }
            }
        }
        // Pay the exposed trip once. Companions spend bandwidth even
        // when the winner empties the stretch. Only their reads run ahead.
        let mut fields = fields;
        // A shared map prices all its visits at purchase. A subscriber
        // must not spend that same trip again for each page in turn.
        let exact = winner.is_none();
        let start = winner.map_or_else(|| pages.iter().any(|p| p.0 == head),
            |w| offers[w].args.iter().any(unpaid));
        let flying = d.io.link.flying();
        let mut room = d.reads.saturating_sub(flying + usize::from(start));
        if let Some(out) = &mut fields && room > 0 && wait > 0.
            && winner.is_none_or(|w| !offers[w].joined)
        {
            // A fresh read covers a trip. An older one covers only
            // the time still left to its estimated landing.
            let trip = wait * visits;
            let paid = if start || !out.wants.is_empty() || d.io.count.load(Acquire) != 0 {
                trip
            } else if flying != 0 {
                (trip - out.at.saturating_sub(d.io.traffic.started.load(Relaxed)) as f64).max(0.)
            } else { 0. };
            let out = &mut out.wants;
            let mut live = 1. - winner.map_or(terms[head].reject, |w| {
                let h = offers[w].history;
                if h.trials == 0 { 0.5 } else { h.rates().1 }
            });
            for (index, a) in offers.iter().enumerate() {
                if room == 0 || paid == 0. || live <= 0. { break }
                if winner == Some(index) || a.joined || !a.args.iter().any(unpaid) { continue }
                let cost = (a.proof.step - paid / a.count).max(0.);
                let mut proof = Proof { step: cost / live, ..a.proof };
                // The exact winner has already paid for its first inputs.
                // A proof can still save later pages or the decoding.
                let prepaid = winner.is_none() && a.k == head;
                if prepaid {
                    let first = pages.iter().filter(|p| p.0 == head).map(|p| p.3).sum::<f64>();
                    if first == 0. { continue }
                    let sunk = wait + first / visits;
                    proof.step = sunk + cost;
                    proof.residual = (proof.residual - sunk).max(0.);
                }
                let age = book.at(Goal::Test(a.key.0), a.history.version).opportunities;
                if proof.bid(&plan, a.k, a.history, age, false, false).is_some() {
                    if prepaid {
                        winner = Some(index);
                        for &(_, col, j, _) in pages.iter().filter(|p| p.0 == head) {
                            out.push(Want::Page(col, j, false));
                        }
                    } else {
                        out.push(Want::Evidence(i, None, a.args.clone()));
                    }
                    room -= 1;
                }
            }
            for (k, col, j, wire) in pages {
                if room == 0 || exact && k == head { continue }
                if live * paid / visits > (1. - live) * (wire + (trip - paid) / visits) {
                    out.push(Want::Page(col, j, false));
                    room -= 1;
                }
                live *= 1. - terms[k].reject;
            }
        }
        let mut rows = || {
            // Several stretches can see the same credit before the
            // first result. A lost reservation leaves the original plan.
            if let Some(history) = probe {
                let mut won = false;
                program.rates.rcu(|old| {
                    let mut rates = Book::clone(old);
                    won = rates.reserve(Goal::Test(state.1[head]), history);
                    Arc::new(rates)
                });
                if !won {
                    head = plan.base().0;
                }
            }
            if head == state.1.len() {
                program.rates.rcu(|old| {
                    let mut rates = Book::clone(old);
                    for &id in &state.1 {
                        rates.skip(Goal::Test(id), state.2[id.0 as usize].generation);
                    }
                    Arc::new(rates)
                });
                state.1.clear();
            }
            Some(head)
        };
        let Some(w) = winner else { return rows() };
        let Offer { key, history, joined, map, args, .. } = offers.swap_remove(w);
        let learn = &d.learning[&key];
        if !joined && !learn.reserve(history) { return rows() }
        let buy = Purchase { id: key.0, version: history.version };
        let (goal, trial) = if let Some(index) = map {
            if !joined && self.cold[index].buyer.set(buy).is_err() {
                learn.withdraw(buy);
            }
            (Goal::Map, Trial::Map(index))
        } else {
            (Goal::Entries, Trial::Entries(buy, key.1))
        };
        fields.unwrap().wants.push(Want::Evidence(i, Some(goal), args));
        *self.strip(i).trial.lock() = Some(trial);
        None
    }
}

impl Proof {
    fn bid(
        self,
        plan: &Finish,
        k: usize,
        history: learn::History,
        batches: u64,
        ready: bool,
        joined: bool,
    ) -> Option<f64> {
        let base = plan.base().1;
        let step = self.step + plan.exposed(ready);
        if step > base {
            return None;
        }
        let cost = |p: Proof| {
            if plan.terms[k].omitted {
                step + (1. - p.reject) * base
            } else {
                let without = if p.p == 0. { base } else { p.without(plan, k) };
                base + (Proof { step, ..p }.after(plan, k) - without)
            }
        };
        history.bid(base, step, batches, joined, cost(self), |p| {
            cost(Proof { p, reject: p, ..self })
        })
    }
}

impl learn::History {
    fn bid(self, base: f64, step: f64, opportunities: u64, joined: bool,
        expected: f64, probe: impl Fn(f64) -> f64) -> Option<f64> {
        if expected < base {
            return Some(expected);
        }
        let risk = probe(0.) - base;
        if joined && risk > 0. {
            return None;
        }
        let p = self.probe(opportunities, base - step, risk)?;
        let bid = probe(p);
        (bid < base || risk <= 0.).then_some(bid.min(base))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_coverage_matches_enumeration_across_word_boundaries() {
        let base = u64::MAX - 259;
        for stride in 2..12 {
            let mask = vortex_mask::Mask::from_indices(259, (0..259).filter(|i| i % stride != 1));
            let live = RowSet::from_mask(base, mask).unwrap();
            for width in 1..=260 {
                let mut previous = false;
                let mut expected = (0, 0);
                for start in (0..259u64).step_by(width) {
                    let end = (start + width as u64).min(259);
                    let hit = (start..end).any(|i| live.contains(base + i));
                    if hit {
                        expected.0 += end - start;
                        expected.1 += u64::from(!previous);
                    }
                    previous = hit;
                }
                assert_eq!(coverage(&(base..u64::MAX), &live, width as u64), expected);
            }
        }
    }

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
        for (bought, expected) in [(0., 3_525_160.), (1e6, 3_380_160.)] {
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
    fn even_an_expensive_probe_can_return() {
        let h = Learn::default();
        let buy = Purchase {
            id: ConditionId(0),
            version: 0,
        };
        let terms = [Term {
            cost: 10.,
            ..Default::default()
        }];
        let plan = Finish::new(&terms, &[], 0.);
        let offer = Proof {
            p: 0.,
            reject: 0.,
            step: 9.,
            residual: 10.,
        };
        assert!(h.reserve(h.get(0)));
        h.observe(buy, 0., 0., 0, 0);
        let quote = |n| offer.bid(&plan, 0, h.get(0), n, false, false);
        assert!(quote(1).is_none());
        assert!(quote(1000).is_some());
    }

    #[test]
    fn a_free_miss_cannot_lock_the_map_out() {
        let id = ConditionId(0);
        let h = Learn::default();
        let terms = [Term {
            cost: 10.,
            ..Default::default()
        }];
        let plan = Finish::new(&terms, &[], 0.);
        let offer = Proof {
            p: 0.,
            reject: 0.,
            step: 0.,
            residual: 10.,
        };
        for _ in 0..3 {
            let snapshot = h.get(0);
            assert!(offer.bid(&plan, 0, snapshot, 0, false, false).is_some());
            assert!(h.reserve(snapshot));
            h.observe(Purchase { id, version: 0 }, 0., 0., 0, 0);
        }
    }
}
