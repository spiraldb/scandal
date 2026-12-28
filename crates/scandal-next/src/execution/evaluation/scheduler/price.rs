//! Price the installed inputs over their remaining uses.
use super::finish::{Bill, Finish, Proof, Term};
use super::*;
use scandal_next_core::link::Estimate;
use smallvec::SmallVec;

type Piece = (Address, Input<VortexResult<Bytes>, Op>);

fn unpaid<W>((_, slot): &scope::Arg<W>) -> bool {
    slot.get().is_none() && !slot.any_waiter(|_| true)
}

/// Scan nanoseconds. A trip exposes one remaining wait, regardless of
/// the input count. Wire and setup still cost work under cover.
#[derive(Clone, Copy, Default)]
struct Trip {
    wait: f64,
    work: f64,
    slots: usize,
}

impl Trip {
    fn exclude(&mut self, paid: Self) {
        self.work = (self.work - paid.work).max(0.);
        self.slots = self.slots.saturating_sub(paid.slots);
        if self.slots == 0 {
            self.wait = 0.;
        }
    }

    fn rides(self, live: f64, paid: f64) -> bool {
        live * paid.min(self.wait) > (1. - live) * self.work
    }

    fn cost(self, visits: f64) -> f64 {
        (self.work + self.wait) / visits
    }
    fn add(&mut self, other: Self, uses: f64) {
        self.work += other.work * uses;
        self.wait = self.wait.max(other.wait);
        self.slots += other.slots;
    }
}

pub(crate) struct Price {
    link: Estimate,
    queued: u64,
    piece: f64,
    workers: f64,
}

impl Price {
    pub(super) fn new(d: &Scheduler) -> Self {
        Self::of(&d.io, d.workers)
    }

    pub(crate) fn of<W>(io: &Reads<W>, workers: usize) -> Self {
        let workers = workers as f64;
        Self {
            link: io.link.estimate(),
            queued: io.outstanding(),
            piece: io.traffic.piece_ns() / workers,
            workers,
        }
    }

    fn wait(&self, queued: u64, age: u64) -> f64 {
        (self.link.cost_ns(0., 1., queued, 0.) - age as f64).max(0.)
    }

    fn transfer(&self, bytes: f64, slots: usize) -> Trip {
        Trip {
            slots,
            work: self.link.cost_ns(bytes, 0., 0, self.piece * slots as f64),
            wait: if slots == 0 {
                0.
            } else {
                self.wait(self.queued, 0)
            },
        }
    }

    fn input<W>(&self, (addr, slot): &scope::Arg<W>, now: u64) -> Trip {
        if slot.get().is_some() {
            return Trip::default();
        }
        if !slot.any_waiter(|_| true) {
            return self.transfer(addr.span.len.into(), 1);
        }
        let age = slot
            .issued
            .load(Relaxed)
            .checked_sub(1)
            .map_or(0, |t| now.saturating_sub(t));
        Trip {
            wait: self.wait(self.queued, age),
            ..Default::default()
        }
    }

    fn inputs<W>(&self, args: &[scope::Arg<W>], now: u64) -> Trip {
        let mut trip = Trip::default();
        for p in args {
            trip.add(self.input(p, now), 1.);
        }
        trip
    }

    // A single exact alternative is the one-term case of the same offer.
    fn saving(&self, h: History, mut step: Trip, data: Trip, age: u64) -> Option<f64> {
        let base = data.cost(1.);
        step.work += h.recipe() / self.workers;
        let proof = self.offer(step, data, 1., 1., h.rates());
        let after = |p: f64| proof.step + (1. - p) * proof.residual;
        let cost = h.bid(base, proof.step, age, false, after(proof.p), after)?;
        Some(base - cost)
    }

    pub(crate) fn map<W>(
        &self,
        scope: &scope::Scope<W>,
        data: &[scope::Arg<W>],
        maps: impl Iterator<Item = (usize, Vec<Address>)>,
        rate: &Arc<Ledger>,
    ) -> Option<(crate::ledger::Probe, scope::Args<W>)> {
        let now = (scope.clock)();
        let data = self.inputs(data, now);
        let h = rate.get(0);
        let best = maps
            .filter_map(|(index, spans)| {
                let args = scope.keyed(spans).0;
                if args.is_empty() {
                    return None;
                }
                let saved = self.saving(h, self.inputs(&args, now), data, h.opportunities)?;
                Some((saved, index, args))
            })
            .max_by(|a, b| a.0.total_cmp(&b.0));
        if let Some((_, index, args)) = best
            && let Some(buy) = rate.start(h, index)
        {
            return Some((buy, args));
        }
        rate.skip(0);
        None
    }

    fn offer(
        &self,
        step: Trip,
        mut rest: Trip,
        visits: f64,
        count: f64,
        rates: (f64, f64),
    ) -> Proof {
        if step.slots > 0 && rest.slots > 0 {
            rest.wait = self.wait(Scheduler::after_wave(self.queued, self.link), 0) * visits
                / visits.min(count);
        }
        Proof {
            step: step.cost(count),
            residual: rest.cost(visits),
            p: rates.0,
            reject: rates.1,
        }
    }
}

// Price the same union whichever side is shorter to walk. At unit
// width the bitmap itself is the coverage. Count rising edges in words.
fn coverage(span: &Range<u64>, live: &RowSet, width: u64) -> (u64, u64) {
    let n = span.end - span.start;
    if width == 1 {
        return (live.len(), live.run_count());
    }
    if live.is_bitmap() && n.div_ceil(width) < live.len() {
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
    let (mut through, mut covered, mut runs) = (0, 0, 0u64);
    live.visit_runs(|run| {
        let first = (run.start - span.start) / width * width;
        if through == 0 || first > through {
            runs += 1
        }
        let end = (run.end - span.start)
            .div_ceil(width)
            .saturating_mul(width)
            .min(n);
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
        now: u64,
    ) -> bool {
        let price = Price::new(d);
        let book = &d.program.rates;
        let mut step = Trip::default();
        for size in index {
            step.add(price.transfer(size.into(), 1), 1.);
        }
        price.finer(
            &self.args[..self.direct],
            step,
            book[&Work(Goal::Field(key))].get(0),
            span,
            live,
            now,
        )
    }
}

impl Price {
    #[cfg(feature = "gather")]
    pub(crate) fn layout<W>(
        &self,
        at: &crate::decode::Arrived<'_, W>,
        plan: &Arc<ColumnPlan>,
        rows: &RowSet,
        rate: &Ledger,
    ) -> bool {
        let mut spans = vec![];
        if crate::decode::page_inputs(plan, rows, at.scope, &mut spans, &mut vec![], &mut vec![])
            .is_err()
        {
            // No comparable whole representation.
            return true;
        }
        let now = (at.scope.clock)();
        let step = self.inputs(&at.scope.keyed(at.missing.borrow().clone()).0, now);
        self.finer(
            &at.scope.keyed(spans).0,
            step,
            rate.get(0),
            &(0..plan.rows()),
            rows,
            now,
        )
    }

    fn finer<W>(
        &self,
        args: &[scope::Arg<W>],
        mut step: Trip,
        history: History,
        span: &Range<u64>,
        live: &RowSet,
        now: u64,
    ) -> bool {
        let n = span.end - span.start;
        let (covered, runs) = coverage(span, live, history.width.unwrap_or(1));
        let bytes = args
            .iter()
            .filter(|p| unpaid(p))
            .map(|p| f64::from(p.0.span.len))
            .sum::<f64>();
        let coarse = self.inputs(args, now);
        step.work += history.recipe() / self.workers;
        let fine = self.transfer(bytes * covered as f64 / n as f64, runs as usize);
        let proof = self.offer(step, fine, 1., 1., (0., 0.));
        proof.step + proof.residual < coarse.cost(1.)
    }
}

struct Offer {
    k: usize,
    map: Option<usize>,
    args: Args,
    key: (ConditionId, usize, Kind),
    history: History,
    joined: bool,
    proof: Proof,
    count: f64,
    trip: Trip,
}

fn unopened(pages: &[Page]) -> impl Iterator<Item = usize> + '_ {
    (0..pages.len()).filter(|&i| pages[i].get().is_none())
}

impl File {
    pub(in crate::execution::evaluation::scheduler) fn pick(
        &self,
        d: &Scheduler,
        i: usize,
        state: &mut Facts,
        fields: Option<&mut Fields>,
    ) -> Option<usize> {
        let program = &d.program;
        let book = &program.rates;
        let price = Price::new(d);
        let workers = price.workers;
        let now = fields.as_ref().map_or(0, |f| f.at);
        let tests = &program.query.conditions;
        // A stream pays one exposed wait across its unvisited stretches.
        // A prefix or an explicit selection promises no subsequent visit.
        let stream = !d.prefix && self.selected.is_none();
        let visits = if stream {
            1. + self.unvisited.load(Relaxed) as f64
        } else {
            1.
        };
        let first = state.1.iter().map(|c| c.0).min().unwrap();
        let required = state.1.iter().any(|&id| {
            let t = tests.get(id);
            !t.is_advice() && !t.must_follow().contains(&first)
        });
        let bounds = state.0.bounds().unwrap();
        let cpu = |goal| book[&Work(goal)].get(0).recipe() / workers;
        let mut terms = SmallVec::<[Term; 8]>::new();
        let mut streams = SmallVec::<[Trip; 8]>::new();
        let mut bills = SmallVec::<[Bill; 8]>::new();
        let host = book[&Work(Goal::Host)].get(0).filter().0;
        let mut optional = SmallVec::<[(usize, History); 4]>::new();
        // A handoff has the same inputs and shared bill as any other
        // continuation. Charge both sides of the handoff per survivor.
        let mut charge = |columns: &[usize], mut term: Term, defer: bool| {
            let mut work = Trip {
                work: term.cpu * visits,
                ..Default::default()
            };
            let mut owned = Bill::new();
            for &col in columns {
                let column = &self.cols[col];
                let first = page_at(column, bounds.start);
                let last = page_at(column, bounds.end - 1);
                let mut decode = 0.;
                for offset in unopened(&column.2[first..=last]) {
                    let j = first + offset;
                    if !state.0.overlaps_range(column.2[j].rows.clone()) {
                        continue;
                    }
                    decode += cpu(Goal::Open(column.0));
                    let guard = self.inputs[col][j].lock();
                    let Some(input) = guard.as_ref() else {
                        continue;
                    };
                    for (s, arg) in input.args.iter().enumerate() {
                        let key = Arc::as_ptr(&arg.1) as usize;
                        if owned.iter().any(|v| v.0 == key) {
                            continue;
                        }
                        let entry =
                            s >= input.direct && matches!(column.1.shape(), Shape::Dict { .. });
                        let trip = price.input(arg, now);
                        if trip.slots != 0 || trip.wait > 0. {
                            work.add(trip, if entry { 1. } else { visits });
                            owned.push((key, if entry { trip.work / visits } else { trip.work }));
                        }
                    }
                }
                if decode > 0. {
                    work.work += decode * visits;
                    owned.push((column.2.as_ptr() as usize, decode));
                }
            }
            term.cost = (work.cost(visits) - term.cpu).max(0.);
            bills.push(owned);
            term.omitted |= defer && work.slots > 0;
            terms.push(term);
            work
        };
        for (k, &id) in state.1.iter().enumerate() {
            let test = tests.get(id);
            let rate = book[&Work(Goal::Test(id))].get(test.generation());
            state.2[id.0 as usize].generation = rate.version;
            // Until both sides have a price, keep trying the test.
            // A measured zero cut cannot save even an unknown host cost.
            let priced = rate.trials > 0 && (host.is_some() || rate.observed().0 == 0.);
            let omitted = test.is_advice() && !self.ranked && priced;
            let (cut, reject) = if omitted {
                optional.push((k, rate));
                rate.observed()
            } else {
                rate.rejection()
            };
            let work = charge(
                &test.input.columns,
                Term {
                    cpu: rate.recipe() / workers * state.0.len() as f64,
                    cut,
                    reject,
                    guarded: test.must_follow().contains(&first),
                    omitted,
                    ..Default::default()
                },
                test.is_advice() && required,
            );
            streams.push(work);
        }
        if !optional.is_empty() {
            let columns = (0..self.known.len()).collect::<SmallVec<[usize; 8]>>();
            charge(
                &columns,
                Term {
                    guarded: true,
                    cpu: (cpu(Goal::Groups) + host.unwrap_or_default() / workers)
                        * state.0.len() as f64,
                    ..Default::default()
                },
                false,
            );
        }
        let wait = price.wait(price.queued, 0) / visits;
        let plan = Finish::new(&terms, &bills, wait);
        let (mut head, mut best) = plan.base();
        let mut probe = None;
        let mut paying = SmallVec::<[usize; 4]>::new();
        for (k, rate) in optional {
            let t = terms[k];
            // Commit only the first step, including when a required test
            // should precede a profitable advisory cut (sn-moves).
            let quote = |cut, reject| {
                plan.rank(Some((
                    k,
                    Term {
                        cut,
                        reject,
                        omitted: false,
                        ..t
                    },
                )))
            };
            let (first, expected) = quote(t.cut, t.reject);
            if expected < plan.base().1 {
                paying.push(k);
            }
            if first != k {
                if expected < best {
                    (head, best, probe) = (first, expected, None)
                }
                continue;
            }
            let trial = expected >= plan.base().1;
            if trial && rate.buyers != 0 {
                continue;
            }
            if let Some(q) = rate.bid(
                plan.base().1,
                t.total(),
                rate.opportunities,
                false,
                expected,
                |p| quote(p, p).1,
            ) && q <= best
            {
                (head, best) = (k, q);
                probe = trial.then_some(rate);
            }
        }
        // Two tests can each pay for themselves against delivery. Price
        // their common continuation too, so the cheaper cut can go first.
        if !required && paying.len() > 1 {
            let mut together = terms.clone();
            for k in paying {
                together[k].omitted = false;
            }
            let both = Finish::new(&together, &bills, wait).base();
            if both.1 < best {
                (head, best, probe) = (both.0, both.1, None);
            }
        }
        let mut offers = Vec::new();
        let mut winner = None;
        let mut pages = SmallVec::<[(usize, usize, usize, Trip); 4]>::new();
        for (k, &work) in streams.iter().enumerate() {
            let id = state.1[k];
            let test = tests.get(id);
            if fields.is_none() || test.can_fail() || (work.slots == 0 && self.cold.is_empty()) {
                continue;
            }
            for &col in &test.input.columns {
                let column = &self.cols[col];
                let j = page_at(column, bounds.start);
                let slot = self.inputs[col][j].lock();
                let Some(input) = slot.as_ref() else { continue };
                let page = if input.finer.is_none() && !terms[k].omitted {
                    price.inputs(&input.args, now)
                } else {
                    Trip::default()
                };
                // Distinct predicates bid for proofs, but their common
                // page needs a seat only on its first use.
                if page.slots > 0 && !pages.iter().any(|&(_, c, ..)| c == col) {
                    pages.push((k, col, j, page));
                }
                let mut offer = |map: Option<usize>, kind, args: &[Piece], count: f64| {
                    let key = (id, col, kind);
                    let history =
                        d.program.rates[&ProofRate(key)].get(state.2[id.0 as usize].generation);
                    let joined = map.is_some_and(|m| self.cold[m].buyer.get().is_some());
                    let mut trip = price.inputs(args, now);
                    trip.work += map.map_or(0., |m| self.cold[m].initial_cost(history)) / workers;
                    if work.slots == 0 && trip.slots > 0 {
                        return;
                    }
                    let mut rest = work;
                    let mut extra = page;
                    if map.is_none() {
                        rest.exclude(trip);
                        extra.exclude(trip);
                    }
                    let step = if joined {
                        let delay = streams
                            .get(head)
                            .filter(|t| t.wait == 0.)
                            .map_or(0., |_| terms[head].total().min(trip.wait));
                        Trip {
                            wait: delay,
                            ..Default::default()
                        }
                    } else {
                        Trip {
                            work: trip.work + history.recipe() / workers,
                            ..trip
                        }
                    };
                    // Quote a shared proof and its first page together if
                    // they fit. Entries already paid by the proof cost nothing twice.
                    let mut proof = price.offer(
                        step,
                        rest,
                        visits,
                        if joined { 1. } else { count },
                        history.rates(),
                    );
                    if !joined
                        && k == head
                        && count > 1.
                        && extra.slots > 0
                        && step.slots + extra.slots <= d.reads
                    {
                        let live = if history.trials == 0 {
                            0.5
                        } else {
                            1. - proof.reject
                        };
                        if extra.rides(live, trip.wait) {
                            proof.step += extra.work / visits;
                            proof.residual = (rest.work - extra.work).max(0.) / visits;
                        }
                    }
                    let age = book[&Work(Goal::Test(id))]
                        .get(history.version)
                        .opportunities;
                    if let Some(q) = proof.bid(&plan, k, history, age, joined)
                        && (q < best || q == best && winner.is_none())
                    {
                        best = q;
                        winner = Some(offers.len());
                    }
                    offers.push(Offer {
                        k,
                        map,
                        args: args.to_vec(),
                        key,
                        history,
                        joined,
                        proof,
                        count,
                        trip,
                    });
                };
                if program.dictionary_column(id) == Some(col)
                    && let Some(entries) = input.entries(d)
                {
                    let shared = matches!(column.1.shape(), Shape::Dict { .. });
                    offer(
                        None,
                        Kind::Dictionary,
                        entries,
                        if shared { visits } else { 1. },
                    );
                }
                for (index, table) in self.cold.iter().enumerate() {
                    if table.col == col
                        && !table.installed.load(Acquire)
                        && table.applies(test)
                        && state.0.overlaps_range(table.range.clone())
                    {
                        let count = if stream {
                            table.left.load(Relaxed).max(1)
                        } else {
                            1
                        };
                        let args = table.args.lock();
                        if !table.installed.load(Acquire) {
                            offer(Some(index), table.kind, &args, visits.min(count as f64));
                        }
                    }
                }
            }
        }
        let mut fields = fields;
        if let Some(w) = winner {
            let a = &offers[w];
            if !a.joined && !d.program.rates[&ProofRate(a.key)].reserve(a.history) {
                winner = None
            }
        }
        let chosen = winner.map(|w| &offers[w]);
        if chosen.is_none() {
            if let Some(h) = probe
                && !book[&Work(Goal::Test(state.1[head]))].reserve(h)
            {
                head = plan.base().0;
            }
            if head == state.1.len() {
                for &id in &state.1 {
                    book[&Work(Goal::Test(id))].skip(state.2[id.0 as usize].generation);
                }
                state.1.clear();
                return Some(head);
            }
        }
        let trip = chosen.map_or_else(
            || streams.get(head).copied().unwrap_or_default(),
            |a| a.trip,
        );
        if let Some(out) = &mut fields
            && trip.wait > 0.
            && chosen.is_none_or(|a| !a.joined)
        {
            let mut room = io::spare(
                d.reads,
                d.io.link.flying(),
                d.io.count.load(Acquire),
                out.wants.len() + out.companions.len() + trip.slots,
            );
            let live = 1.
                - chosen.map_or(terms[head].reject, |a| {
                    if a.history.trials == 0 {
                        0.5
                    } else {
                        a.proof.reject
                    }
                });
            if room > 0 && live > 0. {
                let from = self.position(i);
                // A passive map cannot stop the committed test. On a miss
                // of an active proof the exact test is still outstanding.
                let mut tail = terms.clone();
                let rest = plan.remaining(&mut tail, head, chosen.map(|a| (a.k, a.proof.residual)));
                for a in &offers {
                    if a.trip.slots == 0
                        || a.trip.slots > room
                        || a.joined
                        || a.map.is_none()
                        || rest.terms[a.k].omitted
                        || chosen.is_some_and(|w| w.k == a.k)
                    {
                        continue;
                    }
                    let age = book[&Work(Goal::Test(a.key.0))]
                        .get(a.history.version)
                        .opportunities;
                    let cost = (a.proof.step - trip.wait.min(a.trip.wait) / a.count) / live;
                    let proof = Proof {
                        step: cost,
                        ..a.proof
                    };
                    if proof.bid(&rest, a.k, a.history, age, false).is_some() {
                        out.companions.push((from, a.args.clone()));
                        room -= a.trip.slots;
                    }
                }
                // Projection follows the last test. When independent reads
                // already share a trip, price those pages on the same flight.
                if chosen.is_none()
                    && (d.io.link.flying() > 0
                        || book[&Work(Goal::Test(state.1[head]))]
                            .get(tests.get(state.1[head]).generation())
                            .trials
                            > 0)
                    && !d.speculative
                    && room > 0
                    && state.1.iter().all(|&id| {
                        let test = tests.get(id);
                        book[&Work(Goal::Test(id))]
                            .get(test.generation())
                            .filter()
                            .2
                            != Some(1.)
                    })
                {
                    for (col, column) in self.known.iter().enumerate() {
                        if state
                            .1
                            .iter()
                            .any(|&id| tests.get(id).input.columns.contains(&col))
                        {
                            continue;
                        }
                        let j = page_at(&self.cols[col], bounds.start);
                        if column[j].get().is_none()
                            && let Some(input) = self.inputs[col][j].lock().as_ref()
                        {
                            let page = price.inputs(&input.args, now);
                            if page.slots > 0 {
                                pages.push((streams.len(), col, j, page));
                            }
                        }
                    }
                }
                // All companions share the same exposed wait.
                let mut left = trip.wait;
                // Leave the same opportunity to the unopened files. A
                // speculative projection must not crowd their tests out.
                // Before a landing even a ready plan still owes its
                // first test. Once reads overlap, count opens already
                // paid for even if planning visits files out of order.
                let peers = if d.io.landed.load(Relaxed) == 0 {
                    d.groups.len() - self.g
                } else {
                    1 + d
                        .groups
                        .len()
                        .saturating_sub(d.records.files.load(Relaxed) as usize)
                } as f64;
                let mut payload = (left / peers - trip.work).max(0.);
                let mut survive = live;
                let mut next = 0;
                for (k, col, j, mut page) in pages {
                    if room == 0
                        || chosen.is_none() && tests.get(state.1[head]).input.columns.contains(&col)
                    {
                        continue;
                    }
                    while next < k {
                        if chosen.is_none_or(|a| a.k != next) && !rest.terms[next].omitted {
                            survive *= 1. - terms[next].reject;
                        }
                        next += 1;
                    }
                    let dict = chosen.filter(|a| a.map.is_none() && a.key.1 == col);
                    if let Some(a) = dict {
                        page.exclude(a.trip);
                    }
                    if page.slots <= room
                        && (k != streams.len() || page.work <= payload)
                        && page.rides(survive, left)
                        && let Some(input) = self.inputs[col][j].lock().as_ref()
                        // A finer address could save every byte but still
                        // needs a trip. Charge the entire coarse read as
                        // possible waste, even on a hit.
                        && (input.finer.is_none() || page.work < survive * left)
                    {
                        let args = if dict.is_some() {
                            &input.args[..input.direct]
                        } else {
                            &input.args
                        };
                        out.companions.push((from, args.to_vec()));
                        left = (left - page.work).max(0.);
                        payload = (payload - page.work).max(0.);
                        room -= page.slots;
                    }
                }
            }
        }
        let Some(w) = winner else { return Some(head) };
        let Offer {
            key,
            history,
            joined,
            map,
            args,
            ..
        } = offers.swap_remove(w);
        let learn = &d.program.rates[&ProofRate(key)];
        let buy = Purchase {
            id: key.0,
            version: history.version,
        };
        let goal = if let Some(index) = map {
            if !joined && self.cold[index].buyer.set(buy).is_err() {
                learn.withdraw(buy);
            }
            Goal::Map(index)
        } else {
            Goal::Entries(buy)
        };
        fields.unwrap().wants.push(Want::Evidence(i, goal, args));
        None
    }
}

impl Proof {
    fn bid(
        self,
        plan: &Finish,
        k: usize,
        history: History,
        batches: u64,
        joined: bool,
    ) -> Option<f64> {
        let base = plan.base().1;
        let step = self.step;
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
            cost(Proof {
                p,
                reject: p,
                ..self
            })
        })
    }
}

impl History {
    fn bid(
        self,
        base: f64,
        step: f64,
        opportunities: u64,
        joined: bool,
        expected: f64,
        probe: impl Fn(f64) -> f64,
    ) -> Option<f64> {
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
        let price = Price {
            link,
            queued: 0,
            workers: 1.,
            piece: 0.,
        };
        let stream = |bytes| price.transfer(bytes * 100., 1);
        let a = stream(1e6);
        let cost = |w: Trip| w.cost(100.);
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
        assert_eq!(price.offer(a, a, 100., 1., (0., 0.)).residual, 31_000_000.);
        for (bought, expected) in [(0., 3_525_160.), (1e6, 3_380_160.)] {
            let proof = price.offer(
                price.transfer(16_000. + bought, 1),
                if bought == 0. {
                    a
                } else {
                    Trip {
                        work: a.work - bought,
                        ..Default::default()
                    }
                },
                100.,
                100.,
                (0.5, 0.5),
            );
            assert!((proof.after(&plan, 0) - expected).abs() < 1e-6);
        }
    }

    #[test]
    fn even_an_expensive_probe_can_return() {
        let h = Ledger::default();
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
        let quote = |n| offer.bid(&plan, 0, h.get(0), n, false);
        assert!(quote(1).is_none());
        assert!(quote(1000).is_some());
    }

    #[test]
    fn a_free_miss_cannot_lock_the_map_out() {
        let id = ConditionId(0);
        let h = Ledger::default();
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
            assert!(offer.bid(&plan, 0, snapshot, 0, false).is_some());
            assert!(h.reserve(snapshot));
            h.observe(Purchase { id, version: 0 }, 0., 0., 0, 0);
        }
    }

    #[test]
    fn a_decoded_prefix_does_not_buy_the_next_page() {
        let pages = [Page::new(0..1), Page::new(1..2)];
        pages[0].land(Mutex::new(None), |_| {});
        assert_eq!(unopened(&pages).collect::<Vec<_>>(), [1]);
    }

    #[test]
    fn a_flight_can_hide_only_its_remaining_wait() {
        let price = Price {
            link: Estimate {
                latency_ns: 30,
                bytes_per_s: 1_000_000_000,
            },
            queued: 10,
            piece: 0.,
            workers: 1.,
        };
        assert_eq!(price.wait(10, 15), 5.);
        assert_eq!(price.wait(10, 25), 0.);
    }
    #[test]
    fn companions_share_capacity_with_pending_and_queued_work() {
        assert_eq!(io::spare(4, 1, 1, 2), 0);
    }

    #[test]
    fn a_companion_pays_for_one_page_on_one_flight() {
        let page = Trip {
            work: 5e5,
            wait: 30e6,
            slots: 1,
        };
        assert!(page.rides(0.5, 30e6));
        assert!(page.rides(0.5, 1e6));
    }

    #[test]
    fn a_passive_map_cannot_save_the_winner() {
        let mut terms = [
            Term {
                cost: 1000.,
                reject: 0.9,
                ..Default::default()
            },
            Term {
                cost: 900.,
                reject: 0.5,
                ..Default::default()
            },
        ];
        let all = terms;
        let plan = Finish::new(&all, &[], 0.).remaining(&mut terms, 0, None);
        let map = Proof {
            step: 50. / 0.1,
            p: 0.5,
            reject: 0.5,
            residual: 900.,
        };
        assert!(map.bid(&plan, 1, History::default(), 0, false).is_none());
    }
}
