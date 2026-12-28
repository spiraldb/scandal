//! Price the installed inputs and order the next strip decision.
use super::finish::{Saving, Test};
use super::*;
use scandal_next_core::link::Estimate;
use smallvec::SmallVec;

type Piece = (Address, Input<VortexResult<Bytes>, Op>);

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

    fn add(&mut self, other: Self, uses: f64) {
        self.work += other.work * uses;
        self.wait = self.wait.max(other.wait);
        self.slots += other.slots;
    }
}

pub(crate) struct Price {
    link: Estimate,
    spans: f64,
    queued: u64,
    piece: f64,
    workers: f64,
}

impl Price {
    pub(super) fn new(d: &Scheduler, per_file: usize) -> Self {
        Self::of(&d.io, d.workers, d.spans(per_file))
    }

    pub(crate) fn of<W>(io: &Reads<W>, workers: usize, open: usize) -> Self {
        let spans = open.max(1) as f64;
        let workers = spans.min(workers as f64);
        Self {
            spans,
            link: io.link.estimate(),
            queued: io.outstanding(),
            piece: io.traffic.piece_ns() / workers,
            workers,
        }
    }

    // A fresh transfer pays one shared startup. A subscriber pays only
    // the time left on its maker. Keep the exposed wait for companions.
    fn latency(&self, trip: Trip) -> f64 {
        (if trip.slots == 0 { trip.wait } else { self.link.latency_ns as f64 }) / self.spans
    }

    fn cost(&self, trip: Trip) -> f64 {
        trip.work + self.latency(trip)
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

    pub(crate) fn alternatives<W>(
        &self,
        scope: &scope::Scope<W>,
        data: &[scope::Arg<W>],
        maps: impl Iterator<Item = (usize, Vec<Address>)>,
        rate: &Ledger,
    ) -> Option<(Arc<Purchase>, scope::Args<W>)> {
        let now = (scope.clock)();
        let data = self.inputs(data, now);
        let h = rate.get(0);
        let target = Saving { fixed: self.cost(data), rows: 0. };
        let (mut best, mut winner) = (None, None);
        for (index, spans) in maps {
            let args = scope.keyed(spans).0;
            if args.is_empty() { continue }
            let cost = self.cost(self.inputs(&args, now)) + h.recipe() / self.workers;
            if let Some((gain, _)) = target.net(best, cost, h.rates(), Some((h, h.opportunities))) {
                best = Some(gain);
                winner = Some((index, args));
            }
        }
        if let Some((index, args)) = winner
            && let Some(buy) = rate.reserve(h, index)
        {
            return Some((buy, args));
        }
        rate.skip(0);
        None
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

impl Price {
    // Price the predicted union in runs of pages. An in-flight index
    // still exposes its remaining wait before the payload can start.
    pub(crate) fn refine<W>(
        &self,
        args: &[scope::Arg<W>],
        index: &[scope::Arg<W>],
        span: Range<u64>,
        live: &RowSet,
        (width, cpu): (u64, f64),
        now: u64,
    ) -> bool {
        let n = span.end - span.start;
        let (covered, runs) = coverage(&span, live, width);
        let coarse = self.inputs(args, now);
        // Only transfer scales with coverage. Pay setup per resulting run.
        let wire = coarse.work - self.piece * coarse.slots as f64;
        let mut step = self.inputs(index, now);
        step.work += cpu / self.workers;
        let mut fine = self.transfer(0., runs as usize);
        fine.work += wire.max(0.) * covered as f64 / n as f64;
        let target = Saving { fixed: self.cost(coarse) - self.cost(fine), rows: 0. };
        target.net(None, self.cost(step), (1., 1.), None).is_some()
    }
}

struct Offer {
    k: usize,
    map: Option<usize>,
    args: Args,
    key: (ConditionId, usize, Kind),
    history: History,
    joined: bool,
    target: Saving,
    cost: f64,
    age: u64,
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
    ) -> Option<(usize, Ticket)> {
        let program = &d.program;
        let book = &program.rates;
        let price = Price::new(d, self.strips.len());
        let workers = price.workers;
        let now = fields.as_ref().map_or(0, |f| f.at);
        let tests = &program.query.conditions;
        // Attribute shared inputs over their remaining uses in this file.
        // A prefix or an explicit selection promises no subsequent visit.
        let stream = !d.prefix && self.selected.is_none();
        let visits = if stream { 1. + self.unvisited.load(Relaxed) as f64 } else { 1. };
        let first = state.1.iter().map(|c| c.0).min().unwrap();
        let required = state.1.iter().any(|&id| {
            let t = tests.get(id);
            !t.is_advice() && !t.must_follow().contains(&first)
        });
        let bounds = state.0.bounds().unwrap();
        let cpu = |goal| book[&Work(goal)].get(0).recipe() / workers;
        let mut steps = SmallVec::<[Test; 8]>::new();
        let mut streams = SmallVec::<[Trip; 8]>::new();
        let host = book[&Work(Goal::Host)].get(0).filter().0;
        let mut optional = SmallVec::<[(usize, History); 4]>::new();
        let charge = |columns: &[usize], step: &mut Test| {
            let mut work = Trip { work: step.cpu * visits, ..Trip::default() };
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
                        if step.inputs.iter().any(|v| v.0 == key) {
                            continue;
                        }
                        let entry =
                            s >= input.direct && matches!(column.1.shape(), Shape::Dict { .. });
                        let trip = price.input(arg, now);
                        if trip.slots != 0 || trip.wait > 0. {
                            work.add(trip, if entry { 1. } else { visits });
                            if trip.slots > 0 {
                                step.inputs.push((key, if entry { trip.work / visits } else { trip.work }));
                            }
                        }
                    }
                }
                if decode > 0. {
                    work.work += decode * visits;
                    step.inputs.push((column.2.as_ptr() as usize, decode));
                }
            }
            step.wait = price.latency(work);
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
            let mut step = Test {
                cpu: rate.recipe() / workers * state.0.len() as f64,
                cut,
                reject,
                guarded: test.must_follow().contains(&first),
                omitted,
                ..Default::default()
            };
            let work = charge(&test.input.columns, &mut step);
            step.omitted |= test.is_advice() && required && work.slots > 0;
            streams.push(work);
            steps.push(step);
        }
        let mut probes = SmallVec::<[(usize, History); 4]>::new();
        if !optional.is_empty() {
            let mut delivery = Test {
                cpu: (cpu(Goal::Groups) + host.unwrap_or_default() / workers) * state.0.len() as f64,
                ..Default::default()
            };
            let columns = (0..self.known.len()).collect::<SmallVec<[usize; 8]>>();
            charge(&columns, &mut delivery);
            for (k, h) in optional {
                let t = &mut steps[k];
                let shared = t.common(&delivery);
                let target = Saving { fixed: delivery.cost() - delivery.cpu - shared, rows: delivery.cpu };
                if let Some((_, trial)) = target.net(None, t.cost() - shared, (t.reject, t.cut), Some((h, h.opportunities))) {
                    t.omitted = false;
                    if trial {
                        probes.push((k, h));
                    }
                }
            }
        }
        let mut head = Test::first(&steps).unwrap_or(steps.len());
        let (mut best, mut winner) = (None, None);
        let mut offers = Vec::new();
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
                let page = if input.finer.is_none() && !steps[k].omitted {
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
                    let joined = map.is_some_and(|m| self.cold[m].buyer.lock().strong_count() != 0);
                    let mut trip = price.inputs(args, now);
                    trip.work += map.map_or(0., |m| self.cold[m].initial_cost(history)) / workers;
                    if work.slots == 0 && trip.slots > 0 {
                        return;
                    }
                    let exact = &steps[k];
                    // Only entries also used by the exact test are prepaid on a miss.
                    let paid = if map.is_none() {
                        let mut codes = page;
                        codes.exclude(trip);
                        let live = if history.trials == 0 { 0.5 } else { 1. - history.rates().1 };
                        let together = trip.slots + codes.slots <= d.reads && codes.rides(live, trip.wait);
                        (if together { price.cost(trip) } else { trip.work }) / count
                    } else { 0. };
                    let shared = steps.iter().enumerate()
                        .filter(|(j, t)| *j != k && !t.omitted)
                        .map(|(_, t)| exact.common(t)).fold(0., f64::max);
                    let target = Saving {
                        fixed: (exact.cost() - shared - paid).max(0.),
                        rows: shared,
                    };
                    let cost = if joined {
                        // Joining an existing maker adds only the wait beyond our next input.
                        (price.latency(trip) - steps.get(head).map_or(0., |t| t.wait)).max(0.)
                    } else {
                        (price.cost(trip) + history.recipe() / workers) / count - paid
                    };
                    let age = book[&Work(Goal::Test(id))].get(history.version).opportunities;
                    let rates = if (joined || cost == 0.) && history.trials == 0 { (0.5, 0.5) } else { history.rates() };
                    if let Some((gain, _)) = target.net(best, cost, rates, (!joined).then_some((history, age)))
                    {
                        best = Some(gain);
                        winner = Some(offers.len());
                    }
                    offers.push(Offer {
                        k, map, args: args.to_vec(), key, history, joined,
                        cost, target, age, count, trip,
                    });
                };
                if program.dictionary_column(id) == Some(col)
                    && let Some(entries) = input.entries(d)
                {
                    let shared = matches!(column.1.shape(), Shape::Dict { .. });
                    offer(None, Kind::Dictionary, entries, if shared { visits } else { 1. });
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
        let mut ticket = winner.and_then(|w| {
            let a = &offers[w];
            let reserve = || book[&ProofRate(a.key)].reserve(a.history, a.key.0.0 as usize);
            let Some(m) = a.map else { return reserve() };
            let mut owner = self.cold[m].buyer.lock();
            owner.upgrade().or_else(|| {
                let bought = reserve()?;
                *owner = Arc::downgrade(&bought);
                Some(bought)
            })
        });
        let winner = winner.filter(|_| ticket.is_some());
        let chosen = winner.map(|w| &offers[w]);
        if chosen.is_none() {
            while let Some(&(_, h)) = probes.iter().find(|(k, _)| *k == head) {
                ticket = book[&Work(Goal::Test(state.1[head]))].reserve(h, head);
                if ticket.is_some() { break }
                steps[head].omitted = true;
                head = Test::first(&steps).unwrap_or(steps.len());
            }
            if head == state.1.len() {
                for &id in &state.1 {
                    book[&Work(Goal::Test(id))].skip(state.2[id.0 as usize].generation);
                }
                state.1.clear();
                return Some((head, ticket));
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
            let live = 1. - match chosen {
                Some(a) if a.history.trials == 0 => 0.5,
                Some(a) => a.history.rates().1,
                None => steps[head].reject,
            };
            if room > 0 && live > 0. {
                let from = self.position(i);
                // A passive map cannot stop the committed test. On a miss
                // of an active proof the exact test is still outstanding.
                let committed = |k| chosen.map_or(k == head, |a| a.k == k);
                for a in &offers {
                    if a.trip.slots == 0
                        || a.trip.slots > room
                        || a.joined
                        || a.map.is_none()
                        || steps[a.k].omitted
                        || committed(a.k)
                    {
                        continue;
                    }
                    let cost = (a.cost - price.latency(a.trip) / a.count).max(0.) / live;
                    let mut target = a.target;
                    if chosen.is_none() {
                        target.rows = (target.rows - steps[a.k].common(&steps[head])).max(0.);
                    }
                    if target.net(None, cost, a.history.rates(), Some((a.history, a.age))).is_some() {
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
                        if !committed(next) && !steps[next].omitted {
                            survive *= 1. - steps[next].reject;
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
        let Some(w) = winner else {
            return Some((head, ticket));
        };
        let Offer { map, args, .. } = offers.swap_remove(w);
        let goal = map.map_or(Goal::Entries, Goal::Map);
        fields
            .unwrap()
            .wants
            .push(Want::Evidence(i, goal, args, ticket.unwrap()));
        None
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
        let price = Price {
            link: Estimate::OBJECT_STORE,
            spans: 100.,
            queued: 0,
            workers: 1.,
            piece: 0.,
        };
        assert_eq!(price.cost(price.transfer(1e6, 1)), 1_300_000.);
        assert_eq!(price.cost(price.transfer(10e6, 1)), 10_300_000.);
        let map = price.cost(price.transfer(16_000., 1));
        assert_eq!(map, 316_000.);
        let target = Saving { fixed: 1_300_000., rows: 0. };
        assert_eq!(target.net(None, map, (0.5, 0.5), None), Some((334_000., false)));
    }

    #[test]
    fn even_an_expensive_probe_can_return() {
        let h = Ledger::default();
        let target = Saving { fixed: 10., rows: 0. };
        h.reserve(h.get(0), 0).unwrap().finish(0., 0., 0, Some(0));
        let quote = |n| target.net(None, 9., (0., 0.), Some((h.get(0), n)));
        assert!(quote(1).is_none());
        assert!(quote(1000).is_some());
    }

    #[test]
    fn a_free_miss_cannot_lock_the_map_out() {
        let h = Ledger::default();
        let target = Saving { fixed: 10., rows: 0. };
        for _ in 0..3 {
            let snapshot = h.get(0);
            assert!(target.net(None, 0., snapshot.rates(), Some((snapshot, 0))).is_some());
            h.reserve(snapshot, 0).unwrap().finish(0., 0., 0, Some(0));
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
            spans: 1.,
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
        let tail = Saving { fixed: 900., rows: 0. };
        assert!(tail.net(None, 50. / 0.1, (0.5, 0.5), None).is_none());
    }
}
#[cfg(test)]
mod review {
    use super::*;
    #[test]
    fn review_started_wait() {
        let price=Price{link:Estimate::OBJECT_STORE,queued:100_000_000,spans:10.,piece:0.,workers:1.};
        let mut trip=price.transfer(1.,1);
        let fresh=price.latency(trip);
        trip.slots=0;
        assert_eq!(price.latency(trip),fresh);
    }
    #[test]
    fn review_unrelated_wait() {
        let flight=Test{wait:30., ..Default::default()};
        let other=Test{inputs:SmallVec::from_slice(&[(42,1.)]),wait:30.,..Default::default()};
        assert_eq!(flight.common(&other),0.);
    }
}
