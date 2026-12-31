//! Price the installed inputs and order the next strip decision.
use super::finish::{Cost, Order, Test, advise, best, gain, rank};
use super::*;
use scandal_core::link::Estimate;
use smallvec::SmallVec;

type Piece = (Address, Input<VortexResult<Bytes>, Op>);

/// Scan nanoseconds. Independent inputs share a wait and occupy reader slots.
#[derive(Clone, Copy, Default)]
struct Trip {
    wait: f64,
    delay: f64,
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

    fn add(&mut self, other: Self) {
        self.work += other.work;
        self.wait = self.wait.max(other.wait);
        self.delay = self.delay.max(other.delay);
        self.slots += other.slots;
    }
}

pub(crate) struct Price {
    link: Estimate,
    spans: f64,
    depth: f64,
    cover: f64,
    piece: f64,
    workers: f64,
}

impl Price {
    pub(super) fn new(d: &Scheduler, per_file: usize) -> Self {
        let mut price = Self::of(&d.io, d.workers, d.spans(per_file));
        // Another group can occupy readers, but cannot start a dependent
        // read in this group. Charge the wait left after a worker refill.
        if price.depth.is_finite() && d.streaming() {
            price.cover = d.cover().1 as f64 / price.workers;
        }
        price
    }

    pub(crate) fn of<W>(io: &Reads<W>, workers: usize, open: usize) -> Self {
        let spans = open.max(1) as f64;
        let depth = io.link.depth(0).min(io.link.parallel());
        let workers = spans.min(workers as f64);
        let link = io.link.capacity();
        Self {
            spans,
            depth: if io.link.drain() == 0 {
                f64::INFINITY
            } else {
                depth.max(1) as f64
            },
            link,
            cover: link.cost_ns(io.outstanding() as f64, 0., 0, 0.),
            piece: io.traffic.piece_ns() / workers,
            workers,
        }
    }

    // Allocate the delay over remaining stretches and the service time
    // over parallel readers before combining independent inputs.
    fn components(&self, trip: Trip) -> Cost {
        Cost {
            work: trip.work,
            delay: trip.delay / self.spans,
            // Every fresh slot pays the full startup. A subscriber only
            // waits for its maker and takes no additional slot.
            service: trip.delay * trip.slots as f64 / self.depth,
        }
    }

    fn cost(&self, trip: Trip) -> f64 {
        self.components(trip).total()
    }

    fn wait(&self, age: u64) -> f64 {
        (self.link.latency_ns.saturating_sub(age) as f64 - self.cover).max(0.)
    }

    fn transfer(&self, bytes: f64, slots: usize) -> Trip {
        if slots == 0 {
            return Trip::default();
        }
        Trip {
            slots,
            delay: self.link.latency_ns as f64,
            work: self.link.cost_ns(bytes, 0., 0, self.piece * slots as f64),
            wait: self.wait(0),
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
            wait: self.wait(age),
            delay: self.link.latency_ns.saturating_sub(age) as f64,
            ..Default::default()
        }
    }

    fn inputs<W>(&self, args: &[scope::Arg<W>], now: u64) -> Trip {
        let mut trip = Trip::default();
        for p in args {
            trip.add(self.input(p, now));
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
        let tests = [Test {
            cpu: self.cost(data),
            ..Test::default()
        }];
        let winner = best(maps.filter_map(|(index, spans)| {
            let args = scope.keyed(spans).0;
            if args.is_empty() {
                return None;
            }
            let cost = self.cost(self.inputs(&args, now)) + h.recipe() / self.workers;
            let saving = gain(&tests, &[0], &[], &[], 0, (h, h.opportunities, false), cost);
            Some((saving, (index, args)))
        }));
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
        super::finish::refine(self.cost(coarse), self.cost(step), self.cost(fine))
    }
}

struct Offer {
    k: usize,
    map: Option<(usize, usize)>,
    args: Args,
    key: (ConditionId, usize, Kind),
    rate: (History, u64, bool),
    cost: f64,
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
        let mut price = Price::new(d, self.strips.len());
        // A refill publishes all its stretches together. Companions
        // already chosen in this turn spend the same exposed wait.
        if let Some(out) = &fields {
            price.cover += out.companion_ns;
        }
        let workers = price.workers;
        let now = fields.as_ref().map_or(0, |f| f.at);
        let tests = &program.query.conditions;
        // Attribute shared inputs over their remaining uses in this file.
        // A prefix or an explicit selection promises no subsequent visit.
        let stream = !d.prefix && program.query.rows.is_none();
        let visits = if stream {
            1. + self.unvisited.load(Relaxed) as f64
        } else {
            1.
        };
        state.1.retain(|id| {
            let seen = &mut state.2[id.0 as usize];
            seen.restrict(&state.0);
            !seen.needed(&state.0).is_empty()
        });
        if state.1.is_empty() {
            return Some((0, None));
        }
        let first = state.1[0].0;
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
        let mut owed = Order::new();
        let mut rates = SmallVec::<[History; 8]>::new();
        let needed = |id: ConditionId| state.2[id.0 as usize].needed(&state.0);
        let charge = |columns: &[usize], rows: &RowSet, step: &mut Test| {
            let mut work = Trip::default();
            for &col in columns {
                let column = &self.cols[col];
                let first = page_at(column, bounds.start);
                let last = page_at(column, bounds.end - 1);
                let mut decode = 0.;
                for offset in unopened(&column.2[first..=last]) {
                    let j = first + offset;
                    if !rows.overlaps_range(column.2[j].rows.clone()) {
                        continue;
                    }
                    decode += cpu(Goal::Open(column.0));
                    let guard = self.inputs[col][j].lock();
                    let Some(input) = guard.input.as_ref() else {
                        continue;
                    };
                    for (s, arg) in input.args.iter().enumerate() {
                        let key = Arc::as_ptr(&arg.1) as usize;
                        if step.inputs.iter().any(|v| v.0 == key) {
                            continue;
                        }
                        let mut trip = price.input(arg, now);
                        if s >= input.direct && matches!(column.1.shape(), Shape::Dict { .. }) {
                            trip.work /= visits;
                        }
                        if trip.slots != 0 || trip.delay > 0. {
                            work.add(trip);
                            step.inputs.push((key, price.components(trip)));
                        }
                    }
                }
                if decode > 0. {
                    step.inputs
                        .push((column.2.as_ptr() as usize, Cost::work(decode)));
                }
            }
            work
        };
        let span = &self.strips[i].0;
        for (k, &id) in state.1.iter().enumerate() {
            let test = tests.get(id);
            let rate = book[&Work(Goal::Test(id))].get(test.revision());
            // Until both sides have a price, keep trying the test.
            // A measured zero cut cannot save even an unknown host cost.
            let priced = rate.trials > 0 && (host.is_some() || rate.observed().0 == 0.);
            let advice = test.is_advice() && !self.ranked;
            let (cut, reject) = if advice && priced {
                rate.observed()
            } else {
                rate.rejection()
            };
            let rows = needed(id);
            let mut step = Test {
                cpu: rate.test_ns(rows.len() == span.end - span.start) / workers
                    * rows.len() as f64,
                cut,
                reject,
                guarded: test.must_follow().contains(&first),
                ..Default::default()
            };
            let work = charge(&test.input.columns, rows, &mut step);
            if advice && priced {
                optional.push((k, rate));
            } else if !(test.is_advice() && required && work.slots > 0) {
                owed.push(k);
            }
            rates.push(rate);
            streams.push(work);
            steps.push(step);
        }
        // Tests save input rows. The host charges for the rows they would emit.
        let groups = book[&Work(Goal::Groups)].get(0);
        let mut delivery = Test {
            cpu: (groups.recipe() + host.unwrap_or_default() * groups.output_per_row())
                * state.0.len() as f64
                / workers,
            ..Test::default()
        };
        let columns = (0..self.known.len()).collect::<SmallVec<[usize; 8]>>();
        let output = streams.len();
        streams.push(charge(&columns, &state.0, &mut delivery));
        steps.push(delivery);
        let mut order = rank(&steps, owed);
        advise(&mut steps, &mut order, &mut optional);
        let mut head = order[0];
        let mut offers = Vec::new();
        let maps: SmallVec<[_; 1]> = self.maps(i).collect();
        let mut pages = SmallVec::<[(usize, usize, usize, Trip); 4]>::new();
        for (k, &work) in streams[..output].iter().enumerate() {
            let id = state.1[k];
            let test = tests.get(id);
            if fields.is_none()
                || test.can_fail()
                || (work.slots == 0 && maps.iter().all(|m| m.cold.is_empty()))
            {
                continue;
            }
            let Some(bounds) = needed(id).bounds() else {
                continue;
            };
            for &col in &test.input.columns {
                let column = &self.cols[col];
                let j = page_at(column, bounds.start);
                let slot = self.inputs[col][j].lock();
                let Some(input) = slot.input.as_ref() else {
                    continue;
                };
                let page = if order.contains(&k) {
                    price.inputs(&input.args, now)
                } else {
                    Trip::default()
                };
                // Distinct predicates bid for proofs, but their common
                // page needs a seat only on its first use.
                if page.slots > 0 && !pages.iter().any(|&(_, c, ..)| c == col) {
                    pages.push((k, col, j, page));
                }
                let mut offer = |map: Option<(usize, usize)>, kind, args: &[Piece], count: f64| {
                    let key = (id, col, kind);
                    let history = d.program.rates[&ProofRate(key)].get(rates[k].version);
                    let joined =
                        map.is_some_and(|(j, k)| maps[j].cold[k].buyer.lock().strong_count() != 0);
                    let mut trip = price.inputs(args, now);
                    trip.work +=
                        map.map_or(0., |(j, k)| maps[j].cold[k].initial_cost(history)) / workers;
                    let cost = if joined {
                        (price.components(trip).latency()
                            - price.components(streams[head]).latency())
                        .max(0.)
                    } else {
                        (price.cost(trip) + history.recipe() / workers) / count
                    };
                    let rate = (history, rates[k].opportunities, joined);
                    offers.push(Offer {
                        k,
                        map,
                        args: args.to_vec(),
                        key,
                        rate,
                        cost,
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
                for (j, maps) in maps.iter().enumerate() {
                    for (k, table) in maps.cold.iter().enumerate() {
                        if table.col == col
                            && !table.installed.load(Acquire)
                            && table.applies(test)
                            && state.0.overlaps_range(maps.range.clone())
                        {
                            let count = maps.left.load(Relaxed).max(1);
                            let args = table.args.lock();
                            if !table.installed.load(Acquire) {
                                offer(Some((j, k)), table.kind, &args, visits.min(count as f64));
                            }
                        }
                    }
                }
            }
        }
        let winner = best(offers.iter().enumerate().map(|(i, a)| {
            let paid: Order = a.args.iter().map(|p| Arc::as_ptr(&p.1) as usize).collect();
            (gain(&steps, &order, &[], &paid, a.k, a.rate, a.cost), i)
        }));
        let mut fields = fields;
        let mut ticket = winner.and_then(|w| {
            let a = &offers[w];
            let reserve = || book[&ProofRate(a.key)].reserve(a.rate.0, a.key.0.0 as usize);
            let Some(m) = a.map else { return reserve() };
            let mut owner = maps[m.0].cold[m.1].buyer.lock();
            owner.upgrade().or_else(|| {
                let bought = reserve()?;
                *owner = Arc::downgrade(&bought);
                Some(bought)
            })
        });
        let winner = winner.filter(|_| ticket.is_some());
        let chosen = winner.map(|w| &offers[w]);
        if chosen.is_none() {
            while let Some(&(_, h)) = optional.iter().find(|(k, _)| *k == head) {
                ticket = book[&Work(Goal::Test(state.1[head]))].reserve(h, head);
                if ticket.is_some() {
                    break;
                }
                order.retain(|&mut i| i != head);
                head = order[0];
            }
            if head == state.1.len() {
                for (&id, rate) in state.1.iter().zip(&rates) {
                    book[&Work(Goal::Test(id))].skip(rate.version);
                }
                state.1.clear();
                return Some((head, ticket));
            }
        }
        let trip = chosen.map_or_else(|| streams[head], |a| a.trip);
        if let Some(out) = &mut fields
            && trip.wait > 0.
            && chosen.is_none_or(|a| !a.rate.2)
        {
            let mut room = io::spare(
                d.reads,
                d.io.link.flying(),
                d.io.count.load(Acquire),
                out.wants.len() + out.companions.len() + trip.slots,
            );
            let live = 1. - chosen.map_or(steps[head].reject, |a| a.rate.0.proof(true).1);
            if room > 0 && live > 0. {
                let from = self.position(i);
                // A passive map cannot stop the committed test. On a miss
                // of an active proof the exact test is still outstanding.
                let committed = |k| chosen.map_or(k == head, |a| a.k == k);
                for a in &offers {
                    if a.trip.slots == 0
                        || a.trip.slots > room
                        || a.rate.2
                        || a.map.is_none()
                        || committed(a.k)
                    {
                        continue;
                    }
                    let cost = (a.cost - trip.wait.min(a.trip.wait) / price.spans / a.count)
                        .max(0.)
                        / live;
                    let paid = steps[head].inputs.iter().map(|x| x.0).collect::<Order>();
                    let (tail, keys) = if chosen.is_none() {
                        (&order[1..], paid.as_slice())
                    } else {
                        (order.as_slice(), &[][..])
                    };
                    if gain(&steps, tail, keys, &[], a.k, a.rate, cost) > 0. {
                        out.companions
                            .extend(a.args.iter().cloned().map(|arg| (from, arg)));
                        out.companion_ns += a.trip.work;
                        room -= a.trip.slots;
                    }
                }
                // Projection follows the last test. When independent reads
                // already share a trip, price those pages on the same flight.
                // A skipped test has no claim on a projected input.
                let active = &order[..order.len() - 1];
                if chosen.is_none()
                    && (d.io.link.flying() > 0 || rates[head].trials > 0)
                    && d.streaming()
                    && room > 0
                    && active.iter().all(|&k| rates[k].filter().2 != Some(1.))
                {
                    for (col, column) in self.known.iter().enumerate() {
                        if active
                            .iter()
                            .any(|&k| tests.get(state.1[k]).input.columns.contains(&col))
                        {
                            continue;
                        }
                        let j = page_at(&self.cols[col], bounds.start);
                        if column[j].get().is_none()
                            && let Some(input) = self.inputs[col][j].lock().input.as_ref()
                        {
                            let page = price.inputs(&input.args, now);
                            if page.slots > 0 {
                                pages.push((output, col, j, page));
                            }
                        }
                    }
                }
                // All companions share the same exposed wait.
                let mut left = trip.wait;
                // Before a transfer lands, leave one share of the first
                // flight for each file that has yet to place a filter.
                let peers = if price.depth.is_finite() {
                    1
                } else {
                    d.groups.len() - self.g
                };
                let mut payload = (left / peers as f64 - trip.work).max(0.);
                let mut survive = live;
                let mut next = 0;
                for (k, col, j, mut page) in pages {
                    if room == 0
                        || chosen.is_none() && tests.get(state.1[head]).input.columns.contains(&col)
                    {
                        continue;
                    }
                    while next < k {
                        if !committed(next) && order.contains(&next) {
                            survive *= 1. - steps[next].reject;
                        }
                        next += 1;
                    }
                    let dict = chosen.filter(|a| a.map.is_none() && a.key.1 == col);
                    if let Some(a) = dict {
                        page.exclude(a.trip);
                    }
                    if page.slots <= room
                        && (k != output || page.work <= payload)
                        && page.rides(survive, left)
                        && let Some(input) = self.inputs[col][j].lock().input.as_ref()
                        // A coarse companion risks its full size even on a hit.
                        && (input.finer.is_none() || page.work < survive * left)
                    {
                        let args = if dict.is_some() {
                            &input.args[..input.direct]
                        } else {
                            &input.args
                        };
                        out.companions
                            .extend(args.iter().cloned().map(|arg| (from, arg)));
                        out.companion_ns += page.work;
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
            .push(Want::Metadata(i, goal, args, ticket.unwrap()));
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
            depth: 100.,
            cover: 0.,
            workers: 1.,
            piece: 0.,
        };
        assert_eq!(price.cost(price.transfer(1e6, 1)), 1_300_000.);
        assert_eq!(price.cost(price.transfer(10e6, 1)), 10_300_000.);
        let map = price.cost(price.transfer(16_000., 1));
        assert_eq!(map, 316_000.);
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
            cover: 10.,
            spans: 1.,
            depth: 1.,
            piece: 0.,
            workers: 1.,
        };
        assert_eq!(price.wait(15), 5.);
        assert_eq!(price.wait(25), 0.);
    }
    #[test]
    fn companions_share_capacity_with_pending_and_queued_work() {
        assert_eq!(io::spare(4, 1, 1, 2), 0);
    }

    #[test]
    fn a_companion_pays_for_one_page_on_one_flight() {
        let page = Trip {
            delay: 30e6,
            work: 5e5,
            wait: 30e6,
            slots: 1,
        };
        assert!(page.rides(0.5, 30e6));
        assert!(page.rides(0.5, 1e6));
    }
}
#[cfg(test)]
mod review {
    use super::*;
    #[test]
    fn review_started_wait() {
        let price = Price {
            link: Estimate::OBJECT_STORE,
            cover: 100_000_000.,
            spans: 10.,
            depth: 10.,
            piece: 0.,
            workers: 1.,
        };
        let mut trip = price.transfer(1., 1);
        let fresh = price.components(trip).latency();
        trip.slots = 0;
        assert_eq!(price.components(trip).latency(), fresh);
    }
    #[test]
    fn review_unrelated_wait() {
        let flight = Test {
            inputs: SmallVec::from_slice(&[(
                1,
                Cost {
                    delay: 30.,
                    ..Default::default()
                },
            )]),
            ..Default::default()
        };
        let other = Test {
            inputs: SmallVec::from_slice(&[(
                42,
                Cost {
                    work: 1.,
                    delay: 30.,
                    service: 30.,
                },
            )]),
            ..Default::default()
        };
        assert_eq!(
            super::super::finish::rest(&[flight, other], &[0, 1], &[], None),
            61.
        );
    }
}
