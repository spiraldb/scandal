//! The serial reference core, one step at a time: any [`Frontier`] on one thread. No roles, no
//! bank, no limit.
//!
//! A scan is ordered unless [`Stepped::by_rank`] says otherwise: every waiting region is held at
//! once and batches leave in the order of rows. By rank, it claims the waiting regions of the
//! lowest [`Frontier::rank`], ties by first row, holds each until it is cut or closed, and hands
//! batches over as they close.
//!
//! It keeps one entry for each [`Key`] while a scope that holds it has a region below it, and the
//! bytes of a source once while a scope that asked for them does, and the name of a source while
//! a scope that brings it does. It checks the rules on [`Ask`]:
//! a broken rule ends the run with [`Broken`], and nothing is repaired.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;
use std::panic::{catch_unwind,AssertUnwindSafe};
use std::sync::Arc;

use super::extents::{Extents, Returns};
use super::serial::{Broken, Counts, Held};
use super::{
    Ask, Batch, Failure, Frontier, Inputs, Key, Kinds, Made, Name, Read, Region, Scope, Selection, Source, Span, Standing, Standings, Step, Value,
};

/// An asked slot: where it was laid out, the entries of its inputs until it is made, and its
/// value once made. It is kept while a region can ask for it and while an unmade entry reads it.
struct Entry<K: Kinds> {
    scope: usize,
    slot: u32,
    key: Key<K>,
    inputs: Vec<(usize, bool)>,
    /// Unmade entries that read it.
    users: usize,
    /// No region can ask for it any more: it goes with its last user.
    gone: bool,
    spans: Vec<Span>,
    made: Option<Result<Value, Failure<K>>>,
    weight: usize,
    ns: u64,
}

/// An open region: its scopes by number, asked slots not yet reported, and whether a call is due.
struct Open<T> {
    rows: Range<u64>,
    rank: u64,
    facts: T,
    scopes: Vec<(u16, usize)>,
    waits: Vec<(u16, u32, usize)>,
    fresh: bool,
}

/// A scope, the entry of each slot that was asked, and how many regions hold it.
struct Laid<K: Kinds> {
    scope: Scope<K>,
    asked: Vec<Option<usize>>,
    holders: usize,
}

/// The scopes of one region, for the frontier to look at.
struct View<'a, K: Kinds> {
    held: &'a [(u16, usize)],
    extents: &'a Extents<K>,
    link: crate::Estimate,
    scopes: &'a [Laid<K>],
    entries: &'a [Entry<K>],
}

impl<K: Kinds> Standings for View<'_, K> {
    fn cost(&self, spans: &[Span]) -> i128 { self.extents.cost(spans) }

    fn link(&self) -> crate::Estimate { self.link }
    fn request_limit(&self) -> usize { if self.link.latency_ns == 0 { 0 } else { usize::MAX } }

    fn standing(&self, scope: u16, slot: u32) -> Option<Standing> {
        let (_, s) = self.held.iter().find(|(at, _)| *at == scope)?;
        Some(match self.scopes[*s].asked.get(index(slot.into()))? {
            None => Standing::Unasked,
            Some(e) if self.entries[*e].made.is_none() => Standing::Asked,
            Some(_) => Standing::Made,
        })
    }
}

pub struct Stepped<K: Kinds, F: Frontier<K>, C: Fn() -> u64> {
    frontier: F,
    scratch: K::Scratch,
    /// Nanoseconds, for [`Made::ns`] and [`Read::issued_ns`].
    clock: C,
    regions: BTreeMap<u64, Open<F::Facts>>,
    /// Whether regions are claimed by rank, how many are held at once, and the first rows of
    /// those that are.
    ranked: bool,
    claims: usize,
    claimed: BTreeSet<u64>,
    scopes: Vec<Laid<K>>,
    /// The held scopes that bring each source.
    names: HashMap<Source, Vec<usize>>,
    keys: HashMap<Key<K>, usize>,
    entries: Vec<Entry<K>>,
    todo: Vec<usize>,
    /// A read landed or an entry failed since the entries that decides were failed.
    failing: bool,
    retained: Vec<usize>,
    extents: Extents<K>,
    issued: Vec<Read<K>>,
    // Use the host clock only for the interval with no runnable region.
    stalled: Option<u64>,
    link: crate::Estimate,
    returns: Arc<Returns<K>>,
    counts: Counts,
    held: Held,
    terminal: Option<u64>,
    out: BTreeMap<u64, Result<Batch<K>, Failure<K>>>,
}

fn broken<T>(rule: &'static str, rows: &Range<u64>) -> Result<T, Broken> { Err(Broken { rule, rows: rows.clone() }) }
fn index(n: u64) -> usize { usize::try_from(n).unwrap_or(usize::MAX) }
fn meet(a: &Range<u64>, b: &Range<u64>) -> bool { a.start < b.end && b.start < a.end }

impl<K: Kinds, F: Frontier<K>, C: Fn() -> u64> Stepped<K, F, C> {
    pub fn start(frontier: F, clock: C) -> Self {
        let (rows, facts) = frontier.open();
        let (mut regions, mut counts) = (BTreeMap::new(), Counts::default());
        if !rows.is_empty() {
            counts.regions = 1;
            regions.insert(rows.start, Open { rank: rows.start, rows, facts, scopes: vec![], waits: vec![], fresh: true });
        }
        Self {
            scratch: K::Scratch::default(), frontier, clock, regions, counts, ranked: false, claims: usize::MAX, claimed: BTreeSet::new(), scopes: vec![], names: HashMap::new(), keys: HashMap::new(), entries: vec![], todo: vec![], failing: false, retained: vec![], extents: Extents::default(),
            issued: vec![], stalled: None,
            // In-memory reference driver. No observed stall before the first read.
            link: crate::Estimate { latency_ns: 0, bytes_per_s: 3_000_000_000 }, returns: Arc::new(Returns(Default::default())), held: Held::default(), terminal: None, out: BTreeMap::new(),
        }
    }

    /// The scan is not ordered: regions are claimed by rank, at most `at_once` of them held. With
    /// one, a region is taken to its cut or its close before the next best is claimed.
    pub fn by_rank(mut self, at_once: usize) -> Self {
        (self.ranked, self.claims) = (true, at_once.max(1));
        self
    }

    /// Limit simultaneous claims without changing ordered delivery.
    pub fn with_window(mut self, claims: usize) -> Self {
        self.claims = claims.max(1);
        self
    }

    /// Claims the best waiting regions while there is room, takes every claimed region as far as
    /// it goes without a landing and adds the reads that were issued to `reads`. Whether a
    /// region was called.
    pub fn turn(&mut self, reads: &mut Vec<Read<K>>) -> Result<bool, Broken> {
        match catch_unwind(AssertUnwindSafe(|| self.advance(reads))) {
            Ok(result) => result,
            Err(_) => {
                self.issued.clear();
                self.regions.clear();
                self.out.clear();
                self.out.insert(0,Err(Failure::Lost(0..0)));
                Ok(true)
            }
        }
    }

    fn advance(&mut self, reads: &mut Vec<Read<K>>) -> Result<bool,Broken> {
        let replies = std::mem::take(&mut *self.returns.0.lock().unwrap());
        for reply in replies {
            let wait = self.stalled.take().map_or(0, |start| reply.now.saturating_sub(start));
            let transfer = u128::from(reply.span.len()) * 1_000_000_000 / u128::from(self.link.bytes_per_s);
            self.link.latency_ns = wait.saturating_sub(transfer.min(u64::MAX.into()) as u64);
            match reply.result {
                Ok(bytes) => self.extents.settle(reply.ticket,&reply.span,bytes),
                Err(error) => {
                    for e in self.extents.fail(reply.ticket,&reply.span) {
                        let entry = &self.entries[e];
                        if entry.made.is_none() && (!entry.gone || entry.users != 0)
                            && entry.spans.iter().any(|s| s.source == reply.span.source && meet(&s.bytes,&reply.span.bytes)) {
                            self.failed(e,error.clone());
                        }
                    }
                }
            }
        }
        let mut waiting: Vec<_> = self.regions.values().map(|open| (open.rank, open.rows.start)).filter(|(_, start)| !self.claimed.contains(start)).collect();
        waiting.sort_unstable();
        let mut room = self.claims.saturating_sub(self.claimed.len()+self.out.len());
        if !self.ranked && waiting.first().is_some_and(|(_,s)| self.regions.keys().next()==Some(s)) {
            room = room.max(1);
        }
        self.claimed.extend(waiting.into_iter().take(room).map(|(_, start)| start));
        let mut progress = false;
        for start in self.claimed.iter().copied().collect::<Vec<_>>() {
            if let Some(open) = self.regions.remove(&start) { progress |= self.step(open)?; }
        }
        reads.append(&mut self.issued);
        if !progress && !self.regions.is_empty() {
            self.blocked();
        } else {
            self.stalled = None;
        }
        Ok(progress)
    }

    /// Set the device's bandwidth and initial exposed latency for this scan.
    pub fn with_link(mut self, link: crate::Estimate) -> Self {
        assert!(link.bytes_per_s > 0);
        self.link = link;
        self
    }

    pub(super) fn blocked(&mut self) {
        self.stalled.get_or_insert_with(&self.clock);
    }

    /// The next closed region: in the order of rows, once every region before it is closed, or
    /// by rank in the order of closing.
    pub fn next(&mut self) -> Option<Result<Batch<K>, Failure<K>>> {
        let open = self.regions.keys().next().copied().filter(|_| !self.ranked).unwrap_or(u64::MAX);
        let first = self.out.keys().next().copied().filter(|start| *start < open)?;
        let item = self.out.remove(&first);
        if self.terminal == Some(first) || matches!(item, Some(Err(Failure::Lost(_)))) {
            self.regions.clear();
            self.claimed.clear();
            self.out.clear();
            self.todo.clear();
            self.retained.clear();
            self.entries.clear();
            self.scopes.clear();
            self.keys.clear();
            self.names.clear();
            self.extents = Extents::default();
            self.held = Held::default();
        }
        item
    }

    /// What the device needs to read a source, while a scope that brings it is held.
    pub fn name(&self, source: Source) -> Option<Name<'_>> {
        let scope = *self.names.get(&source)?.first()?;
        self.scopes[scope].scope.layout().sources().find(|(other, _)| *other == source).map(|(_, name)| name)
    }

    pub fn done(&self) -> bool { self.regions.is_empty() && self.out.is_empty() }
    pub fn held(&self) -> Held { Held { keys: self.keys.len(), bytes: self.extents.held, ..self.held.clone() } }
    pub fn counts(&self) -> &Counts { &self.counts }

    /// The rule that is broken if `turn` did nothing and no read is in flight.
    pub fn stuck(&self) -> Option<Broken> {
        let open = self.regions.values().next()?;
        Some(Broken { rule: "a region is not closed and nothing is in flight", rows: open.rows.clone() })
    }

    /// One region: report what was made, ask the frontier, do what it says, until it must wait.
    fn step(&mut self, mut open: Open<F::Facts>) -> Result<bool, Broken> {
        let region = Region { rows: open.rows.clone() };
        let mut progress = false;
        loop {
            self.work();
            let (ready, waits): (Vec<_>, Vec<_>) = open.waits.iter().copied().partition(|w| self.entries[w.2].made.is_some());
            if ready.is_empty() && !open.fresh { break; }
            (open.waits, open.fresh, progress) = (waits, false, true);
            let ask = {
                let made: Vec<_> = ready.iter().filter_map(|&(scope, slot, e)| {
                    let entry = &self.entries[e];
                    Some(Made { scope, slot, value: entry.made.as_ref()?.as_ref(), ns: entry.ns })
                }).collect();
                let view = View { extents: &self.extents, link: self.link, held: &open.scopes, scopes: &self.scopes, entries: &self.entries };
                self.frontier.next(&region, &mut open.facts, &made, &view)
            };
            match ask {
                Ask::Enter(scope) => {
                    self.enter(&open, &scope)?;
                    let slots = scope.layout().len();
                    (open.fresh, self.counts.laid, self.held.scopes) = (true, self.counts.laid + slots as u64, self.held.scopes + 1);
                    open.scopes.push((scope.layout().at(), self.scopes.len()));
                    for (source, _) in scope.layout().sources() { self.names.entry(source).or_default().push(self.scopes.len()); }
                    let asked = vec![None; slots];
                    self.scopes.push(Laid { scope, asked, holders: 1 });
                }
                Ask::Slots(list) => list.into_iter().try_for_each(|(at, slot, under)| self.ask(&mut open, at, slot, under))?,
                Ask::Cut(at) | Ask::Divide(at) => {
                    if open.scopes.iter().any(|(_,s)| self.scopes[*s].scope.layout().sealed()) {
                        return broken("cut after seal", &open.rows);
                    }
                    if at <= open.rows.start || at >= open.rows.end { return broken("a cut must lie inside the region", &open.rows); }
                    let (left, right) = self.frontier.split(&region, open.facts, at);
                    let mut heirs = vec![0; open.scopes.len()];
                    self.claimed.remove(&open.rows.start);
                    for (rows, facts) in [(open.rows.start..at, left), (at..open.rows.end, right)] {
                        let rank = if self.ranked { self.frontier.rank(&Region { rows: rows.clone() }, &facts) } else { rows.start };
                        let kept = |(i, (_, s)): &(usize, &(u16, usize))| meet(self.scopes[*s].scope.layout().rows(), &rows).then(|| heirs[*i] += 1).is_some();
                        let scopes: Vec<_> = open.scopes.iter().enumerate().filter(kept).map(|(_, scope)| *scope).collect();
                        let waits = open.waits.iter().filter(|w| scopes.iter().any(|(at, _)| *at == w.0)).copied().collect();
                        self.regions.insert(rows.start, Open { rows, rank, facts, scopes, waits, fresh: true });
                    }
                    open.scopes.iter().zip(heirs).for_each(|((_, s), heirs)| self.pass(*s, heirs));
                    self.counts.regions += 1;
                    return Ok(true);
                }
                Ask::Close(rows, emit) => {
                    if rows.clip(&open.rows) != rows { return broken("closed with rows outside the region", &open.rows); }
                    let mut batch = None;
                    if let Some((at, slot)) = emit {
                        let entry = open.scopes.iter().find(|(a, _)| *a == at)
                            .and_then(|(_, s)| self.scopes[*s].asked.get(index(slot.into())).copied().flatten());
                        let Some(made) = entry.and_then(|e| self.entries[e].made.clone()) else { return broken("closed with a slot that is not made", &open.rows) };
                        batch = Some(made.map(|value| Batch { rows, value }));
                    }
                    self.frontier.closed(&mut open.facts);
                    self.close(&open, batch);
                    return Ok(true);
                }
                Ask::Fail(error) => {
                    let place = self.place(&open);
                    self.terminal = Some(self.terminal.map_or(place, |p| p.min(place)));
                    self.close(&open, Some(Err(Failure::Format(error))));
                    return Ok(true);
                }
                Ask::Wait if open.waits.is_empty() => return broken("Wait with nothing unmade", &open.rows),
                Ask::Wait => {}
            }
        }
        self.regions.insert(open.rows.start, open);
        Ok(progress)
    }

    fn place(&self, open: &Open<F::Facts>) -> u64 {
        if self.ranked { self.out.keys().next_back().map_or(0, |last| last + 1) } else { open.rows.start }
    }

    /// The region is closed: what it emits takes its place in the output, and its scopes lose a
    /// holder.
    fn close(&mut self, open: &Open<F::Facts>, batch: Option<Result<Batch<K>, Failure<K>>>) {
        if let Some(batch) = batch {
            // By rank the order of batches is the order of closing.
            let place = self.place(open);
            self.out.insert(place, batch);
        }
        open.scopes.iter().for_each(|(_, s)| self.pass(*s, 0));
        self.claimed.remove(&open.rows.start);
        for e in std::mem::take(&mut self.retained) {
            let entry = &self.entries[e];
            let reach = self.scopes[entry.scope].scope.layout().get(entry.slot).unwrap().reach;
            if self.regions.range(..reach.end).next_back().is_some_and(|(_,r)| meet(reach,&r.rows)) {
                self.retained.push(e);
            } else { self.retire(e); }
        }
    }

    fn retire(&mut self, e: usize) {
        let entry = &mut self.entries[e];
        entry.gone = true;
        if entry.users > 0 { return; }
        if self.keys.get(&entry.key) == Some(&e) { self.keys.remove(&entry.key); }
        self.held.values -= std::mem::take(&mut entry.weight);
        entry.made = None;
        self.todo.retain(|&i| i != e);
        self.extents.release(e);
        self.settle(e);
    }

    /// The entry is made or gone and reads nothing more: its inputs lose a user.
    fn settle(&mut self, e: usize) {
        for (input, _) in std::mem::take(&mut self.entries[e].inputs) {
            self.entries[input].users -= 1;
            if self.entries[input].gone { self.retire(input); }
        }
    }

    /// A region that held the scope is gone and `heirs` took its place. With the last one go the
    /// scope's keys and values, and the bytes that no other scope asked for.
    fn pass(&mut self, s: usize, heirs: usize) {
        self.scopes[s].holders += heirs;
        self.scopes[s].holders -= 1;
        if self.scopes[s].holders > 0 { return; }
        for (i,e) in std::mem::take(&mut self.scopes[s].asked).into_iter().enumerate() {
            let Some(e) = e else { continue };
            let entry = &self.entries[e];
            if (entry.scope,entry.slot as usize) != (s,i) { continue; }
            let layout = self.scopes[s].scope.layout();
            if layout.get(entry.slot).unwrap().reach != layout.rows() {
                self.retained.push(e);
            } else { self.retire(e); }
        }
        self.held.scopes -= 1;
        self.names.retain(|_, scopes| { scopes.retain(|other| *other != s); !scopes.is_empty() });
    }

    fn enter(&self, open: &Open<F::Facts>, scope: &Scope<K>) -> Result<(), Broken> {
        let layout = scope.layout();
        let inside = open.rows.start <= layout.rows().start && layout.rows().end <= open.rows.end;
        if !inside { return broken("a scope's rows must lie inside the region", &open.rows); }
        if open.scopes.iter().any(|(at, _)| *at == layout.at()) { return broken("a scope's number names a scope the region still holds", &open.rows); }
        for (i, slot) in (0..).map_while(|i| Some((i, layout.get(i)?))) {
            let laid = |input: &super::Input| match input.scope == layout.at() {
                true => input.slot < i,
                false => open.scopes.iter().any(|(at, s)| *at == input.scope && self.scopes[*s].scope.layout().get(input.slot).is_some()),
            };
            if !slot.inputs.iter().all(laid) { return broken("an input names no slot laid out before its user", &open.rows); }
            let named = |span: &Span| self.names.contains_key(&span.source) || layout.sources().any(|(source, _)| source == span.source);
            if !slot.spans.iter().all(named) { return broken("a span names a source that no held scope brings", &open.rows); }
        }
        Ok(())
    }

    fn ask(&mut self, open: &mut Open<F::Facts>, at: u16, slot: u32, under: K::Selection) -> Result<(), Broken> {
        let held = |at: u16| open.scopes.iter().find(|(a, _)| *a == at).map(|(_, s)| *s);
        let Some(s) = held(at) else { return broken("an ask names a scope the region does not hold", &open.rows) };
        let i = index(slot.into());
        let Some(spec) = self.scopes[s].scope.layout().get(slot) else { return broken("an ask names no slot", &open.rows) };
        if let Some(e) = self.scopes[s].asked[i] {
            if self.entries[e].key.under != under { return broken("a slot was asked under two selections", &open.rows); }
            self.counts.hits += 1;
            if !open.waits.iter().any(|w| (w.0,w.1) == (at,slot)) { open.waits.push((at, slot, e)); }
            return Ok(());
        }
        let key = Key { work: spec.work, rows: spec.rows.clone(), under };
        if let Some(&e) = self.keys.get(&key) {
            let original = &self.entries[e];
            let layout = self.scopes[original.scope].scope.layout();
            if spec.reach != layout.get(original.slot).unwrap().reach || !spec.aliased || !layout.get(original.slot).unwrap().aliased {
                return broken("one key is laid out in two scopes", &open.rows);
            }
            self.scopes[s].asked[i] = Some(e);
            self.counts.hits += 1;
            open.waits.push((at,slot,e));
            return Ok(());
        }
        let mut inputs = vec![];
        for input in spec.inputs {
            let asked = held(input.scope).and_then(|s| self.scopes[s].asked.get(index(input.slot.into())).copied().flatten());
            let Some(e) = asked else { return broken("an input of an asked slot is not asked", &open.rows) };
            inputs.push((e, input.required));
        }
        let ahead = spec.ahead.to_vec();
        let (e, spans) = (self.entries.len(), spec.spans.to_vec());
        inputs.iter().for_each(|(input, _)| self.entries[*input].users += 1);
        self.entries.push(Entry { scope: s, slot, key: key.clone(), inputs, users: 0, gone: false, spans: spans.clone(), made: None, weight: 0, ns: 0 });
        (self.scopes[s].asked[i], self.counts.asked) = (Some(e), self.counts.asked + 1);
        self.keys.insert(key, e);
        self.todo.push(e);
        open.waits.push((at, slot, e));
        let trip = self.link.round_trip_bytes() as f64;
        if self.scopes[s].scope.layout().structure && let ([(prefix,p)],[tail]) = (&ahead[..],&spans[..])
            && prefix.source == tail.source && prefix.bytes.end == tail.bytes.start
            && (trip == 0. || p*trip > (1.-p)*prefix.len() as f64) {
            // The reference interpreter has unlimited credit. With no
            // clock sample it accepts the learned suffix as its prior.
            self.request(&Span::new(tail.source,prefix.bytes.start..tail.bytes.end),e);
        } else {
            spans.iter().for_each(|span| self.request(span, e));
            for (span,p) in ahead {
                if p*trip > (1.-p)*span.len() as f64 { self.request(&span,e); }
            }
        }
        Ok(())
    }

    /// Run every asked slot whose inputs and bytes are there, until none is left.
    fn work(&mut self) {
        let mut changed = true;
        while std::mem::take(&mut changed) {
            for e in self.todo.clone() {
                self.fail();
                // Its last user was made or failed in this round and it went.
                if self.entries[e].made.is_some() || self.entries[e].gone && self.entries[e].users == 0 { continue; }
                let Some(result) = self.attempt(e) else { continue };
                changed = true;
                match result {
                    Ok(Step::More(spans)) => {
                        spans.iter().for_each(|span| self.request(span, e));
                        self.entries[e].spans.extend(spans);
                    }
                    Ok(Step::Ready(value, weight)) => {
                        (self.entries[e].made, self.entries[e].weight, self.held.values) = (Some(Ok(value)), weight, self.held.values + weight);
                        self.settle(e);
                    }
                    Err(failure) => self.failed(e,failure),
                }
            }
            self.todo.retain(|e| self.entries[*e].made.is_none());
        }
    }

    fn failed(&mut self, e: usize, failure: Failure<K>) {
        self.keys.remove(&self.entries[e].key);
        self.entries[e].made = Some(Err(failure));
        self.failing = true;
        self.settle(e);
    }

    fn failed_input(&self, e: usize) -> Option<Failure<K>> {
        self.entries[e].inputs.iter().find_map(|&(input,required)| {
            self.entries[input].made.as_ref()?.as_ref().err().filter(|_| required).cloned()
        })
    }

    // Inputs precede their users, so one pass settles a whole chain.
    fn fail(&mut self) {
        if !self.failing { return; }
        for e in self.todo.clone() {
            if self.entries[e].made.is_none() && let Some(error) = self.failed_input(e) {
                self.failed(e,error);
            }
        }
        self.failing = false;
    }

    fn attempt(&mut self, e: usize) -> Option<Result<Step, Failure<K>>> {
        if let Some(error) = self.failed_input(e) { return Some(Err(error)); }
        let entry = &self.entries[e];
        if entry.inputs.iter().any(|(input, _)| self.entries[*input].made.is_none()) { return None; }
        let bytes = entry.spans.iter().map(|span| self.extents.bytes(span)).collect::<Option<Vec<_>>>()?;
        let values: Vec<_> = entry.inputs.iter().map(|(input, _)| self.entries[*input].made.as_ref()?.as_ref().ok()).collect();
        let start = (self.clock)();
        let inputs = Inputs { scratch: &mut self.scratch, rows: entry.key.rows.clone(), under: &entry.key.under, values: &values, bytes: &bytes };
        let step = self.scopes[entry.scope].scope.run(entry.slot, inputs);
        let ns = (self.clock)().saturating_sub(start);
        let result = match step {
            Ok(Step::More(spans)) if spans.is_empty() => Err(Failure::EmptyMore(entry.key.work)),
            step => step.map_err(Failure::Format),
        };
        self.counts.recipes += 1;
        self.entries[e].ns += ns;
        Some(result)
    }

    /// Issue what no extent of the source covers yet, for entry `e`.
    fn request(&mut self, span: &Span, e: usize) {
        for gap in self.extents.request(span, e, self.counts.reads+1) {
            (self.counts.reads, self.counts.bytes) = (self.counts.reads + 1, self.counts.bytes + gap.end - gap.start);
            let file = self.name(span.source).unwrap().into();
            self.issued.push(Read::issue(Span::new(span.source, gap), file, (self.clock)(), self.counts.reads, self.returns.clone()));
        }
    }
}
