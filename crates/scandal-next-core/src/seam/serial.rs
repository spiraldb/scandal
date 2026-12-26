//! The serial reference core: any [`Frontier`] on one thread. No roles, no bank, no limit.
//!
//! It keeps one entry for each [`Key`], reads every byte of a source once, and checks the rules
//! on [`Ask`]. A broken rule ends the run with [`Broken`]; nothing is repaired. Reads land when
//! issued, or wait until nothing else can run and land in the order `pick` gives.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;

use super::{Ask, Batch, Buffer, Failure, Frontier, Inputs, Key, Kinds, Made, Read, Region, Scope, Selection, Source, Span, Step, Value};

/// What a run did. `hits` are asks that found their slot already asked.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub reads: u64,
    pub bytes: u64,
    pub recipes: u64,
    pub hits: u64,
    pub regions: u64,
    pub laid: u64,
    pub asked: u64,
}

/// A rule of [`Ask`] that the frontier broke, and the region that broke it.
#[derive(Debug, PartialEq, Eq)]
pub struct Broken {
    pub rule: &'static str,
    pub rows: Range<u64>,
}

/// Closed regions in the order of their rows. A failed emit is in its place.
pub struct Outcome<K: Kinds> {
    pub batches: Vec<Result<Batch<K>, Failure<K>>>,
    pub counts: Counts,
}

pub struct Serial<'a, K: Kinds> {
    /// The bytes of a span, as the device would land them.
    pub fetch: &'a mut dyn FnMut(&Span) -> Result<K::Bytes, K::Error>,
    /// `None`: a read lands when it is issued. Otherwise it is given the number of reads in
    /// flight, once nothing else can run, and answers which lands.
    pub pick: Option<&'a mut dyn FnMut(usize) -> usize>,
    /// Nanoseconds, for [`Made::ns`] and [`Read::issued_ns`].
    pub clock: &'a dyn Fn() -> u64,
}

/// An asked slot: where it was laid out, the entries of its inputs, and its value once made.
struct Entry<K: Kinds> {
    scope: usize,
    slot: usize,
    under: K::Selection,
    inputs: Vec<(usize, bool)>,
    spans: Vec<Span>,
    made: Option<Result<Value, Failure<K>>>,
    ns: u64,
}

/// An open region: its scopes by number, asked slots not yet reported, and whether a call is due.
struct Open<T> {
    rows: Range<u64>,
    facts: T,
    scopes: Vec<(u16, usize)>,
    waits: Vec<(u16, u32, usize)>,
    fresh: bool,
}

struct Run<'a, K: Kinds> {
    serial: Serial<'a, K>,
    scopes: Vec<(Scope<K>, Vec<Option<usize>>)>,
    keys: HashMap<Key<K>, usize>,
    entries: Vec<Entry<K>>,
    todo: Vec<usize>,
    extents: HashMap<Source, Vec<(Range<u64>, Option<Result<K::Bytes, Failure<K>>>)>>,
    flying: Vec<Read>,
    counts: Counts,
    out: BTreeMap<u64, Result<Batch<K>, Failure<K>>>,
}

fn broken<T>(rule: &'static str, rows: &Range<u64>) -> Result<T, Broken> { Err(Broken { rule, rows: rows.clone() }) }
fn index(n: u64) -> usize { usize::try_from(n).unwrap_or(usize::MAX) }
fn meet(a: &Range<u64>, b: &Range<u64>) -> bool { a.start < b.end && b.start < a.end }

impl<'a, K: Kinds> Serial<'a, K> {
    pub fn run<F: Frontier<K>>(self, frontier: &F) -> Result<Outcome<K>, Broken> {
        let mut run = Run {
            serial: self, scopes: vec![], keys: HashMap::new(), entries: vec![], todo: vec![],
            extents: HashMap::new(), flying: vec![], counts: Counts::default(), out: BTreeMap::new(),
        };
        let (rows, facts) = frontier.open();
        let mut regions = BTreeMap::new();
        if !rows.is_empty() {
            run.counts.regions = 1;
            regions.insert(rows.start, Open { rows, facts, scopes: vec![], waits: vec![], fresh: true });
        }
        loop {
            let mut progress = false;
            for start in regions.keys().copied().collect::<Vec<_>>() {
                if let Some(open) = regions.remove(&start) {
                    progress |= run.step(frontier, open, &mut regions)?;
                }
            }
            if progress { continue; }
            let Some(pick) = run.serial.pick.as_mut().filter(|_| !run.flying.is_empty()) else { break };
            let read = run.flying.remove(pick(run.flying.len()).min(run.flying.len() - 1));
            run.land(read);
        }
        match regions.values().next() {
            Some(open) => broken("a region is not closed and nothing is in flight", &open.rows),
            None => Ok(Outcome { batches: run.out.into_values().collect(), counts: run.counts }),
        }
    }
}

impl<K: Kinds> Run<'_, K> {
    /// One region: report what was made, ask the frontier, do what it says, until it must wait.
    fn step<F: Frontier<K>>(&mut self, frontier: &F, mut open: Open<F::Facts>, regions: &mut BTreeMap<u64, Open<F::Facts>>) -> Result<bool, Broken> {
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
                frontier.next(&region, &mut open.facts, &made)
            };
            match ask {
                Ask::Enter(scope) => {
                    self.enter(&open, &scope)?;
                    (open.fresh, self.counts.laid) = (true, self.counts.laid + scope.slots.len() as u64);
                    open.scopes.push((scope.at, self.scopes.len()));
                    let asked = vec![None; scope.slots.len()];
                    self.scopes.push((scope, asked));
                }
                Ask::Slots(list) => list.into_iter().try_for_each(|(at, slot, under)| self.ask(&mut open, at, slot, under))?,
                Ask::Cut(at) => {
                    if at <= open.rows.start || at >= open.rows.end { return broken("a cut must lie inside the region", &open.rows); }
                    if !open.waits.is_empty() { return broken("a region was cut while it waits for a slot", &open.rows); }
                    let (left, right) = frontier.split(&region, open.facts, at);
                    for (rows, facts) in [(open.rows.start..at, left), (at..open.rows.end, right)] {
                        let scopes = open.scopes.iter().filter(|(_, s)| meet(&self.scopes[*s].0.rows, &rows)).copied().collect();
                        regions.insert(rows.start, Open { rows, facts, scopes, waits: vec![], fresh: true });
                    }
                    self.counts.regions += 1;
                    return Ok(true);
                }
                Ask::Close(rows, emit) => {
                    if rows.clip(&open.rows) != rows { return broken("closed with rows outside the region", &open.rows); }
                    if let Some((at, slot)) = emit {
                        let entry = open.scopes.iter().find(|(a, _)| *a == at)
                            .and_then(|(_, s)| self.scopes[*s].1.get(index(slot.into())).copied().flatten());
                        let Some(made) = entry.and_then(|e| self.entries[e].made.clone()) else { return broken("closed with a slot that is not made", &open.rows) };
                        self.out.insert(open.rows.start, made.map(|value| Batch { rows, value }));
                    }
                    return Ok(true);
                }
                Ask::Wait if open.waits.is_empty() => return broken("Wait with nothing unmade", &open.rows),
                Ask::Wait => {}
            }
        }
        regions.insert(open.rows.start, open);
        Ok(progress)
    }

    fn enter<T>(&self, open: &Open<T>, scope: &Scope<K>) -> Result<(), Broken> {
        let inside = open.rows.start <= scope.rows.start && scope.rows.end <= open.rows.end;
        if !inside { return broken("a scope's rows must lie inside the region", &open.rows); }
        if open.scopes.iter().any(|(at, _)| *at == scope.at) { return broken("a scope's number names a scope the region still holds", &open.rows); }
        for (i, slot) in scope.slots.iter().enumerate() {
            let laid = |input: &super::Input| match input.scope == scope.at {
                true => index(input.slot.into()) < i,
                false => open.scopes.iter().any(|(at, s)| *at == input.scope && index(input.slot.into()) < self.scopes[*s].0.slots.len()),
            };
            if !slot.inputs.iter().all(laid) { return broken("an input names no slot laid out before its user", &open.rows); }
        }
        Ok(())
    }

    fn ask<T>(&mut self, open: &mut Open<T>, at: u16, slot: u32, under: K::Selection) -> Result<(), Broken> {
        let held = |at: u16| open.scopes.iter().find(|(a, _)| *a == at).map(|(_, s)| *s);
        let Some(s) = held(at) else { return broken("an ask names a scope the region does not hold", &open.rows) };
        let i = index(slot.into());
        let Some(spec) = self.scopes[s].0.slots.get(i) else { return broken("an ask names no slot", &open.rows) };
        if let Some(e) = self.scopes[s].1[i] {
            if self.entries[e].under != under { return broken("a slot was asked under two selections", &open.rows); }
            self.counts.hits += 1;
            if !open.waits.iter().any(|w| w.2 == e) { open.waits.push((at, slot, e)); }
            return Ok(());
        }
        let key = Key { work: spec.work.clone(), rows: spec.rows.clone(), under: under.clone() };
        if self.keys.contains_key(&key) { return broken("one key is laid out in two scopes", &open.rows); }
        let mut inputs = vec![];
        for input in &spec.inputs {
            let asked = held(input.scope).and_then(|s| self.scopes[s].1.get(index(input.slot.into())).copied().flatten());
            let Some(e) = asked else { return broken("an input of an asked slot is not asked", &open.rows) };
            inputs.push((e, input.required));
        }
        let (e, spans) = (self.entries.len(), spec.spans.clone());
        self.entries.push(Entry { scope: s, slot: i, under, inputs, spans: spans.clone(), made: None, ns: 0 });
        (self.scopes[s].1[i], self.counts.asked) = (Some(e), self.counts.asked + 1);
        self.keys.insert(key, e);
        self.todo.push(e);
        open.waits.push((at, slot, e));
        spans.iter().for_each(|span| self.request(span));
        Ok(())
    }

    /// Run every asked slot whose inputs and bytes are there, until none is left.
    fn work(&mut self) {
        let mut changed = true;
        while std::mem::take(&mut changed) {
            for e in self.todo.clone() {
                let Some(result) = self.attempt(e) else { continue };
                changed = true;
                match result {
                    Ok(Step::More(spans)) => {
                        spans.iter().for_each(|span| self.request(span));
                        self.entries[e].spans.extend(spans);
                    }
                    Ok(Step::Ready(value, _)) => self.entries[e].made = Some(Ok(value)),
                    Err(failure) => self.entries[e].made = Some(Err(failure)),
                }
            }
            self.todo.retain(|e| self.entries[*e].made.is_none());
        }
    }

    /// `None` while an input or a byte is missing.
    fn attempt(&mut self, e: usize) -> Option<Result<Step, Failure<K>>> {
        let entry = &self.entries[e];
        let failed = |&(input, required): &(usize, bool)| self.entries[input].made.as_ref()?.as_ref().err().filter(|_| required);
        if let Some(failure) = entry.inputs.iter().find_map(failed) { return Some(Err(failure.clone())); }
        if entry.inputs.iter().any(|(input, _)| self.entries[*input].made.is_none()) { return None; }
        let bytes = match entry.spans.iter().map(|span| self.bytes(span)).collect::<Option<Result<Vec<_>, _>>>()? {
            Ok(bytes) => bytes,
            Err(failure) => return Some(Err(failure)),
        };
        let spec = &self.scopes[entry.scope].0.slots[entry.slot];
        let values = entry.inputs.iter().map(|(input, _)| self.entries[*input].made.as_ref()?.as_ref().ok()).collect();
        let start = (self.serial.clock)();
        let step = (spec.recipe)(Inputs { rows: spec.rows.clone(), under: &entry.under, values, bytes });
        let ns = (self.serial.clock)().saturating_sub(start);
        let result = match step {
            Ok(Step::More(spans)) if spans.is_empty() => Err(Failure::EmptyMore(spec.work.clone())),
            step => step.map_err(Failure::Format),
        };
        self.counts.recipes += 1;
        self.entries[e].ns += ns;
        Some(result)
    }

    /// Issue what no extent of the source covers yet.
    fn request(&mut self, span: &Span) {
        let extents = self.extents.entry(span.source.clone()).or_default();
        let (mut at, mut gaps) = (span.bytes.start, vec![]);
        for (have, _) in extents.iter().filter(|(have, _)| meet(have, &span.bytes)) {
            if have.start > at { gaps.push(at..have.start); }
            at = at.max(have.end);
        }
        if at < span.bytes.end { gaps.push(at..span.bytes.end); }
        for gap in gaps {
            extents.push((gap.clone(), None));
            (self.counts.reads, self.counts.bytes) = (self.counts.reads + 1, self.counts.bytes + gap.end - gap.start);
            self.flying.push(Read { span: Span::new(&span.source, gap), issued_ns: (self.serial.clock)(), ticket: self.counts.reads });
        }
        extents.sort_by_key(|(have, _)| have.start);
        while self.serial.pick.is_none() && let Some(read) = self.flying.pop() { self.land(read); }
    }

    fn land(&mut self, read: Read) {
        let landed = match (self.serial.fetch)(&read.span) {
            Ok(bytes) if bytes.len() as u64 != read.span.len() => Err(Failure::Short(read.span.clone())),
            Ok(bytes) => Ok(bytes),
            Err(error) => Err(Failure::Format(error)),
        };
        let extent = self.extents.get_mut(&read.span.source).and_then(|list| list.iter_mut().find(|(have, _)| *have == read.span.bytes));
        if let Some(extent) = extent { extent.1 = Some(landed); }
    }

    /// The bytes of a span from the extents that cover it, once all of them have landed.
    fn bytes(&self, span: &Span) -> Option<Result<K::Bytes, Failure<K>>> {
        let mut parts = vec![];
        for (have, landed) in self.extents.get(&span.source)?.iter().filter(|(have, _)| meet(have, &span.bytes)) {
            match landed.as_ref()? {
                Ok(bytes) => {
                    let cut = span.bytes.start.max(have.start)..span.bytes.end.min(have.end);
                    parts.push(bytes.slice(index(cut.start - have.start)..index(cut.end - have.start)));
                }
                Err(failure) => return Some(Err(failure.clone())),
            }
        }
        Some(Ok(if parts.len() == 1 { parts.remove(0) } else { K::Bytes::concat(&parts) }))
    }
}
