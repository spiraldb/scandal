//! All mutations of the disjoint union require the live scan. There is no
//! separate release stream. A pending span is already pinned before issue.
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use scandal_next_core::seam::{Buffer, Failure, Kinds, Name, Source, Span};
use scandal_next_core::Link;
use smallvec::SmallVec;

use super::{Bank, State, lock};

type Address = (Source, u64);
type Bytes<K> = Result<<K as Kinds>::Bytes, Failure<K>>;

pub(super) struct Part<K: Kinds> {
    span: Span,
    result: OnceLock<Bytes<K>>,
}

pub(super) enum Edge<K: Kinds> {
    Hit(K::Bytes),
    Device(Span, SmallVec<[Arc<Part<K>>; 1]>),
}

impl<K: Kinds> Edge<K> {
    pub fn ready(&self) -> bool {
        match self {
            Self::Hit(_) => true,
            Self::Device(_, parts) => parts.iter().all(|p| p.result.get().is_some()),
        }
    }

    pub fn bytes(&self) -> Bytes<K> {
        let Self::Device(span, parts) = self else {
            let Self::Hit(bytes) = self else { unreachable!() };
            return Ok(bytes.clone());
        };
        let slice = |part: &Part<K>| {
            let bytes = part.result.get().unwrap().as_ref().map_err(Clone::clone)?;
            if span == &part.span { return Ok(bytes.clone()); }
            let start = span.bytes.start.saturating_sub(part.span.bytes.start) as usize;
            let end = (span.bytes.end.min(part.span.bytes.end) - part.span.bytes.start) as usize;
            Ok(bytes.slice(start..end))
        };
        if let [one] = &**parts { return slice(one); }
        let pieces = parts.iter().map(|p| slice(p)).collect::<Result<Vec<_>, _>>()?;
        Ok(K::Bytes::concat(&pieces))
    }
}

#[derive(Default)]
pub(super) struct Pins {
    parts: Vec<Address>,
}

struct Extent<K: Kinds> {
    part: Arc<Part<K>>,
    pins: usize,
    // A conservative interval for wake filtering only. This is never
    // consulted at issue or to decide whose credit may be used.
    notify: Range<u64>,
    missing: Option<File>,
}

#[derive(Clone)]
pub(super) struct File {
    object: SmallVec<[u8; 16]>,
    revision: SmallVec<[u8; 8]>,
}

impl From<Name<'_>> for File {
    fn from(n: Name<'_>) -> Self { Self { object: n.object.into(), revision: n.revision.into() } }
}

pub(super) struct Io<K: Kinds> {
    spans: BTreeMap<Address, Extent<K>>,
    // The edge is owned by the position, never by an extent. Its
    // interval is in root rows, even for work in a different domain.
    pending: BTreeSet<(u64, u64, u64, Address)>,
    pub flying: usize,
}

impl<K: Kinds> Default for Io<K> {
    fn default() -> Self { Self { spans: BTreeMap::new(), pending: BTreeSet::new(), flying: 0 } }
}

impl<K: Kinds> Io<K> {
    pub fn pin(&mut self, span: &Span, file: &File, pins: &mut Pins) -> Edge<K> {
        let mut parts = SmallVec::new();
        let mut at = span.bytes.start;
        while at < span.bytes.end {
            let here = (span.source, at);
            let prev = self.spans.range(..=here).next_back()
                .filter(|(k, v)| k.0 == span.source && v.part.span.bytes.end > at);
            let key = if let Some((&key, _)) = prev { key } else {
                let end = self.spans.range(here..).next().filter(|(k, _)| k.0 == span.source)
                    .map_or(span.bytes.end, |(k, _)| k.1.min(span.bytes.end));
                let piece = Span::new(span.source, at..end);
                self.spans.insert(here, Extent {
                    part: Arc::new(Part { span: piece, result: OnceLock::new() }),
                    pins: 0, notify: u64::MAX..0, missing: Some(file.clone()),
                });
                here
            };
            let entry = self.spans.get_mut(&key).unwrap();
            entry.pins += 1;
            pins.parts.push(key);
            parts.push(entry.part.clone());
            at = entry.part.span.bytes.end;
        }
        Edge::Device(span.clone(), parts)
    }

    // A flight is still cover after withdrawal. It can be joined again
    // until settlement, but an unclaimed landing never becomes a cache.
    pub fn release(&mut self, pins: Pins) -> usize {
        let mut refund = 0;
        for key in pins.parts {
            let e = self.spans.get_mut(&key).unwrap();
            e.pins -= 1;
            if e.pins != 0 { continue; }
            if let Some(res) = e.part.result.get() {
                if res.is_ok() { refund += e.part.span.len() as usize; }
            } else if e.missing.is_none() { continue; }
            self.spans.remove(&key);
        }
        refund
    }

    pub fn ask(&mut self, rows: &Range<u64>, reach: &Range<u64>, edge: &Edge<K>) {
        let Edge::Device(_, parts) = edge else { return };
        for part in parts {
            let key = (part.span.source, part.span.bytes.start);
            let extent = self.spans.get_mut(&key).unwrap();
            extent.notify.start = extent.notify.start.min(rows.start);
            extent.notify.end = extent.notify.end.max(rows.end);
            if extent.missing.is_some() {
                self.pending.insert((rows.start, rows.start.max(reach.start), rows.end.min(reach.end), key));
            }
        }
    }

    pub fn retire(&mut self, pos: u64, split: Option<u64>) {
        if self.pending.is_empty() { return; }
        let mut withdrawn = vec![];
        self.pending.retain(|&edge| {
            if edge.0 != pos { return true; }
            if split.is_some() { withdrawn.push(edge); }
            false
        });
        if let Some(at) = split {
            for (_, lo, hi, key) in withdrawn {
                if lo < at { self.pending.insert((pos, lo, hi.min(at), key)); }
                if at < hi { self.pending.insert((at, lo.max(at), hi, key)); }
            }
        }
    }

    pub fn retained(&self) -> usize {
        self.spans.values().filter(|e| matches!(e.part.result.get(), Some(Ok(_))))
            .map(|e| e.part.span.len() as usize).sum()
    }

    pub fn waiting(&self) -> usize { self.pending.len() }
    pub fn pending(&self) -> bool { !self.pending.is_empty() }

    pub fn issue(&mut self, head: u64, stalled: bool, cap: usize, now: u64, bank: &mut Bank,
                 origin: &Arc<dyn Route<K>>, packet: &mut Vec<Read<K>>) {
        while let Some(&(first, lo, _, key)) = self.pending.first() {
            if self.flying >= cap || bank.taken == bank.slots { break; }
            let e = self.spans.get_mut(&key).unwrap();
            if e.missing.is_none() {
                self.pending.pop_first();
                continue;
            }
            let span = &e.part.span;
            if !bank.draw(span.len() as usize, first == head && (lo == head || stalled)) { break; }
            bank.taken += 1;
            self.flying += 1;
            self.pending.pop_first();
            let file = e.missing.take().unwrap();
            packet.push(Read { span: span.clone(), file, issued: now, origin: Some(origin.clone()) });
        }
    }

    fn settle(&mut self, bank: &mut Bank, link: &Link, reply: Reply<K>, changed: &mut Range<u64>) {
        let Reply { span, issued, now, result } = reply;
        self.flying -= 1;
        let key = (span.source, span.bytes.start);
        let extent = &self.spans[&key];
        if result.is_ok() { link.land(span.len(), issued, now); }
        if extent.pins == 0 || result.is_err() { bank.drawn -= span.len() as usize; }
        if extent.pins == 0 {
            self.spans.remove(&key);
        } else {
            assert!(extent.part.result.set(result).is_ok());
            changed.start = changed.start.min(extent.notify.start);
            changed.end = changed.end.max(extent.notify.end);
        }
    }
}

// The only constructor is Io::issue. There is no public ticket, disarm,
// caller-selected destination, or way to mutate the refund amount.
pub struct Read<K: Kinds> {
    span: Span,
    file: File,
    issued: u64,
    origin: Option<Arc<dyn Route<K>>>,
}

impl<K: Kinds> Read<K> {
    pub fn span(&self) -> &Span { &self.span }
    pub fn name(&self) -> Name<'_> { Name { object: &self.file.object, revision: &self.file.revision } }

    #[allow(dead_code)]
    pub fn complete(self, result: Result<K::Bytes, K::Error>, now: u64) {
        Self::complete_all([(self, result)], now)
    }

    pub fn complete_all(items: impl IntoIterator<Item=(Self, Result<K::Bytes, K::Error>)>, now: u64) {
        // Run the host iterator and buffer validation with all reads armed.
        let mut items: Vec<_> = items.into_iter().map(|(r, result)| {
            let result = match result {
                Ok(b) if b.len() as u64 == r.span.len() => Ok(b),
                Ok(_) => Err(Failure::Short(r.span.clone())),
                Err(e) => Err(Failure::Format(e)),
            };
            (r, result)
        }).collect();
        while let Some((last, _)) = items.last() {
            let route = last.origin.as_ref().unwrap().clone();
            let mut replies = vec![];
            while items.last().is_some_and(|(r, _)| Arc::ptr_eq(r.origin.as_ref().unwrap(), &route)) {
                let (mut r, result) = items.pop().unwrap();
                r.origin.take();
                replies.push(Reply { span: r.span.clone(), issued: r.issued, now, result });
            }
            route.land(replies);
        }
    }
}

impl<K: Kinds> Drop for Read<K> {
    fn drop(&mut self) {
        if let Some(route) = self.origin.take() {
            let result = Err(Failure::Dropped(self.span.clone()));
            route.land(vec![Reply { span: self.span.clone(), issued: self.issued, now: 0, result }]);
        }
    }
}

pub(super) struct Reply<K: Kinds> {
    span: Span,
    issued: u64,
    now: u64,
    result: Bytes<K>,
}

pub(super) trait Route<K: Kinds>: Send + Sync {
    fn land(&self, replies: Vec<Reply<K>>);
}

impl<K: Kinds, T: Send> Route<K> for super::Gate<K, T> {
    fn land(&self, replies: Vec<Reply<K>>) {
        let mut state = self.enter();
        let mut bank = lock(&self.bank);
        bank.taken -= replies.len();
        if let State::Live(live) = &mut *state {
            let mut changed = u64::MAX..0;
            for reply in replies { live.io.settle(&mut bank, &self.config.link, reply, &mut changed); }
            drop(bank);
            let before = live.ready.len();
            live.wake(changed);
            for _ in 1..live.ready.len()-before { self.signal(); }
        } else {
            for reply in replies { bank.drawn -= reply.span.len() as usize; }
        }
        self.signal();
    }
}
