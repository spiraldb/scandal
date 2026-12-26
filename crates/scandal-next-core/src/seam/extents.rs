//! The bytes of each source, read once while an entry that asked for them is held.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::{Arc,Mutex};

use super::{Buffer, Failure, Reply, Route, Kinds, Source, Span};

pub(super) struct Returns<K: Kinds>(pub Mutex<Vec<Reply<K>>>);

impl<K: Kinds> Route<K> for Returns<K> {
    fn land(self: Arc<Self>, replies: Vec<Reply<K>>) {
        self.0.lock().unwrap().extend(replies);
    }
}

#[derive(Clone)]
struct Extent<K: Kinds> {
    ticket: u64,
    flight: Range<u64>,
    bytes: Range<u64>,
    /// None while the read is in flight.
    landed: Option<Result<K::Bytes, Failure<K>>>,
    /// The entries that asked for any of the bytes.
    entries: Vec<usize>,
}

pub(super) struct Extents<K: Kinds> {
    by_source: HashMap<Source, Vec<Extent<K>>>,
    /// Landed bytes that a entry still holds.
    pub held: u64,
}

impl<K: Kinds> Default for Extents<K> {
    fn default() -> Self { Self { by_source: HashMap::new(), held: 0 } }
}

fn meet(a: &Range<u64>, b: &Range<u64>) -> bool { a.start < b.end && b.start < a.end }
fn index(n: u64) -> usize { usize::try_from(n).unwrap_or(usize::MAX) }

impl<K: Kinds> Extents<K> {
    /// Serial issues holes separately. Count their union, including neither
    /// pending reads nor landed bytes, without registering a consumer.
    pub fn cost(&self, spans: &[Span]) -> i128 {
        let mut asks = spans.to_vec();
        asks.sort_unstable_by_key(|s| (s.source, s.bytes.start));
        let mut bytes = 0;
        for group in asks.chunk_by(|a,b| a.source == b.source) {
            let held = self.by_source.get(&group[0].source).map_or(&[][..], Vec::as_slice);
            let mut end = 0;
            for span in group {
                let start = end.max(span.bytes.start);
                end = end.max(span.bytes.end);
                if start >= end { continue }
                bytes += i128::from(end - start);
                let first = held.partition_point(|e| e.bytes.end <= start);
                for e in &held[first..] {
                    if e.bytes.start >= end { break }
                    bytes -= i128::from(end.min(e.bytes.end) - start.max(e.bytes.start));
                }
            }
        }
        bytes
    }

    /// A entry asks for a span. What no extent covers yet is to be read, each range as one read.
    pub fn request(&mut self, span: &Span, entry: usize, first: u64) -> Vec<Range<u64>> {
        let extents = self.by_source.entry(span.source).or_default();
        for at in [span.bytes.start,span.bytes.end] {
            if let Some(i) = extents.iter().position(|e| e.bytes.start < at && at < e.bytes.end) {
                let mut right = extents[i].clone();
                right.bytes.start = at;
                extents[i].bytes.end = at;
                extents.insert(i+1,right);
            }
        }
        let (mut at, mut gaps) = (span.bytes.start, vec![]);
        for have in extents.iter_mut().filter(|have| meet(&have.bytes, &span.bytes)) {
            if have.bytes.start > at { gaps.push(at..have.bytes.start); }
            at = at.max(have.bytes.end);
            if !have.entries.contains(&entry) { have.entries.push(entry); }
        }
        if at < span.bytes.end { gaps.push(at..span.bytes.end); }
        extents.extend(gaps.iter().enumerate().map(|(i,gap)| Extent { ticket: first+i as u64, flight: gap.clone(), bytes: gap.clone(), landed: None, entries: vec![entry] }));
        extents.sort_by_key(|have| have.bytes.start);
        gaps
    }

    /// A read that landed, failed or was dropped. Nothing if every entry that asked has left.
    pub fn settle(&mut self, ticket: u64, span: &Span, landed: Result<K::Bytes, Failure<K>>) {
        let Some(list) = self.by_source.get_mut(&span.source) else { return };
        let mut first = true;
        for extent in list.iter_mut().filter(|e| e.ticket == ticket) {
            if first && landed.is_ok() { self.held += span.len(); }
            extent.landed = Some(landed.clone());
            first = false;
        }
    }

    /// The bytes of a span from the extents that cover it, once all of them have landed.
    pub fn bytes(&self, span: &Span) -> Option<Result<K::Bytes, Failure<K>>> {
        let mut parts = vec![];
        let mut missing = false;
        for have in self.by_source.get(&span.source)?.iter().filter(|have| meet(&have.bytes, &span.bytes)) {
            let Some(result) = have.landed.as_ref() else {
                missing = true;
                continue;
            };
            match result {
                Ok(bytes) => {
                    let cut = span.bytes.start.max(have.bytes.start)..span.bytes.end.min(have.bytes.end);
                    parts.push(bytes.slice(index(cut.start - have.flight.start)..index(cut.end - have.flight.start)));
                }
                Err(failure) => return Some(Err(failure.clone())),
            }
        }
        if missing { return None; }
        Some(Ok(match parts.len() {
            0 => K::Bytes::empty(),
            1 => parts.remove(0),
            _ => K::Bytes::concat(&parts),
        }))
    }

    /// An entry has left: the bytes that no other entry asked for go with it.
    pub fn release(&mut self, entry: usize) {
        for list in self.by_source.values_mut() {
            for extent in list.iter_mut() { extent.entries.retain(|other| *other != entry); }
            let mut removed = HashMap::new();
            for e in list.iter().filter(|e| e.entries.is_empty() && matches!(e.landed,Some(Ok(_)))) {
                removed.insert(e.ticket,e.flight.end-e.flight.start);
            }
            for e in list.iter().filter(|e| !e.entries.is_empty()) { removed.remove(&e.ticket); }
            self.held -= removed.values().sum::<u64>();
            list.retain(|extent| !extent.entries.is_empty());
        }
    }
}
