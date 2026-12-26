//! The bytes of each source, read once while a scope that asked for them is held.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Mutex;

use super::{Buffer, Failure, Guard, Kinds, Source, Span};

/// The reads that were dropped without landing, each with its ticket.
#[derive(Default)]
pub(super) struct Lost(Mutex<Vec<(Span, u64)>>);

impl Lost {
    pub fn take(&self) -> Vec<(Span, u64)> {
        self.0.lock().map(|mut lost| std::mem::take(&mut *lost)).unwrap_or_default()
    }
}

impl Guard for Lost {
    fn dropped(&self, span: &Span, ticket: u64) {
        if let Ok(mut lost) = self.0.lock() { lost.push((span.clone(), ticket)); }
    }
}

struct Extent<K: Kinds> {
    bytes: Range<u64>,
    /// The read that brings the bytes. The same bytes asked for again, after every scope that
    /// waited for them has left, are another read with another ticket.
    ticket: u64,
    /// None while the read is in flight.
    landed: Option<Result<K::Bytes, Failure<K>>>,
    /// The scopes that asked for any of the bytes.
    scopes: Vec<usize>,
}

pub(super) struct Extents<K: Kinds> {
    by_source: HashMap<Source, Vec<Extent<K>>>,
    /// Landed bytes that a scope still holds.
    pub held: u64,
}

impl<K: Kinds> Default for Extents<K> {
    fn default() -> Self { Self { by_source: HashMap::new(), held: 0 } }
}

fn meet(a: &Range<u64>, b: &Range<u64>) -> bool { a.start < b.end && b.start < a.end }
fn index(n: u64) -> usize { usize::try_from(n).unwrap_or(usize::MAX) }

impl<K: Kinds> Extents<K> {
    /// A scope asks for a span. What no extent covers yet is to be read, each range as one read
    /// with the next ticket after `tickets`.
    pub fn request(&mut self, span: &Span, scope: usize, tickets: &mut u64) -> Vec<(Range<u64>, u64)> {
        let extents = self.by_source.entry(span.source).or_default();
        let (mut at, mut gaps) = (span.bytes.start, vec![]);
        for have in extents.iter_mut().filter(|have| meet(&have.bytes, &span.bytes)) {
            if have.bytes.start > at { gaps.push(at..have.bytes.start); }
            at = at.max(have.bytes.end);
            if !have.scopes.contains(&scope) { have.scopes.push(scope); }
        }
        if at < span.bytes.end { gaps.push(at..span.bytes.end); }
        let gaps: Vec<_> = gaps.into_iter().map(|gap| { *tickets += 1; (gap, *tickets) }).collect();
        extents.extend(gaps.iter().map(|(gap, ticket)| Extent { bytes: gap.clone(), ticket: *ticket, landed: None, scopes: vec![scope] }));
        extents.sort_by_key(|have| have.bytes.start);
        gaps
    }

    /// A read that landed, failed or was dropped settles the extent that waits on that very
    /// read. Nothing if every scope that asked has left, also when the same bytes were asked for
    /// again since: those wait on a read of their own.
    pub fn settle(&mut self, span: &Span, ticket: u64, landed: Result<K::Bytes, Failure<K>>) {
        let extent = self.by_source.get_mut(&span.source).and_then(|list| list.iter_mut().find(|have| have.ticket == ticket));
        let Some(extent) = extent.filter(|extent| extent.landed.is_none()) else { return };
        if landed.is_ok() { self.held += span.len(); }
        extent.landed = Some(landed);
    }

    /// The bytes of a span from the extents that cover it, once all of them have landed.
    pub fn bytes(&self, span: &Span) -> Option<Result<K::Bytes, Failure<K>>> {
        let mut parts = vec![];
        for have in self.by_source.get(&span.source)?.iter().filter(|have| meet(&have.bytes, &span.bytes)) {
            match have.landed.as_ref()? {
                Ok(bytes) => {
                    let cut = span.bytes.start.max(have.bytes.start)..span.bytes.end.min(have.bytes.end);
                    parts.push(bytes.slice(index(cut.start - have.bytes.start)..index(cut.end - have.bytes.start)));
                }
                Err(failure) => return Some(Err(failure.clone())),
            }
        }
        Some(Ok(match parts.len() {
            0 => K::Bytes::empty(),
            1 => parts.remove(0),
            _ => K::Bytes::concat(&parts),
        }))
    }

    /// A scope has left: the bytes that no other scope asked for go with it.
    pub fn release(&mut self, scope: usize) {
        for list in self.by_source.values_mut() {
            for extent in list.iter_mut() { extent.scopes.retain(|other| *other != scope); }
            let gone = |extent: &&Extent<K>| extent.scopes.is_empty() && matches!(extent.landed, Some(Ok(_)));
            self.held -= list.iter().filter(gone).map(|extent| extent.bytes.end - extent.bytes.start).sum::<u64>();
            list.retain(|extent| !extent.scopes.is_empty());
        }
    }
}
