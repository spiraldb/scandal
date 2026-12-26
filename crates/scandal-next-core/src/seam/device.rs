//! A read is the device reservation. Only its issuer can settle it.
//!
//! A reader takes a read before it can complete it, and says when. So the time on the link never
//! includes the wait in a device's queue, and no read lands without it.
use std::sync::Arc;
use smallvec::SmallVec;
use super::{Buffer, Failure, Kinds, Name, Span};

type Bytes<K> = Result<<K as Kinds>::Bytes, Failure<K>>;

#[derive(Clone)]
pub(crate) struct File {
    bytes: SmallVec<[u8; 24]>,
    split: usize,
}

impl From<Name<'_>> for File {
    fn from(n: Name<'_>) -> Self {
        let mut bytes = SmallVec::with_capacity(n.object.len()+n.revision.len());
        bytes.extend_from_slice(n.object);
        bytes.extend_from_slice(n.revision);
        Self { bytes, split: n.object.len() }
    }
}

// The constructor is private to the core. There is no disarm,
// caller-selected destination, or way to mutate the refund amount.
pub struct Read<K: Kinds> {
    head: std::ops::Range<u64>,
    span: Span,
    file: File,
    wanted: u64,
    issued: u64,
    ticket: u64,
    origin: Option<Arc<dyn Route<K>>>,
}

/// A read that a reader has taken. It is the only value that can be completed. Dropped, it fails
/// its bytes as a read does.
pub struct Taken<K: Kinds> {
    read: Read<K>,
    started: u64,
}

impl<K: Kinds> Read<K> {
    pub(crate) fn issue(span: Span, file: File, issued: u64, ticket: u64, origin: Arc<dyn Route<K>>) -> Self {
        let wanted = span.len();
        Self::joined(span,wanted,0..0,file,issued,ticket,origin)
    }
    pub(crate) fn joined(span: Span, wanted: u64, head: std::ops::Range<u64>, file: File, issued: u64, ticket: u64, origin: Arc<dyn Route<K>>) -> Self {
        Self { head, span, wanted, file, issued, ticket, origin: Some(origin) }
    }
    /// First open region at admission to the bank. It may split or close
    /// before submission. The serial reference has no bank.
    pub fn head_at_issue(&self) -> Option<&std::ops::Range<u64>> {
        (!self.head.is_empty()).then_some(&self.head)
    }
    /// Union of requested bytes at issue, excluding any padding in span().
    pub fn wanted_bytes(&self) -> u64 { self.wanted }
    pub fn ticket(&self) -> u64 { self.ticket }
    pub fn issued_ns(&self) -> u64 { self.issued }
    /// A reader takes this read now and starts the transfer. The link is timed from here: the
    /// wait before it is the device's. A time before the issue counts as the issue.
    pub fn take(self, now: u64) -> Taken<K> {
        let started = now.max(self.issued);
        Taken { read: self, started }
    }
    /// False once nobody waits for the bytes. A reader drops such a read instead of taking it.
    pub fn wanted(&self) -> bool { self.origin.as_ref().is_some_and(|route| route.wanted()) }
    pub fn span(&self) -> &Span { &self.span }
    pub fn name(&self) -> Name<'_> {
        let (object,revision) = self.file.bytes.split_at(self.file.split);
        Name { object,revision }
    }
}

impl<K: Kinds> Taken<K> {
    pub fn span(&self) -> &Span { &self.read.span }
    pub fn name(&self) -> Name<'_> { self.read.name() }
    pub fn ticket(&self) -> u64 { self.read.ticket }

    /// Settle this reservation. The bank submits any refill directly to its device.
    pub fn complete(self, result: Result<K::Bytes, K::Error>, now: u64) {
        Self::complete_all([(self, result)], now)
    }

    pub fn complete_all(items: impl IntoIterator<Item=(Self, Result<K::Bytes, K::Error>)>, now: u64) {
        Self::complete_timed(items.into_iter().map(|(r,b)| (r,b,now)))
    }

    /// Settle already arrived reads in arrival order, once per adjacent origin.
    pub fn complete_timed(items: impl IntoIterator<Item=(Self, Result<K::Bytes, K::Error>, u64)>) {
        // Run the host iterator and buffer validation with all reads armed.
        let items: Vec<_> = items.into_iter().map(|(Taken { read: r, started }, result, now)| {
            let result = match result {
                Ok(b) if b.len() as u64 == r.span.len() => Ok(b),
                Ok(_) => Err(Failure::Short(r.span.clone())),
                Err(e) => Err(Failure::Format(e)),
            };
            (r, started, result, now)
        }).collect();
        // In a single-origin packet the consuming map can reuse the
        // validation vector. Keep other origins armed until their turn.
        if let Some((first,..)) = items.first() {
            let route = first.origin.as_ref().unwrap();
            if items.iter().all(|(r,..)| Arc::ptr_eq(r.origin.as_ref().unwrap(),route)) {
                let route = route.clone();
                let replies = items.into_iter().map(|(mut r,started,result,now)| {
                    r.origin.take();
                    Reply { ticket: r.ticket, span: r.span.clone(), issued: r.issued, started, now, result }
                }).collect();
                return route.land(replies);
            }
        }
        let mut items = items.into_iter().peekable();
        while let Some((first,..)) = items.peek() {
            let route = first.origin.as_ref().unwrap().clone();
            let mut replies = Vec::new();
            while let Some((mut r,started,result,now)) = items.next_if(|(r,..)|
                Arc::ptr_eq(r.origin.as_ref().unwrap(), &route)) {
                r.origin.take();
                replies.push(Reply { ticket: r.ticket, span: r.span.clone(), issued: r.issued, started, now, result });
            }
            route.land(replies);
        }
    }
}

impl<K: Kinds> Drop for Read<K> {
    fn drop(&mut self) {
        if let Some(route) = self.origin.take() {
            let result = Err(Failure::Dropped(self.span.clone()));
            route.land(vec![Reply { ticket: self.ticket, span: self.span.clone(), issued: self.issued, started: self.issued, now: self.issued, result }]);
        }
    }
}

pub(crate) struct Reply<K: Kinds> {
    pub ticket: u64,
    pub span: Span,
    pub issued: u64,
    pub started: u64,
    pub now: u64,
    pub result: Bytes<K>,
}

pub(crate) trait Route<K: Kinds>: Send + Sync {
    fn land(self: Arc<Self>, replies: Vec<Reply<K>>);
    fn wanted(&self) -> bool { true }
    fn ask(self: Arc<Self>, _now: u64) -> Vec<Read<K>> { vec![] }
}

impl<K: Kinds> std::fmt::Debug for Read<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Read").field(&self.span).field(&self.ticket).finish()
    }
}

impl<K: Kinds> std::fmt::Debug for Taken<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Taken").field(&self.read.span).field(&self.read.ticket).finish()
    }
}
