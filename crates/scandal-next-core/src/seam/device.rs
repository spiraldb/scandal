//! A read is the device reservation. Only its issuer can settle it.
use std::sync::Arc;
use smallvec::SmallVec;
use super::{Buffer, Failure, Kinds, Name, Span};

type Bytes<K> = Result<<K as Kinds>::Bytes, Failure<K>>;

#[derive(Clone)]
pub(crate) struct File {
    object: SmallVec<[u8; 16]>,
    revision: SmallVec<[u8; 8]>,
}

impl From<Name<'_>> for File {
    fn from(n: Name<'_>) -> Self { Self { object: n.object.into(), revision: n.revision.into() } }
}

// The constructor is private to the core. There is no disarm,
// caller-selected destination, or way to mutate the refund amount.
pub struct Read<K: Kinds> {
    span: Span,
    file: File,
    issued: u64,
    ticket: u64,
    origin: Option<Arc<dyn Route<K>>>,
}

impl<K: Kinds> Read<K> {
    pub(crate) fn issue(span: Span, file: File, issued: u64, ticket: u64, origin: Arc<dyn Route<K>>) -> Self {
        Self { span, file, issued, ticket, origin: Some(origin) }
    }
    pub fn ticket(&self) -> u64 { self.ticket }
    pub fn issued_ns(&self) -> u64 { self.issued }
    pub fn span(&self) -> &Span { &self.span }
    pub fn name(&self) -> Name<'_> { Name { object: &self.file.object, revision: &self.file.revision } }

    /// Start all returned reads, including those of other scans sharing the bank.
    pub fn complete(self, result: Result<K::Bytes, K::Error>, now: u64) -> Vec<Self> {
        Self::complete_all([(self, result)], now)
    }

    pub fn complete_all(items: impl IntoIterator<Item=(Self, Result<K::Bytes, K::Error>)>, now: u64) -> Vec<Self> {
        Self::complete_timed(items.into_iter().map(|(r,b)| (r,b,now)))
    }

    /// Settle already arrived reads in arrival order, once per adjacent origin.
    pub fn complete_timed(items: impl IntoIterator<Item=(Self, Result<K::Bytes, K::Error>, u64)>) -> Vec<Self> {
        // Run the host iterator and buffer validation with all reads armed.
        let mut items: Vec<_> = items.into_iter().map(|(r, result, now)| {
            let result = match result {
                Ok(b) if b.len() as u64 == r.span.len() => Ok(b),
                Ok(_) => Err(Failure::Short(r.span.clone())),
                Err(e) => Err(Failure::Format(e)),
            };
            (r, result, now)
        }).collect();
        let mut reads = vec![];
        items.reverse();
        while let Some((last, _, _)) = items.last() {
            let route = last.origin.as_ref().unwrap().clone();
            let mut replies = vec![];
            while items.last().is_some_and(|(r, _, _)| Arc::ptr_eq(r.origin.as_ref().unwrap(), &route)) {
                let (mut r, result, now) = items.pop().unwrap();
                r.origin.take();
                replies.push(Reply { ticket: r.ticket, span: r.span.clone(), issued: r.issued, now, result });
            }
            reads.extend(route.land(replies, true));
        }
        reads
    }
}

impl<K: Kinds> Drop for Read<K> {
    fn drop(&mut self) {
        if let Some(route) = self.origin.take() {
            let result = Err(Failure::Dropped(self.span.clone()));
            route.land(vec![Reply { ticket: self.ticket, span: self.span.clone(), issued: self.issued, now: 0, result }], false);
        }
    }
}

pub(crate) struct Reply<K: Kinds> {
    pub ticket: u64,
    pub span: Span,
    pub issued: u64,
    pub now: u64,
    pub result: Bytes<K>,
}

pub(crate) trait Route<K: Kinds>: Send + Sync {
    fn land(self: Arc<Self>, replies: Vec<Reply<K>>, refill: bool) -> Vec<Read<K>>;
    fn ask(self: Arc<Self>, _now: Option<u64>) -> Vec<Read<K>> { vec![] }
}

impl<K: Kinds> std::fmt::Debug for Read<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Read").field(&self.span).field(&self.ticket).finish()
    }
}
