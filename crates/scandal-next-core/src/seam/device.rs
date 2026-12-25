//! Reads in flight and the host's side of them.

use std::fmt::{self, Debug};
use std::sync::Arc;

use super::{Name, Source, Span};

/// Told of a read that was dropped without landing. Given by the core that issues the read and
/// seen by nobody else.
pub trait Guard: Send + Sync {
    fn dropped(&self, span: &Span, ticket: u64);
}

/// A read in flight. Made by a core with the time of issue, owned by the device until it lands:
/// the host gives it back to the core with the bytes and the time, which is what the link's
/// latency and bandwidth are measured from. A device that drops it instead tells the core's
/// guard, so that the core can report `Failure::Dropped`.
pub struct Read {
    pub span: Span,
    pub issued_ns: u64,
    ticket: u64,
    guard: Option<Arc<dyn Guard>>,
}

impl Read {
    /// A read that nobody is told of if it is dropped.
    pub fn new(span: Span, issued_ns: u64, ticket: u64) -> Self {
        Self { span, issued_ns, ticket, guard: None }
    }

    pub fn guarded(span: Span, issued_ns: u64, ticket: u64, guard: Arc<dyn Guard>) -> Self {
        Self { span, issued_ns, ticket, guard: Some(guard) }
    }

    /// The core's number for this flight.
    pub fn ticket(&self) -> u64 {
        self.ticket
    }

    /// The read has landed: its span and ticket. The guard is told nothing.
    pub fn landed(mut self) -> (Span, u64) {
        self.guard = None;
        (self.span.clone(), self.ticket)
    }
}

impl Drop for Read {
    fn drop(&mut self) {
        if let Some(guard) = self.guard.take() {
            guard.dropped(&self.span, self.ticket);
        }
    }
}

impl Debug for Read {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Read({:?}, issued {}, ticket {})", self.span, self.issued_ns, self.ticket)
    }
}

/// The host's side of I/O. A core submits the reads of one turn in one call and never waits.
pub trait Device {
    /// `name` says what a source of these reads is called, from the scope that brings it, and is
    /// lent for the call: a device that reads later copies what it needs. A source without a
    /// name has lost its scope, and nobody waits for its bytes: the device lets go of the read.
    fn submit<'n>(&mut self, reads: Vec<Read>, name: &'n dyn Fn(Source) -> Option<Name<'n>>);
}
