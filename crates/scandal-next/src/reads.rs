//! The read registry: what is wanted, in what order to issue it, and who waits for it. It has its
//! own lock. The scan lock may be held when it is taken, never the other way round.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering::*};
use std::sync::{Arc, Weak};

use parking_lot::{Mutex, MutexGuard};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_err};

use crate::plan::Span;
use crate::policy::{Link, MAX_GAP, MAX_READ};
use crate::resolve::Slot;
use crate::scan::{Read, ReadId, Stats};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Class { Required, Evidence, Speculative }

/// Issue order: by class, then by position.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Urgency { pub class: Class, pub at: u64 }

/// A parked task. It is ready when every event it subscribed to has fired and it has been parked.
pub struct Waiter { pub at: u64, count: AtomicUsize }

impl Waiter {
    pub fn new(at: u64) -> Arc<Self> { Arc::new(Self { at, count: AtomicUsize::new(1) }) }
    pub fn subscribe(self: &Arc<Self>) -> Arc<Self> {
        self.count.fetch_add(1, Relaxed);
        Arc::clone(self)
    }
    pub fn subscribed(&self) -> bool { self.count.load(Relaxed) > 1 }
    /// True for the last event.
    pub fn fire(&self) -> bool { self.count.fetch_sub(1, AcqRel) == 1 }
}

pub type Waiters = SmallVec<[Arc<Waiter>; 2]>;

/// A use of some bytes. Dropping the last one withdraws the read, if it was not issued.
pub struct Held { pub id: u64, reads: Arc<Reads> }

impl Drop for Held {
    fn drop(&mut self) { self.reads.release(self.id) }
}

pub enum Bytes { Queued, Flying, Here(ByteBuffer), Failed(VortexError) }

pub struct Entry {
    span: Span,
    refs: usize,
    urgency: Urgency,
    pub bytes: Bytes,
    pub used: bool,
    pub waiters: Waiters,
}

impl Entry {
    pub fn len(&self) -> usize { self.span.len as usize }
}

struct Flight { span: Span, members: Vec<u64>, issued: u64, delivered: u64,
    /// Bytes on the way when it was issued, itself included.
    queue: u64,
}

#[derive(Default)]
pub struct Inner {
    next: u64,
    pub entries: FxHashMap<u64, Entry>,
    spans: FxHashMap<Span, u64>,
    queue: BTreeSet<(Urgency, u64)>,
    /// The queued entries again, by place.
    places: BTreeSet<(u32, u64, u64)>,
    flights: FxHashMap<ReadId, Flight>,
    /// Completions whose waiters are not awake yet.
    completing: usize,
    /// Bytes delivered by all completed reads.
    delivered: u64,
    /// Bytes on the way.
    flying: u64,
    bandwidth: Option<f64>,
    /// Least latency of any read, and the running mean of those issued with less on the way than
    /// the link delivers in that time.
    least: Option<u64>,
    mean: Option<f64>,
    /// When the most recently issued of the completed reads was issued.
    last_issue_seen: Option<u64>,
    closed: bool,
    stats: Stats,
    pub cells: FxHashMap<usize, Weak<Slot>>,
    pub kept: std::collections::VecDeque<(Arc<Slot>, usize)>,
    pub kept_bytes: usize,
}

#[derive(Default)]
pub struct Reads {
    inner: Mutex<Inner>,
    /// Registered, in flight or arrived, and not opened yet.
    pending: AtomicUsize,
    /// The part of `pending` that nobody requires yet.
    speculative: AtomicUsize,
    pub opened: AtomicUsize,
    peak: AtomicUsize,
    /// Pending and opened bytes of leaves in live batches, counted from when the batch is cut.
    pub reserved: AtomicUsize,
}

impl Reads {
    pub fn lock(&self) -> MutexGuard<'_, Inner> { self.inner.lock() }
    pub fn pending(&self) -> usize { self.pending.load(Relaxed) }
    /// Pending bytes that somebody requires or that decide what is required.
    pub fn wanted(&self) -> usize { self.pending().saturating_sub(self.speculative.load(Relaxed)) }

    pub fn note_peak(&self) {
        self.peak.fetch_max(self.pending() + self.opened.load(Relaxed), Relaxed);
    }

    pub fn hold(self: &Arc<Self>, inner: &mut Inner, span: Span, urgency: Urgency) -> Held {
        if let Some(&id) = inner.spans.get(&span) {
            inner.entries.get_mut(&id).unwrap().refs += 1;
            self.raise(inner, id, urgency);
            return Held { id, reads: Arc::clone(self) };
        }
        inner.next += 1;
        let id = inner.next;
        let bytes = if span.len == 0 { Bytes::Here(ByteBuffer::empty()) } else { Bytes::Queued };
        if span.len > 0 {
            inner.queue.insert((urgency, id));
            inner.places.insert((span.object, span.offset, id));
        }
        inner.spans.insert(span, id);
        inner.entries.insert(id, Entry { span, refs: 1, urgency, bytes, used: false, waiters: SmallVec::new() });
        self.pending.fetch_add(span.len as usize, Relaxed);
        if urgency.class == Class::Speculative {
            self.speculative.fetch_add(span.len as usize, Relaxed);
        }
        self.note_peak();
        Held { id, reads: Arc::clone(self) }
    }

    /// Reads are shared, so the most urgent use wins.
    pub fn raise(&self, inner: &mut Inner, id: u64, urgency: Urgency) {
        let entry = inner.entries.get_mut(&id).unwrap();
        if urgency < entry.urgency {
            if matches!(entry.bytes, Bytes::Queued) {
                inner.queue.remove(&(entry.urgency, id));
                inner.queue.insert((urgency, id));
            }
            if entry.urgency.class == Class::Speculative && urgency.class != Class::Speculative {
                self.speculative.fetch_sub(entry.len(), Relaxed);
            }
            entry.urgency = urgency;
        }
    }

    fn release(&self, id: u64) {
        let mut inner = self.inner.lock();
        let Some(entry) = inner.entries.get_mut(&id) else { return };
        entry.refs -= 1;
        if entry.refs > 0 || matches!(entry.bytes, Bytes::Flying) {
            return;
        }
        let removed = self.remove(&mut inner, id);
        drop(inner);
        drop(removed);
    }

    fn remove(&self, inner: &mut Inner, id: u64) -> Option<Entry> {
        let entry = inner.entries.remove(&id)?;
        let len = entry.span.len as usize;
        inner.spans.remove(&entry.span);
        self.pending.fetch_sub(len, Relaxed);
        if entry.urgency.class == Class::Speculative {
            self.speculative.fetch_sub(len, Relaxed);
        }
        match entry.bytes {
            Bytes::Queued => {
                inner.queue.remove(&(entry.urgency, id));
                inner.places.remove(&(entry.span.object, entry.span.offset, id));
                inner.stats.needs_withdrawn += 1;
            }
            Bytes::Here(_) if !entry.used => {
                inner.stats.bytes_wasted += len as u64;
            }
            _ => {}
        }
        Some(entry)
    }

    /// The most urgent reads, each with its registered neighbours.
    pub fn take(&self, max: usize, now: u64) -> Vec<Read> {
        let mut inner = self.inner.lock();
        let inner = &mut *inner;
        let mut out = vec![];
        while out.len() < max && !inner.closed && let Some(&(_, seed)) = inner.queue.first() {
            let (span, members) = inner.group(seed);
            for id in &members {
                let entry = inner.entries.get_mut(id).unwrap();
                entry.bytes = Bytes::Flying;
                inner.queue.remove(&(entry.urgency, *id));
                inner.places.remove(&(entry.span.object, entry.span.offset, *id));
            }
            inner.next += 1;
            let id = ReadId(inner.next);
            inner.flying += u64::from(span.len);
            inner.flights.insert(id, Flight { span, members, issued: now, delivered: inner.delivered, queue: inner.flying });
            out.push(Read { id, span });
        }
        out
    }

    /// The caller fires the waiters and then calls [`Self::settled`].
    pub fn complete(&self, id: ReadId, result: VortexResult<ByteBuffer>, now: u64) -> Waiters {
        let mut dropped = vec![];
        let mut inner = self.inner.lock();
        let mut waiters = Waiters::new();
        inner.completing += 1;
        let Some(flight) = inner.flights.remove(&id) else { return waiters };
        inner.flying -= u64::from(flight.span.len);
        let result = result.and_then(|bytes| {
            if bytes.len() == flight.span.len as usize { Ok(bytes) } else {
                Err(vortex_err!("read of {:?} returned {} bytes", flight.span, bytes.len()))
            }
        });
        let latency = now.saturating_sub(flight.issued);
        if result.is_ok() {
            inner.delivered += u64::from(flight.span.len);
            // While it was out the link was never idle, so this is at most what the link can do.
            let rate = (inner.delivered - flight.delivered) as f64 / latency as f64;
            let most = inner.bandwidth.map_or(rate, |most| most.max(rate));
            let least = inner.least.map_or(latency, |least| least.min(latency));
            (inner.bandwidth, inner.least) = (Some(most), Some(least));
            if flight.queue as f64 <= most * least as f64 {
                inner.mean = Some(inner.mean.map_or(latency as f64, |mean| mean + (latency as f64 - mean) / 8.0));
            }
            inner.last_issue_seen = inner.last_issue_seen.max(Some(flight.issued));
            inner.stats.reads += 1;
            inner.stats.bytes_read += u64::from(flight.span.len);
        }
        let mut covered = flight.span.offset;
        let mut useful = 0;
        for id in flight.members {
            let entry = inner.entries.get_mut(&id).unwrap();
            let start = (entry.span.offset - flight.span.offset) as usize;
            let end = entry.span.offset + u64::from(entry.span.len);
            useful += end.saturating_sub(covered.max(entry.span.offset));
            covered = covered.max(end);
            entry.bytes = match &result {
                Ok(bytes) => Bytes::Here(bytes.slice_unaligned(start..start + entry.span.len as usize)),
                Err(error) => Bytes::Failed(error.clone()),
            };
            waiters.append(&mut entry.waiters);
            if entry.refs == 0 {
                dropped.push(self.remove(&mut inner, id));
            }
        }
        if result.is_ok() {
            inner.stats.bytes_wasted += u64::from(flight.span.len) - useful;
        }
        waiters
    }

    pub fn settled(&self) { self.inner.lock().completing -= 1 }

    /// Reads waiting to be issued, and events that will wake someone.
    pub fn outstanding(&self) -> (usize, usize) {
        let inner = self.inner.lock();
        (inner.queue.len(), inner.flights.len() + inner.completing)
    }

    /// Without the consumption, and the newest issue time known to have completed.
    pub fn link(&self) -> (Link, Option<u64>) {
        let inner = self.inner.lock();
        let latency = inner.mean.map(|mean| mean as u64).or(inner.least);
        (Link { consumption: None, bandwidth: inner.bandwidth, latency }, inner.last_issue_seen)
    }

    /// Issues nothing more, and lets go of cells, which point back here.
    pub fn close(&self) {
        let mut inner = self.inner.lock();
        inner.closed = true;
        let kept = std::mem::take(&mut inner.kept);
        drop(inner);
        drop(kept);
    }

    pub fn stats(&self) -> Stats {
        Stats { peak_bytes: self.peak.load(Relaxed), ..self.inner.lock().stats.clone() }
    }
}

impl Inner {
    fn group(&self, seed: u64) -> (Span, Vec<u64>) {
        let Span { object, offset, len } = self.entries[&seed].span;
        let (mut start, mut end) = (offset, offset + u64::from(len));
        // Bytes nobody asked for. Overlap and bridging both count on the outer edges only.
        let mut gaps = 0;
        let mut members = vec![seed];
        let mut join = |id: u64, right: bool| {
            let span = self.entries[&id].span;
            let (from, to) = (span.offset, span.offset + u64::from(span.len));
            let gap = if right { from.saturating_sub(end) } else { start.saturating_sub(to) };
            let (new_start, new_end) = (start.min(from), end.max(to));
            let size = new_end - new_start;
            if gap > MAX_GAP || size > MAX_READ || gap > 0 && (gaps + gap) * 2 > size {
                return false;
            }
            (start, end, gaps) = (new_start, new_end, gaps + gap);
            members.push(id);
            true
        };
        let after = (object, offset, seed + 1)..(object + 1, 0, 0);
        let _ = self.places.range(after).try_for_each(|&(_, _, id)| join(id, true).then_some(()));
        let before = (object, 0, 0)..(object, offset, seed);
        let _ = self.places.range(before).rev().try_for_each(|&(_, _, id)| join(id, false).then_some(()));
        members.sort_unstable_by_key(|id| self.entries[id].span.offset);
        (Span { object, offset: start, len: (end - start) as u32 }, members)
    }
}
