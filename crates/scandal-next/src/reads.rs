//! The read registry: what is wanted, in what order to issue it, and who waits for it. It has its
//! own lock. The scan lock may be held when it is taken, never the other way round.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Weak};

use parking_lot::{Mutex, MutexGuard};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_err};

use crate::plan::Span;
use crate::policy::{Link, MAX_GAP, MAX_READ};
use crate::resolve::Slot;
use crate::scan::{LinkEstimate, Read, ReadId, Stats};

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
pub struct Held { pub id: u64, reads: Option<Arc<Reads>> }

impl Held {
    /// Drops it for a caller that has the registry locked. Drop the result after the lock.
    pub fn release(&mut self, inner: &mut Inner) -> Option<Entry> { self.reads.take()?.release(inner, self.id) }
}

impl Drop for Held {
    fn drop(&mut self) {
        if let Some(reads) = self.reads.take() {
            let entry = reads.release(&mut reads.lock(), self.id);
            drop(entry);
        }
    }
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
    /// Bytes delivered by all completed reads.
    delivered: u64,
    /// Bytes on the way.
    flying: u64,
    /// Most delivered in the lifetime of any read.
    bandwidth: Option<f64>,
    /// The bandwidth is not the host's estimate any more.
    measured: bool,
    /// Mean time and queue of the reads issued with the least on the way.
    alone: Option<(f64, f64)>,
    estimate: Option<LinkEstimate>,
    pub closed: bool,
    stats: Stats,
    pub cells: FxHashMap<usize, Weak<Slot>>,
    /// Resolved cells, and bytes read for some, that nobody needs to be using.
    pub kept: std::collections::VecDeque<Arc<Slot>>,
}

/// Not a bandwidth or a latency.
const UNKNOWN: u64 = u64::MAX;

#[derive(Default)]
pub struct Reads {
    inner: Mutex<Inner>,
    /// Registered, in flight or arrived, and not opened yet.
    pending: AtomicUsize,
    /// The part of `pending` that some batch or refinement cannot do without.
    required: AtomicUsize,
    pub opened: AtomicUsize,
    peak: AtomicUsize,
    /// What counts against the memory limit: pending and opened bytes of leaves in live batches,
    /// from when the batch is cut, and resolved cells.
    pub reserved: AtomicUsize,
    /// A copy of the bandwidth, as bits, and the latency, so that a claim does not need the
    /// registry lock.
    bandwidth: AtomicU64,
    latency: AtomicU64,
    /// Completions whose waiters are not awake yet.
    completing: AtomicUsize,
    /// There are queued reads that the host has not been told about.
    news: AtomicBool,
}

impl Reads {
    pub fn new(estimate: Option<LinkEstimate>) -> Arc<Self> {
        let bandwidth = estimate.map(|link| link.bytes_per_s as f64 / 1e9);
        let inner = Inner { estimate, bandwidth, ..Default::default() };
        let reads = Self::default();
        reads.publish(&inner);
        *reads.lock() = inner;
        Arc::new(reads)
    }

    pub fn lock(&self) -> MutexGuard<'_, Inner> { self.inner.lock() }
    pub fn pending(&self) -> usize { self.pending.load(Relaxed) }
    pub fn required(&self) -> usize { self.required.load(Relaxed) }

    pub fn note_peak(&self) {
        self.peak.fetch_max(self.pending() + self.opened.load(Relaxed), Relaxed);
    }

    pub fn hold(self: &Arc<Self>, inner: &mut Inner, span: Span, urgency: Urgency) -> Held {
        if let Some(&id) = inner.spans.get(&span) {
            inner.entries.get_mut(&id).unwrap().refs += 1;
            self.raise(inner, id, urgency);
            return Held { id, reads: Some(Arc::clone(self)) };
        }
        inner.next += 1;
        let id = inner.next;
        let bytes = if span.len == 0 { Bytes::Here(ByteBuffer::empty()) } else { Bytes::Queued };
        if span.len > 0 {
            inner.queue.insert((urgency, id));
            inner.places.insert((span.object, span.offset, id));
            self.news.store(true, Relaxed);
        }
        inner.spans.insert(span, id);
        inner.entries.insert(id, Entry { span, refs: 1, urgency, bytes, used: false, waiters: SmallVec::new() });
        self.pending.fetch_add(span.len as usize, Relaxed);
        if urgency.class == Class::Required {
            self.required.fetch_add(span.len as usize, Relaxed);
        }
        self.note_peak();
        Held { id, reads: Some(Arc::clone(self)) }
    }

    /// Reads are shared, so the most urgent use wins.
    pub fn raise(&self, inner: &mut Inner, id: u64, urgency: Urgency) {
        let entry = inner.entries.get_mut(&id).unwrap();
        if urgency < entry.urgency {
            if matches!(entry.bytes, Bytes::Queued) {
                inner.queue.remove(&(entry.urgency, id));
                inner.queue.insert((urgency, id));
            }
            if entry.urgency.class != Class::Required && urgency.class == Class::Required {
                self.required.fetch_add(entry.len(), Relaxed);
            }
            entry.urgency = urgency;
        }
    }

    /// Nobody waits for these bytes any more, but they are kept.
    pub fn demote(&self, inner: &mut Inner, id: u64) {
        let entry = inner.entries.get_mut(&id).unwrap();
        if entry.urgency.class == Class::Required {
            self.required.fetch_sub(entry.len(), Relaxed);
        }
        entry.urgency = Urgency { class: Class::Speculative, at: u64::MAX };
    }

    fn release(&self, inner: &mut Inner, id: u64) -> Option<Entry> {
        let entry = inner.entries.get_mut(&id)?;
        entry.refs -= 1;
        if entry.refs > 0 || matches!(entry.bytes, Bytes::Flying) {
            return None;
        }
        self.remove(inner, id)
    }

    fn remove(&self, inner: &mut Inner, id: u64) -> Option<Entry> {
        let entry = inner.entries.remove(&id)?;
        let len = entry.span.len as usize;
        inner.spans.remove(&entry.span);
        self.pending.fetch_sub(len, Relaxed);
        if entry.urgency.class == Class::Required {
            self.required.fetch_sub(len, Relaxed);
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
            let mut covered = 0;
            for id in &members {
                let entry = inner.entries.get_mut(id).unwrap();
                let end = entry.span.offset + u64::from(entry.span.len);
                inner.stats.bytes_overlapping += end.min(covered).saturating_sub(entry.span.offset);
                covered = covered.max(end);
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
        self.news.store(max > 0 && !inner.closed && !inner.queue.is_empty(), Relaxed);
        out
    }

    /// The caller fires the waiters and then calls [`Self::settled`].
    pub fn complete(&self, id: ReadId, result: VortexResult<ByteBuffer>, now: u64) -> Waiters {
        let mut dropped = vec![];
        let mut inner = self.inner.lock();
        let mut waiters = Waiters::new();
        self.completing.fetch_add(1, Relaxed);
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
            inner.saw_rate(rate, flight.queue);
            inner.saw_latency(latency, flight.queue);
            self.publish(&inner);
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
            let bridged = u64::from(flight.span.len) - useful;
            inner.stats.bytes_wasted += bridged;
            inner.stats.bytes_bridged += bridged;
        }
        waiters
    }

    /// Whether the host has to be told of queued reads. It is, once for each true.
    pub fn take_news(&self) -> bool { self.news.load(Relaxed) && self.news.swap(false, Relaxed) }

    pub fn settled(&self) { self.completing.fetch_sub(1, Relaxed); }

    /// Whether a read is waiting to be issued or will still wake someone.
    pub fn any_outstanding(&self) -> bool {
        let inner = self.inner.lock();
        !inner.queue.is_empty() || !inner.flights.is_empty() || self.completing.load(Relaxed) > 0
    }

    /// Without the consumption.
    pub fn link(&self) -> Link {
        let known = |bits: &AtomicU64| Some(bits.load(Relaxed)).filter(|bits| *bits != UNKNOWN);
        Link { consumption: None, bandwidth: known(&self.bandwidth).map(f64::from_bits), latency: known(&self.latency) }
    }

    fn publish(&self, inner: &Inner) {
        self.bandwidth.store(inner.bandwidth.map_or(UNKNOWN, f64::to_bits), Relaxed);
        self.latency.store(inner.latency().unwrap_or(UNKNOWN), Relaxed);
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
    /// Without the time that the bytes ahead of a read and its own took.
    fn latency(&self) -> Option<u64> {
        let (Some((time, queue)), Some(bandwidth)) = (self.alone, self.bandwidth) else {
            return self.estimate.map(|link| link.latency_ns);
        };
        // The bandwidth starts out much too low, and then would explain all of it.
        Some((time - queue / bandwidth).max(time / 2.0) as u64)
    }

    fn saw_latency(&mut self, time: u64, queue: u64) {
        let (time, queue) = (time as f64, queue as f64);
        self.alone = match self.alone {
            Some((_, least)) if queue > least * 2.0 => return,
            Some((mean, least)) if queue * 2.0 > least => Some((mean + (time - mean) / 8.0, least + (queue - least) / 8.0)),
            _ => Some((time, queue)),
        };
    }

    /// `queue` is what was on the way when the read was issued.
    fn saw_rate(&mut self, rate: f64, queue: u64) {
        let slower = self.bandwidth.is_some_and(|most| {
            // With less on the way the scan was the limit, not the link.
            let full = queue as f64 >= most * self.latency().unwrap_or(0) as f64;
            rate < most && (self.measured || !full)
        });
        if !slower {
            (self.bandwidth, self.measured) = (Some(rate), true);
        }
    }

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
