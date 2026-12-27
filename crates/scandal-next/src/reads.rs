//! The read registry: the bytes that still have to travel, as runs of neighbours, and the order to
//! issue them in. It knows nothing of bytes that have arrived. Those belong to the slots that asked.

use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::Ordering::*;
use std::sync::{Arc, OnceLock, Weak};

use rustc_hash::FxHashMap;
use smallvec::{SmallVec, smallvec};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::plan::{Retained, Span};
use crate::policy::{Estimator, Link, MAX_READ, RAISE_LOOKS, WARMUP_BYTES};
use crate::resolve::Slot;
use crate::scan::{LinkEstimate, Stats};
use crate::sync::{AtomicU64, AtomicUsize, Mutex, Operation, lock};

type RetainedByObject = FxHashMap<u32, Vec<(usize, Retained)>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Class {
    Required,
    Evidence,
    Speculative,
}

/// Issue order: by class, then by position.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Urgency {
    pub class: Class,
    pub at: u64,
}

/// Wake once after parking and all events (data), the first event (evidence),
/// or a required failure. The latter two share the early readiness bit.
pub struct Waiter {
    pub at: u64,
    /// Events that have not happened, and the bits below.
    left: AtomicUsize,
    first: bool,
    reads: Weak<Reads>,
}

const RUNNING: usize = 1 << (usize::BITS - 1);
const READY: usize = RUNNING >> 1;

impl Waiter {
    pub fn new(at: u64, reads: &Arc<Reads>) -> Arc<Self> {
        Arc::new(Self {
            at,
            first: false,
            left: AtomicUsize::new(RUNNING),
            reads: Arc::downgrade(reads),
        })
    }
    pub fn first(at: u64, reads: &Arc<Reads>) -> Arc<Self> {
        Arc::new(Self {
            at,
            first: true,
            left: AtomicUsize::new(RUNNING | 1),
            reads: Arc::downgrade(reads),
        })
    }
    pub fn subscribe(self: &Arc<Self>) -> Event {
        if !self.first {
            self.left.fetch_add(1, Relaxed);
        }
        Event(Arc::clone(self))
    }
    /// Parks it. True if it is ready already.
    pub fn park(&self) -> bool {
        let before = self.left.fetch_and(!RUNNING, AcqRel);
        before == RUNNING || before & READY != 0
    }
    pub fn ready(self: &Arc<Self>) {
        let before = self.left.fetch_or(READY, AcqRel);
        if before != 0 && before & (RUNNING | READY) == 0 {
            self.wake();
        }
    }
    fn wake(self: &Arc<Self>) {
        if let Some(reads) = self.reads.upgrade() {
            reads
                .woken
                .lock()
                .iter_mut()
                .for_each(|woken| woken.push(Arc::clone(self)));
        }
    }
}

/// Something that a task waits for. It has happened when this is dropped: delivered, failed, or given up
/// because nobody needs it any more. So no way for a slot to end can forget who waits for it.
pub struct Event(Arc<Waiter>);

impl Event {
    pub fn fail(self) {
        self.0.ready()
    }
    /// Another source already woke this explorer. Do not accumulate one guard per earlier wake.
    pub fn stale(&self) -> bool {
        self.0.first && self.0.left.load(Acquire) & READY != 0
    }
}

impl Drop for Event {
    fn drop(&mut self) {
        if self.0.first {
            self.0.ready();
        } else if self.0.left.fetch_sub(1, AcqRel) == 1 {
            self.0.wake();
        }
    }
}

/// Bytes that some slot waits for. A slot that is dropped, or finishes without them, withdraws them.
pub struct Member {
    pub span: Span,
    pub slot: Weak<Slot>,
}

impl Member {
    fn urgency(&self) -> Option<Urgency> {
        self.slot.upgrade()?.urgency(self.span)
    }
}

/// Spans of one object without a gap between them, registered and withdrawn as one.
struct Run {
    span: Span,
    urgency: Urgency,
    members: SmallVec<[Member; 1]>,
}

/// A read that the host has.
pub struct Flight {
    /// The most urgent task that waits for it.
    pub at: u64,
    pub span: Span,
    members: Vec<Member>,
    /// What [`Slot::issued`] said of each.
    late: Vec<bool>,
    /// Alive for as long as their bytes are on the way. Those take up the link whether anybody still
    /// wants them or not, and whoever asks for a shared value next should not have to read it again.
    _slots: Vec<Arc<Slot>>,
    issued: u64,
}

#[derive(Default)]
struct Inner {
    next: u64,
    /// Queued ones only.
    runs: FxHashMap<u64, Run>,
    queue: BTreeSet<(Urgency, u64)>,
    /// The queued runs again, by place.
    places: BTreeSet<(u32, u64, u64)>,
    /// Bytes of queued runs.
    waiting: u64,
    estimator: Estimator,
    closed: bool,
    stats: Stats,
}

/// The shared values of a scan. Only `Reads::woken` may be locked while this is.
#[derive(Default)]
pub struct Cells {
    pub slots: FxHashMap<usize, Weak<Slot>>,
    /// Resolved cells, and bytes read for some, that nobody needs to be using.
    pub kept: VecDeque<Arc<Slot>>,
    pub closed: bool,
}

/// Changes to the sums below. Collected, because every core that adds to a sum has to fetch it from
/// the one before.
#[derive(Default)]
pub struct Tally {
    pub pending: isize,
    pub required: isize,
    pub live: isize,
    pub reserved: isize,
    pub gone: isize,
    pub wasted: usize,
}

/// What a scan that has ended still had, to be dropped outside its lock. Slots point back to the registry,
/// so they have to let go of each other.
pub struct Closed {
    left: Vec<Arc<Slot>>,
    _kept: VecDeque<Arc<Slot>>,
    _runs: FxHashMap<u64, Run>,
}

impl Drop for Closed {
    fn drop(&mut self) {
        self.left.iter().for_each(|slot| slot.abandon());
    }
}

pub type Lend = Arc<dyn Fn(Span) -> Option<ByteBuffer> + Send + Sync>;

#[derive(Default)]
pub struct Reads {
    /// Bytes that the host has in memory never come here.
    pub lend: Option<Lend>,
    pub retained: OnceLock<Mutex<RetainedByObject>>,
    /// Only slots may be locked while this is, and the cells, by a slot whose last user goes meanwhile.
    inner: Mutex<Inner>,
    pub cells: Mutex<Cells>,
    /// Tasks whose last event has happened, until somebody readies them. None once closed. Taken last
    /// of all locks.
    woken: Mutex<Option<Vec<Arc<Waiter>>>>,
    /// Asked for and not opened yet: registered, in flight, or arrived for somebody who wants them.
    pending: AtomicUsize,
    /// The part of `pending` that some batch or refinement cannot do without.
    required: AtomicUsize,
    /// Registered byte inputs until released, plus the declared weights of opened values.
    live: AtomicUsize,
    peak: AtomicUsize,
    /// What counts against the memory limit: pending and opened bytes of leaves in live batches,
    /// from when the batch is cut, and resolved cells.
    reserved: AtomicUsize,
    /// Members that nobody waits for any more and that are still in a run or a flight.
    gone: AtomicUsize,
    wasted: AtomicUsize,
    /// A copy of the bandwidth, as bits, and the latency, so that a claim does not need the
    /// registry lock.
    bandwidth: AtomicU64,
    latency: AtomicU64,
    /// Queued runs, and reads whose waiters are not awake yet.
    queued: AtomicUsize,
    flights: AtomicUsize,
}

impl Reads {
    pub fn new(estimate: LinkEstimate, lend: Option<Lend>) -> Arc<Self> {
        let reads = Self {
            lend,
            ..Default::default()
        };
        reads.publish(estimate.bytes_per_s as f64 / 1e9, estimate.latency_ns);
        *reads.woken.lock() = Some(vec![]);
        Arc::new(reads)
    }

    pub fn pending(&self) -> usize {
        sum(&self.pending)
    }
    pub fn required(&self) -> usize {
        sum(&self.required)
    }
    pub fn reserved(&self) -> usize {
        sum(&self.reserved)
    }

    pub fn count(&self, tally: Tally) {
        let Tally {
            pending,
            required,
            live,
            reserved,
            gone,
            wasted,
        } = tally;
        let sums = [
            (&self.pending, pending),
            (&self.required, required),
            (&self.reserved, reserved),
            (&self.gone, gone),
            (&self.wasted, wasted as isize),
        ];
        for (sum, change) in sums.into_iter().filter(|(_, change)| *change != 0) {
            sum.fetch_add(change as usize, AcqRel);
        }
        if live != 0 {
            let before = self.live.fetch_add(live as usize, Relaxed) as isize;
            if live > 0 {
                self.peak
                    .fetch_max((before + live).max(0) as usize, Relaxed);
            }
        }
    }

    /// Queues what slots wait for, all at once so that neighbours are issued together, and moves up
    /// what has become more urgent. Returns whether anything was queued.
    pub fn register(&self, members: Vec<(Member, Urgency)>, raised: Vec<(Span, Urgency)>) -> bool {
        if members.is_empty() && raised.is_empty() {
            return false;
        }
        let runs = join(members);
        let any = !runs.is_empty();
        let mut inner = lock(&self.inner, Operation::Register);
        if inner.closed {
            return false;
        }
        for mut run in runs {
            // A raise since they were asked for did not find them here.
            run.urgency = run
                .members
                .iter()
                .filter_map(Member::urgency)
                .fold(run.urgency, Urgency::min);
            self.queue(&mut inner, run);
        }
        for (span, urgency) in raised {
            inner.raise(span, urgency);
        }
        any
    }

    fn queue(&self, inner: &mut Inner, run: Run) {
        inner.next += 1;
        let id = inner.next;
        inner.queue.insert((run.urgency, id));
        inner.places.insert((run.span.object, run.span.offset, id));
        inner.waiting += u64::from(run.span.len);
        inner.runs.insert(id, run);
        self.queued.fetch_add(1, SeqCst);
    }

    fn unqueue(&self, inner: &mut Inner, id: u64) -> Run {
        let run = inner.runs.remove(&id).unwrap();
        inner.waiting -= u64::from(run.span.len);
        inner.queue.remove(&(run.urgency, id));
        inner.places.remove(&(run.span.object, run.span.offset, id));
        self.queued.fetch_sub(1, SeqCst);
        run
    }

    /// The most urgent read, and up to `max` in all that the same task waits for. Each has its registered
    /// neighbours with it, across gaps of up to `gap`. Without `optional` only what is required.
    pub fn take(&self, max: usize, gap: u64, now: u64, optional: bool) -> Vec<Flight> {
        let mut flights: Vec<Flight> = vec![];
        if !self.has_queued() {
            return flights;
        }
        // Outlives the lock.
        let mut unused = vec![];
        let mut guard = lock(&self.inner, Operation::Issue);
        let inner = &mut *guard;
        while flights.len() < max
            && !inner.closed
            && let Some(&(Urgency { at, class }, seed)) = inner.queue.first()
        {
            if !optional && class != Class::Required
                || flights.first().is_some_and(|first| first.at != at)
            {
                break;
            }
            let (span, runs) = inner.group(seed, gap, optional);
            // An earlier raise may have promoted only one member of a joined run.
            // Let the informed explorer run before issuing a mixed request.
            if !optional
                && runs.iter().any(|id| {
                    inner.runs[id]
                        .members
                        .iter()
                        .any(|member| member.urgency().is_none_or(|u| u.class != Class::Required))
                })
            {
                break;
            }
            // First of all, because a batch that goes away now takes back what its bytes count for.
            let mut slots = vec![];
            let stale = runs.iter().copied().find(|id| {
                !inner.runs[id].members.iter().all(|member| {
                    let slot = member.slot.upgrade();
                    let is_wanted = slot.as_ref().is_some_and(|slot| slot.wanted());
                    slots.extend(slot);
                    is_wanted
                })
            });
            if let Some(id) = stale {
                unused.append(&mut slots);
                self.withdraw(inner, id);
                continue;
            }
            // Before the runs leave the queue, or it would look as if nothing were on its way.
            self.flights.fetch_add(1, SeqCst);
            let members: Vec<_> = runs
                .into_iter()
                .flat_map(|id| self.unqueue(inner, id).members)
                .collect();
            let late = members
                .iter()
                .zip(&slots)
                .map(|(member, slot)| slot.issued(member.span))
                .collect();
            flights.push(Flight {
                at,
                span,
                members,
                late,
                _slots: slots,
                issued: now,
            });
        }
        flights
    }

    /// A read that was not done. What a slot still waits for is queued again. The caller then calls
    /// [`Self::settled`].
    pub fn back(&self, flight: Flight) {
        let mut tally = Tally::default();
        let left: Vec<_> = flight
            .members
            .into_iter()
            .zip(flight.late)
            .filter_map(|(member, late)| {
                if !member.slot.upgrade()?.back(member.span, late, &mut tally) {
                    return None;
                }
                let urgency = member.urgency().unwrap_or(Urgency {
                    class: Class::Speculative,
                    at: flight.at,
                });
                Some((member, urgency))
            })
            .collect();
        self.count(tally);
        let mut inner = lock(&self.inner, Operation::Register);
        if !inner.closed {
            join(left)
                .into_iter()
                .for_each(|run| self.queue(&mut inner, run));
        }
    }

    /// Reads that a host could have now, at most as many as `reads` leave room for. Without
    /// `optional` only if the first is required.
    pub fn more(&self, reads: usize, optional: bool) -> usize {
        let queued = self.queued.load(SeqCst);
        let more = queued.min(reads.saturating_sub(self.flights.load(SeqCst)));
        if more == 0 || optional {
            return more;
        }
        let required = lock(&self.inner, Operation::Other)
            .queue
            .first()
            .is_some_and(|(urgency, _)| urgency.class == Class::Required);
        if required { more } else { 0 }
    }

    /// Queues again what is still wanted of a run.
    fn withdraw(&self, inner: &mut Inner, id: u64) {
        // Holds the place of what is queued again.
        self.queued.fetch_add(1, SeqCst);
        let run = self.unqueue(inner, id);
        let all = run.members.len();
        let left: Vec<_> = run
            .members
            .into_iter()
            .filter(|member| {
                member
                    .slot
                    .upgrade()
                    .is_some_and(|slot| !slot.withdraw(member.span))
            })
            .map(|member| (member, run.urgency))
            .collect();
        self.gone.fetch_sub(all - left.len(), Relaxed);
        inner.stats.needs_withdrawn += (all - left.len()) as u64;
        join(left)
            .into_iter()
            .for_each(|run| self.queue(inner, run));
        self.queued.fetch_sub(1, SeqCst);
    }

    /// Hands the bytes to the slots. The caller readies who has been woken and then calls
    /// [`Self::settled`].
    pub fn complete(&self, mut flight: Flight, result: VortexResult<ByteBuffer>, now: u64) {
        let result = result.and_then(|bytes| {
            if bytes.len() == flight.span.len as usize {
                Ok(bytes)
            } else {
                Err(vortex_err!(
                    "read of {:?} returned {} bytes",
                    flight.span,
                    bytes.len()
                ))
            }
        });
        // Of the bytes, those that somebody asked for, and those that several did.
        let (mut covered, mut useful, mut asked) = (flight.span.offset, 0, 0);
        flight
            .members
            .sort_unstable_by_key(|member| member.span.offset);
        for Member { span, .. } in &flight.members {
            let end = span.offset + u64::from(span.len);
            asked += u64::from(span.len);
            useful += end.saturating_sub(covered.max(span.offset));
            covered = covered.max(end);
        }
        let mut inner = lock(&self.inner, Operation::Complete);
        if result.is_ok() {
            let (rate, latency) = inner.estimator.observe(flight.issued, now, flight.span.len);
            inner.stats.reads += 1;
            inner.stats.bytes_read += u64::from(flight.span.len);
            if inner.stats.reads >= 2
                && inner.stats.bytes_read >= WARMUP_BYTES
                && now > flight.issued
            {
                self.publish(rate, latency);
            }
            let bridged = u64::from(flight.span.len) - useful;
            inner.stats.bytes_wasted += bridged;
            inner.stats.bytes_bridged += bridged;
            inner.stats.bytes_overlapping += asked - useful;
        }
        drop(inner);
        let mut tally = Tally::default();
        for Member { span, slot, .. } in &flight.members {
            let start = (span.offset - flight.span.offset) as usize;
            let bytes = match &result {
                Ok(bytes) => Ok(bytes.slice_unaligned(start..start + span.len as usize)),
                Err(error) => Err(error.clone()),
            };
            match slot.upgrade() {
                Some(slot) => slot.deliver(*span, bytes, &mut tally),
                None => {
                    tally.gone -= 1;
                    tally.wasted += if result.is_ok() { span.len as usize } else { 0 };
                }
            }
        }
        self.count(tally);
    }

    pub fn settled(&self) {
        self.flights.fetch_sub(1, SeqCst);
    }

    /// Settles a read if another one follows. It may also refuse then.
    pub fn settled_early(&self) -> bool {
        let flights = self.flights.load(SeqCst);
        flights > 1
            && self
                .flights
                .compare_exchange(flights, flights - 1, SeqCst, SeqCst)
                .is_ok()
    }

    pub fn has_queued(&self) -> bool {
        self.queued.load(SeqCst) > 0
    }

    pub fn has_woken(&self) -> bool {
        self.woken
            .lock()
            .as_ref()
            .is_some_and(|woken| !woken.is_empty())
    }
    pub fn take_woken(&self) -> Vec<Arc<Waiter>> {
        self.woken
            .lock()
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Whether a read is waiting to be issued, or something will still wake someone. A slot whose
    /// registered bytes were withdrawn while it is dropped counts until its events have happened.
    pub fn any_outstanding(&self) -> bool {
        self.has_queued()
            || self.flights.load(SeqCst) > 0
            || self.gone.load(Acquire) != 0
            || self.has_woken()
    }

    pub fn link(&self, consumption: f64) -> Link {
        Link {
            consumption,
            bandwidth: f64::from_bits(self.bandwidth.load(Relaxed)),
            latency: self.latency.load(Relaxed),
        }
    }

    fn publish(&self, bandwidth: f64, latency: u64) {
        self.bandwidth.store(bandwidth.to_bits(), Relaxed);
        self.latency.store(latency, Relaxed);
    }

    /// Nothing is queued any more, and nobody is woken.
    pub fn close(&self) -> Closed {
        *self.woken.lock() = None;
        let mut inner = lock(&self.inner, Operation::Other);
        inner.closed = true;
        inner.waiting = 0;
        inner.queue.clear();
        inner.places.clear();
        let runs = std::mem::take(&mut inner.runs);
        self.queued.fetch_sub(runs.len(), SeqCst);
        drop(inner);
        let mut cells = self.cells.lock();
        cells.closed = true;
        let left = cells.slots.values().filter_map(Weak::upgrade).collect();
        Closed {
            left,
            _kept: std::mem::take(&mut cells.kept),
            _runs: runs,
        }
    }

    pub fn stats(&self) -> Stats {
        let inner = lock(&self.inner, Operation::Other);
        let (mut stats, queued_bytes) = (inner.stats.clone(), inner.waiting as usize);
        drop(inner);
        stats.bytes_wasted += self.wasted.load(Relaxed) as u64;
        Stats {
            peak_bytes: self.peak.load(Relaxed),
            queued_bytes,
            unread_bytes: self.pending().saturating_sub(queued_bytes),
            ..stats
        }
    }
}

/// Members are added and taken away by different threads, in any order.
fn sum(sum: &AtomicUsize) -> usize {
    (sum.load(Relaxed) as isize).max(0) as usize
}

/// Joins neighbours. A run is as urgent as its most urgent member, because all of it would be read
/// with that one anyway.
fn join(mut members: Vec<(Member, Urgency)>) -> Vec<Run> {
    members.sort_unstable_by_key(|(member, _)| (member.span.object, member.span.offset));
    let mut runs: Vec<Run> = vec![];
    for (member, urgency) in members {
        let Span {
            object,
            offset,
            len,
        } = member.span;
        if let Some(run) = runs.last_mut() {
            let end = run.span.offset + u64::from(run.span.len);
            let whole = end.max(offset + u64::from(len)) - run.span.offset;
            if run.urgency.class == urgency.class
                && run.span.object == object
                && offset <= end
                && whole <= MAX_READ
            {
                run.span.len = whole as u32;
                run.urgency = run.urgency.min(urgency);
                run.members.push(member);
                continue;
            }
        }
        runs.push(Run {
            span: member.span,
            urgency,
            members: smallvec![member],
        });
    }
    runs
}

impl Inner {
    /// Reads are shared, so the most urgent use wins. Does nothing if the bytes are on their way.
    fn raise(&mut self, span: Span, urgency: Urgency) {
        let (end, first) = (
            span.offset + u64::from(span.len),
            span.offset.saturating_sub(MAX_READ),
        );
        let covers = |id: &u64| {
            let run = self.runs[id].span;
            run.offset + u64::from(run.len) >= end
        };
        let near = self
            .places
            .range((span.object, first, 0)..=(span.object, span.offset, u64::MAX))
            .rev()
            .map(|&(_, _, id)| id);
        let Some(id) = near.take(RAISE_LOOKS).find(covers) else {
            return;
        };
        let run = self.runs.get_mut(&id).unwrap();
        if urgency < run.urgency {
            self.queue.remove(&(run.urgency, id));
            run.urgency = urgency;
            self.queue.insert((urgency, id));
        }
    }

    fn group(&self, seed: u64, most: u64, optional: bool) -> (Span, Vec<u64>) {
        let Span {
            object,
            offset,
            len,
        } = self.runs[&seed].span;
        let (mut start, mut end) = (offset, offset + u64::from(len));
        // Bytes nobody asked for. Overlap and bridging both count on the outer edges only.
        let mut gaps = 0;
        let mut members = vec![seed];
        let mut join = |id: u64, right: bool| {
            if !optional && self.runs[&id].urgency.class != Class::Required {
                return false;
            }
            let span = self.runs[&id].span;
            let (from, to) = (span.offset, span.offset + u64::from(span.len));
            let gap = if right {
                from.saturating_sub(end)
            } else {
                start.saturating_sub(to)
            };
            let (new_start, new_end) = (start.min(from), end.max(to));
            let size = new_end - new_start;
            if gap > most || size > MAX_READ || gap > 0 && (gaps + gap) * 2 > size {
                return false;
            }
            (start, end, gaps) = (new_start, new_end, gaps + gap);
            members.push(id);
            true
        };
        let after = (object, offset, seed + 1)..=(object, u64::MAX, u64::MAX);
        let _ = self
            .places
            .range(after)
            .try_for_each(|&(_, _, id)| join(id, true).then_some(()));
        let before = (object, 0, 0)..(object, offset, seed);
        let _ = self
            .places
            .range(before)
            .rev()
            .try_for_each(|&(_, _, id)| join(id, false).then_some(()));
        (
            Span {
                object,
                offset: start,
                len: (end - start) as u32,
            },
            members,
        )
    }
}
