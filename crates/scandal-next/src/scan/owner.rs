//! The new engine behind the surface that the hosts have: the planner as the frontier of the core.
//!
//! The hosts step workers that come and go, hear of changes through one callback, and start the
//! reads that a step hands them, each named by a number. The core has a fixed set of workers,
//! counts its wakes, and names reads by source. This file is what lies between, and it goes when
//! the hosts turn the core themselves (docs/next/switch.md, step 7).
//!
//! What it needs of the core and does not have:
//!
//! - A read reaches the device of its own scan without passing through a host's hands.
//!   [`core::Read::complete`] returns the reads that the landing admitted, which may be those of
//!   another scan with the same bank, and a caller can drop them or start them on the wrong
//!   objects. The shape: a scan is opened with where its reads go,
//!   `Scan::open(frontier, bank, config, issue: Arc<dyn Fn(Vec<Read<K>>) + Send + Sync>)`,
//!   called outside every lock with reads of that scan only, whoever admitted them: a turn, a
//!   completion or a drop. `Turned::Reads` and the result of `complete` then go. Until then a
//!   scan here has a bank of its own, so that a completion returns its own reads only.
//! - A wake that reaches a scan whose host makes no call. `take_wakes` is asked by the host after
//!   its own calls; a scan that another scan's landing made room for is not asked. The sink above
//!   covers reads; a wake for a worker needs the same route.
//! - `next` that takes the time of the host. [`core::Scan::next_at`] is added for it.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::task::Poll;

use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use scandal::kernel::RowSet;
use scandal::kernel::group_by::GroupScratch;
use scandal::plan::Emit;
use scandal_next_core as core;
use scandal_next_core::seam::{self, Failure, Source};
use scandal_next_core::{Bank, Estimate, Link, Turned};
use vortex_array::ArrayRef;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_err};

use super::host::{Batch, Config, Progress, Query, Read, Stats};
use crate::lattice::Lattice;
use crate::plan::{Plan, Span};
use crate::recipes::{Bytes, Engine};

/// One of the core's workers, which a step borrows for a turn.
type Seat = (usize, core::Worker<GroupScratch>);

#[derive(Default)]
struct Out {
    /// How many batches have left.
    taken: u64,
    /// How the scan ended, for every call after. A host that cancels after the last batch has left
    /// still fails it for everyone: the core has ended by then and no longer hears of it.
    end: Option<Result<(), VortexError>>,
}

pub(super) struct Owner {
    scan: core::Scan<Engine, Lattice>,
    /// The number by which the host knows each object.
    numbers: Arc<FxHashMap<Source, u32>>,
    notify: Arc<dyn Fn() + Send + Sync>,
    link: Arc<Link>,
    /// The core's workers that no step has now. A host's workers come and go, these do not.
    seats: Mutex<Vec<Seat>>,
    /// The seats that the core chose to wake. A step takes one of these first.
    woken: AtomicU64,
    /// A step found no seat.
    starved: AtomicBool,
    /// Reads that the core has issued and no step has handed to the host yet.
    issued: Mutex<VecDeque<seam::Read<Engine>>>,
    /// Held while a batch is taken, so that batches are counted in the order in which they leave,
    /// and so that one caller learns from the core how the scan ended.
    out: Mutex<Out>,
    /// Whether a batch says which rows it holds.
    positions: bool,
    reads: AtomicU64,
    bytes: AtomicU64,
}

impl Owner {
    pub fn open(plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Arc<Self>> {
        let (ordered, positions) = (query.ordered, matches!(query.emit, Emit::Project(_)));
        let mut lattice = Lattice::new(b"scan", plan, query, config.session.clone())?;
        let mut numbers = FxHashMap::default();
        for (number, object) in config.objects.iter().enumerate() {
            numbers.insert(Source::new(&object.name, &object.revision), u32::try_from(number)?);
        }
        let numbers = Arc::new(numbers);
        lattice.sources = config.objects;
        let workers = config.workers.clamp(1, 64);
        let link = Arc::new(Link::new(Estimate { latency_ns: config.link.latency_ns, bytes_per_s: config.link.bytes_per_s }));
        let bank = Arc::new(std::sync::Mutex::new(Bank::new(config.memory, config.reads.max(1))));
        let core = core::Config { workers, ordered, link: Arc::clone(&link), ..core::Config::default() };
        let mut scan = core::Scan::open(lattice, bank, core);
        if let Some(lend) = config.resident {
            let numbers = Arc::clone(&numbers);
            scan = scan.with_resident(move |span| lend(number(&numbers, span)?).map(Bytes));
        }
        Ok(Arc::new(Self {
            scan,
            numbers,
            notify: config.notify,
            link,
            seats: Mutex::new((0..workers).rev().map(|id| (id, core::Worker::new(id))).collect()),
            woken: AtomicU64::new(0),
            starved: AtomicBool::new(false),
            issued: Mutex::default(),
            out: Mutex::default(),
            positions,
            reads: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }))
    }

    /// One piece of work for a worker of the host: reads to start, a batch, or a turn of the core.
    pub fn step(self: &Arc<Self>, now_ns: &dyn Fn() -> u64, max_reads: usize) -> VortexResult<Progress> {
        if let Some(end) = self.out.lock().end.clone() { return end.map(|()| Progress::Done) }
        if let Some(reads) = self.hand(now_ns, max_reads) { return Ok(Progress::Reads(reads)) }
        if let Some(progress) = self.take(now_ns()) { return progress }
        let Some(mut seat) = self.seat() else { return Ok(Progress::Idle) };
        let turned = self.scan.turn(&mut seat.1, now_ns);
        self.seats.lock().push(seat);
        if self.starved.swap(false, Relaxed) { (self.notify)() }
        self.signal();
        match turned {
            Turned::Did => Ok(Progress::Continue),
            Turned::Idle => Ok(Progress::Idle),
            Turned::Reads(reads) => {
                self.issued.lock().extend(reads);
                // A host that can start none now steps again when it can.
                Ok(self.hand(now_ns, max_reads).map_or(Progress::Continue, Progress::Reads))
            }
            Turned::Done => self.take(now_ns()).unwrap_or_else(|| Err(vortex_err!("a scan ended and says it has not"))),
        }
    }

    /// A seat, one that the core woke if there is one.
    fn seat(&self) -> Option<Seat> {
        let mut seats = self.seats.lock();
        let woken = self.woken.load(Relaxed);
        let at = seats.iter().position(|(id, _)| woken & (1 << id) != 0).or(seats.len().checked_sub(1));
        let Some(at) = at else {
            self.starved.store(true, Relaxed);
            return None;
        };
        let seat = seats.swap_remove(at);
        self.woken.fetch_and(!(1 << seat.0), Relaxed);
        Some(seat)
    }

    /// After every call into the core: whoever waits steps again if the core woke a worker or
    /// has output.
    fn signal(&self) {
        let woken = self.scan.take_wakes();
        self.woken.fetch_or(woken, Relaxed);
        if self.scan.take_host_wake() || woken != 0 { (self.notify)() }
    }

    /// Up to `max` of the issued reads, as the host names them. A read of an object that the host
    /// did not name, or one too long for a span, fails here.
    fn hand(self: &Arc<Self>, now_ns: &dyn Fn() -> u64, max: usize) -> Option<Vec<Read>> {
        let mut reads = vec![];
        while reads.len() < max {
            let Some(read) = self.issued.lock().pop_front() else { break };
            match number(&self.numbers, read.span()) {
                Some(span) => {
                    self.reads.fetch_add(1, Relaxed);
                    self.bytes.fetch_add(u64::from(span.len), Relaxed);
                    reads.push(Read::owner(span, read, Arc::clone(self)));
                }
                None => {
                    let error = vortex_err!("a read of {:?}, which the host cannot name", read.span());
                    self.landed(read.complete(Err(error), now_ns()));
                }
            }
        }
        (!reads.is_empty()).then_some(reads)
    }

    /// What a landing admitted waits for a step, like the reads of a turn.
    fn landed(&self, more: Vec<seam::Read<Engine>>) {
        let any = !more.is_empty();
        self.issued.lock().extend(more);
        self.signal();
        if any { (self.notify)() }
    }

    pub fn complete(&self, read: seam::Read<Engine>, now_ns: u64, result: VortexResult<ByteBuffer>) {
        self.landed(read.complete(result.map(Bytes), now_ns));
    }

    /// A read that the host let go of. The core fails it when it is dropped.
    pub fn dropped(&self, read: seam::Read<Engine>) {
        drop(read);
        self.signal();
    }

    /// The next batch, or the end. None if there is neither yet.
    fn take(&self, now_ns: u64) -> Option<VortexResult<Progress>> {
        let mut out = self.out.lock();
        if let Some(end) = out.end.clone() { return Some(end.map(|()| Progress::Done)) }
        let next = self.scan.next_at(now_ns);
        let progress = match next {
            Poll::Pending => None,
            Poll::Ready(Some(Ok(batch))) => {
                out.taken += 1;
                Some(self.batch(batch, out.taken - 1).map(Progress::Output))
            }
            Poll::Ready(Some(Err(failure))) => Some(Err(error(failure))),
            // Regions that closed with nothing to emit. It is the end only if the scan says so.
            Poll::Ready(None) => self.scan.ended().then_some(Ok(Progress::Done)),
        };
        match &progress {
            Some(Ok(Progress::Done)) => out.end = Some(Ok(())),
            Some(Err(error)) => out.end = Some(Err(error.clone())),
            _ => {}
        }
        drop(out);
        self.signal();
        progress
    }

    fn batch(&self, batch: seam::Batch<Engine>, sequence: u64) -> VortexResult<Batch> {
        let array = batch.value.downcast_ref::<ArrayRef>().cloned().ok_or_else(|| vortex_err!("a scan emitted what is no array"))?;
        let rows = if self.positions { batch.rows.as_set().clone() } else { RowSet::empty() };
        let start = rows.bounds().map_or(0, |bounds| bounds.start);
        Ok(Batch { rows, array, start, sequence })
    }

    /// Ends the scan for every worker with this error, unless it has failed before.
    pub fn cancel(&self, error: VortexError) {
        let mut out = self.out.lock();
        if !matches!(out.end, Some(Err(_))) { out.end = Some(Err(error.clone())) }
        drop(out);
        self.scan.cancel(Failure::Format(error));
        self.signal();
        (self.notify)();
    }

    /// The host let go of the scan. It fails unless its output had ended.
    pub fn abandon(&self) {
        if !self.scan.ended() { self.cancel(vortex_err!("a scan was dropped before its output had ended")) }
    }

    pub fn stats(&self) -> Stats {
        let link = self.link.estimate();
        Stats {
            reads: self.reads.load(Relaxed),
            bytes_read: self.bytes.load(Relaxed),
            link_bytes_per_s: link.bytes_per_s,
            link_latency_ns: link.latency_ns,
            ..Stats::default()
        }
    }
}

/// The span as the host names it, if it named the object and the length fits.
fn number(numbers: &FxHashMap<Source, u32>, span: &seam::Span) -> Option<Span> {
    let len = u32::try_from(span.bytes.end - span.bytes.start).ok()?;
    Some(Span { object: *numbers.get(&span.source)?, offset: span.bytes.start, len })
}

/// The one place where a failure of the core becomes the host's error.
fn error(failure: Failure<Engine>) -> VortexError {
    match failure {
        Failure::Format(error) => error,
        other => vortex_err!("the scan failed: {other:?}"),
    }
}
