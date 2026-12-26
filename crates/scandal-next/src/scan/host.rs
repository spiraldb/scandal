//! What a host sees of a scan: the query it asks, what it gives the scan to work with, and what
//! comes back. Either engine is behind it, chosen in [`Scan::open`] and nowhere else.

use std::sync::{Arc, OnceLock};

use scandal::kernel::RowSet;
use scandal::plan::Emit;
use scandal_next_core::seam as core;
use vortex_array::ArrayRef;
use vortex_array::expr::BoundExpression;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_err};
use vortex_session::VortexSession;

use super::bank::Bank;
use super::owner::Owner;
use crate::lattice::{Lattice,cursor::device::{Cancel,Drive}};
use crossbeam_queue::SegQueue;
use super::{Present, PresentWorker};
use crate::condition::Advice;
#[cfg(test)]
use crate::condition::ConditionId;
use crate::handle::WeakHandle;
#[cfg(test)]
use crate::ledger::Kind;
use crate::plan::{Plan, Span};
use crate::reads::{Flight, Lend};
use crate::recipes;
use crate::seam::Object;

/// Expressions are bound to the type of the plan that it is used on.
pub struct Query {
    /// Restrict the scan to these root positions before evaluating any filter.
    /// Addresses outside the plan or in gaps select nothing.
    pub rows: Option<RowSet>,
    /// Rows for which it is false or null are left out.
    pub filter: Option<BoundExpression>,
    /// Project, unnest or aggregate the surviving rows. Aggregates require exact input.
    pub emit: Emit,
    pub ordered: bool,
    pub wanted: Wanted,
}

/// Which of the rows that pass the filter the host needs.
pub enum Wanted {
    All,
    /// Any so many, or the first ones of ordered output. Lattice applies
    /// this to surviving inputs before aggregation and to passing elements
    /// after UNNEST.
    First(u64),
    /// Those that pass this as well, but the output may hold others too. The host cuts its own output,
    /// since a scan that counted rows which the host then throws away would end too early.
    /// Aggregation ignores advice. Supply an exact bound in Query::filter.
    Candidates(Vec<Advice>),
}

/// Which engine runs a scan. This is the switch of docs/next/switch.md: it is read in
/// [`Scan::open`] only, and it goes with the present engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Engine {
    Present,
    /// The core with the planner as its frontier.
    Owner,
    /// Prototype cursor on a host-supplied device.
    Cursor,
}

impl Engine {
    /// Process default for hosts that do not select an engine explicitly.
    /// The cursor requires a host device bank.
    fn chosen() -> Self {
        static CHOSEN: OnceLock<Engine> = OnceLock::new();
        *CHOSEN.get_or_init(|| match std::env::var("SCANDAL_NEXT_ENGINE").as_deref() {
            Ok("owner") => Self::Owner,
            Ok("cursor") => Self::Cursor,
            _ => Self::Present,
        })
    }
}

/// Priority and initial delivery size for a host heap. The host still
/// owns the ordering, tie breaks, null placement and final limit.
#[derive(Clone, Copy)]
pub struct TopK {
    pub field: scandal::FieldOrdinal,
    pub descending: bool,
    pub fetch: u64,
}

pub struct Config {
    pub top_k: Option<TopK>,
    pub session: VortexSession,
    pub engine: Engine,
    /// How many workers the host steps at a time. The new engine plans its waves by it and runs
    /// no more than these at once; the present engine counts its workers as they come.
    pub workers: usize,
    /// Maximum rows in a cursor projection handed to the host.
    pub batch_rows: usize,
    /// How many reads the host has under way at a time.
    pub reads: usize,
    /// The bank that the scan shares with others, on the new engine. With one, `memory` and
    /// `reads` are the bank's, its device does the reads, and no step returns any.
    pub bank: Option<Arc<Bank>>,
    /// The objects that spans number from 0, as a device knows them. The new engine reads by
    /// name and gives the host the number back; the present engine does not look at them.
    pub objects: Vec<Object>,
    /// Registered, in flight, arrived and opened bytes, and values shared by leaves. What is left is
    /// used to keep such values for later. Exceeded by at most the first live task.
    pub memory: usize,
    pub lookahead: Lookahead,
    /// What the host expects of the link, for the first round trips. Measurements replace it.
    pub link: LinkEstimate,
    /// Bytes that the host has in memory. It must neither block nor read. What it returns is never read.
    pub resident: Option<Lend>,
    /// Something may have changed for every worker that saw [`Progress::Idle`], and all of them have to
    /// step again. A worker gets ready to be notified, steps, and waits only if it was idle and has not
    /// been notified since. It is called on any thread that uses the scan, and must not call back in.
    pub notify: Arc<dyn Fn() + Send + Sync>,
}

impl Config {
    /// Minimum useful unit of independent conversion work.
    pub const SPLIT_ROWS:usize = crate::policy::SPLIT_ROWS as usize;
    /// For a local disk, with 1 GiB of memory and nobody to notify.
    pub fn new(session: VortexSession) -> Self {
        Self {
            session,
            engine: Engine::chosen(),
            top_k: None,
            workers: 1,
            batch_rows: usize::MAX,
            reads: 8,
            bank: None,
            objects: vec![],
            memory: 1 << 30,
            lookahead: Lookahead::Adaptive,
            link: LinkEstimate::LOCAL_DISK,
            resident: None,
            notify: Arc::new(|| {}),
        }
    }
}

/// What a single small read takes, and what all reads together get.
#[derive(Clone, Copy, Debug)]
pub struct LinkEstimate { pub latency_ns: u64, pub bytes_per_s: u64 }

impl LinkEstimate {
    /// An NVMe disk in the same machine.
    pub const LOCAL_DISK: Self = Self { latency_ns: 100_000, bytes_per_s: 3_000_000_000 };
    /// An object store in the same region.
    pub const OBJECT_STORE: Self = Self { latency_ns: 30_000_000, bytes_per_s: 1_000_000_000 };
}

#[derive(Clone, Copy, Debug)]
pub enum Lookahead {
    Adaptive,
    /// A fixed byte target, for comparison.
    Fixed(usize),
}

pub enum Progress {
    Output(Batch),
    /// To be done now, by anyone. Includes neighbours of the most urgent request.
    Reads(Vec<Read>),
    /// Did something. Call again.
    Continue,
    /// Nothing to do until the next notification. If the worker could not start a read, also call again
    /// once it can.
    Idle,
    /// There is no more output for any worker.
    Done,
}

pub struct Batch {
    /// Root positions in array order. Empty for aggregates and unnest.
    pub rows: RowSet,
    /// Projected fields, or a row per partial group with keys k0.. and
    /// states a0.. in request order. A global reduction over no surviving
    /// rows emits one identity row. The host merges before finalizing.
    pub array: ArrayRef,
    /// First row of the region the batch came from.
    pub start: u64,
    /// Counts the batches of a scan from zero without gaps. It is the output order, for a host whose
    /// workers get batches out of order.
    pub sequence: u64,
}

impl Batch {
    /// Materialize the virtual address column only when requested by a host.
    pub fn positions(&self) -> Vec<u64> {
        let mut ids = Vec::with_capacity(self.rows.len() as usize);
        self.rows.visit_runs(|run| ids.extend(run));
        ids
    }
}

/// One physical read, which the host has to do. It may cover several needs. Dropping it instead of
/// completing it is the same as an error, so that nobody waits for it. Either may call
/// [`Config::notify`], so not under a lock that this takes.
#[must_use = "a read that is dropped has failed"]
pub struct Read {
    span: Span,
    of: Option<Of>,
}

/// The engine's side of a read that is under way.
enum Of {
    Present(Flight, WeakHandle),
    Owner(core::Taken<recipes::Engine>, Arc<Owner>),
    Cursor(core::Taken<recipes::Engine>),
}

impl Read {
    pub(super) fn present(flight: Flight, scan: WeakHandle) -> Self { Self { span: flight.span, of: Some(Of::Present(flight, scan)) } }
    pub(super) fn owner(span: Span, read: core::Taken<recipes::Engine>, scan: Arc<Owner>) -> Self { Self { span, of: Some(Of::Owner(read, scan)) } }

    pub fn span(&self) -> Span { self.span }

    /// The batch that the present engine issued it for.
    pub(super) fn at(&self) -> Option<u64> {
        match &self.of {
            Some(Of::Present(flight, _)) => Some(flight.at),
            _ => None,
        }
    }

    /// From any thread. The time is on the clock that is given to [`Worker::step`].
    pub fn complete(mut self, now_ns: u64, result: VortexResult<ByteBuffer>) {
        match self.of.take() {
            Some(Of::Present(flight, scan)) => { scan.enter(|shared| shared.complete(flight, now_ns, result)); }
            Some(Of::Owner(read, scan)) => scan.complete(read, now_ns, result),
            Some(Of::Cursor(read)) => read.complete(result.map(recipes::Bytes), now_ns),
            None => {}
        }
    }
}

impl Drop for Read {
    fn drop(&mut self) {
        match self.of.take() {
            Some(Of::Present(flight, scan)) => {
                // Vortex may be set to panic wherever a message is made, and this may be a panic already.
                let error = VortexError::external(format!("a read of {:?} was dropped", self.span));
                scan.enter(|shared| shared.complete(flight, 0, Err(error)));
            }
            Some(Of::Owner(read, scan)) => scan.dropped(read),
            // Dropped, a taken read fails its scan.
            Some(Of::Cursor(_)) | None => {}
        }
    }
}

/// Counters for tests, the simulator and tuning.
#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub reads: u64,
    pub bytes_read: u64,
    /// Bytes read that no consumer used.
    pub bytes_wasted: u64,
    /// The part of these between spans that one read covers.
    pub bytes_bridged: u64,
    /// Bytes that two needs of one read name in different spans. A format should name each byte once.
    pub bytes_overlapping: u64,
    pub needs_withdrawn: u64,
    pub leaves_opened: u64,
    /// Rows submitted to column decoders before and after advice becomes usable.
    pub cursor_decoded: [u64;2],
    /// Rows rejected by advice after initial settlement.
    pub cursor_late: u64,
    /// Row evaluations and elapsed worker ns in tests after settlement.
    pub cursor_rechecks: [u64;2],
    /// Most outer pages opened for any one field.
    pub cursor_max_pages: u64,
    /// Pages, selected rows, array bytes, slices, filters, concatenations, decode ns.
    pub cursor_columns: Vec<[u64;7]>,
    /// Group evaluations, partial rows, group ns and total handoff ns.
    pub cursor_folds: [u64;4],
    /// Leaves opened a second time in one scan.
    pub leaves_reopened: u64,
    pub nodes_explored: u64,
    /// Most tasks that explored at the same time.
    pub explorers: usize,
    pub peak_bytes: usize,
    pub lookahead_target: usize,
    /// Current link estimate, including the preset before the first measurement.
    pub link_bytes_per_s: u64,
    pub link_latency_ns: u64,
    /// Now: bytes registered and not issued, bytes on the way or arrived and not opened, and tasks that
    /// could run.
    pub queued_bytes: usize,
    pub unread_bytes: usize,
    pub ready: usize,
}

/// Fails if it is dropped before the output has ended.
pub struct Scan(Side);

enum Side {
    Present(Present),
    Owner(Arc<Owner>),
    Cursor(Arc<SegQueue<Box<Drive>>>,Arc<Cancel>,Arc<dyn Fn()->Stats + Send + Sync>,Arc<Handed>),
}

/// Reads that a cursor issued for a host that gave no bank. A step hands them out, as the owner's
/// steps do. With a bank it stays empty.
type Handed = SegQueue<core::Read<recipes::Engine>>;

/// Without a bank an object goes by its number. Reads that nobody waits for any more are dropped.
fn hand(issued: &Handed, now_ns: u64, max: usize) -> Option<Vec<Read>> {
    let reads: Vec<_> = std::iter::from_fn(|| issued.pop()).filter(|read| read.wanted()).take(max).map(|read| {
        let object = u32::from_le_bytes(read.name().object.try_into().expect("a number"));
        let span = Span { object, offset: read.span().bytes.start, len: read.span().len() as u32 };
        Read { span, of: Some(Of::Cursor(read.take(now_ns))) }
    }).collect();
    (!reads.is_empty()).then_some(reads)
}

/// The right of one thread at a time to work on a scan. Workers come and go while it runs. A worker
/// that is kept without use costs the others nothing but, on the present engine, their larger
/// share of memory and lookahead.
pub struct Worker(Hand);

enum Hand {
    Present(PresentWorker),
    Owner(Arc<Owner>),
    Cursor(Option<Box<Drive>>,Arc<SegQueue<Box<Drive>>>,Arc<Handed>),
}

impl Scan {
    /// Thread-local recipe calls since the last sample, for single-thread comparisons.
    pub fn take_recipe_calls() -> Option<u64> {
        #[cfg(feature = "counters")]
        { Some(crate::counters::take_recipes()) }
        #[cfg(not(feature = "counters"))]
        { None }
    }

    pub fn open(plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Self> {
        // A host that starts reads itself hears of a fallback like the hosts with a device.
        let report = config.bank.is_none().then_some((|why| eprintln!("cursor fallback to owner: {why}")) as fn(&str));
        Self::start(plan, query, config, report)
    }

    /// Open a file or Directory::from_first on a host device. Report any
    /// unsupported input before handing the bound scan to owner. Once a
    /// worker starts, errors are terminal and never replay a partial scan.
    pub fn open_files(plan: Arc<Plan>, query: Query, config: Config, report: fn(&str)) -> VortexResult<Self> {
        Self::start(plan, query, config, Some(report))
    }

    fn start(plan: Arc<Plan>, query: Query, mut config: Config, report: Option<fn(&str)>) -> VortexResult<Self> {
        if config.engine == Engine::Present {
            return Ok(Self(Side::Present(Present::open(plan, query, config)?)))
        }
        let ordered = query.ordered;
        let positions = matches!(query.emit, Emit::Project(_));
        let mut lattice = Lattice::new(b"scan", plan, query, config.session.clone())?;
        if config.engine == Engine::Cursor {
            if let Some(report) = report && let Some(reason) = lattice.cursor_gap() {
                report(reason);
                return Ok(Self(Side::Owner(Owner::open(lattice, ordered, positions, config)?)))
            }
            let (handed, named) = (Arc::new(Handed::default()), config.bank.is_some());
            if !named {
                let (queue, heard) = (Arc::downgrade(&handed), config.notify.clone());
                config.bank = Some(Bank::new(config.memory, config.reads, move |reads| {
                    let Some(queue) = queue.upgrade() else { return };
                    for read in reads { queue.push(read) }
                    heard();
                }));
            }
            lattice.batch = config.batch_rows.max(1) as u64;
            let notify = config.notify.clone();
            let (workers, cancel, stats) = lattice.drive(config, ordered, named, move |_| notify())?;
            return Ok(Self(Side::Cursor(Arc::new(workers), cancel, stats, handed)))
        }
        Ok(Self(Side::Owner(Owner::open(lattice, ordered, positions, config)?)))
    }

    /// One for each thread, or each partition, that is to work on it.
    pub fn worker(&self) -> Worker {
        Worker(match &self.0 {
            Side::Present(scan) => Hand::Present(scan.worker()),
            Side::Cursor(seats,_,_,handed) => Hand::Cursor(seats.pop(),seats.clone(),handed.clone()),
            Side::Owner(scan) => Hand::Owner(Arc::clone(scan)),
        })
    }

    /// Ends the scan for all workers, which get this error from now on, unless it has failed before. For
    /// a query that needs no more rows, and for a host that could not do its own part.
    pub fn cancel(&self, error: VortexError) {
        match &self.0 {
            Side::Present(scan) => scan.cancel(error),
            Side::Cursor(_,cancel,..) => cancel(error),
            Side::Owner(scan) => scan.cancel(error),
        }
    }

    pub fn stats(&self) -> Stats {
        match &self.0 {
            Side::Present(scan) => scan.stats(),
            Side::Cursor(_,_,stats,_) => stats(),
            Side::Owner(scan) => scan.stats(),
        }
    }

    #[cfg(test)]
    pub(crate) fn expected(&self, id: ConditionId, kind: Kind) -> f64 {
        match &self.0 {
            Side::Present(scan) => scan.expected(id, kind),
            Side::Cursor(..) | Side::Owner(_) => panic!("the present engine's ledger was asked of the new engine"),
        }
    }
}

impl Drop for Scan {
    fn drop(&mut self) {
        // The present engine's side ends itself when it is dropped.
        if let Side::Owner(scan) = &self.0 { scan.abandon() }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if let Hand::Cursor(step,seats,_) = &mut self.0 && let Some(step) = step.take() { seats.push(step) }
    }
}

impl Worker {
    /// Does one piece of work, which is never more than one batch. Reads are only returned up to
    /// `max_reads`, which says how many this caller can start now. After an error, and after `Done`,
    /// every call of every worker returns the same.
    ///
    /// The clock is read before and after work, to learn how fast this machine gets through bytes and
    /// how long each condition takes.
    pub fn step(&mut self, now_ns: impl Fn() -> u64, max_reads: usize) -> VortexResult<Progress> {
        match &mut self.0 {
            Hand::Present(worker) => worker.step(now_ns, max_reads),
            Hand::Cursor(step,seats,handed) => {
                if let Some(reads) = hand(handed, now_ns(), max_reads) { return Ok(Progress::Reads(reads)) }
                if step.is_none() { *step = seats.pop() }
                let step = step.as_mut().ok_or_else(|| vortex_err!("more workers step a cursor than it has seats"))?;
                match step(&now_ns)? {
                    // The step may have issued what everyone waits for.
                    Progress::Idle => Ok(hand(handed, now_ns(), max_reads).map_or(Progress::Idle, Progress::Reads)),
                    progress => Ok(progress),
                }
            }
            Hand::Owner(scan) => scan.step(&now_ns, max_reads),
        }
    }

    /// A read, or else nothing at all.
    #[cfg(test)]
    pub(crate) fn issue(&mut self, now_ns: impl Fn() -> u64, max: usize) -> Vec<Read> {
        match &mut self.0 {
            Hand::Present(worker) => worker.issue(now_ns, max),
            Hand::Cursor(..) | Hand::Owner(_) => panic!("the present engine's reads were asked of the new engine"),
        }
    }
}
