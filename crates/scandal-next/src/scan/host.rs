//! What a host sees of a scan: the query it asks, what it gives the scan to work with, and what
//! comes back. Either engine is behind it, chosen in [`Scan::open`] and nowhere else.

use std::sync::{Arc, OnceLock};

use scandal::kernel::RowSet;
use scandal::plan::Emit;
use vortex_array::ArrayRef;
use vortex_array::expr::BoundExpression;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult};
use vortex_session::VortexSession;

use super::{Present, PresentWorker};
use crate::condition::Advice;
#[cfg(test)]
use crate::condition::ConditionId;
use crate::handle::WeakHandle;
use crate::lattice::{
    Lattice,
    cursor::device::{self, Driver, Outside},
};
#[cfg(test)]
use crate::ledger::Kind;
use crate::plan::{Plan, Span};
use crate::reads::{Flight, Lend};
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
    /// An aggregate may skip groups by their keys. Advice cannot
    /// remove individual contributions to a group or a scalar result.
    Candidates(Vec<Advice>),
}

/// Which engine runs a scan. This is the switch of docs/next/switch.md: it is read in
/// [`Scan::open`] only, and it goes with the present engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Engine {
    Present,
    /// Prototype cursor on a host-supplied device.
    Cursor,
}

impl Engine {
    /// Process default for hosts that do not select an engine explicitly.
    pub fn chosen() -> Self {
        static CHOSEN: OnceLock<Engine> = OnceLock::new();
        *CHOSEN.get_or_init(|| match std::env::var("SCANDAL_NEXT_ENGINE").as_deref() {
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
    /// The most reads that the host can have under way at a time. How many there are is up to the
    /// scan ([`Scan::more_reads`]).
    pub reads: usize,
    /// The objects that spans number from 0, as a device knows them. The new engine reads by
    /// name and gives the host the number back; the present engine does not look at them.
    pub objects: Vec<Object>,
    /// Private byte limit when the host supplies no shared bank.
    pub memory: usize,
    /// Cursor scans sharing a host pool use its bank in place of the private limit.
    /// One head at a time can borrow. The bank includes queued output until pop.
    /// Physical read buffers retained by the host keep their charge until dropped.
    pub bank: Option<Arc<super::Memory>>,
    pub lookahead: Lookahead,
    /// What the host expects of the link, for the first round trips. Measurements replace it.
    pub link: LinkEstimate,
    /// Bytes that the host has in memory. It must neither block nor read. What it returns is never read.
    pub resident: Option<Lend>,
    /// Something may have changed for every worker that saw [`Progress::Idle`], and all of them have to
    /// step again. A worker gets ready to be notified, steps, and waits only if it was idle and has not
    /// been notified since. It is called on any thread that uses the scan, and must not call back in.
    pub notify: Arc<dyn Fn() + Send + Sync>,
    /// The same for the one worker with this [`Worker::seat`], if a worker that saw [`Progress::Idle`]
    /// steps again or drops its seat once called. Without it everyone is notified.
    pub ring: Option<Arc<dyn Fn(usize) + Send + Sync>>,
    /// A caller that got None from [`Scan::next_read`] may ask again. Latch the wake
    /// before asking. As with `notify`, do not call back into the scan here.
    pub reader: Arc<dyn Fn() + Send + Sync>,
}

impl Config {
    /// Minimum useful unit of independent conversion work.
    pub const SPLIT_ROWS: usize = crate::policy::SPLIT_ROWS as usize;
    /// For a local disk, with 1 GiB of memory and nobody to notify.
    pub fn new(session: VortexSession) -> Self {
        Self {
            session,
            engine: Engine::chosen(),
            top_k: None,
            workers: 1,
            batch_rows: usize::MAX,
            reads: 8,
            objects: vec![],
            memory: 1 << 30,
            bank: None,
            lookahead: Lookahead::Adaptive,
            link: LinkEstimate::LOCAL_DISK,
            resident: None,
            notify: Arc::new(|| {}),
            ring: None,
            reader: Arc::new(|| {}),
        }
    }
}

/// What a single small read takes, and what all reads together get.
#[derive(Clone, Copy, Debug)]
pub struct LinkEstimate {
    pub latency_ns: u64,
    pub bytes_per_s: u64,
}

impl LinkEstimate {
    /// An NVMe disk in the same machine.
    pub const LOCAL_DISK: Self = Self {
        latency_ns: 100_000,
        bytes_per_s: 3_000_000_000,
    };
    /// An object store in the same region.
    pub const OBJECT_STORE: Self = Self {
        latency_ns: 30_000_000,
        bytes_per_s: 1_000_000_000,
    };
}

#[derive(Clone, Copy, Debug)]
pub enum Lookahead {
    Adaptive,
    /// A fixed byte target, for comparison.
    Fixed(usize),
}

pub enum Progress {
    Output(Batch),
    /// What [`Scan::next_read`] had for a caller of [`Worker::step`] that can start reads itself.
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

/// One physical read, which the host starts now. It may cover several needs. Dropped instead of
/// completed, it was not done, and what it was to bring can be read again. A host that cannot read
/// completes it with the error. Either may call back, so not under a lock that this takes.
#[must_use = "a read that is dropped has to be asked for again"]
pub struct Read {
    span: Span,
    of: Option<Of>,
}

/// The engine's side of a read that is under way.
enum Of {
    Present(Flight, WeakHandle),
    Cursor(device::Flight),
    Bind(crate::seam::Bind),
}

impl Read {
    pub(crate) fn bind(span: Span, bind: crate::seam::Bind) -> Self {
        Self {
            span,
            of: Some(Of::Bind(bind)),
        }
    }
    pub(super) fn present(flight: Flight, scan: WeakHandle) -> Self {
        Self {
            span: flight.span,
            of: Some(Of::Present(flight, scan)),
        }
    }
    fn cursor(flight: device::Flight) -> Self {
        Self {
            span: flight.span(),
            of: Some(Of::Cursor(flight)),
        }
    }

    /// The object a cursor plan or its host named for this span.
    pub fn object(&self) -> Option<&Object> {
        match self.of.as_ref()? {
            Of::Cursor(read) => read.object(),
            Of::Bind(read) => read.object.as_deref(),
            _ => None,
        }
    }

    pub fn span(&self) -> Span {
        self.span
    }

    /// Resolve a numbered host's handle. An ordinal from a listing is only a hint.
    pub fn span_in(&self, objects: &[Object]) -> VortexResult<Span> {
        let Some(object) = self.object() else {
            return Ok(self.span);
        };
        if objects.get(self.span.object as usize) == Some(object) {
            return Ok(self.span);
        }
        let index = objects
            .iter()
            .position(|o| o == object)
            .ok_or_else(|| vortex_error::vortex_err!("unopened revision of {:?}", object.name))?;
        Ok(Span {
            object: u32::try_from(index)?,
            ..self.span
        })
    }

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
            Some(Of::Present(flight, scan)) => {
                scan.enter(|shared| shared.complete(flight, now_ns, result));
            }
            Some(Of::Bind(bind)) => bind.finish(self.span, Some(result)),
            Some(Of::Cursor(read)) => read.land(now_ns, result),
            None => {}
        }
    }
}

impl Drop for Read {
    fn drop(&mut self) {
        match self.of.take() {
            Some(Of::Present(flight, scan)) => {
                scan.enter(|shared| shared.back(flight));
            }
            Some(Of::Bind(bind)) => bind.finish(self.span, None),
            Some(Of::Cursor(read)) => read.back(),
            None => {}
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
    pub cursor_decoded: [u64; 2],
    /// Rows rejected by advice after initial settlement.
    pub cursor_late: u64,
    /// Row evaluations and elapsed worker ns in tests after settlement.
    pub cursor_rechecks: [u64; 2],
    /// Most outer pages opened for any one field.
    pub cursor_max_pages: u64,
    /// Pages, selected rows, array bytes, slices, filters, concatenations, decode ns.
    pub cursor_columns: Vec<[u64; 7]>,
    /// Group evaluations, partial rows, group ns and total handoff ns.
    pub cursor_folds: [u64; 4],
    /// Leaves opened a second time in one scan.
    pub leaves_reopened: u64,
    pub nodes_explored: u64,
    /// Most tasks that explored at the same time.
    pub explorers: usize,
    /// For the cursor, high water and outstanding debt of the whole bank.
    pub peak_bytes: usize,
    pub debt_bytes: usize,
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
    Cursor(Arc<Outside>),
}

/// The right of one thread at a time to work on a scan. Workers come and go while it runs. A worker
/// that is kept without use costs the others nothing but, on the present engine, their larger
/// share of memory and lookahead.
pub struct Worker(Hand);

#[expect(
    clippy::large_enum_variant,
    reason = "Keep the selected implementation inline for the lifetime of the scan."
)]
enum Hand {
    Present(PresentWorker),
    Cursor(Option<Driver>, Arc<Outside>),
}

impl Scan {
    /// Thread-local recipe calls since the last sample, for single-thread comparisons.
    pub fn take_recipe_calls() -> Option<u64> {
        #[cfg(feature = "counters")]
        {
            Some(crate::counters::take_recipes())
        }
        #[cfg(not(feature = "counters"))]
        {
            None
        }
    }

    pub fn open(plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Self> {
        if config.engine == Engine::Present {
            return Ok(Self(Side::Present(Present::open(plan, query, config)?)));
        }
        let ordered = query.ordered;
        let mut lattice = Lattice::new(plan, query, config.session.clone())?;
        lattice.batch = config.batch_rows.max(1) as u64;
        let outside = lattice.drive(config, ordered)?;
        Ok(Self(Side::Cursor(outside)))
    }

    /// One for each thread, or each partition, that is to work on it.
    pub fn worker(&self) -> Worker {
        Worker(match &self.0 {
            Side::Present(scan) => Hand::Present(scan.worker()),
            Side::Cursor(outside) => Hand::Cursor(outside.driver(), outside.clone()),
        })
    }

    /// The host can start a read at this moment. This is where one is formed: from all that is
    /// wanted now, with its neighbours, at the size that the link is worth. None if no more reads
    /// should be under way than there are, or nothing is wanted. [`Config::reader`] is called once
    /// there is one again. The time is on the clock of [`Worker::step`].
    ///
    /// Ask after each step and landing, or pull until None before sleeping on the reader wake.
    pub fn next_read(&self, now_ns: u64) -> Option<Read> {
        match &self.0 {
            Side::Present(scan) => scan.next_read(now_ns),
            Side::Cursor(outside) => outside.next_read(now_ns).map(Read::cursor),
        }
    }

    /// An invitation to try [`Self::next_read`] up to this many times. Nothing is reserved.
    /// Joining, cancellation or other callers may exhaust the work in fewer calls.
    /// Only None from a pull ends a round and lets a caller wait for [`Config::reader`].
    /// Hosts queuing calls can use [`super::ReaderQueue`] after every step and landing.
    pub fn more_reads(&self) -> usize {
        match &self.0 {
            Side::Present(scan) => scan.more_reads(),
            Side::Cursor(outside) => outside.more_reads(),
        }
    }

    /// Ends the scan for all workers, which get this error from now on, unless it has failed before. For
    /// a query that needs no more rows, and for a host that could not do its own part.
    pub fn cancel(&self, error: VortexError) {
        match &self.0 {
            Side::Present(scan) => scan.cancel(error),
            Side::Cursor(outside) => outside.cancel(error),
        }
    }

    pub fn stats(&self) -> Stats {
        match &self.0 {
            Side::Present(scan) => scan.stats(),
            Side::Cursor(outside) => outside.stats(),
        }
    }

    /// Memory that a cursor holds.
    #[cfg(test)]
    pub(crate) fn drawn(&self) -> usize {
        match &self.0 {
            Side::Cursor(outside) => outside.drawn(),
            _ => unreachable!("only of a cursor"),
        }
    }

    #[cfg(test)]
    pub(crate) fn expected(&self, id: ConditionId, kind: Kind) -> f64 {
        match &self.0 {
            Side::Present(scan) => scan.expected(id, kind),
            Side::Cursor(..) => panic!("the present engine's ledger was asked of the new engine"),
        }
    }
}

impl Drop for Scan {
    fn drop(&mut self) {
        // The present engine's side ends itself when it is dropped.
        if let Side::Cursor(outside) = &self.0 {
            outside.cancel(VortexError::external("scan dropped"))
        }
    }
}

impl Worker {
    /// Whom [`Config::ring`] means. Only the cursor engine rings one worker.
    pub fn seat(&self) -> usize {
        match &self.0 {
            Hand::Cursor(step, ..) => step.as_ref().unwrap().seat(),
            _ => 0,
        }
    }

    /// Does one piece of work, which is never more than one batch. With `max_reads` it asks for
    /// reads before and after that, for a caller that can start so many now. After an error, and after `Done`,
    /// every call of every worker returns the same.
    ///
    /// The clock is read before and after work, to learn how fast this machine gets through bytes and
    /// how long each condition takes.
    pub fn step(&mut self, now_ns: impl Fn() -> u64, max_reads: usize) -> VortexResult<Progress> {
        match &mut self.0 {
            Hand::Present(worker) => worker.step(now_ns, max_reads),
            Hand::Cursor(step, outside) => {
                // A caller without a seat can still act as a dedicated reader.
                if step.is_none()
                    && max_reads != 0
                    && let Some(read) = outside.next_read(now_ns())
                {
                    return Ok(Progress::Reads(vec![Read::cursor(read)]));
                }
                if step.is_none() {
                    *step = outside.driver()
                }
                let step = step.as_mut().ok_or_else(|| {
                    vortex_error::vortex_err!("more workers step a cursor than it has seats")
                })?;
                let read = |step: &mut Driver, idle| {
                    if max_reads == 0 {
                        return None;
                    }
                    outside
                        .pull(step, now_ns(), idle)
                        .map(|r| Progress::Reads(vec![Read::cursor(r)]))
                };
                if let Some(read) = read(step, false) {
                    return Ok(read);
                }
                match outside.step(step, &now_ns)? {
                    Progress::Idle => Ok(read(step, true).unwrap_or(Progress::Idle)),
                    progress => Ok(progress),
                }
            }
        }
    }

    /// A read, or else nothing at all.
    #[cfg(test)]
    pub(crate) fn issue(&mut self, now_ns: impl Fn() -> u64, max: usize) -> Vec<Read> {
        match &mut self.0 {
            Hand::Present(worker) => worker.issue(now_ns, max),
            Hand::Cursor(..) => panic!("the present engine's reads were asked of the new engine"),
        }
    }
}
