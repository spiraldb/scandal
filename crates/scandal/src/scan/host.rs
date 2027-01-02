//! What a host sees of a scan: the query it asks, what it gives the scan to work with, and what
//! comes back.
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Weak};

use super::Batch;
use crate::kernel::RowSet;
use crate::plan::Emit;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult};
use vortex_session::VortexSession;

use crate::condition::Advice;
pub use crate::decode::scope::Sources;
use crate::execution::{
    Program,
    evaluation::scheduler::{self, ScanState, WorkerState},
};
use crate::plan::{Plan, Span};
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
    /// For grouped partials the host guarantees every qualifying group
    /// reaches the final sort (no residual predicate or HAVING) and that
    /// dropping worse groups cannot hide aggregate or host errors. The scan
    /// uses an inclusive grouping-key prefix and may return extra groups.
    TopN(TopN),
    /// Necessary predicate on complete groups, bound to the grouped output
    /// schema. This scan must contain every contribution to each key. The
    /// host still merges partials and applies HAVING, and guarantees that
    /// discarding failed groups cannot hide errors in downstream work.
    Having(BoundExpression),
    All,
    /// Any so many, or the first ones of ordered output. Program applies
    /// this to surviving inputs before aggregation and to passing elements
    /// after UNNEST.
    First(u64),
    /// Those that pass this as well, but the output may hold others too. The host cuts its own output,
    /// since a scan that counted rows which the host then throws away would end too early.
    /// An aggregate may skip groups by their keys. Advice cannot
    /// remove individual contributions to a group or a scalar result.
    Candidates(Vec<Advice>),
}

#[cfg(any(test, feature = "audit"))]
pub type Lend = Arc<dyn Fn(Span) -> Option<ByteBuffer> + Send + Sync>;
/// Host monotonic clock shared by a scan and its decoding scopes.
pub type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

pub struct Config {
    pub session: VortexSession,
    /// Maximum number of live worker handles.
    pub workers: usize,
    /// Maximum output rows per projection batch, including rows expanded from lists.
    pub batch_rows: usize,
    /// The most reads that the host can have under way at a time. How many there are is up to the
    /// scan ([`Scan::more_reads`]).
    pub reads: usize,
    /// Objects numbered from zero. The scan identifies reads by name and revision.
    pub objects: Sources,
    pub store: Option<Arc<crate::values::Store>>,
    pub clock: Clock,
    /// Private byte limit when the host supplies no shared bank.
    pub memory: usize,
    /// Scans sharing a host pool use its bank in place of the private limit.
    /// One head per client can borrow. The bank includes queued output until pop.
    /// Physical read buffers retained by the host keep their charge until dropped.
    pub bank: Option<Arc<super::Memory>>,
    /// What the host expects of the link, for the first round trips. Measurements replace it.
    pub link: LinkEstimate,
    /// Bytes that the host has in memory. It must neither block nor read. What it returns is never read.
    #[cfg(any(test, feature = "audit"))]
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
    /// Resolve the shared or private memory bank and initial link for this client.
    pub fn resources(&self) -> (Arc<super::Memory>, Arc<scandal_core::Link>) {
        let bank = self
            .bank
            .clone()
            .unwrap_or_else(|| super::Memory::new(self.memory));
        (bank, Arc::new(scandal_core::Link::new(self.link)))
    }

    pub const DEFAULT_MEMORY: usize = 1 << 30;
    /// For a local disk, with 1 GiB of memory and nobody to notify.
    pub fn new(session: VortexSession) -> Self {
        Self {
            session,
            workers: 1,
            batch_rows: usize::MAX,
            reads: usize::MAX,
            objects: Sources::default(),
            store: None,
            clock: Arc::new(|| 0),
            memory: Self::DEFAULT_MEMORY,
            bank: None,
            link: LinkEstimate::LOCAL_DISK,
            #[cfg(any(test, feature = "audit"))]
            resident: None,
            notify: Arc::new(|| {}),
            ring: None,
            reader: Arc::new(|| {}),
        }
    }
}

pub use scandal_core::Estimate as LinkEstimate;

pub enum Progress {
    Output(Batch),
    /// Did something. Call again.
    Continue,
    /// Nothing to do until the next notification. If the worker could not start a read, also call again
    /// once it can.
    Idle,
    /// There is no more output for any worker.
    Done,
}

/// One physical read, which the host starts now. It may cover several needs. Dropped instead of
/// completed, it was not done, and what it was to bring can be read again. A host that cannot read
/// completes it with the error. Either may call back, so not under a lock that this takes.
#[must_use = "a read that is dropped has to be asked for again"]
pub struct Read {
    span: Span,
    completion: Option<Completion>,
}

/// The engine's side of a read that is under way.
enum Completion {
    #[cfg(feature = "gather")]
    Gather(
        crate::reads::Flight<crate::gather::Gather>,
        Weak<crate::gather::Gather>,
    ),
    Scan(scheduler::Flight, Weak<ScanState>),
    Bind(crate::seam::Bind),
}

// The physical backing owns the entire bill, including gaps. A slice
// retained by a parser or a host can outlive the scan that read it.
struct Paid<C> {
    data: ByteBuffer,
    _credit: C,
}
impl<C> AsRef<[u8]> for Paid<C> {
    fn as_ref(&self) -> &[u8] {
        self.data.as_slice()
    }
}

pub(crate) fn paid(data: ByteBuffer, credit: impl Send + Sync + 'static) -> ByteBuffer {
    let alignment = data.alignment();
    ByteBuffer::from_bytes_aligned(
        bytes::Bytes::from_owner(Paid {
            data,
            _credit: credit,
        }),
        alignment,
    )
}

impl Read {
    #[cfg(test)]
    pub(crate) fn speculative(&self) -> bool {
        matches!(&self.completion, Some(Completion::Scan(f, _)) if !f.waiting(|u| u.waiting().is_some()))
    }

    #[cfg(feature = "gather")]
    pub(crate) fn gather(
        flight: crate::reads::Flight<crate::gather::Gather>,
        owner: Weak<crate::gather::Gather>,
    ) -> Self {
        Self {
            span: flight.span(),
            completion: Some(Completion::Gather(flight, owner)),
        }
    }

    pub(crate) fn bind(span: Span, bind: crate::seam::Bind) -> Self {
        Self {
            span,
            completion: Some(Completion::Bind(bind)),
        }
    }
    fn flight(flight: scheduler::Flight, scan: Weak<ScanState>) -> Self {
        Self {
            span: flight.span(),
            completion: Some(Completion::Scan(flight, scan)),
        }
    }

    /// The object a plan or its host named for this span.
    pub fn object(&self) -> Option<&Object> {
        match self.completion.as_ref()? {
            #[cfg(feature = "gather")]
            Completion::Gather(read, _) => read.object(),
            Completion::Scan(read, _) => read.object(),
            Completion::Bind(read) => read.object.as_deref(),
        }
    }

    pub fn span(&self) -> Span {
        self.span
    }

    /// As for [`Self::complete`], with the time immediately before the
    /// host started I/O and the same clock it uses for worker steps.
    pub fn complete_timed(
        mut self,
        sent: u64,
        now: impl Fn() -> u64,
        result: VortexResult<ByteBuffer>,
    ) {
        let landed = now();
        let handling = match self.completion.as_mut() {
            Some(Completion::Scan(read, _)) => Some(read.sent(sent)),
            #[cfg(feature = "gather")]
            Some(Completion::Gather(read, _)) => Some(read.sent(sent)),
            _ => None,
        };
        self.complete(landed, result);
        if let Some((traffic, setup, pieces)) = handling {
            traffic.handled(setup.saturating_add(now().saturating_sub(landed)), pieces);
        }
    }

    /// From any thread. The time is on the clock that is given to [`Worker::step`].
    /// Supply bytes backed by the session allocator. A zero-copy result
    /// retains the read and its memory credit until the host releases it.
    pub fn complete(mut self, now_ns: u64, result: VortexResult<ByteBuffer>) {
        match self.completion.take() {
            Some(Completion::Bind(bind)) => bind.finish(self.span, Some(result)),
            #[cfg(feature = "gather")]
            Some(Completion::Gather(read, owner)) => {
                if let Some(g) = owner.upgrade() {
                    g.guarded(|| read.land(now_ns, result));
                }
            }
            Some(Completion::Scan(read, owner)) => {
                if let Some(scan) = owner.upgrade() {
                    scan.guard(|| read.land(now_ns, result))
                }
            }
            None => {}
        }
    }
}

impl Drop for Read {
    fn drop(&mut self) {
        match self.completion.take() {
            Some(Completion::Bind(bind)) => bind.finish(self.span, None),
            #[cfg(feature = "gather")]
            Some(Completion::Gather(read, owner)) => {
                if let Some(g) = owner.upgrade() {
                    g.guarded(|| read.back());
                }
            }
            Some(Completion::Scan(read, owner)) => {
                if let Some(scan) = owner.upgrade() {
                    scan.guard(|| read.back())
                }
            }
            None => {}
        }
    }
}

/// Physical reads and bytes count issues, including dropped and failed reads.
/// Detailed decoder arrays require the counters feature.
#[derive(Clone, Debug, Default)]
pub struct Stats {
    /// Directory entries, or one for a standalone dense plan.
    pub files: u64,
    /// Files admitted to planning, including a footer already resident.
    pub files_opened: u64,
    /// Files ruled out before planning, or by resident footer statistics.
    pub files_excluded: u64,
    /// Root rows in admitted files before tests, excluding directory padding.
    pub rows_considered: u64,
    /// Array rows handed out by step, including partial aggregate rows.
    pub rows_delivered: u64,
    /// Encoded array bytes produced by successful column page decodes.
    pub bytes_decoded: u64,
    /// Values installed from the cross-scan store, excluding scan-local reuse.
    pub store_hits: u64,
    /// Sum of elapsed ns across successful live reads, including concurrent flights.
    pub read_ns: u64,
    /// Sum of elapsed ns inside column page decoders across workers.
    pub decode_ns: u64,
    /// Values evaluated by exact column tests, including repeated work.
    pub values_tested: u64,
    /// Worker ns installing optional maps and applying their proofs.
    pub map_ns: u64,
    /// Whole zones newly rejected by map proofs on their finest grid.
    /// The first proof gets credit when several conditions reject the same rows.
    pub zones_stats: u64,
    pub zones_index: u64,
    pub zones_bloom: u64,
    pub zones_dict: u64,
    pub zones_join: u64,
    pub zones_top: u64,
    pub reads: u64,
    pub bytes_read: u64,
    /// Bytes abandoned at termination.
    pub bytes_abandoned: u64,
    /// The part of these between spans that one read covers.
    pub bytes_bridged: u64,
    /// Bytes that two needs of one read name in different spans. A format should name each byte once.
    pub bytes_overlapping: u64,
    pub needs_withdrawn: u64,
    pub pages_decoded: u64,
    /// Rows submitted to column decoders before and after advice becomes usable.
    #[cfg(any(test, feature = "counters"))]
    pub rows_decoded: [u64; 2],
    /// Rows rejected by advice after initial settlement.
    #[cfg(any(test, feature = "counters"))]
    pub late_rejections: u64,
    /// Row evaluations and elapsed worker ns in tests after settlement.
    #[cfg(any(test, feature = "counters"))]
    pub late_tests: [u64; 2],
    /// Most outer pages opened for any one field.
    #[cfg(any(test, feature = "counters"))]
    pub max_pages_per_column: u64,
    /// Pages, selected rows, array bytes, slices, filters, concatenations, decode ns.
    #[cfg(any(test, feature = "counters"))]
    pub column_work: Vec<[u64; 7]>,
    /// Group evaluations, partial rows, group ns and total handoff ns.
    #[cfg(any(test, feature = "counters"))]
    pub aggregate_work: [u64; 4],
    /// One-based condition numbers chosen on stretch zero in visit order.
    /// Deletes precede required conjuncts, followed by dynamic conditions.
    pub filter_order: Vec<usize>,
    pub files_visited: u64,
    /// High water and outstanding debt of the whole bank.
    pub peak_bytes: usize,
    pub debt_bytes: usize,
    /// Current link estimate, including the preset before the first measurement.
    pub link_bytes_per_s: u64,
    pub link_latency_ns: u64,
    /// Registered bytes, bytes in flight and runnable tasks.
    pub queued_bytes: usize,
    pub bytes_in_flight: usize,
    pub ready: usize,
}

pub struct Scan(Arc<ScanState>);
pub struct Worker(Option<WorkerState>, Arc<ScanState>);

impl ScanState {
    fn guard<T>(&self, f: impl FnOnce() -> T) -> T {
        match catch_unwind(AssertUnwindSafe(f)) {
            Ok(value) => value,
            Err(panic) => {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    self.cancel(VortexError::external("panic in scan host call"))
                }));
                resume_unwind(panic)
            }
        }
    }
}
impl Scan {
    pub fn open(plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Self> {
        let ordered = query.ordered;
        let mut program = Program::new(plan, query, config.session.clone())?;
        program.batch = config.batch_rows.max(1) as u64;
        let state = program.drive(config, ordered)?;
        Ok(Self(state))
    }
    /// One for each thread, or each partition, that is to work on it.
    pub fn worker(&self) -> Worker {
        self.0.guard(|| Worker(self.0.driver(), self.0.clone()))
    }
    /// The host can start a read at this moment. This is where one is formed: from all that is
    /// wanted now, with its neighbours, at the size that the link is worth. None if no more reads
    /// should be under way than there are, or nothing is wanted. [`Config::reader`] is called once
    /// there is one again. The time is on the clock of [`Worker::step`].
    ///
    /// Ask after each step and landing, or pull until None before sleeping on the reader wake.
    pub fn next_read(&self, now_ns: u64) -> Option<Read> {
        self.pull(now_ns, None)
    }

    pub(crate) fn pull(&self, now_ns: u64, object: Option<u32>) -> Option<Read> {
        self.0.guard(|| {
            self.0
                .next_read(now_ns, object)
                .map(|flight| Read::flight(flight, Arc::downgrade(&self.0)))
        })
    }
    /// An invitation to try [`Self::next_read`] up to this many times. Nothing is reserved.
    /// Joining, cancellation or other callers may exhaust the work in fewer calls.
    /// Only None from a pull ends a round and lets a caller wait for [`Config::reader`].
    /// Hosts queuing calls can use [`super::ReaderQueue`] after every step and landing.
    pub fn more_reads(&self) -> usize {
        self.0.guard(|| self.0.more_reads())
    }
    /// Ends the scan for all workers, which get this error from now on, unless it has failed before. For
    /// a query that needs no more rows, and for a host that could not do its own part.
    pub fn cancel(&self, error: VortexError) {
        self.0.guard(|| self.0.cancel(error))
    }
    pub fn stats(&self) -> Stats {
        self.0.guard(|| self.0.stats())
    }
    #[cfg(test)]
    pub(crate) fn drawn(&self) -> usize {
        self.0.drawn()
    }
}
impl Drop for Scan {
    fn drop(&mut self) {
        self.cancel(VortexError::external("scan dropped"))
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        // Returning a parked seat can ring a peer.
        self.1.guard(|| drop(self.0.take()));
    }
}

impl Worker {
    /// After Output, exclude time spent driving reads from the downstream
    /// sample. Pass None if another task consumes the batch independently.
    pub fn handoff(&mut self, now: Option<u64>) {
        if let Some(worker) = &mut self.0 {
            worker.handoff(now)
        }
    }

    fn with_driver<T>(
        &mut self,
        run: impl FnOnce(&ScanState, &mut WorkerState) -> VortexResult<T>,
    ) -> VortexResult<T> {
        self.1.guard(|| {
            if self.0.is_none() {
                self.0 = self.1.driver()
            }
            let driver = self
                .0
                .as_mut()
                .ok_or_else(|| vortex_error::vortex_err!("more workers than seats"))?;
            run(&self.1, driver)
        })
    }

    /// Claim a seat before arming its wakeup, retrying if none was free at creation.
    pub fn seat(&mut self) -> VortexResult<usize> {
        self.with_driver(|_, driver| Ok(driver.seat()))
    }

    /// Perform one turn. The host starts reads separately through Scan::next_read.
    pub fn step(&mut self, now_ns: impl Fn() -> u64) -> VortexResult<Progress> {
        self.with_driver(|scan, driver| scan.step(driver, &now_ns))
    }
}

/// A leading ORDER BY expression using the natural order of its values.
#[derive(Clone, Debug)]
pub struct OrderKey {
    pub expr: BoundExpression,
    pub descending: bool,
    pub nulls_first: bool,
}

impl OrderKey {
    /// Whether the scan can rank this expression without introducing errors.
    pub fn supported(&self) -> bool {
        let ty = self.expr.dtype();
        !crate::condition::is_dynamic(&self.expr)
            && !crate::condition::may_fail(&self.expr)
            && (matches!(
                ty,
                DType::Primitive(..)
                    | DType::Bool(_)
                    | DType::Utf8(_)
                    | DType::Binary(_)
                    | DType::Decimal(..)
            ) || matches!(ty, DType::Extension(e) if e.storage_dtype().is_int()))
    }
}

/// The host applies offset and limit after sorting the returned candidates.
/// An incomplete order keeps every tie at the cutoff.
#[derive(Clone, Debug)]
pub struct TopN {
    pub keys: Vec<OrderKey>,
    pub float_order: crate::plan::FloatOrder,
    pub limit: u64,
    pub offset: u64,
    pub complete: bool,
}
