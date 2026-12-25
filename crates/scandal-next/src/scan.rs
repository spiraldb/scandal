//! The loop. The scan owns all state, and any number of threads take its work through [`Worker::step`].

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Weak};

use rustc_hash::FxHashSet;
use scandal::kernel::RowSet;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::expr::BoundExpression;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::batch;
use crate::condition::{Advice, ConditionId, Conditions};
use crate::evidence::Recheck;
use crate::explore::{Explore, Explored};
use crate::fields::{Column, Field, Path};
use crate::known::Known;
use crate::ledger::Ledger;
use crate::plan::{Cell, Leaf, Need, Plan, Span};
use crate::policy::{
    BATCH_BYTES, BATCH_ROWS, CONSUMPTION, LIMIT_MARGIN, Link, MAX_GAP, MIN_BATCH_BYTES, REGION_BATCHES, Window,
};
use crate::reads::{Class, Flight, Lend, Reads, Waiter, Waiters};
use crate::resolve::{Drive, Slot, Until, Wave};
use crate::sync::{Mutex, MutexGuard};

/// Expressions are bound to the type of the plan that it is used on.
pub struct Query {
    /// Rows for which it is false or null are left out.
    pub filter: Option<BoundExpression>,
    /// Output columns. A nested field is named after its last step, and is null wherever a struct
    /// around it is.
    pub projection: Vec<Path>,
    pub ordered: bool,
    pub wanted: Wanted,
}

/// Which of the rows that pass the filter the host needs.
pub enum Wanted {
    All,
    /// Any so many, or the first ones of ordered output.
    First(u64),
    /// Those that pass this as well, but the output may hold others too. The host cuts its own output,
    /// since a scan that counted rows which the host then throws away would end too early.
    Candidates(Vec<Advice>),
}

pub struct Config {
    pub session: VortexSession,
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
    /// For a local disk, with 1 GiB of memory and nobody to notify.
    pub fn new(session: VortexSession) -> Self {
        Self {
            session,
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
    /// To be done now, by anyone. One task waits for all of them, so it is best if they end together.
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
    /// A struct of the projected fields.
    pub array: ArrayRef,
    /// First row of the region the batch came from.
    pub start: u64,
    /// Counts the batches of a scan from zero without gaps. It is the output order, for a host whose
    /// workers get batches out of order.
    pub sequence: u64,
}

/// One physical read, which the host has to do. It may cover several needs. Dropping it instead of
/// completing it is the same as an error, so that nobody waits for it.
#[must_use = "a read that is dropped has failed"]
pub struct Read {
    span: Span,
    flight: Option<Flight>,
    shared: Weak<Shared>,
}

impl Read {
    pub fn span(&self) -> Span { self.span }

    /// From any thread. The time is on the clock that is given to [`Worker::step`].
    pub fn complete(mut self, now_ns: u64, result: VortexResult<ByteBuffer>) { self.settle(now_ns, result) }

    fn settle(&mut self, now_ns: u64, result: VortexResult<ByteBuffer>) {
        if let Some(flight) = self.flight.take() && let Some(shared) = self.shared.upgrade() {
            shared.guarded(|| shared.complete(flight, now_ns, result));
        }
    }
}

impl Drop for Read {
    fn drop(&mut self) { self.settle(0, Err(vortex_err!("a read of {:?} was dropped", self.span))) }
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
pub struct Scan(Arc<Shared>);

/// The right of one thread at a time to work on a scan. Workers come and go while it runs. Memory and
/// lookahead are divided by how many there are, so one that is kept without use costs the others their
/// larger share, and nothing else.
pub struct Worker {
    shared: Arc<Shared>,
    ctx: ExecutionCtx,
    /// The batch to go on with, which others may take all the same: the one whose reads it got last, or
    /// the one after its last, because that often uses the same leaves.
    next: Option<u64>,
}

/// Nanoseconds, from any origin.
pub(crate) type Clock<'a> = &'a dyn Fn() -> u64;

/// What every part of the scan can see. Only `state` is behind the scan lock.
pub(crate) struct Shared {
    pub reads: Arc<Reads>,
    pub ledger: Ledger,
    pub conditions: Conditions,
    pub projection: Vec<Field>,
    /// One partial root struct per condition.
    inputs: Vec<Field>,
    pub columns: Vec<Column>,
    /// Columns of projected fields.
    pub projected: Vec<usize>,
    /// The same with those of the filter, ascending.
    pub demanded: Vec<usize>,
    pub output_names: FieldNames,
    session: VortexSession,
    notify: Arc<dyn Fn() + Send + Sync>,
    workers: AtomicUsize,
    pub memory: usize,
    ordered: bool,
    /// Rows still to be output, or `u64::MAX` without a limit.
    remaining: AtomicU64,
    /// Under a limit batches start small and double with every batch that has not met it.
    batch_rows: AtomicU64,
    /// The last lookahead target, and the byte bound of a batch under it.
    target: AtomicUsize,
    pub batch_bytes: AtomicUsize,
    /// Bytes that reached a parser or codec, those it made of them, and time spent inside `step`.
    pub consumed: AtomicU64,
    pub produced: AtomicU64,
    busy: AtomicU64,
    nodes: AtomicU64,
    pub leaves_opened: AtomicU64,
    leaves_reopened: AtomicU64,
    /// Leaves opened so far, in debug builds only.
    opened: Mutex<FxHashSet<(Option<Span>, u32)>>,
    /// The epoch that unissued work was last checked at.
    checked: AtomicU64,
    /// The cell to load, if there is no output. Holds its value.
    loaded: Option<Arc<Slot>>,
    state: Mutex<State>,
}

struct State {
    /// Live positions. A task covers rows from its key up to the next key at most.
    tasks: BTreeMap<u64, Entry>,
    /// Explore tasks nobody has started.
    frontier: BTreeSet<u64>,
    ready: BTreeSet<u64>,
    /// Batches whose next stage needs memory.
    starved: BTreeSet<u64>,
    claimed: usize,
    /// Tasks exploring now, and the most there have been.
    exploring: (usize, usize),
    /// Sums over `tasks`.
    granted: Grant,
    finished: usize,
    /// Batches handed out.
    delivered: u64,
    window: Window,
    /// What every call returns from now on.
    end: Option<VortexResult<()>>,
}

/// Bytes set aside for an explore task from when it is claimed until it is done.
#[derive(Clone, Copy, Default)]
pub(crate) struct Grant {
    /// Expected yield. Counts as runway.
    pub goal: usize,
    /// Most it may reserve. Counts as memory.
    pub allowed: usize,
}

struct Entry {
    work: Work,
    /// Rows this task will output for sure.
    certain: u64,
    /// Rows it may output.
    candidates: u64,
    grant: Grant,
    /// Bytes of a finished batch.
    finished: usize,
}

enum Work {
    Claimed,
    /// In `frontier` or `ready`.
    Waiting(Task),
    Parked(Task, Arc<Waiter>),
    /// In `starved`, for so many bytes.
    Starved(batch::Batch, usize),
    /// Held back until it is the first live task.
    Finished(VortexResult<ArrayRef>),
}

enum Task { Explore(Explore), Batch(batch::Batch), Load }

enum Claim {
    Explore { at: u64, task: Explore, grant: Grant, head: bool },
    Batch { at: u64, task: batch::Batch, allowed: usize },
    Load,
    Nothing(Progress),
}

/// Dropped after the locks.
type Dropped = Vec<Entry>;

impl Scan {
    #[cfg(test)]
    pub(crate) fn ledger(&self) -> &Ledger { &self.0.ledger }
    pub fn open(plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Self> {
        let DType::Struct(_, nullability) = &plan.dtype else { vortex_bail!("a scan needs a struct root") };
        vortex_ensure!(!bool::from(*nullability), "a nullable root struct is not supported yet");
        let (limit, advice) = match query.wanted {
            Wanted::All => (u64::MAX, vec![]),
            Wanted::First(rows) => (rows, vec![]),
            Wanted::Candidates(advice) => (u64::MAX, advice),
        };
        let conditions = Conditions::compile(&plan.dtype, query.filter.as_ref(), &advice, &config.session)?;
        let mut columns = vec![];
        vortex_ensure!(query.projection.iter().all(|path| !path.is_empty()), "the root itself is not a field");
        let projection = query.projection.iter().map(|path| Field::new(&plan.dtype, path, &mut columns)).collect::<VortexResult<Vec<_>>>()?;
        let mut projected: Vec<_> = projection.iter().flat_map(|field| &field.columns).copied().collect();
        projected.sort_unstable();
        projected.dedup();
        let inputs: Vec<_> = conditions.iter().map(|c| Field::input(&plan.dtype, c.fields(), c.validity_only(), &mut columns)).collect();
        let mut demanded = projected.clone();
        demanded.extend(conditions.iter().zip(&inputs).filter(|(condition, _)| !condition.is_advice()).flat_map(|(_, input)| &input.columns));
        demanded.sort_unstable();
        demanded.dedup();
        let output_names = projection.iter().map(|field| field.name(&plan.dtype)).collect::<VortexResult<_>>()?;
        let reads = Reads::new(config.link, config.resident.clone());
        let task = (limit > 0 && plan.rows > 0).then(|| Task::Explore(Explore::new(plan)));
        let scan = Shared {
            conditions,
            projection,
            inputs,
            columns,
            projected,
            demanded,
            output_names,
            ordered: query.ordered,
            remaining: AtomicU64::new(limit),
            batch_rows: AtomicU64::new(limit.min(BATCH_ROWS)),
            ..Shared::new(reads, task, config)
        };
        Ok(Self(Arc::new(scan)))
    }

    /// Resolves one shared value, such as a footer, instead of rows. There is no output. Once it is done
    /// [`Cell::get`] has the value, for as long as this is held. Other scans take it from there.
    pub fn load<T: Send + Sync + 'static>(cell: &Cell<T>, config: Config) -> Self {
        let reads = Reads::new(config.link, config.resident.clone());
        let loaded = Some(reads.cell(cell.erase()));
        Self(Arc::new(Shared { loaded, ..Shared::new(reads, Some(Task::Load), config) }))
    }

    /// One for each thread, or each partition, that is to work on it.
    pub fn worker(&self) -> Worker {
        self.0.workers.fetch_add(1, Relaxed);
        Worker { shared: Arc::clone(&self.0), ctx: ExecutionCtx::new(self.0.session.clone()), next: None }
    }

    /// Ends the scan for all workers, which get this error from now on, unless it has failed before. For
    /// a query that needs no more rows, and for a host that could not do its own part.
    pub fn cancel(&self, error: VortexError) { self.0.end(self.0.state.lock(), Err(error)) }

    pub fn stats(&self) -> Stats {
        let link = self.0.link();
        let (explorers, lookahead_target, ready) = { let state = self.0.state.lock(); (state.exploring.1, state.window.target(&link, self.0.workers()), state.ready.len()) };
        Stats {
            explorers,
            ready,
            leaves_opened: self.0.leaves_opened.load(Relaxed),
            leaves_reopened: self.0.leaves_reopened.load(Relaxed),
            nodes_explored: self.0.nodes.load(Relaxed),
            lookahead_target,
            link_bytes_per_s: (link.bandwidth * 1e9) as u64,
            link_latency_ns: link.latency,
            ..self.0.reads.stats()
        }
    }
}

impl Drop for Scan {
    fn drop(&mut self) {
        let state = self.0.state.lock();
        if state.end.is_none() {
            self.0.end(state, Err(vortex_err!("the scan was dropped")));
        }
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
        let Self { shared, ctx, next } = self;
        shared.guarded(|| shared.step(&now_ns, max_reads, ctx, next))
    }
}

#[cfg(test)]
impl Worker {
    /// A read, or else nothing at all.
    pub(crate) fn issue(&mut self, now_ns: impl Fn() -> u64, max: usize) -> Vec<Read> { self.shared.guarded(|| self.shared.issue(&now_ns, max, &mut self.ctx)) }
}

impl Drop for Worker {
    fn drop(&mut self) { self.shared.workers.fetch_sub(1, Relaxed); }
}

/// Dropped only if a parser, codec, bound or callback panics. The task and whatever it had begun to
/// open are lost, so others could wait for them for ever.
struct Unwinding<'a>(&'a Shared);

impl Drop for Unwinding<'_> {
    fn drop(&mut self) { self.0.end(self.0.state.lock(), Err(vortex_err!("a call into the scan panicked"))) }
}

impl State {
    fn insert(&mut self, at: u64, task: Task, certain: u64) {
        match &task {
            Task::Explore(_) => self.frontier.insert(at),
            Task::Batch(_) | Task::Load => self.ready.insert(at),
        };
        self.tasks.insert(at, Entry { work: Work::Waiting(task), certain, candidates: 0, grant: Grant::default(), finished: 0 });
    }

    /// Parks a task, unless everything it subscribed to has happened already.
    fn park(&mut self, at: u64, task: Task, certain: u64, grant: Grant, waiter: Arc<Waiter>) {
        self.granted.add(grant);
        let candidates = match &task { Task::Batch(batch) => batch.candidates(), Task::Explore(_) | Task::Load => 0 };
        let work = if waiter.fire() {
            self.ready.insert(at);
            Work::Waiting(task)
        } else {
            Work::Parked(task, waiter)
        };
        self.tasks.insert(at, Entry { work, certain, candidates, grant, finished: 0 });
    }

    fn remove(&mut self, at: u64) -> Option<Entry> {
        let entry = self.tasks.remove(&at)?;
        self.frontier.remove(&at);
        self.ready.remove(&at);
        self.starved.remove(&at);
        self.granted.sub(entry.grant);
        self.finished -= entry.finished;
        Some(entry)
    }

    /// The caller owned the task at `at`. None if the scan ended meanwhile.
    fn unclaim(&mut self, at: u64) -> Option<Grant> {
        self.claimed -= 1;
        self.remove(at).map(|entry| entry.grant)
    }

    /// The first failure stands, and a failure replaces success.
    fn end(&mut self, end: VortexResult<()>) -> Dropped {
        if self.end.is_none() || end.is_err() && matches!(self.end, Some(Ok(()))) {
            self.end = Some(end);
        }
        self.frontier.clear();
        self.ready.clear();
        self.starved.clear();
        (self.granted, self.finished) = (Grant::default(), 0);
        std::mem::take(&mut self.tasks).into_values().collect()
    }

    fn is_first(&self, at: u64) -> bool { self.tasks.first_key_value().is_some_and(|(first, _)| *first == at) }
}

impl Grant {
    fn add(&mut self, other: Self) { (self.goal, self.allowed) = (self.goal + other.goal, self.allowed + other.allowed) }
    fn sub(&mut self, other: Self) { (self.goal, self.allowed) = (self.goal - other.goal, self.allowed - other.allowed) }
}

impl Shared {
    /// Without a query. Ends at once if there is no `task`.
    fn new(reads: Arc<Reads>, task: Option<Task>, config: Config) -> Self {
        let mut state = State {
            tasks: BTreeMap::new(),
            frontier: BTreeSet::new(),
            ready: BTreeSet::new(),
            starved: BTreeSet::new(),
            claimed: 0,
            exploring: (0, 0),
            granted: Grant::default(),
            finished: 0,
            delivered: 0,
            window: Window::new(config.lookahead, config.memory),
            end: task.is_none().then_some(Ok(())),
        };
        task.into_iter().for_each(|task| state.insert(0, task, 0));
        Self {
            reads,
            ledger: Ledger::default(),
            conditions: Conditions::default(),
            projection: vec![],
            inputs: vec![],
            columns: vec![],
            projected: vec![],
            demanded: vec![],
            output_names: FieldNames::default(),
            session: config.session,
            notify: config.notify,
            workers: AtomicUsize::new(0),
            memory: config.memory,
            ordered: false,
            remaining: AtomicU64::new(u64::MAX),
            batch_rows: AtomicU64::new(BATCH_ROWS),
            target: AtomicUsize::new(0),
            batch_bytes: AtomicUsize::new(MIN_BATCH_BYTES),
            consumed: AtomicU64::new(0),
            produced: AtomicU64::new(0),
            busy: AtomicU64::new(0),
            nodes: AtomicU64::new(0),
            leaves_opened: AtomicU64::new(0),
            leaves_reopened: AtomicU64::new(0),
            opened: Mutex::default(),
            checked: AtomicU64::new(0),
            loaded: None,
            state: Mutex::new(state),
        }
    }

    fn workers(&self) -> usize { self.workers.load(Relaxed).max(1) }
    /// Whether the filter reads the column for a condition.
    pub fn first_reads(&self, id: ConditionId, field: usize) -> bool {
        !self.conditions.get(id).is_advice() && self.takes(id).contains(&field)
    }
    pub fn input(&self, id: ConditionId) -> &Field { &self.inputs[id.0 as usize] }
    /// Columns of the fields of a condition.
    pub fn takes(&self, id: ConditionId) -> &[usize] { &self.input(id).columns }
    pub fn epoch(&self) -> u64 { self.conditions.iter().map(|condition| condition.generation()).sum() }
    pub fn visited(&self) { self.nodes.fetch_add(1, Relaxed); }
    pub fn batch_rows(&self) -> u64 { self.expect_rows(self.batch_rows.load(Relaxed)) }
    fn is_tightening(&self) -> bool { self.conditions.iter().any(|condition| condition.is_advice()) }
    pub fn is_limited(&self) -> bool { self.remaining.load(Relaxed) < u64::MAX }

    pub fn open_conditions(&self, known: &Known) -> Vec<ConditionId> {
        self.conditions.iter().filter(|c| c.is_advice() || !known.open(c.id()).is_empty()).map(|c| c.id()).collect()
    }

    /// Whether a batch from several regions may be this large. Opened, all of it should fit in half of
    /// a worker's share of the memory. Nothing is joined before it is known what opening does.
    pub fn joins(&self, rows: u64, bytes: usize, away: usize) -> bool {
        let (consumed, produced) = (self.consumed.load(Relaxed), self.produced.load(Relaxed));
        let room = self.memory as f64 / (2 * self.workers()) as f64;
        let most = if produced == 0 { 0.0 } else { room * consumed as f64 / produced as f64 };
        rows <= self.batch_rows() && bytes <= BATCH_BYTES.min(most as usize) && away <= self.batch_bytes.load(Relaxed)
    }

    /// How many parts of a struct to leave for others when a task has explored enough of it. Under a
    /// limit exploring at the same time would read too much.
    pub fn divides(&self) -> usize { if self.workers() == 1 || self.is_limited() { 0 } else { self.workers() } }

    /// Rows that yield so many bytes, but no more than one task explores.
    pub fn region_rows(&self, bytes: usize) -> u64 {
        let most = BATCH_ROWS * REGION_BATCHES as u64;
        let row_bytes = self.ledger.bytes_per_row(self.demanded.iter().copied()).unwrap_or(0.0);
        ((bytes as f64 / row_bytes) as u64).clamp(1, most)
    }

    /// How many of `rows` candidates can be of use.
    pub fn expect_rows(&self, rows: u64) -> u64 {
        if self.conditions.is_empty() { rows.min(self.remaining.load(Relaxed)) } else { rows }
    }

    pub fn enough(&self, batches: &[batch::Batch]) -> bool {
        let remaining = self.remaining.load(Relaxed);
        self.is_limited() && batches.iter().map(|batch| batch.certain(self)).sum::<u64>() >= remaining
    }

    pub fn link(&self) -> Link {
        let (bytes, busy) = (self.consumed.load(Relaxed), self.busy.load(Relaxed));
        let each = if bytes > 0 && busy > 0 { bytes as f64 / busy as f64 } else { CONSUMPTION };
        self.reads.link(each * self.workers() as f64)
    }

    /// What a round trip is worth.
    pub fn round_trip_bytes(&self) -> usize { self.link().round_trip() as usize }

    /// Whether the link has capacity that required work does not use.
    pub fn has_spare(&self, more: usize) -> bool { self.reads.pending() + more < self.target.load(Relaxed) }

    pub fn note_opened(&self, leaf: &Leaf) {
        if cfg!(debug_assertions) {
            let span = leaf.inputs.iter().find_map(|need| match need { Need::Bytes(span) => Some(*span), Need::Value(_) => None });
            if span.is_some() && !self.opened.lock().insert((span, leaf.part)) {
                self.leaves_reopened.fetch_add(1, Relaxed);
            }
        }
    }

    /// For everything that runs code of a format or the host. If that panics the scan ends.
    fn guarded<T>(&self, run: impl FnOnce() -> T) -> T {
        let unwinding = Unwinding(self);
        let result = run();
        std::mem::forget(unwinding);
        result
    }

    fn complete(&self, flight: Flight, now: u64, result: VortexResult<ByteBuffer>) {
        let waiters = self.reads.complete(flight, result, now);
        let ready: Vec<_> = waiters.into_iter().filter(|waiter| waiter.fire()).collect();
        // What the read says of the link may let others explore. If somebody else has the lock that can
        // wait for the next read.
        let mut state = match self.state.try_lock() {
            Some(state) => state,
            None if ready.is_empty() && self.reads.settled_early() => return,
            None => self.state.lock(),
        };
        // Under the lock, because an idle check must see either the tasks or the completion.
        state.unpark(&ready);
        self.reads.settled();
        self.unlock(state, vec![]);
    }

    /// The next reads, up to `max`, if there are some queued.
    fn issue(self: &Arc<Self>, now_ns: Clock, max: usize, ctx: &mut ExecutionCtx) -> Vec<Read> {
        if max == 0 || !self.reads.has_queued() {
            return vec![];
        }
        self.check_unissued(ctx);
        let gap = MAX_GAP.min(self.round_trip_bytes() as u64);
        self.reads.take(max, gap, now_ns()).into_iter()
            .map(|flight| Read { span: flight.span, flight: Some(flight), shared: Arc::downgrade(self) }).collect()
    }

    fn step(self: &Arc<Self>, now_ns: Clock, max_reads: usize, ctx: &mut ExecutionCtx, next: &mut Option<u64>) -> VortexResult<Progress> {
        let reads = self.issue(now_ns, max_reads, ctx);
        if let Some(read) = reads.first() {
            // If this thread does them now, their bytes are in its cache.
            *next = read.flight.as_ref().map(|flight| flight.at);
            return Ok(Progress::Reads(reads));
        }
        let started = now_ns();
        let progress = match self.claim(*next)? {
            Claim::Nothing(progress) => return Ok(progress),
            Claim::Explore { at, task, grant, head } => {
                let result = task.run(self, grant, head, ctx);
                match self.explored(at, result) {
                    Some((at, task)) => {
                        *next = Some(task.rows.end);
                        self.advanced(at, task.run(self, 0, now_ns, ctx))
                    }
                    None => Progress::Continue,
                }
            }
            Claim::Batch { at, task, allowed } => {
                *next = Some(task.rows.end);
                self.advanced(at, task.run(self, allowed, now_ns, ctx))
            }
            Claim::Load => self.load(),
        };
        self.busy.fetch_add(now_ns().saturating_sub(started), Relaxed);
        Ok(progress)
    }

    fn claim(&self, next: Option<u64>) -> VortexResult<Claim> {
        let mut state = self.state.lock();
        match &state.end {
            Some(Ok(())) => return Ok(Claim::Nothing(Progress::Done)),
            Some(Err(error)) => return Err(error.clone()),
            None => {}
        }
        let Some((&first, entry)) = state.tasks.first_key_value() else {
            self.end(state, Ok(()));
            return Ok(Claim::Nothing(Progress::Done));
        };
        if matches!(entry.work, Work::Finished(_)) {
            let Some(Entry { work: Work::Finished(result), .. }) = state.remove(first) else { unreachable!("just seen") };
            return Ok(Claim::Nothing(match result {
                Ok(array) => self.deliver(state, first, array),
                Err(error) => { self.end(state, Err(error)); Progress::Continue }
            }));
        }
        if let Some(claim) = self.work(&mut state, first, next) {
            // There may be room for others to explore.
            if matches!(claim, Claim::Explore { .. }) {
                self.unlock(state, vec![]);
            }
            return Ok(claim);
        }
        if state.claimed == 0 && !self.reads.any_outstanding() {
            let error = vortex_err!("internal: {} live tasks wait for nothing", state.tasks.len());
            self.end(state, Err(error));
            return Ok(Claim::Nothing(Progress::Continue));
        }
        Ok(Claim::Nothing(Progress::Idle))
    }

    /// A task that can run now. Of batches in no particular order the one at `next` comes before others.
    fn work(&self, state: &mut State, first: u64, next: Option<u64>) -> Option<Claim> {
        // Later stages first, because they are what makes room.
        if let Some((at, allowed)) = self.feeds(state, first) {
            let Some(Task::Batch(task)) = state.start(at, Grant { goal: 0, allowed }) else { unreachable!("starved") };
            return Some(Claim::Batch { at, task, allowed });
        }
        if let Some((at, grant)) = self.admits(state, first) {
            let Some(Task::Explore(mut task)) = state.start(at, grant) else { unreachable!("frontier") };
            // Others can explore at the same time. Under a limit that would read too much.
            if !self.is_limited() && let Some(rest) = task.split(BATCH_ROWS) {
                state.insert(rest.rows.start, Task::Explore(rest), 0);
            }
            return Some(Claim::Explore { at, task, grant, head: at == first });
        }
        let mut at = *state.ready.first()?;
        let is_batch = |at: &u64| matches!(state.tasks.get(at), Some(Entry { work: Work::Waiting(Task::Batch(_)), .. }));
        if !self.ordered && !self.is_limited() && !self.is_tightening() && is_batch(&at) {
            at = next.filter(is_batch).unwrap_or(at);
        }
        let grant = state.tasks[&at].grant;
        Some(match state.start(at, grant) {
            Some(Task::Explore(task)) => Claim::Explore { at, task, grant, head: at == first },
            Some(Task::Batch(task)) => Claim::Batch { at, task, allowed: 0 },
            Some(Task::Load) => Claim::Load,
            None => unreachable!("ready"),
        })
    }

    /// The earliest batch that waits for memory, if there is some. The first live task does not wait, so
    /// batches cannot all hold what the others need.
    fn feeds(&self, state: &State, first: u64) -> Option<(u64, usize)> {
        let at = *state.starved.first()?;
        let Work::Starved(_, need) = state.tasks[&at].work else { unreachable!("starved") };
        self.reads.trim(self.memory.saturating_sub(state.finished.saturating_add(need)), 0);
        let used = self.reads.reserved() + state.granted.allowed + state.finished;
        (at == first || used.saturating_add(need) <= self.memory).then_some((at, need))
    }

    /// The next explore task, if there is a need for it now and room.
    fn admits(&self, state: &State, first: u64) -> Option<(u64, Grant)> {
        let at = *state.frontier.first()?;
        let Work::Waiting(Task::Explore(task)) = &state.tasks[&at].work else { unreachable!("frontier") };
        let (link, workers) = (self.link(), self.workers());
        let need = task.need.max(state.window.region());
        let target = state.window.target(&link, workers);
        // What tasks still explore for reaches the link a round trip after what is pending now, so
        // each has the target to itself. Evidence is no work for anyone but the task that asked, and
        // that counts with its goal.
        let runway = self.reads.required().max(state.granted.goal);
        let short = runway < target && !self.expects_enough(state);
        // Values kept for later make way for one region if memory is full. Reading further ahead than
        // that takes only what is free.
        self.reads.trim(self.memory.saturating_sub(state.finished.saturating_add(need)), 0);
        let used = self.reads.reserved() + state.granted.allowed + state.finished;
        let fits = state.starved.is_empty() && used.saturating_add(need) <= self.memory;
        self.target.store(target, Relaxed);
        self.batch_bytes.store(state.window.batch_bytes(&link, workers), Relaxed);
        // Ready work is runway too, and without this a resident plan would be explored whole.
        let room = fits && short && state.ready.len() < 2 * workers;
        if !(room || at == first && (short || state.ready.is_empty())) {
            return None;
        }
        // Shares, so that the workers together stay within both limits.
        let share = |bytes: usize| bytes / workers;
        let allowed = share(self.memory.saturating_sub(used)).max(need);
        // Less would make batches of single small regions, each with its own trips to the locks.
        let goal = share(target.saturating_sub(runway)).max(need).max(MIN_BATCH_BYTES).min(allowed);
        Some((at, Grant { goal, allowed }))
    }

    /// Under a limit, whether the live batches will probably meet it.
    fn expects_enough(&self, state: &State) -> bool {
        if !self.is_limited() {
            return false;
        }
        let passing = self.ledger.passing(self.conditions.iter().map(|condition| condition.id()));
        let goal = self.remaining.load(Relaxed) as f64 * LIMIT_MARGIN;
        // Without conditions the first file probably meets the limit, and later ones resemble it.
        // With conditions nothing is expected of a file before it is open: waiting to see costs
        // more round trips than the bytes it saves are worth.
        let unopened = if self.conditions.is_empty() { self.ledger.rows_per_file().unwrap_or(goal) } else { 0.0 };
        let expected: f64 = state.tasks.values().map(|entry| match &entry.work {
            Work::Parked(Task::Explore(task), _) | Work::Waiting(Task::Explore(task)) if task.unopened() => unopened,
            _ => (entry.certain as f64).max(entry.candidates as f64 * passing),
        }).sum();
        expected >= goal
    }

    /// Of the first live task if output is ordered, which bounds what comes before it.
    fn deliver(&self, mut state: MutexGuard<'_, State>, at: u64, array: ArrayRef) -> Progress {
        let remaining = self.remaining.load(Relaxed);
        let rows = remaining.min(array.len() as u64);
        let array = match if rows < array.len() as u64 { array.slice(0..rows as usize) } else { Ok(array) } {
            Ok(array) => array,
            Err(error) => { self.end(state, Err(error)); return Progress::Continue }
        };
        state.delivered += 1;
        let sequence = state.delivered - 1;
        if remaining < u64::MAX {
            self.remaining.store(remaining - rows, Relaxed);
        }
        if rows == remaining {
            self.end(state, Ok(()));
        } else {
            let dropped = self.trim(&mut state);
            self.unlock(state, dropped);
        }
        Progress::Output(Batch { array, start: at, sequence })
    }

    /// Returns a batch to go on with, which this thread has claimed.
    fn explored(&self, at: u64, result: VortexResult<Explored>) -> Option<(u64, batch::Batch)> {
        let explored = match result {
            Ok(explored) => explored,
            Err(error) => {
                self.state.lock().exploring.0 -= 1;
                self.finish(at, Err(error));
                return None;
            }
        };
        let mut wave = Wave::default();
        let bytes = explored.bytes();
        let batches: Vec<_> = explored.batches.into_iter().map(|mut batch| {
            let waiter = Waiter::new(batch.rows.start);
            batch.register(self, &waiter, &mut wave);
            let certain = batch.certain(self);
            (batch, waiter, certain)
        }).collect();
        if self.reads.ask(wave, self.round_trip_bytes()) {
            self.notify();
        }
        let mut state = self.state.lock();
        state.exploring.0 -= 1;
        let grant = state.unclaim(at)?;
        state.window.cut(batches.len(), bytes);
        let end = batches.last().map_or(at, |(batch, ..)| batch.rows.end);
        for (batch, waiter, certain) in batches {
            state.park(batch.rows.start, Task::Batch(batch), certain, Grant::default(), waiter);
        }
        for task in explored.rest {
            state.insert(task.rows.start, Task::Explore(task), 0);
        }
        if let Some((task, waiter)) = explored.waiting {
            state.park(task.rows.start, Task::Explore(task), 0, grant, waiter);
        }
        let dropped = self.trim(&mut state);
        // What it has just readied is close, and its slots are still in cache.
        let own = state.ready.range(at..).next().copied().filter(|_| !self.ordered && !self.is_limited() && !self.reads.has_queued());
        let own = own.filter(|own| *own < end).and_then(|own| match state.start(own, Grant::default()) {
            Some(Task::Batch(task)) => Some((own, task)),
            _ => None,
        });
        self.unlock(state, dropped);
        own
    }

    fn advanced(&self, at: u64, result: VortexResult<batch::Outcome>) -> Progress {
        match result {
            Ok(batch::Outcome::Rows(array)) => self.finish(at, Ok(array)),
            Err(error) => self.finish(at, Err(error)),
            Ok(batch::Outcome::Wait(batch, waiter)) => {
                #[cfg(test)]
                batch.assert_compact();
                let certain = batch.certain(self);
                self.park(at, Task::Batch(batch), certain, waiter)
            }
            Ok(batch::Outcome::Starved(batch, need)) => {
                let (certain, candidates) = (batch.certain(self), batch.candidates());
                let mut state = self.state.lock();
                if state.unclaim(at).is_none() {
                    return Progress::Continue;
                }
                state.starved.insert(at);
                state.tasks.insert(at, Entry { work: Work::Starved(batch, need), certain, candidates, grant: Grant::default(), finished: 0 });
                self.unlock(state, vec![]);
                Progress::Continue
            }
        }
    }

    fn load(&self) -> Progress {
        let Some(slot) = &self.loaded else { unreachable!("the only task of a scan that loads") };
        let drive = self.drive(std::iter::once((slot, Class::Required)), 0, Until::Done);
        match drive.and_then(|drive| if matches!(drive, Drive::Ready) { slot.value().map(|_| drive) } else { Ok(drive) }) {
            Ok(Drive::Ready) => self.finish(0, Ok(None)),
            Ok(Drive::Wait(waiter)) => self.park(0, Task::Load, 0, waiter),
            Err(error) => self.finish(0, Err(error)),
        }
    }

    /// Puts back a task that has to wait.
    fn park(&self, at: u64, task: Task, certain: u64, waiter: Arc<Waiter>) -> Progress {
        let mut state = self.state.lock();
        if state.unclaim(at).is_some() {
            state.park(at, task, certain, Grant::default(), waiter);
            let dropped = self.trim(&mut state);
            self.unlock(state, dropped);
        }
        Progress::Continue
    }

    /// Ends a task. Its output is held until it is its turn, and so is an error that a limit may make
    /// irrelevant.
    fn finish(&self, at: u64, result: VortexResult<Option<ArrayRef>>) -> Progress {
        let mut state = self.state.lock();
        let first = state.is_first(at);
        if state.unclaim(at).is_none() {
            return Progress::Continue;
        }
        // This one did not meet the limit, so the next batches may be larger.
        self.batch_rows.store((self.batch_rows.load(Relaxed) * 2).min(BATCH_ROWS), Relaxed);
        match result {
            Ok(Some(array)) if first || !self.ordered => return self.deliver(state, at, array),
            Err(error) if first || !self.ordered && !self.is_limited() => {
                self.end(state, Err(error));
                return Progress::Continue;
            }
            Ok(None) => {}
            result => {
                let result = result.map(Option::unwrap);
                let (certain, finished) = result.as_ref().map_or((0, 0), |array| (array.len() as u64, array.nbytes() as usize));
                state.finished += finished;
                state.tasks.insert(at, Entry { work: Work::Finished(result), certain, candidates: certain, grant: Grant::default(), finished });
            }
        }
        let dropped = self.trim(&mut state);
        self.unlock(state, dropped);
        Progress::Continue
    }

    /// Drops what a limit has made unnecessary: everything after enough certain rows in ordered
    /// output, and otherwise everything uncertain once enough rows are certain. Claimed tasks find
    /// their entry gone.
    fn trim(&self, state: &mut State) -> Dropped {
        let remaining = self.remaining.load(Relaxed);
        if remaining == u64::MAX {
            return vec![];
        }
        let mut certain = 0;
        let mut enough = None;
        for (&at, entry) in &state.tasks {
            certain += entry.certain;
            if certain >= remaining {
                enough = Some(at);
                break;
            }
        }
        let Some(last) = enough else { return vec![] };
        let extra: Vec<_> = if self.ordered {
            state.tasks.range(last + 1..).map(|(&at, _)| at).collect()
        } else {
            state.tasks.iter().filter(|(at, entry)| **at > last || entry.certain == 0).map(|(&at, _)| at).collect()
        };
        extra.into_iter().filter_map(|at| state.remove(at)).collect()
    }

    fn end(&self, mut state: MutexGuard<'_, State>, end: VortexResult<()>) {
        let dropped = state.end(end);
        self.unlock(state, dropped);
    }

    /// Lets others know if there is something for them to do.
    fn unlock(&self, state: MutexGuard<'_, State>, dropped: Dropped) {
        let ended = state.end.is_some();
        // What is dropped makes room.
        let is_news = ended || !dropped.is_empty() || !state.ready.is_empty() || state.tasks.first_key_value()
            .is_none_or(|(&first, entry)| matches!(entry.work, Work::Finished(_))
                || self.feeds(&state, first).is_some() || self.admits(&state, first).is_some());
        drop(state);
        drop(dropped);
        if ended {
            self.reads.close();
        }
        if !is_news {
            return;
        }
        if ended && std::thread::panicking() {
            // The panic goes on even if the host fails on every call.
            let _ = catch_unwind(AssertUnwindSafe(|| self.notify()));
        } else {
            self.notify();
        }
    }

    /// Outside all locks.
    pub fn notify(&self) { (self.notify)() }

    /// Readies the tasks whose last event this was.
    pub fn fire(&self, waiters: Waiters) {
        let ready: Vec<_> = waiters.into_iter().filter(|waiter| waiter.fire()).collect();
        if !ready.is_empty() {
            let mut state = self.state.lock();
            state.unpark(&ready);
            self.unlock(state, vec![]);
        }
    }

    /// Withdraws unissued work that tighter advice excludes. The tables are evaluated outside the scan
    /// lock. Tasks narrow themselves when they next run.
    fn check_unissued(&self, ctx: &mut ExecutionCtx) {
        let epoch = self.epoch();
        if self.checked.swap(epoch, Relaxed) == epoch {
            return;
        }
        let mut rechecks: Vec<Arc<Recheck>> = vec![];
        for entry in self.state.lock().tasks.values() {
            if let Work::Parked(Task::Batch(batch), _) = &entry.work {
                rechecks.extend(batch.later.rechecks.iter().cloned());
            }
        }
        rechecks.sort_unstable_by_key(Arc::as_ptr);
        rechecks.dedup_by_key(|recheck| Arc::as_ptr(recheck));
        // A failure here would surface again when a task runs the same check.
        let excluded: Vec<(*const Recheck, RowSet)> = rechecks.iter()
            .filter_map(|recheck| Some((Arc::as_ptr(recheck), recheck.excluded(self, epoch, ctx).ok()?)))
            .collect();
        let mut state = self.state.lock();
        let gone: Vec<_> = state.tasks.iter().filter(|(_, entry)| match &entry.work {
            Work::Parked(Task::Batch(batch), _) => batch.later.rechecks.iter().any(|recheck| {
                excluded.binary_search_by_key(&Arc::as_ptr(recheck), |(key, _)| *key).is_ok_and(|i| batch.is_excluded_by(&excluded[i].1))
            }),
            _ => false,
        }).map(|(&at, _)| at).collect();
        if gone.is_empty() {
            return;
        }
        let dropped = gone.into_iter().filter_map(|at| state.remove(at)).collect();
        self.unlock(state, dropped);
    }
}

impl State {
    fn unpark(&mut self, waiters: &[Arc<Waiter>]) {
        for waiter in waiters {
            let Some(entry) = self.tasks.get_mut(&waiter.at) else { continue };
            if !matches!(&entry.work, Work::Parked(_, other) if Arc::ptr_eq(other, waiter)) {
                continue;
            }
            let Work::Parked(task, _) = std::mem::replace(&mut entry.work, Work::Claimed) else { unreachable!("matched") };
            entry.work = Work::Waiting(task);
            self.ready.insert(waiter.at);
        }
    }

    fn start(&mut self, at: u64, grant: Grant) -> Option<Task> {
        self.frontier.remove(&at);
        self.ready.remove(&at);
        self.starved.remove(&at);
        let entry = self.tasks.get_mut(&at)?;
        self.granted.sub(entry.grant);
        self.granted.add(grant);
        entry.grant = grant;
        self.claimed += 1;
        match std::mem::replace(&mut entry.work, Work::Claimed) {
            Work::Waiting(task) => {
                if matches!(task, Task::Explore(_)) {
                    let now = self.exploring.0 + 1;
                    self.exploring = (now, self.exploring.1.max(now));
                }
                Some(task)
            }
            Work::Starved(batch, _) => Some(Task::Batch(batch)),
            _ => None,
        }
    }
}
