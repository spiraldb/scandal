//! The loop. The scan owns all state. A worker is any thread that calls [`Scan::step`].

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, OnceLock};

use parking_lot::{Mutex, MutexGuard};
use rustc_hash::FxHashSet;
use scandal::kernel::RowSet;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::batch;
use crate::condition::{ConditionId, Conditions};
use crate::evidence::Recheck;
use crate::explore::Explore;
use crate::fields::{Column, Field, Path};
use crate::known::Known;
use crate::ledger::Ledger;
use crate::plan::{Leaf, Need, Plan, Span};
use crate::policy::{
    BATCH_BYTES, BATCH_ROWS, CONSUMPTION, LIMIT_MARGIN, Link, MAX_GAP, MIN_BATCH_BYTES, REGION_BATCHES, Window,
};
use crate::reads::{Lend, Reads, Waiter};
use crate::resolve::Wave;

pub struct Query {
    pub conditions: Arc<Conditions>,
    /// Output columns. A nested field is named after its last step, and is null wherever a struct
    /// around it is.
    pub projection: Vec<Path>,
    pub ordered: bool,
    pub limit: Option<u64>,
}

pub struct Config {
    pub workers: usize,
    /// Registered, in flight, arrived and opened bytes, and values shared by leaves. What is left is
    /// used to keep such values for later. Exceeded by at most the first live task.
    pub memory: usize,
    pub lookahead: Lookahead,
    /// Nanoseconds. Supplied by the host, which may be a simulator.
    pub clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// What the host expects of the link, for the first round trips. Measurements replace it.
    pub link: LinkEstimate,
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
    Batch(Batch),
    /// Did something. Call again.
    Continue,
    /// Nothing to run now. Before it waits for [`Wake::Step`], a thread that does its own reads
    /// should do those that [`Scan::take_reads`] returns.
    Idle,
    Done,
}

pub struct Batch {
    /// A struct of the projected fields.
    pub array: ArrayRef,
    /// First row of the region the batch came from.
    pub start: u64,
    /// Counts the batches of a scan from zero without gaps. It is the output order, for a host whose
    /// threads get batches from `step` out of order.
    pub sequence: u64,
}

/// Why the host is woken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wake {
    /// One worker that saw `Idle` should call `step` again.
    Step,
    /// Reads are queued. Somebody should call `take_reads`.
    Reads,
}

type WakeFn = Arc<dyn Fn(Wake) + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ReadId(pub u64);

/// One physical read. It may cover several needs.
#[derive(Clone, Copy, Debug)]
pub struct Read {
    pub id: ReadId,
    pub span: Span,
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
    /// Now: bytes registered and not issued, bytes on the way or arrived and not opened, and tasks that
    /// could run.
    pub queued_bytes: usize,
    pub unread_bytes: usize,
    pub ready: usize,
}

pub struct Scan(pub(crate) Shared);

/// What every part of the scan can see. Only `state` is behind the scan lock.
pub(crate) struct Shared {
    pub reads: Arc<Reads>,
    pub ledger: Ledger,
    pub conditions: Arc<Conditions>,
    /// Conditions that rows must pass. A dynamic condition is one only if it may guard another.
    required: Vec<bool>,
    pub has_dynamic: bool,
    pub projection: Vec<Field>,
    pub measures: Vec<crate::aggregate::Measure>,
    /// One partial root struct per condition.
    inputs: Vec<Field>,
    pub columns: Vec<Column>,
    /// Columns of projected fields.
    pub projected: Vec<usize>,
    /// The same with those of required conditions, ascending.
    pub demanded: Vec<usize>,
    pub output_names: FieldNames,
    pub clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    workers: usize,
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
    /// From the first `step`. Reads exist only after one.
    session: OnceLock<VortexSession>,
    /// The epoch that unissued work was last checked at. Held while checking.
    checked: Mutex<u64>,
    wake: Mutex<Option<WakeFn>>,
    /// Workers that went away and have not been woken. Changes only under the scan lock.
    idle: AtomicUsize,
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
    closed: bool,
    /// Of a call that did not return. The next step reports it.
    failed: Option<VortexError>,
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

enum Task { Explore(Explore), Batch(batch::Batch) }

enum Claim {
    Explore { at: u64, task: Explore, grant: Grant, head: bool },
    Batch { at: u64, task: batch::Batch, allowed: usize },
    Deliver(Batch),
    Failed(VortexError),
    /// Has worked, and the host should look around before more.
    Continue,
    Idle,
    Done,
}

/// Dropped after the locks.
type Dropped = Vec<Entry>;

impl Scan {
    #[cfg(test)]
    pub(crate) fn ledger(&self) -> &Ledger { &self.0.ledger }
    pub fn open(plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Self> {
        let DType::Struct(_, nullability) = &plan.dtype else { vortex_bail!("a scan needs a struct root") };
        vortex_ensure!(!bool::from(*nullability), "a nullable root struct is not supported yet");
        let conditions = query.conditions;
        vortex_ensure!(conditions.iter().all(|c| c.root_dtype() == &plan.dtype), "filter is bound to a different root dtype");
        let guards = conditions.iter().filter(|c| !c.is_dynamic()).map(|c| c.must_follow().end).max().unwrap_or(0);
        let required: Vec<_> = conditions.iter().map(|c| !c.is_dynamic() || c.id().0 < guards).collect();
        let mut columns = vec![];
        vortex_ensure!(query.projection.iter().all(|path| !path.is_empty()), "the root itself is not a field");
        let projection = query.projection.iter().map(|path| Field::new(&plan.dtype, path, &mut columns)).collect::<VortexResult<Vec<_>>>()?;
        let mut projected: Vec<_> = projection.iter().flat_map(|field| &field.columns).copied().collect();
        projected.sort_unstable();
        projected.dedup();
        let inputs: Vec<_> = conditions.iter().map(|c| Field::input(&plan.dtype, c.fields(), c.validity_only(), &mut columns)).collect();
        let mut demanded = projected.clone();
        demanded.extend(inputs.iter().zip(&required).filter(|(_, required)| **required).flat_map(|(input, _)| &input.columns));
        demanded.sort_unstable();
        demanded.dedup();
        let output_names = projection.iter().map(|field| field.name(&plan.dtype)).collect::<VortexResult<_>>()?;
        let remaining = query.limit.unwrap_or(u64::MAX);
        let rows = plan.rows;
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
            window: Window::new(config.lookahead, config.workers, config.memory),
            closed: remaining == 0 || rows == 0,
            failed: None,
        };
        if !state.closed {
            state.insert(0, Task::Explore(Explore::new(plan)), 0);
        }
        Ok(Self(Shared {
            reads: Reads::new(config.link),
            ledger: Ledger::default(),
            has_dynamic: conditions.iter().any(|c| c.is_dynamic()),
            conditions,
            required,
            output_names,
            projection,
            measures: vec![],
            inputs,
            columns,
            projected,
            demanded,
            clock: config.clock,
            workers: config.workers.max(1),
            memory: config.memory,
            ordered: query.ordered,
            remaining: AtomicU64::new(remaining),
            batch_rows: AtomicU64::new(remaining.min(BATCH_ROWS)),
            target: AtomicUsize::new(0),
            batch_bytes: AtomicUsize::new(MIN_BATCH_BYTES),
            consumed: AtomicU64::new(0),
            produced: AtomicU64::new(0),
            busy: AtomicU64::new(0),
            nodes: AtomicU64::new(0),
            leaves_opened: AtomicU64::new(0),
            leaves_reopened: AtomicU64::new(0),
            opened: Mutex::default(),
            session: OnceLock::new(),
            checked: Mutex::new(0),
            wake: Mutex::new(None),
            idle: AtomicUsize::new(0),
            state: Mutex::new(state),
        }))
    }

    pub fn step(&self, ctx: &mut ExecutionCtx) -> VortexResult<Progress> {
        let shared = &self.0;
        let _ = shared.session.get_or_init(|| ctx.session().clone());
        let started = (shared.clock)();
        let progress = shared.guarded(|| shared.step(ctx));
        if !matches!(progress, Ok(Progress::Idle | Progress::Done)) {
            shared.busy.fetch_add((shared.clock)().saturating_sub(started), Relaxed);
        }
        progress
    }

    /// Up to `max` reads to start now. Any thread may call it. The host is woken with [`Wake::Reads`]
    /// whenever reads are queued, and again if this leaves some behind, so a thread that got none may
    /// wait for that. A thread that has no room should not call it, and has to when it has room again.
    pub fn take_reads(&self, max: usize) -> Vec<Read> {
        let shared = &self.0;
        shared.guarded(|| {
            shared.check_unissued();
            // A gap can be an entire zone already answered from metadata.
            let gap = if shared.measures.is_empty() { MAX_GAP.min(shared.round_trip_bytes() as u64) } else { 0 };
            let reads = shared.reads.take(max, gap, (shared.clock)());
            shared.announce();
            reads
        })
    }

    pub fn complete(&self, id: ReadId, result: VortexResult<ByteBuffer>) { self.0.guarded(|| self.0.complete(id, result)) }

    /// Called from within any other method, on its thread. It must not call back in. Threads that all
    /// step and read alike may treat both reasons the same. If some only read, each reason must reach
    /// its own kind.
    pub fn set_wake(&self, wake: Arc<dyn Fn(Wake) + Send + Sync>) { *self.0.wake.lock() = Some(wake) }

    /// Bytes that the host has in memory. It must neither block nor read. What it returns is never
    /// asked for with [`Scan::take_reads`]. To be set before the first step.
    pub fn set_resident(&self, lend: Lend) { let _ = self.0.reads.lend.set(lend); }

    pub fn cancel(&self) {
        let mut state = self.0.state.lock();
        let dropped = state.close();
        self.0.unlock(state, dropped);
    }

    pub fn stats(&self) -> Stats {
        let (explorers, lookahead_target, ready) = { let state = self.0.state.lock(); (state.exploring.1, state.window.target(&self.0.link()), state.ready.len()) };
        Stats {
            explorers,
            ready,
            leaves_opened: self.0.leaves_opened.load(Relaxed),
            leaves_reopened: self.0.leaves_reopened.load(Relaxed),
            nodes_explored: self.0.nodes.load(Relaxed),
            lookahead_target,
            ..self.0.reads.stats()
        }
    }
}

impl Drop for Scan {
    fn drop(&mut self) { self.0.reads.close() }
}

/// Dropped only if a parser, codec, bound or callback panics. The task and whatever it had begun to
/// open, or the reads that were taken, are lost, so others could wait for them for ever.
struct Unwinding<'a>(&'a Shared);

impl Drop for Unwinding<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        state.failed = Some(vortex_err!("a call into the scan panicked"));
        let dropped = state.close();
        self.0.unlock(state, dropped);
    }
}

impl State {
    fn insert(&mut self, at: u64, task: Task, certain: u64) {
        match &task {
            Task::Explore(_) => self.frontier.insert(at),
            Task::Batch(_) => self.ready.insert(at),
        };
        self.tasks.insert(at, Entry { work: Work::Waiting(task), certain, candidates: 0, grant: Grant::default(), finished: 0 });
    }

    /// Parks a task, unless everything it subscribed to has happened already.
    fn park(&mut self, at: u64, task: Task, certain: u64, grant: Grant, waiter: Arc<Waiter>) {
        self.granted.add(grant);
        let candidates = match &task { Task::Batch(batch) => batch.candidates(), Task::Explore(_) => 0 };
        let work = if waiter.park() {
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

    fn close(&mut self) -> Dropped {
        self.closed = true;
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
    /// Whether a condition that all rows must pass reads the column.
    pub fn first_reads(&self, id: ConditionId, field: usize) -> bool {
        self.must_run(id) && self.takes(id).contains(&field)
    }
    pub fn must_run(&self, id: ConditionId) -> bool { self.required[id.0 as usize] }
    pub fn input(&self, id: ConditionId) -> &Field { &self.inputs[id.0 as usize] }
    /// Columns of the fields of a condition.
    pub fn takes(&self, id: ConditionId) -> &[usize] { &self.input(id).columns }
    pub fn epoch(&self) -> u64 { if self.has_dynamic { self.conditions.iter().map(|c| c.generation()).sum() } else { 0 } }
    pub fn visited(&self) { self.nodes.fetch_add(1, Relaxed); }
    pub fn batch_rows(&self) -> u64 { self.expect_rows(self.batch_rows.load(Relaxed)) }
    pub fn is_limited(&self) -> bool { self.remaining.load(Relaxed) < u64::MAX }

    pub fn open_conditions(&self, known: &Known) -> Vec<ConditionId> {
        self.conditions.iter().filter(|c| c.is_dynamic() || !known.open(c.id()).is_empty()).map(|c| c.id()).collect()
    }

    /// Whether a batch from several regions may be this large. Opened, all of it should fit in half of
    /// a worker's share of the memory. Nothing is joined before it is known what opening does.
    pub fn joins(&self, rows: u64, bytes: usize, away: usize) -> bool {
        let (consumed, produced) = (self.consumed.load(Relaxed), self.produced.load(Relaxed));
        let room = self.memory as f64 / (2 * self.workers) as f64;
        let most = if produced == 0 { 0.0 } else { room * consumed as f64 / produced as f64 };
        rows <= self.batch_rows() && bytes <= BATCH_BYTES.min(most as usize) && away <= self.batch_bytes.load(Relaxed)
    }

    /// How many parts of a struct to leave for others when a task has explored enough of it. Under a
    /// limit exploring at the same time would read too much.
    pub fn divides(&self) -> usize { if self.workers == 1 || self.is_limited() { 0 } else { self.workers } }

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
        self.reads.link(each * self.workers as f64)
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

    /// For everything that runs code of a format or the host. If that panics the scan ends. What it
    /// dropped may have been the last that somebody waited for.
    fn guarded<T>(&self, run: impl FnOnce() -> T) -> T {
        let unwinding = Unwinding(self);
        let result = run();
        self.ready_woken();
        std::mem::forget(unwinding);
        result
    }

    fn complete(&self, id: ReadId, result: VortexResult<ByteBuffer>) {
        if !self.reads.complete(id, result, (self.clock)()) {
            return;
        }
        // Without a task to ready, only idle workers might care for what the read says of the link.
        if !self.reads.has_woken() && self.idle.load(SeqCst) == 0 {
            return self.reads.settled();
        }
        let mut state = self.state.lock();
        let count = state.unpark(&self.reads.take_woken());
        // Under the lock, because an idle check must see either the tasks or the completion.
        self.reads.settled();
        self.unlock_up_to(state, vec![], count);
    }

    fn step(&self, ctx: &mut ExecutionCtx) -> VortexResult<Progress> {
        let mut claim = self.claim();
        loop {
            claim = match claim {
                Claim::Idle => return Ok(Progress::Idle),
                Claim::Continue => return Ok(Progress::Continue),
                Claim::Done => return Ok(Progress::Done),
                Claim::Failed(error) => return Err(error),
                Claim::Deliver(batch) => return Ok(Progress::Batch(batch)),
                Claim::Explore { at, task, grant, head } => {
                    let result = task.run(self, grant, head, ctx);
                    self.explored(at, result)
                }
                Claim::Batch { at, task, allowed } => {
                    let result = task.run(self, allowed, ctx);
                    self.advanced(at, result)
                }
            }
        }
    }

    fn claim(&self) -> Claim {
        let mut state = self.state.lock();
        let claim = self.choose(&mut state);
        // These change what others can do.
        if matches!(claim, Claim::Deliver(_) | Claim::Failed(_) | Claim::Done | Claim::Explore { .. }) {
            let dropped = self.trim(&mut state);
            self.unlock(state, dropped);
        }
        claim
    }

    /// Ends a task and takes the next one under the same lock, unless the host has reads to do first.
    fn follow(&self, mut state: MutexGuard<'_, State>, limit: usize) -> Claim {
        let dropped = self.trim(&mut state);
        let is_free = dropped.is_empty() && !state.closed && !self.reads.has_queued();
        let claim = match state.tasks.first_key_value() {
            Some((&first, entry)) if is_free && !matches!(entry.work, Work::Finished(_)) => self.work(&mut state, first),
            _ => None,
        };
        self.unlock_up_to(state, dropped, limit);
        claim.unwrap_or(Claim::Continue)
    }

    fn choose(&self, state: &mut State) -> Claim {
        if let Some(error) = state.failed.take() {
            return Claim::Failed(error);
        }
        if state.closed {
            return Claim::Done;
        }
        let Some((&first, entry)) = state.tasks.first_key_value() else {
            state.closed = true;
            return Claim::Done;
        };
        if matches!(entry.work, Work::Finished(_)) {
            return self.deliver_first(state, first);
        }
        if let Some(claim) = self.work(state, first) {
            return claim;
        }
        if state.claimed == 0 && !self.reads.any_outstanding() {
            state.closed = true;
            return Claim::Failed(vortex_err!("internal: {} live tasks wait for nothing", state.tasks.len()));
        }
        self.idle.fetch_add(1, SeqCst);
        Claim::Idle
    }

    /// A task that can run now.
    fn work(&self, state: &mut State, first: u64) -> Option<Claim> {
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
        let at = *state.ready.first()?;
        let grant = state.tasks[&at].grant;
        Some(match state.start(at, grant) {
            Some(Task::Explore(task)) => Claim::Explore { at, task, grant, head: at == first },
            Some(Task::Batch(task)) => Claim::Batch { at, task, allowed: 0 },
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
        let link = self.link();
        let need = task.need.max(state.window.region());
        let target = state.window.target(&link);
        // What tasks still explore for reaches the link a round trip after what is pending now, so
        // each has the target to itself. Evidence is no work for anyone but the task that asked, and
        // that counts with its goal.
        let runway = self.reads.required().max(state.granted.goal);
        let short = runway < target && !self.expects_enough(state);
        // Values kept for later make way for what is read next.
        let next = target.saturating_sub(runway).max(need);
        self.reads.trim(self.memory.saturating_sub(state.finished.saturating_add(next)), 0);
        let used = self.reads.reserved() + state.granted.allowed + state.finished;
        let fits = state.starved.is_empty() && used.saturating_add(need) <= self.memory;
        self.target.store(target, Relaxed);
        self.batch_bytes.store(state.window.batch_bytes(&link), Relaxed);
        // Ready work is runway too, and without this a resident plan would be explored whole.
        let room = fits && short && state.ready.len() < 2 * self.workers;
        if !(room || at == first && (short || state.ready.is_empty())) {
            return None;
        }
        // Shares, so that the workers together stay within both limits.
        let share = |bytes: usize| bytes / self.workers;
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
        let required = self.conditions.iter().map(|c| c.id()).filter(|id| self.must_run(*id));
        let passing = self.ledger.passing(required);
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

    /// Only for the first live task, which bounds what comes before it.
    fn deliver_first(&self, state: &mut State, at: u64) -> Claim {
        let Some(Entry { work: Work::Finished(result), .. }) = state.remove(at) else { unreachable!("checked by the caller") };
        match result {
            Ok(array) => self.deliver(state, at, array),
            Err(error) => { state.closed = true; Claim::Failed(error) }
        }
    }

    fn deliver(&self, state: &mut State, at: u64, array: ArrayRef) -> Claim {
        let remaining = self.remaining.load(Relaxed);
        let array = if array.len() as u64 > remaining {
            match array.slice(0..remaining as usize) {
                Ok(array) => array,
                Err(error) => { state.closed = true; return Claim::Failed(error) }
            }
        } else {
            array
        };
        if remaining < u64::MAX {
            self.remaining.store(remaining - array.len() as u64, Relaxed);
            state.closed |= remaining == array.len() as u64;
        }
        state.delivered += 1;
        Claim::Deliver(Batch { array, start: at, sequence: state.delivered - 1 })
    }

    fn explored(&self, at: u64, result: VortexResult<crate::explore::Explored>) -> Claim {
        let explored = match result {
            Ok(explored) => explored,
            Err(error) => {
                self.state.lock().exploring.0 -= 1;
                return self.finish(at, Err(error));
            }
        };
        let mut wave = Wave::default();
        let bytes = explored.bytes();
        let batches: Vec<_> = explored.batches.into_iter().map(|mut batch| {
            let waiter = Waiter::new(batch.rows.start, &self.reads);
            batch.register(self, &waiter, &mut wave);
            let certain = batch.certain(self);
            (batch, waiter, certain)
        }).collect();
        self.reads.ask(wave, self.round_trip_bytes());
        self.announce();
        let mut state = self.state.lock();
        state.exploring.0 -= 1;
        let Some(grant) = state.unclaim(at) else {
            drop(state);
            return Claim::Continue;
        };
        // A split already announced its remainder when this exploration was claimed.
        let before = state.ready.len();
        let rest = explored.rest.len();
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
        let added = rest + (state.ready.len() - before);
        // What it has just readied is close, and its slots are still in cache.
        let own = state.ready.range(at..).next().copied().filter(|_| !self.ordered && !self.is_limited() && !self.reads.has_queued());
        if let Some(own) = own.filter(|own| *own < end) && let Some(Task::Batch(task)) = state.start(own, Grant::default()) {
            self.unlock_up_to(state, vec![], added.saturating_sub(1));
            return Claim::Batch { at: own, task, allowed: 0 };
        }
        self.follow(state, added)
    }

    fn advanced(&self, at: u64, result: VortexResult<batch::Outcome>) -> Claim {
        match result {
            Ok(batch::Outcome::Rows(None)) => self.finish(at, Ok(None)),
            Ok(batch::Outcome::Rows(Some(array))) => self.finish(at, Ok(Some(array))),
            Err(error) => self.finish(at, Err(error)),
            Ok(batch::Outcome::Wait(batch, waiter)) => {
                #[cfg(test)]
                batch.assert_compact();
                let certain = batch.certain(self);
                let mut state = self.state.lock();
                if state.unclaim(at).is_none() {
                    drop(state);
                    return Claim::Continue;
                }
                state.park(at, Task::Batch(batch), certain, Grant::default(), waiter);
                self.follow(state, usize::MAX)
            }
            Ok(batch::Outcome::Starved(batch, need)) => {
                let (certain, candidates) = (batch.certain(self), batch.candidates());
                let mut state = self.state.lock();
                if state.unclaim(at).is_none() {
                    drop(state);
                    return Claim::Continue;
                }
                state.starved.insert(at);
                state.tasks.insert(at, Entry { work: Work::Starved(batch, need), certain, candidates, grant: Grant::default(), finished: 0 });
                self.follow(state, usize::MAX)
            }
        }
    }

    /// Ends a task. Ordered output waits its turn, and so does an error that a limit may make
    /// irrelevant.
    fn finish(&self, at: u64, result: VortexResult<Option<ArrayRef>>) -> Claim {
        let mut state = self.state.lock();
        let first = state.is_first(at);
        if state.unclaim(at).is_none() {
            return Claim::Continue;
        }
        // This one did not meet the limit, so the next batches may be larger.
        self.batch_rows.store((self.batch_rows.load(Relaxed) * 2).min(BATCH_ROWS), Relaxed);
        let claim = match result {
            Ok(None) => None,
            Ok(Some(array)) if first || !self.ordered => Some(self.deliver(&mut state, at, array)),
            Err(error) if first || !self.ordered && !self.is_limited() => { state.closed = true; Some(Claim::Failed(error)) }
            result => {
                let result = result.map(Option::unwrap);
                let (certain, finished) = result.as_ref().map_or((0, 0), |array| (array.len() as u64, array.nbytes() as usize));
                state.finished += finished;
                state.tasks.insert(at, Entry { work: Work::Finished(result), certain, candidates: certain, grant: Grant::default(), finished });
                None
            }
        };
        let Some(claim) = claim else { return self.follow(state, usize::MAX) };
        let dropped = self.trim(&mut state);
        self.unlock(state, dropped);
        claim
    }

    /// Drops what a limit has made unnecessary: everything after enough certain rows in ordered
    /// output, and otherwise everything uncertain once enough rows are certain. Claimed tasks find
    /// their entry gone.
    fn trim(&self, state: &mut State) -> Dropped {
        if state.closed {
            return state.close();
        }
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

    fn unlock(&self, state: MutexGuard<'_, State>, dropped: Dropped) {
        self.unlock_up_to(state, dropped, usize::MAX);
    }

    /// Completions announce only what they readied. Delivery renews a wake even when
    /// the host merged earlier notifications.
    fn unlock_up_to(&self, state: MutexGuard<'_, State>, dropped: Dropped, limit: usize) {
        let closed = state.closed;
        let idle = self.idle.load(SeqCst);
        let woken = match state.tasks.first_key_value() {
            _ if idle == 0 => 0,
            // What is dropped makes room.
            Some((&first, entry)) if !closed && dropped.is_empty() => {
                let finished = usize::from(matches!(entry.work, Work::Finished(_)));
                let explore = self.admits(&state, first).map_or(0, |_| state.frontier.len());
                let starved = self.feeds(&state, first).map_or(0, |_| state.starved.len());
                idle.min(limit).min(state.ready.len() + finished + explore + starved)
            }
            _ => idle,
        };
        if woken > 0 {
            self.idle.fetch_sub(woken, SeqCst);
        }
        drop(state);
        drop(dropped);
        if closed {
            self.reads.close();
        }
        for _ in 0..woken {
            if closed && std::thread::panicking() {
                // Preserve the original panic even if the host fails on every wake.
                let _ = catch_unwind(AssertUnwindSafe(|| self.ring(Wake::Step)));
            } else {
                self.ring(Wake::Step);
            }
        }
    }

    /// Tells the host of reads queued since it was last told.
    pub fn announce(&self) {
        if self.reads.take_news() {
            self.ring(Wake::Reads);
        }
    }

    fn ring(&self, why: Wake) {
        // Unlocked again before the call.
        let wake = self.wake.lock().clone();
        if let Some(wake) = wake {
            wake(why);
        }
    }

    /// Readies the tasks whose last event has happened.
    pub fn ready_woken(&self) {
        if !self.reads.has_woken() {
            return;
        }
        let mut state = self.state.lock();
        // Under the lock, because an idle check must see either the tasks or that they are woken.
        let count = state.unpark(&self.reads.take_woken());
        self.unlock_up_to(state, vec![], count);
    }

    /// Withdraws unissued work that a tighter dynamic condition excludes. The tables are evaluated
    /// outside the scan lock. Tasks narrow themselves when they next run.
    fn check_unissued(&self) {
        let epoch = self.epoch();
        // Whoever holds it is checking already, and the check is only advisory.
        let Some(mut checked) = self.checked.try_lock() else { return };
        let Some(session) = self.session.get().filter(|_| *checked != epoch) else { return };
        *checked = epoch;
        let mut rechecks: Vec<Arc<Recheck>> = vec![];
        for entry in self.state.lock().tasks.values() {
            if let Work::Parked(Task::Batch(batch), _) = &entry.work {
                rechecks.extend(batch.later.rechecks.iter().cloned());
            }
        }
        rechecks.sort_unstable_by_key(Arc::as_ptr);
        rechecks.dedup_by_key(|recheck| Arc::as_ptr(recheck));
        let mut ctx = ExecutionCtx::new(session.clone());
        // A failure here would surface again when a task runs the same check.
        let excluded: Vec<(*const Recheck, RowSet)> = rechecks.iter()
            .filter_map(|recheck| Some((Arc::as_ptr(recheck), recheck.excluded(self, epoch, &mut ctx).ok()?)))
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
    fn unpark(&mut self, waiters: &[Arc<Waiter>]) -> usize {
        let before = self.ready.len();
        for waiter in waiters {
            let Some(entry) = self.tasks.get_mut(&waiter.at) else { continue };
            if !matches!(&entry.work, Work::Parked(_, other) if Arc::ptr_eq(other, waiter)) {
                continue;
            }
            let Work::Parked(task, _) = std::mem::replace(&mut entry.work, Work::Claimed) else { unreachable!("matched") };
            entry.work = Work::Waiting(task);
            self.ready.insert(waiter.at);
        }
        self.ready.len() - before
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
