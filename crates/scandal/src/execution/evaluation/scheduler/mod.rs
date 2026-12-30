//! Drive cursor work through the host scheduler. A group owns its column
//! slots. Its last row handoff drops the directory for the whole group.
use super::*;
use crate::scan::profile::{Event, WorkerTotals};
use planning::overlaps;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Frontier,
    Cpu,
}

impl Program {
    // Deletes and expansion can add tests during binding.
    fn prepare_rates(&mut self) {
        self.rates
            .entry(crate::execution::Question::Summaries)
            .or_default();
        self.rates
            .entry(crate::execution::Question::Elements)
            .or_default();
        for goal in [Goal::Host, Goal::Groups]
            .into_iter()
            .chain((0..self.query.columns.len()).flat_map(|i| [Goal::Field(i), Goal::Open(i)]))
        {
            self.rates.entry(Work(goal)).or_default();
        }
        for test in self.query.conditions.iter() {
            self.rates.entry(Work(Goal::Test(test.id()))).or_default();
            for &col in &test.input.columns {
                for kind in [
                    Kind::TreeZones,
                    Kind::ColumnZones,
                    Kind::Membership,
                    Kind::Index,
                    Kind::Dictionary,
                    Kind::Refinement,
                ] {
                    self.rates
                        .entry(ProofRate((test.id(), col, kind)))
                        .or_default();
                }
            }
        }
    }
}

type OpeningSlot = Mutex<Option<(Arc<Plan>, Args, Scope, Box<plan::Tables>)>>;

pub(crate) struct WorkerState {
    last: Option<Role>,
    worker: Worker<Op, Seat, vortex_error::VortexError>,
    left: Option<(u64, f64)>,
}

impl WorkerState {
    pub fn handoff(&mut self, now: Option<u64>) {
        if let Some((start, rows)) = &mut self.left {
            if let Some(t) = now {
                *start = t
            } else {
                *rows = 0.
            }
        }
    }

    pub fn seat(&self) -> usize {
        self.worker.id()
    }
}

/// The scan may still be cancelled after the last take, while the host drains output.
/// Only the first terminal result survives the scheduler.
pub(crate) struct ScanState {
    totals: Vec<WorkerTotals>,
    files: u64,
    scan: Arc<WorkCursor>,
    root: ArcSwapOption<VortexResult<Arc<Scheduler>>>,
    records: Arc<Records>,
    bank: Arc<Memory>,
    link: Arc<Link>,
}

impl ScanState {
    pub fn next_read(&self, now: u64, object: Option<u32>) -> Option<Flight> {
        self.root
            .load()
            .as_deref()?
            .as_ref()
            .ok()?
            .next_read(now, object)
    }
    pub fn more_reads(&self) -> usize {
        self.root
            .load()
            .as_deref()
            .and_then(|r| r.as_ref().ok())
            .map_or(0, |d| d.io.ask.arm(|| d.more()))
    }
    pub fn cancel(&self, e: VortexError) {
        self.close(Some(e))
    }
    fn close(&self, error: Option<VortexError>) {
        self.root.rcu(|old| {
            let Some(Ok(d)) = old.as_deref() else {
                return old.clone();
            };
            if let Some(e) = &error {
                d.scan.fail(Failure::Format(e.clone()))
            }
            let cause = match d.scan.failure() {
                Some(Failure::Format(e)) => Some(e.clone()),
                Some(e) => Some(vortex_err!("cursor failed: {e:?}")),
                None => error.clone(),
            };
            cause.map(|e| Arc::new(Err(e)))
        });
    }
    pub fn stats(&self) -> Stats {
        let link = self.link.estimate();
        let active = self.root.load();
        let queued_bytes = active
            .as_deref()
            .and_then(|r| r.as_ref().ok())
            .map_or(0, |d| d.io.bytes.load(Acquire) as usize);
        let mut stats = self.records.snapshot();
        for worker in &self.totals {
            worker.collect(&mut stats);
        }
        stats.files_opened = stats.files_opened.min(self.files);
        Stats {
            files: self.files,
            read_ns: self.link.elapsed_ns(),
            link_bytes_per_s: link.bytes_per_s,
            link_latency_ns: link.latency_ns,
            queued_bytes,
            ready: self.scan.stock(),
            peak_bytes: self.bank.peak(),
            debt_bytes: self.bank.debt(),
            ..stats
        }
    }
    #[cfg(test)]
    pub fn drawn(&self) -> usize {
        self.root
            .load()
            .as_deref()
            .and_then(|r| r.as_ref().ok())
            .map_or(0, |d| d.io.memory.drawn())
    }
}
use crate::decode::scope;
use crate::kernel::group_by::AtomicGroupByCardinalityPolicy;
use crate::plan::Plan;
#[cfg(test)]
use crate::scan::Query;
use crate::scan::{Batch, Config, Progress, Stats};
use crossbeam_queue::SegQueue;
use scandal_core::work::{Await, Push};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};

mod io;
use crate::reads::{Driver, Reads};
pub(crate) type Flight = crate::reads::Flight<Scheduler>;
use io::Args;
use scandal_core::{Link, work::Memory};
use std::collections::BTreeMap;

pub(crate) type Op = ((usize, Goal), Ticket);
type WorkCursor = Cursor<Op, Seat, vortex_error::VortexError>;
type Delivery = (Batch, Vec<Backing>, f64);
type Tests = Vec<(ConditionId, RowSet, RowSet)>;

type Answers = (u64, Tests, Vec<Option<crate::condition::Search>>);
mod catalog;

use crate::execution::Question::Evidence as ProofRate;
use crate::ledger::{History, Kind, Ledger, Purchase};
use scandal_core::work::Input;
mod file;
pub(super) mod plan;
pub(super) mod records;
use file::File;
pub(super) use file::Strip;
pub(crate) use file::price::Price;
use records::Records;
pub(crate) use scope::Address;
pub(crate) type Scope = scope::Scope<Resume<Op>>;

pub(super) use crate::decode::backing::Backing;
use scandal_core::work::{Charge, Resume};
type Path = BTreeMap<u64, Arc<AtomicU64>>;

type Expose<'a> = dyn Fn(usize, Goal, usize, u64) + 'a;
type SendWork<'a> = Push<'a, Op>;
#[derive(Clone)]
enum Want {
    Page(usize, usize, bool),
    Evidence(usize, Goal, Args, Arc<Purchase>),
}
#[derive(Default)]
struct Fields {
    at: u64,
    wants: Vec<Want>,
    companions: Vec<(u64, io::Arg)>,
}

fn halfway(mean: u64, ns: u64) -> u64 {
    if mean == 0 { ns } else { mean.midpoint(ns) }
}

pub(crate) struct Scheduler {
    grouping: AtomicGroupByCardinalityPolicy,
    program: Program,
    top: Option<file::winners::Ranking>,
    scan: Arc<WorkCursor>,
    workers: usize,
    ordered: bool,
    // The Groups gate admits exactly one ordered reducer. Hand its state
    // to the next strip even when another worker takes the turn.
    serial: Option<Mutex<AccumulatorSet>>,
    prefix: bool,
    speculative: bool,
    projected_keys: Vec<usize>,
    records: Arc<Records>,
    groups: Vec<plan::Group>,
    active: Vec<ArcSwapOption<File>>,
    boundaries: Vec<AtomicUsize>,
    opening: Vec<OpeningSlot>,
    planning: AtomicUsize,
    front: SegQueue<(u64, Option<usize>, scandal_core::work::Resume)>,
    history: Mutex<Path>,
    // Before cutoff count installed strips and forecast missing layouts.
    layouts: AtomicUsize,
    ranked_prefix: AtomicUsize,
    open_spans: AtomicUsize,
    width: AtomicUsize,
    needed: AtomicU64,
    until: AtomicU64,
    tail: AtomicU64,
    has_catalog: bool,
    retry: SegQueue<Resume>,
    notify: Arc<dyn Fn() + Send + Sync>,
    /// What is wanted, how many reads the host says it can have under way, and those that are.
    io: Reads<Resume<Op>>,
    reads: usize,
    spent: [AtomicU64; 2],
    extent: AtomicU64,
    grown: Vec<[AtomicU64; 2]>,
    movement: AtomicU64,
    host: AtomicU64,
    output: SegQueue<Delivery>,
    sequence: AtomicU64,
    drain: AtomicUsize,
}
impl Program {
    pub(crate) fn drive(self, mut config: Config, ordered: bool) -> VortexResult<Arc<ScanState>> {
        let (bank, link) = config.resources();
        let mut program = self;
        let scope = Scope::execution(&mut config, &program.plan, link.clone());
        if let Some(top) = &program.query.top {
            for key in &top.request.keys {
                let Some(col) = program
                    .query
                    .columns
                    .iter()
                    .position(|f| f.matches(&key.expr))
                else {
                    break;
                };
                program.order.push(crate::execution::VisitKey {
                    col,
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                });
            }
        }
        if !program.plan.is_dense() {
            program.query.drop_deleted()?
        }
        program
            .query
            .unnest(program.limit != u64::MAX, &mut program.ctx.clone())?;

        let mut groups = program.enter(ordered, scope)?;
        let has_catalog = groups
            .iter()
            .any(|g| g.3.ancestors().any(|c| !c.is_empty()));
        let grown = program
            .query
            .columns
            .iter()
            .map(|_| Default::default())
            .collect();
        program.prepare_rates();
        let tests = &program.query.conditions;
        let projected_keys = (0..program.query.projected)
            .filter(|col| {
                program.query.top.is_none()
                    && tests
                        .iter()
                        .any(|c| c.is_advice() && c.input.columns.contains(col))
            })
            .collect();
        let prefix = program.limit != u64::MAX;
        let speculative = prefix || tests.iter().any(|c| c.is_advice());
        // A cutoff can strand the suffix by position alone. A streaming
        // scan limits exposure only after a tightening has wasted work.
        let width = AtomicUsize::new(if prefix || program.query.top.is_some() {
            config.workers
        } else {
            usize::MAX
        });

        let workers = config.workers;
        let notify = config.notify.clone();
        let shared = config.ring.is_none();
        let ring = config.ring.unwrap_or_else(|| Arc::new(move |_| notify()));
        let files = if program.plan.is_dense() {
            1
        } else {
            groups.len() as u64
        };
        let before = groups.len();
        groups.retain(|g| g.3.ancestors().all(|c| c.keep(&program, &g.1)));
        let excluded = (before - groups.len()) as u64;
        if !program.plan.is_dense() || before == 1 {
            Event::files_excluded.add(excluded);
        }
        // The partition covers only visits. Source coordinates stay in rows.
        let mut visits = 0;
        for (_, rows, at, ..) in &mut groups {
            *at = visits;
            visits += rows.end - rows.start;
        }
        let scan = Cursor::new(
            (0..workers)
                .map(|i| (None, Default::default(), vec![], i))
                .collect(),
            move |seat| ring(seat),
            ((0, Goal::Describe), None),
            0..1,
            visits,
        );
        let scan = Arc::new(if shared { scan.shared_bell() } else { scan });
        let records = Arc::new(Records::new(program.query.columns.len(), tests.len()));
        records.files.store(excluded, Relaxed);
        let (notify, reader) = (config.notify.clone(), config.reader.clone());
        let serial = if ordered
            && let Output::Aggregate { keys, requests } = program.query.output()
            && keys.is_empty()
        {
            Some(Mutex::new(AccumulatorSet::try_new(requests)?))
        } else {
            None
        };
        let scheduler = Arc::new_cyclic(|weak: &std::sync::Weak<Scheduler>| Scheduler {
            grouping: Default::default(),
            needed: AtomicU64::new(program.limit),
            until: AtomicU64::new(u64::MAX),
            active: groups.iter().map(|_| ArcSwapOption::empty()).collect(),
            opening: groups.iter().map(|_| Mutex::default()).collect(),
            boundaries: (0..=groups.len()).map(|_| AtomicUsize::new(0)).collect(),
            top: program
                .query
                .top
                .as_ref()
                .map(|_| file::winners::Ranking::new(groups.len(), workers)),
            program,
            ordered,
            serial,
            scan,
            workers,
            prefix,
            speculative,
            projected_keys,
            records: records.clone(),
            layouts: AtomicUsize::new(0),
            ranked_prefix: AtomicUsize::new(0),
            open_spans: AtomicUsize::new(0),
            groups,
            width,
            planning: Default::default(),
            front: Default::default(),
            history: Default::default(),
            tail: Default::default(),
            has_catalog,
            retry: Default::default(),
            io: Reads::new(
                bank.clone(),
                {
                    let weak = weak.clone();
                    Arc::new(move || {
                        if let Some(d) = weak.upgrade() {
                            d.retry()
                        }
                    })
                },
                link.clone(),
                reader,
                records.traffic.clone(),
            ),
            notify,
            reads: config.reads.max(1),
            extent: AtomicU64::default(),
            grown,
            spent: Default::default(),
            output: Default::default(),
            sequence: Default::default(),
            drain: Default::default(),
            movement: Default::default(),
            host: Default::default(),
        });
        Ok(Arc::new(ScanState {
            totals: (0..workers).map(|_| WorkerTotals::default()).collect(),
            files,
            scan: scheduler.scan.clone(),
            root: ArcSwapOption::new(Some(Arc::new(Ok(scheduler)))),
            bank,
            link,
            records,
        }))
    }
}

impl ScanState {
    pub fn driver(&self) -> Option<WorkerState> {
        Some(WorkerState {
            last: None,
            worker: self.scan.seat()?,
            left: None,
        })
    }

    pub fn step(&self, driver: &mut WorkerState, now: &dyn Fn() -> u64) -> VortexResult<Progress> {
        loop {
            let active = self.root.load();
            let scheduler = match active.as_deref() {
                None => return Ok(Progress::Done),
                Some(Err(e)) => return Err(e.clone()),
                Some(Ok(scheduler)) => scheduler,
            };
            match self.totals[driver.seat()].during(|| {
                let result = scheduler.poll(driver, now);
                if let Ok(Progress::Output(batch)) = &result {
                    Event::rows_delivered.add(batch.array.len() as u64);
                }
                result
            }) {
                Ok(Progress::Done) => self.close(None),
                Err(e) => self.cancel(e),
                step => return step,
            }
        }
    }
}

/// Every worker has left, or the scan has ended. Nothing that is still wanted is read.
impl Drop for Scheduler {
    fn drop(&mut self) {
        self.scan.cancel();
    }
}

impl Scheduler {
    fn proof_version(&self) -> u64 {
        self.program
            .query
            .conditions
            .iter()
            .map(|c| c.revision())
            .sum()
    }

    fn spans(&self, per_file: usize) -> usize {
        if self.until.load(Acquire) != u64::MAX {
            return self.ranked_prefix.load(Relaxed);
        }
        let unseen = self.groups.len() - self.layouts.load(Acquire);
        self.open_spans
            .load(Relaxed)
            .saturating_add(unseen.saturating_mul(per_file))
    }

    // Only the first delivery can extend the borrowing path. Count its
    // direct dependencies, never the independent suffix in later files.
    fn exposure(path: &Path, start: u64) -> (bool, usize) {
        let Some((_, first)) = path.first_key_value() else {
            return (true, 0);
        };
        let end = first.load(Acquire);
        (start < end, path.len() - path.range(..end).count())
    }
    fn heap(&self) -> bool {
        !self.program.order.is_empty() && !self.ordered && !self.prefix
    }
    fn admit(&self, start: u64, file: Option<usize>) -> bool {
        let path = self.history.lock();
        let (head, ahead) = Self::exposure(&path, start);
        let first = path.first_key_value().map(|(&at, _)| at);
        drop(path);
        let row_file = self.planning.load(Acquire);
        let lead = file.unwrap_or_default().saturating_sub(row_file);
        if start >= self.until.load(Acquire) || head && lead == 0 {
            return true;
        }
        // Until the first filter result, a deep queue separates every
        // test read from its neighbours. Give each worker a stretch, then
        // let the observed survival rate decide the next handoff.
        let tests = &self.program.query.conditions;
        if self.streaming()
            && ahead >= self.workers
            && !(self.io.link.flying() > 0 && self.need() > 0)
            && tests
                .iter()
                .skip(usize::from(self.program.query.deletes))
                .any(|c| !c.is_advice())
            && self.program.query.projected > 0
            && !self.first_trip(self.io.link.flying())
            && tests.iter().all(|t| {
                self.program.rates[&Work(Goal::Test(t.id()))]
                    .get(t.revision())
                    .trials
                    == 0
            })
        {
            return false;
        }
        // A refund can lift a read refusal while the head still owes memory.
        // Only grow its dependency chain until there is room for other work.
        if !self.io.memory.available_or_wait(&self.io.wake) {
            return false;
        }
        // Without catalog evidence a heap still needs the descriptions
        // after a bound arrives. They occupy reader capacity, no row bets.
        if lead > 0 && self.heap() && !self.has_catalog {
            return lead <= self.reads && !self.io.blocked.load(Acquire);
        }
        if self.prefix {
            let from = first.unwrap_or(self.groups[row_file].2);
            let book = &self.program.rates;
            let survive = self
                .program
                .query
                .conditions
                .iter()
                .map(|c| book[&Work(Goal::Test(c.id()))].get(c.revision()).filter())
                .filter(|(_, _, seen)| !self.program.query.deletes || seen.is_some())
                .map(|(_, cut, _)| 1. - cut)
                .product::<f64>();
            if start.saturating_sub(from) as f64 * survive >= self.needed.load(Acquire) as f64 {
                return false;
            }
        }
        let mut width = self.width.load(Acquire);
        if self.streaming() && self.speculative {
            // A stretch may supply an entire worker refill. Learn the
            // first delivery or page rejection before repeating that bet.
            if file.is_none()
                && self.sequence.load(Relaxed) == 0
                && first.is_some_and(|from| {
                    start.saturating_sub(from)
                        >= self.program.batch.saturating_mul(self.workers as u64)
                })
                && !self.program.query.is_aggregate()
                && tests.iter().all(|t| {
                    self.program.rates[&Work(Goal::Test(t.id()))]
                        .get(t.revision())
                        .observed()
                        .1
                        == 0.
                })
            {
                return false;
            }
            // Beyond the workers, cover one measured service interval.
            width = width.min(self.workers.saturating_add(self.io.link.parallel()));
        }
        // File descriptions supply reads too. A worker can cover the
        // measured wait with independent files before their rows run.
        (lead < self.workers || lead < self.need())
            && ahead.saturating_add(lead) < width
            && !self.io.blocked.load(Acquire)
    }
    // Worker ns per completed turn and per landed read.
    fn cover(&self) -> (u64, u64) {
        let [spent, units] = self.spent.each_ref().map(|n| n.load(Relaxed));
        let unit = spent.checked_div(units).unwrap_or(0);
        let read = spent.checked_div(self.io.landed.load(Relaxed)).unwrap_or(0);
        (unit, read)
    }

    fn streaming(&self) -> bool {
        !self.prefix && self.top.is_none()
    }

    fn first_trip(&self, flying: usize) -> bool {
        // Before the first landing there is no CPU sample per read.
        // An idle worker can still fill the exposed trip with independent
        // work. Recheck queued and in-flight bytes after each turn.
        flying > 0
            && self.streaming()
            && self.io.landed.load(Relaxed) == 0
            && self.scan.stock() < self.workers
            && self.io.outstanding() < self.io.link.estimate().round_trip_bytes()
    }

    fn need(&self) -> usize {
        let flying = self.io.link.flying();
        if self.first_trip(flying) {
            return self.reads.saturating_sub(flying);
        }
        self.refill(true)
    }

    // Bound physical pulls by both transfer and CPU. A stretch is
    // not a read. When publishing neighbours together, form the CPU
    // refill before applying the link limit to the resulting extents.
    fn refill(&self, physical: bool) -> usize {
        // Mean issue-to-landing time of completed reads.
        let wait = self.io.link.mean_ns();
        let (unit, read) = self.cover();
        let ready = self.scan.stock();
        let deficit = self.workers.saturating_sub(ready);
        // Reserve one turn per worker. Only surplus work covers the wait.
        let reserve = ready.saturating_sub(self.workers) as u64;
        let uncovered = wait
            .saturating_mul(self.workers as u64)
            .saturating_sub(reserve.saturating_mul(unit));
        let extra = if read == 0 {
            0
        } else if !physical {
            uncovered.div_ceil(read) as usize
        } else {
            // During the uncovered wait a read needs both reader
            // bandwidth and a share of the workers. The slower limits
            // the refill, even when almost no CPU work has landed yet.
            let link = self.io.link.capacity();
            let transfer = link.cost_ns(self.io.link.mean_bytes(), 0., 0, 0.);
            let interval = read.max((transfer * self.workers as f64) as u64);
            // Replace useful completions and probe one additional pull per
            // completion. Queued requests earn no further expansion.
            let parallel = self.io.link.parallel();
            (uncovered.div_ceil(interval) as usize).min(parallel.saturating_add(parallel))
        };
        deficit
            .saturating_add(extra)
            .min(self.reads)
            .saturating_sub(self.io.link.flying())
    }

    // A reader gets first refusal on its next pull. For other seats,
    // defer a switch while downstream work covers moving and landing a
    // read. Queued wants count towards coverage only for the frontier.
    // An empty take always retries without the preference.
    fn stay(&self, last: Option<Role>, next: Role) -> bool {
        let Some(last) = last else { return false };
        if last == next || self.workers == 1 {
            return false;
        }
        let stock = self.scan.stock();
        let moving = self.movement.load(Relaxed);
        let (turn, read) = self.cover();
        let queued = self.io.count.load(Acquire);
        let draining = |n: usize, cost: u64| cost.saturating_mul(n as u64) / self.workers as u64;
        let output = draining(self.output.len(), self.host.load(Relaxed));
        let ready = draining(stock, turn).saturating_add(output);
        let flights = draining(self.io.link.flying(), read);
        let delay = self.io.link.mean_ns().saturating_add(moving);
        match last {
            Role::Cpu if stock != 0 => {
                let incoming = flights.saturating_add(draining(queued, read));
                ready.saturating_add(incoming) >= delay
            }
            Role::Frontier => {
                !self.front.is_empty()
                    && queued < self.need()
                    && ready.saturating_add(flights) >= delay
            }
            _ => false,
        }
    }

    // Refill together when demand exceeds queued spans. A bound can stop the next stretch.
    fn schedule(&self, idle: bool, last: Option<Role>) -> bool {
        let wants = self.io.count.load(Acquire);
        if wants > 0 {
            self.changed()
        }
        if self.front.is_empty() {
            return false;
        }
        // Early projection reads can fill the queue without supplying a
        // single ranking turn. They may even need the next turn to make
        // progress when the bank is full.
        let rank_starved = idle && self.top.is_some() && self.history.lock().is_empty();
        if !rank_starved
            && !self.io.blocked.load(Acquire)
            // A queued hint cannot borrow. With no credit, expose the
            // decisions that can turn it into a dependency of the head.
            && (!idle || self.io.link.flying() > 0
                || (wants > 0 && self.io.memory.available() > 0 && self.io.has_subscriber()))
        {
            if !idle && self.stay(last, Role::Frontier) {
                return false;
            }
            if self.need() <= wants {
                return false;
            }
        }
        for _ in 0..self.front.len() {
            let Some((start, file, gate)) = self.front.pop() else {
                break;
            };
            if self.admit(start, file) {
                gate.landed();
                return true;
            }
            self.front.push((start, file, gate));
            // Retirement may have found the queue empty while this gate
            // was in our hands. Publish before checking admission again.
            if self.admit(start, file) {
                self.scan.nudge()
            }
        }
        false
    }
    /// Cut at the parent whose exclusive output end first reaches the limit.
    fn rank(&self, rows: &mut RowSet, ends: Option<&[u64]>) -> bool {
        if !self.prefix {
            return false;
        }
        let left = self.needed.load(Acquire);
        let n = ends
            .map_or(rows.len(), |p| p.last().copied().unwrap_or(0))
            .min(left);
        let last = if n == 0 {
            0
        } else {
            ends.map_or(n, |p| p.partition_point(|&end| end < n) as u64 + 1)
        };
        *rows = rows.delivery_prefix(last, false);
        self.needed.store(left - n, Release);
        if left == n {
            self.tail.store(n, Release);
        }
        left == n
    }
    fn ordered_projection(&self) -> bool {
        self.ordered && matches!(self.program.query.output(), Output::Project(_))
    }

    fn enqueue(&self, inputs: f64, mut batch: Batch, credit: Vec<Backing>) {
        batch.sequence = self.sequence.fetch_add(1, Relaxed);
        self.output.push((batch, credit, inputs));
        // The producer can leave after this turn. A parked peer must be
        // able to take the batch and return its memory grant.
        self.scan.nudge()
    }
    fn resize_window(&self, lost: bool) {
        if !self.speculative {
            return;
        }
        // On a loss halve the exposure actually reached. The allowance
        // can be much larger when the link or memory limits the flight.
        let exposed = (lost && self.streaming()).then(|| self.history.lock().len() + 1);
        let _ = self.width.try_update(AcqRel, Acquire, |w| {
            Some(if lost {
                (w.min(exposed.unwrap_or(w)) / 2).max(self.workers)
            } else {
                w.saturating_mul(2)
            })
        });
    }
    fn advance(&self, k: usize, expose: &Expose<'_>) {
        if k >= self.groups.len() {
            return;
        }
        self.planning.store(k, Release);
        self.promoted();
        self.begin_file(k, expose)
    }
    fn begin_file(&self, k: usize, expose: &Expose<'_>) {
        if k == 0 || self.boundaries[k].fetch_or(4, AcqRel) & 4 != 0 {
            let (g, i) = self.first(k);
            expose(g, Goal::Visible, i, self.groups[k].2);
        }
    }
    fn poll(&self, driver: &mut WorkerState, now: &dyn Fn() -> u64) -> VortexResult<Progress> {
        let WorkerState { worker, left, last } = driver;
        // The caller tells a failure from the end.
        if self.scan.failure().is_some() {
            return Ok(Progress::Done);
        }
        if let Some((t, rows)) = left.take() {
            let ns = now().saturating_sub(t);
            self.host
                .store(halfway(self.host.load(Relaxed), ns), Relaxed);
            if self.top.is_none() && !self.prefix {
                self.program.rates[&Work(Goal::Host)].returned(rows, ns);
            }
        }
        if let Some((out, _, inputs)) = self.output.pop() {
            *left = Some((now(), inputs));
            return Ok(Progress::Output(out));
        }
        if self.schedule(!self.scan.available(), *last) {
            *last = Some(Role::Frontier);
            return Ok(Progress::Continue);
        }
        let polled = now();
        let result = worker.run_io(|&((g, goal), ref ticket), range, seat, push, after| {
            *last = Some(
                if matches!(goal, Goal::Visible | Goal::Entries | Goal::Describe) {
                    Role::Frontier
                } else {
                    Role::Cpu
                },
            );
            let begin = now();
            self.movement.store(
                halfway(self.movement.load(Relaxed), begin.saturating_sub(polled)),
                Relaxed,
            );
            let Some(&(_, _, base, _)) = self.groups.get(g) else {
                return Ok(());
            };
            if self.program.plan.rows() == 0 || base >= self.until.load(Acquire) {
                return Ok(());
            }
            let expose = |g, op, i, start| {
                let gate = after.delay(((g, op), None), i);
                self.front
                    .push((start, (op == Goal::Describe).then_some(g), gate));
                self.scan.nudge();
            };
            if matches!(goal, Goal::Describe) {
                self.describe(g, &expose, after, || now().saturating_sub(begin))?;
            } else if let Some(file) = self.active[g].load_full() {
                let mut fields = Fields {
                    at: begin,
                    ..Default::default()
                };
                file.run(
                    self,
                    (goal, ticket),
                    range,
                    after,
                    push,
                    &expose,
                    &mut fields,
                    seat,
                    now,
                )?;
                if !fields.wants.is_empty() || !fields.companions.is_empty() {
                    self.offer(file.offer(self, fields, after))
                }
            }
            // The reads include file descriptions, so their work
            // must contribute to CPU per landing too.
            let took = now().saturating_sub(begin);
            if !matches!(goal, Goal::Visible | Goal::Entries) {
                self.spent[0].fetch_add(took, Relaxed);
                self.spent[1].fetch_add(1, Relaxed);
            }
            Ok(())
        });
        if self.scan.failure().is_some() {
            return Ok(Progress::Done);
        }
        match result {
            // A producer may have nudged us between the first output
            // check and arming the bell. Recheck both queues after arming.
            Poll::Pending if !self.output.is_empty() => Ok(Progress::Continue),
            Poll::Pending if self.schedule(true, None) => {
                *last = Some(Role::Frontier);
                Ok(Progress::Continue)
            }
            Poll::Pending => {
                if let Some(top) = &self.top {
                    top.overlap(self)?
                }
                Ok(Progress::Idle)
            }
            Poll::Ready(Err(_)) => Ok(Progress::Done),
            Poll::Ready(Ok(true)) => {
                // A turn may retire a strip, promote a dependency, advance
                // planning, change the window or withdraw queued reads.
                self.settled();
                Ok(Progress::Continue)
            }
            Poll::Ready(Ok(false)) => self.finish(),
        }
    }
    fn finish(&self) -> VortexResult<Progress> {
        if !self.output.is_empty() {
            return Ok(Progress::Continue);
        }
        let Output::Aggregate { keys, requests } = self.program.query.output() else {
            return Ok(Progress::Done);
        };
        if !keys.is_empty() {
            return Ok(Progress::Done);
        }
        loop {
            let i = self.drain.fetch_add(1, Relaxed);
            if i >= self.workers {
                if i == self.workers && self.sequence.load(Relaxed) == 0 {
                    let array = if let Some(serial) = &self.serial {
                        serial
                            .lock()
                            .flush_partials(group_by_field_names(0, requests.len()))?
                    } else {
                        self.program.query.empty_group()?.unwrap()
                    };
                    return Ok(Progress::Output(Batch::new(0, RowSet::empty(), array)));
                }
                return Ok(Progress::Done);
            }
            if let Some((sequence, mut acc)) = self.scan.drain(i).0 {
                let array = acc.flush_partials(group_by_field_names(0, requests.len()))?;
                return Ok(Progress::Output(Batch {
                    sequence,
                    ..Batch::new(0, RowSet::empty(), array)
                }));
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
