//! Worker state and deterministic delivery of real waiter callbacks. A park
//! owns its registration. Neither an epoch lookup nor the next turn polls it.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Wake;

use scandal::Waiter;
use scandal::host::ReadCompletion;
use scandal::operator::scan::{ComputeResult, ComputeWork, Scan, ScanLease, ScanWorker};
use scandal::sync::WaitRegistration;
use serde::{Deserialize, Serialize};
use vortex_array::ExecutionCtx;

mod checks;
#[cfg(all(feature = "merge", feature = "probe"))]
mod operator;
mod reduction;
mod step;

use reduction::Reduction;

use super::layout::{self, Engine};
use super::operation::SplitOutput;
use super::{Case, Check, Contract, Finding, Kind, Output};

/// What the host saw of one scan's failure: whether a worker reported an
/// error, and whether a read fault or an accountant refusal can explain it.
#[derive(Default)]
struct Failure {
    reported: Option<String>,
    faulted: bool,
    refusals: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Poll(usize),
    Register(usize, usize),
    Deliver(usize, usize),
    Issue(usize),
    Complete(usize),
    Tighten(u32),
    /// Complete an issued read with an I/O error.
    Fail(usize),
    Execute(usize),
    Return(usize),
    Retire(usize),
    Join(usize),
    Cancel,
}

/// `Input`: a probe took its next key wave. `Copied`: a merge passed rows
/// through. `Error`: the worker reported an error and the host dropped it.
/// `Withheld`: the scheduler held back queued reads, for memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Observed {
    Batch(usize),
    Compute { ticket: usize, row: Option<u64> },
    Yield,
    Blocked(usize),
    Done,
    Parked,
    AlreadyAwake,
    Suppressed,
    Read { offset: usize, bytes: usize },
    Cancelled { woken: usize },
    Late,
    Input,
    Copied(usize),
    Error,
    Withheld,
    Ok,
}

#[derive(Default)]
struct Bell(AtomicBool);
impl Wake for Bell {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

enum State {
    Ready,
    Register(usize, Waiter),
    Sleeping {
        park: usize,
        bell: Arc<Bell>,
        _guard: WaitRegistration,
    },
}
#[allow(clippy::large_enum_variant, reason = "one per actor")]
enum Worker {
    Scan(ScanWorker),
    #[cfg(all(feature = "merge", feature = "probe"))]
    Op(Box<dyn operator::Operated>),
}
struct Actor {
    state: State,
    worker: Worker,
}
struct Read {
    offset: usize,
    bytes: usize,
    ack: ReadCompletion,
    fails: bool,
}

enum Task {
    Issued(ComputeWork),
    Executed(ComputeResult),
}

/// The scan of the current split. Splits run one after another.
struct Current {
    /// `None` while a probe or merge runs instead.
    scan: Option<(Arc<Scan>, ScanLease)>,
    range: std::ops::Range<u64>,
    estimate: u64,
}

pub(super) struct Host<'a> {
    current: Option<Current>,
    splits: Vec<SplitOutput>,
    accumulators: Reduction,
    /// Lazy nodes and zones the engine answered from metadata, for coverage.
    pub metadata: (u64, u64),
    tasks: BTreeMap<usize, (usize, Task)>,
    next_ticket: usize,
    case: &'a Case,
    actors: BTreeMap<usize, Actor>,
    reads: BTreeMap<usize, Read>,
    held: Option<ReadCompletion>,
    tightened: bool,
    engine: Engine,
    ctx: ExecutionCtx,
    output: Vec<Output>,
    next_park: usize,
    next_read: usize,
    retired: bool,
    replacing: bool,
    cancelled: bool,
    suppressed: bool,
    failure: Failure,
    /// Like a host I/O pump, retry a withheld issue once the driver is woken.
    withheld: Option<(Arc<Bell>, WaitRegistration)>,
    /// The case runs again on the same engine after its first pass.
    pass: usize,
    /// Found bits of each answered random-probe request.
    #[cfg_attr(not(all(feature = "merge", feature = "probe")), allow(dead_code))]
    found: Vec<bool>,
}

impl<'a> Host<'a> {
    pub fn new(case: &'a Case) -> Check<Self> {
        let engine = layout::build(case)?;
        if engine.storage.len() > 65536 {
            return Err(Finding::new(
                Kind::InvalidCase,
                "virtual object exceeds byte cap",
            ));
        }
        let ctx = ExecutionCtx::new(scandal::compile::EvidenceEvaluator::default_session().clone());
        let mut host = Self {
            current: None,
            splits: vec![],
            accumulators: Reduction::new(case, &engine.aggregates)?,
            metadata: (0, 0),
            case,
            actors: BTreeMap::new(),
            reads: BTreeMap::new(),
            held: None,
            tightened: false,
            tasks: BTreeMap::new(),
            next_ticket: 0,
            engine,
            ctx,
            output: vec![],
            next_park: 0,
            next_read: 0,
            retired: false,
            replacing: false,
            cancelled: false,
            suppressed: false,
            failure: Failure::default(),
            withheld: None,
            pass: 0,
            found: vec![],
        };
        host.begin()?;
        Ok(host)
    }

    fn scan(&self) -> &Arc<Scan> {
        let current = self.current.as_ref().expect("a scan is running");
        &current.scan.as_ref().expect("not an operator").0
    }

    /// Start the next split's scan, if any, with a fresh set of workers.
    fn begin(&mut self) -> Check<()> {
        let Some((range, estimate, plan)) = self.engine.pending.pop_front() else {
            return Ok(());
        };
        self.retired = false;
        self.failure = Failure {
            refusals: self.engine.refusals(),
            ..Failure::default()
        };
        #[cfg(all(feature = "merge", feature = "probe"))]
        if let Some(op) = &self.case.operator {
            let runs = self.engine.runs.clone();
            let worker = operator::open(self.case, op, runs, Arc::clone(&self.engine.io))?;
            let (worker, state) = (Worker::Op(worker), State::Ready);
            self.actors = [(0, Actor { worker, state })].into();
            self.found.clear();
            self.current = Some(Current {
                scan: None,
                range,
                estimate,
            });
            return Ok(());
        }
        let scan = Arc::new(self.engine.start(plan, range.start)?);
        self.ctx = ExecutionCtx::new(scan.session().clone());
        self.actors = (0..self.case.workers)
            .map(|id| {
                let worker = Worker::Scan(scan.worker());
                let state = State::Ready;
                (id, Actor { worker, state })
            })
            .collect();
        self.current = Some(Current {
            scan: Some((Arc::clone(&scan), scan.acquire_lease())),
            range,
            estimate,
        });
        Ok(())
    }

    /// Cancelled, or a worker reported an error. Either way the scan must
    /// wake and finish every worker without further storage progress.
    fn stopped(&self) -> bool {
        self.cancelled || self.failure.reported.is_some()
    }

    fn quiescent(&self) -> bool {
        self.actors.is_empty() && !self.replacing && self.reads.is_empty() && self.tasks.is_empty()
    }

    pub fn finished(&self) -> bool {
        self.quiescent() && self.engine.pending.is_empty()
    }

    /// Advance, then move to the next split once this one has drained. A
    /// failed split ends the pass. A reused case then runs every split again.
    pub fn apply(&mut self, action: Action, published: &mut Vec<Output>) -> Check<Observed> {
        // Capture the transition before end() moves these rows into a split.
        let prior = self.output.len();
        let observed = self.step(action);
        published.extend_from_slice(&self.output[prior..]);
        let observed = observed?;
        if self.quiescent() && self.current.is_some() {
            if self.failure.reported.is_some() {
                self.engine.pending.clear();
            }
            let again = self.engine.pending.is_empty()
                && self.pass == 0
                && self.case.reuse
                && self.case.contract == Contract::Success;
            if again || !self.engine.pending.is_empty() {
                self.end()?;
            }
            if again {
                self.check()?;
                self.pass = 1;
                self.splits.clear();
                self.accumulators = Reduction::new(self.case, &self.engine.aggregates)?;
                self.engine.pending = self.engine.scans.clone();
            }
            self.begin()?;
        }
        Ok(observed)
    }

    pub fn take_probes(&self) -> Vec<super::evidence::Probe> {
        self.engine.evidence.drain()
    }

    pub fn enabled(&self) -> Vec<Action> {
        // Change the generation with a physical read suspended, before
        // any completion can publish rows under the previous predicate.
        if !self.tightened
            && !self.reads.is_empty()
            && let Some(floor) = self.case.schedule.tighten
        {
            return vec![Action::Tighten(floor)];
        }
        let mut events = Vec::new();
        if self.replacing {
            events.push(Action::Join(self.case.workers));
        }
        for (&id, actor) in &self.actors {
            match &actor.state {
                State::Ready => events.push(Action::Poll(id)),
                State::Register(p, _) => events.push(Action::Register(id, *p)),
                State::Sleeping { park, bell, .. } if bell.0.load(Ordering::Acquire) => {
                    events.push(Action::Deliver(id, *park))
                }
                State::Sleeping { .. } => {}
            }
        }
        if !self.stopped()
            && (self.withheld.as_ref()).is_none_or(|(bell, _)| bell.0.load(Ordering::Acquire))
            && self.engine.io.has_formable_io()
            && self.reads.len() < self.case.reads
        {
            events.push(Action::Issue(self.next_read));
        }
        if !self.reads.is_empty() && !self.stopped() {
            if self.case.contract == Contract::CancelAfterIssue {
                events.push(Action::Cancel);
                return events;
            }
            if self.case.schedule.handoff && !self.retired {
                for (&id, actor) in &self.actors {
                    if !self.tasks.values().any(|(issuer, _)| *issuer == id)
                        && matches!(actor.state, State::Sleeping { .. } | State::Register(..))
                    {
                        events.push(Action::Retire(id));
                    }
                }
            }
        }
        // A late read must not rescue a missed cancellation wake.
        if self.stopped() && !self.actors.is_empty() {
            return events;
        }
        events.extend(self.tasks.iter().map(|(&ticket, (_, task))| match task {
            Task::Issued(_) => Action::Execute(ticket),
            Task::Executed(_) => Action::Return(ticket),
        }));
        events.extend(self.reads.iter().map(|(&id, read)| match read.fails {
            true => Action::Fail(id),
            false => Action::Complete(id),
        }));
        events
    }
}
