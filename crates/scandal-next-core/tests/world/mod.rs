//! A scripted world around one owner and its bank, for tests.
//!
//! Jobs follow scripts ([`Job`], [`Act`]), values and errors are numbers, reads arrive in the order
//! the test chooses, the bank has a set budget, and the host's bounds tighten when the test says so.
//! [`World::apply`] performs one event the way a shell would (transition, then wakes and drops outside
//! it) and then checks every rule of the core. [`every_order`] runs a small scan in all orders.
#![allow(dead_code, unused_imports, clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::cast_possible_truncation)]

mod orders;
mod pair;
pub use pair::Pair;
mod script;

use std::cell::Cell;
use std::rc::Rc;

pub use orders::{Orders, every_order};
pub use scandal_next_core::*;
pub use script::{Act, Charge, Fail, Had, Job, Val, What, bytes, locked, value};

/// How a scan ended, with the error as its number.
pub type Ended = Result<(), Stop<u32>>;

/// What a worker is doing.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Doing {
    /// It may step.
    Free,
    /// It holds a packet that it has not run.
    Holding(Vec<Task<Job, Val, Fail>>),
    /// It was told `Idle`, or `NeedMemory` with so many bytes, and steps again only when woken.
    Asleep(Option<usize>),
    /// It was told the end.
    Done(Ended),
}

/// One thing that can happen.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Event {
    /// A free worker steps.
    Step(usize),
    /// A worker steps on debt, possibly after a memory refusal.
    Head(usize),
    /// A worker runs the packet it holds, and reports it and steps in one lock section, under the
    /// bounds it had when it took the packet.
    Work(usize),
    /// The read at this place of [`World::air`] comes back.
    Arrive(usize),
    /// The host tightens its bounds.
    Tighten,
    /// The host ends the scan.
    Cancel,
}

/// What an event showed its worker.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Saw {
    /// The tags of the jobs in the packet.
    Packet(Vec<u32>),
    Reads(Vec<Span>),
    Output(Delivered),
    Idle,
    NeedMemory(usize),
    Done(Ended),
    /// The event was not a step.
    Nothing,
}

/// Rows that were handed out.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Delivered {
    pub tag: u32,
    pub at: u64,
    pub rows: u64,
    pub sequence: u64,
}

/// The scripted world.
pub struct World {
    pub config: Config,
    pub bank: Bank,
    pub scan: ScanId,
    pub owner: Owner<Job, Val, Fail>,
    /// The workers, and the bounds each had compiled at its last step.
    pub workers: Vec<(Doing, u64)>,
    /// How many reads a worker takes in a step.
    pub reads: usize,
    /// Reads that were issued and have not come back, oldest first.
    pub air: Vec<Issue>,
    /// A read that touches one of these spans fails with the code.
    pub bad: Vec<(Span, u32)>,
    /// The version of the host's bounds.
    pub bounds: u64,
    /// How often [`every_order`] may still tighten, cancel, and whether sleepers for memory may step on debt.
    pub tightenings: u32,
    pub cancels: u32,
    pub debts: bool,
    pub delivered: Vec<Delivered>,
    /// Every run of a job: its tag and what it had at each place of its wants.
    pub seen: Vec<(u32, Vec<Had>)>,
    /// The first failure that some job could not do without when it happened.
    pub needed: Option<u32>,
    pub trace: Vec<Event>,
    /// Every span ever issued, and the bounds of the caller that issued it.
    pub issued: Vec<Span>,
    /// For differential scans which check physical coverage themselves. Record the
    /// event number of each issue so the judge can compare it with row closure.
    /// Other scripts check for a duplicate immediately, including while in flight.
    pub issue_events: Option<Vec<usize>>,
    pub at_issue: Vec<u64>,
    pub run_versions: Vec<u64>,
    pub successful: Vec<Span>,
    pub first_end: Option<Ended>,
    /// The tag and id of every task that a worker took.
    pub ids: Vec<(u32, JobId)>,
    till: Rc<Cell<usize>>,
    alive: usize,
    // Two scans use disjoint ranges of Who and pay into the same bank.
    base: u64,
    external: usize,
    peer_flights: usize,
    foreign: Vec<Who>,
}

impl World {
    /// A scan of these first jobs on a bank with so much memory and so many slots.
    pub fn new(config: Config, memory: usize, slots: usize, workers: usize, root: Vec<Job>) -> World {
        let mut bank = Bank::new(memory, slots);
        let scan = bank.open();
        let owner = locked(|| Owner::new(config, root.into_iter().map(Job::into_new).collect()));
        let world = World {
            config,
            bank,
            scan,
            owner,
            workers: vec![(Doing::Free, 0); workers],
            reads: 4,
            air: Vec::new(),
            bad: Vec::new(),
            bounds: 0,
            tightenings: 0,
            cancels: 0,
            debts: false,
            delivered: Vec::new(),
            seen: Vec::new(),
            needed: None,
            trace: Vec::new(),
            issued: Vec::new(),
            issue_events: None,
            at_issue: Vec::new(),
            run_versions: Vec::new(),
            successful: Vec::new(),
            first_end: None,
            ids: Vec::new(),
            till: Rc::new(Cell::new(0)),
            alive: 0,
            base: 0,
            external: 0,
            peer_flights: 0,
            foreign: vec![],
        };
        world.check();
        world
    }

    /// Reads that touch `span` fail with `code`.
    pub fn fail(&mut self, span: Span, code: u32) -> &mut Self {
        self.bad.push((span, code));
        self
    }

    /// What can happen now. Nothing when every worker was told the end and no read is in the air.
    pub fn events(&self) -> Vec<Event> {
        let mut events = Vec::new();
        for (index, (doing, _)) in self.workers.iter().enumerate() {
            match doing {
                Doing::Holding(_) => events.push(Event::Work(index)),
                Doing::Free => events.push(Event::Step(index)),
                Doing::Asleep(Some(_)) if self.debts => events.push(Event::Head(index)),
                Doing::Asleep(_) | Doing::Done(_) => {}
            }
        }
        events.extend((0..self.air.len()).map(Event::Arrive));
        if self.owner.ended().is_none() {
            events.extend((self.tightenings > 0).then_some(Event::Tighten));
            events.extend((self.cancels > 0).then_some(Event::Cancel));
        }
        events
    }

    /// One worker steps.
    pub fn step(&mut self, worker: usize) -> Saw {
        self.apply(Event::Step(worker))
    }

    /// One worker runs its packet, reports it and steps, all under the bounds it had before.
    pub fn work(&mut self, worker: usize) -> Saw {
        self.apply(Event::Work(worker))
    }

    /// The job with this tag, once a worker has held it.
    pub fn id(&self, tag: u32) -> Option<JobId> {
        self.ids.iter().rev().find(|(known, _)| *known == tag).map(|(_, id)| *id)
    }

    /// The read of exactly this span comes back.
    pub fn arrive(&mut self, span: Span) {
        let at = self.air.iter().position(|issue| issue.span == span);
        self.apply(Event::Arrive(at.unwrap_or_else(|| panic!("no read of {span:?} in the air: {:?}", self.air))));
    }

    /// The host tightens its bounds.
    pub fn tighten(&mut self) {
        self.tightenings += 1;
        self.apply(Event::Tighten);
    }

    /// The host ends the scan.
    pub fn cancel(&mut self) {
        self.cancels += 1;
        self.apply(Event::Cancel);
    }

    /// Lets things happen until nothing can: packets first, then steps, then the oldest read.
    /// Never tightens or cancels. Panics if the scan is stuck.
    pub fn run(&mut self) -> &mut Self {
        while let Some(event) =
            self.events().into_iter().find(|event| !matches!(event, Event::Tighten | Event::Cancel | Event::Head(_)))
        {
            self.apply(event);
        }
        let _ = self.ended();
        self
    }

    /// How the scan ended. Panics unless every worker was told the same end.
    pub fn ended(&self) -> Ended {
        let mut ends = self.workers.iter().map(|(doing, _)| match doing {
            Doing::Done(end) => end.clone(),
            other => panic!("a worker is {other:?} and nothing can happen\n{}", self.story()),
        });
        let first = ends.next().expect("a world has workers");
        assert!(ends.all(|end| end == first), "workers were told different ends\n{}", self.story());
        first
    }

    /// The rows handed out, as (tag, rows), in order of delivery.
    pub fn rows(&self) -> Vec<(u32, u64)> {
        self.delivered.iter().map(|delivered| (delivered.tag, delivered.rows)).collect()
    }

    /// Performs one event and checks every rule.
    pub fn apply(&mut self, event: Event) -> Saw {
        self.trace.push(event);
        let mut fx = Effects::new();
        let saw = match event {
            Event::Step(worker) => {
                self.workers[worker].1 = self.bounds;
                self.stepped(worker, false, &mut fx)
            }
            Event::Head(worker) => self.stepped(worker, true, &mut fx),
            Event::Work(worker) => {
                self.worked(worker, &mut fx);
                self.stepped(worker, false, &mut fx)
            }
            Event::Arrive(at) => self.arrived(at, &mut fx),
            Event::Tighten => {
                self.tightenings -= 1;
                self.bounds += 1;
                Saw::Nothing
            }
            Event::Cancel => {
                self.cancels -= 1;
                let (owner, bank, scan) = (&mut self.owner, &mut self.bank, self.scan);
                locked(|| owner.end(&mut bank.account(scan), Stop::Cancelled, &mut fx));
                Saw::Nothing
            }
        };
        if self.first_end.is_some() {
            let local = self.base..self.base + self.workers.len() as u64;
            assert!(!fx.wake.iter().any(|who| local.contains(&who.0)), "local wake after end");
        }
        self.after(fx);
        if let Some(end) = self.owner.ended().map(number) {
            self.first_end.get_or_insert(end);
        }
        assert_eq!(self.first_end, self.owner.ended().map(number), "terminal result changed");
        self.check();
        saw
    }

    fn stepped(&mut self, worker: usize, debt: bool, fx: &mut Effects<Job, Val, Fail>) -> Saw {
        assert!(matches!(self.workers[worker].0, Doing::Free | Doing::Asleep(Some(_))), "worker {worker} cannot step");
        let caller = Caller { who: Who(self.base + worker as u64), reads: self.reads, advice: self.workers[worker].1, debt };
        let (owner, bank, scan) = (&mut self.owner, &mut self.bank, self.scan);
        let woken = fx.wake.len();
        let next = locked(|| owner.step(&mut bank.account(scan), caller, fx));
        if let Next::Idle | Next::NeedMemory(_) = next {
            assert_eq!(fx.wake.len(), woken, "a step that took nothing woke {:?}\n{}", &fx.wake[woken..], self.story());
        }
        let (doing, saw) = match next {
            Next::Packet(tasks) => {
                self.ids.extend(tasks.iter().map(|task| (task.job.tag, task.id)));
                let saw = Saw::Packet(tasks.iter().map(|task| task.job.tag).collect());
                (Doing::Holding(tasks), saw)
            }
            Next::Reads(issues) => {
                assert!(!issues.is_empty() && issues.len() <= self.reads);
                assert!(self.first_end.is_none());
                for (i, issue) in issues.iter().enumerate() {
                    let s = issue.span;
                    assert!(!s.is_empty());
                    assert_eq!(issue.drawn as u64, s.len());
                    if let Some(events) = &mut self.issue_events {
                        events.push(self.trace.len());
                    } else {
                        let pending = self.air.iter().chain(&issues[..i]).map(|r| r.span);
                        for old in pending.chain(self.successful.iter().copied()) {
                            assert!(old.object != s.object || old.end <= s.start || old.start >= s.end,
                                "second read {s:?} overlaps {old:?}\n{}", self.story());
                        }
                    }
                    self.issued.push(s);
                    self.at_issue.push(caller.advice);
                }
                for issue in &issues {
                    assert!(self.owner.wanted(issue.flight), "{issue:?} was issued and no filed job wants it");
                }
                let saw = Saw::Reads(issues.iter().map(|issue| issue.span).collect());
                self.air.extend(issues);
                (Doing::Free, saw)
            }
            Next::Output(output) => {
                assert!(self.first_end.is_none());
                assert_eq!(output.sequence, self.delivered.len() as u64);
                let What::Rows(tag) = output.value.what else { panic!("{:?} was handed out as rows", output.value) };
                let delivered = Delivered { tag, at: output.at, rows: output.rows, sequence: output.sequence };
                self.delivered.push(delivered);
                (Doing::Free, Saw::Output(delivered))
            }
            Next::Idle => (Doing::Asleep(None), Saw::Idle),
            Next::NeedMemory(bytes) => (Doing::Asleep(Some(bytes)), Saw::NeedMemory(bytes)),
            Next::Done(end) => {
                let end = number(&end);
                (Doing::Done(end.clone()), Saw::Done(end))
            }
        };
        self.workers[worker].0 = doing;
        saw
    }

    fn worked(&mut self, worker: usize, fx: &mut Effects<Job, Val, Fail>) {
        let Doing::Holding(tasks) = std::mem::replace(&mut self.workers[worker].0, Doing::Free) else {
            panic!("worker {worker} holds no packet");
        };
        let bounds = self.workers[worker].1;
        let mut reports = Vec::new();
        let mut owed = Vec::new();
        for task in tasks {
            let (id, report, name) = self.ran(task, bounds);
            if let Report::Failed(_, Fail(code)) = &report {
                let needing = name.map_or(vec![id], |name| self.owner.needing_value(name));
                owed.push((needing, *code));
            }
            reports.push((id, report));
        }
        let (owner, bank, scan) = (&mut self.owner, &mut self.bank, self.scan);
        locked(|| owner.report(&mut bank.account(scan), bounds, &mut reports, fx));
        assert!(reports.is_empty(), "a report was left behind");
        for (needing, code) in owed {
            self.failed(&needing, code);
        }
    }

    /// Runs one job by its script.
    fn ran(&mut self, task: Task<Job, Val, Fail>, bounds: u64) -> (JobId, Report<Job, Val, Fail>, Option<Name>) {
        let Task { id, mut job, have, room } = task;
        let had: Vec<Had> = have.iter().map(|had| had.as_ref().map(|it| it.as_ref().map(|v| v.what).map_err(|e| e.0))).collect();
        self.seen.push((job.tag, had.clone()));
        self.run_versions.push(bounds);
        drop(have);
        let paid = (room > 0).then(|| self.mint(room));
        let name = if let Role::Make(name) = job.role { Some(name) } else { None };
        let news = |jobs: Vec<Job>| jobs.into_iter().map(Job::into_new).collect();
        let report = loop {
            let act = job.acts.pop_front().unwrap_or(match job.role {
                Role::Explore => Act::Explored(Vec::new()),
                Role::Batch => Act::Rows(1),
                Role::Make(_) => Act::Made(0),
            });
            let branch = match act {
                Act::Lacks { wants, news: cut, rows } => {
                    job.wants = wants;
                    job.rows = rows.unwrap_or(job.rows.clone());
                    return (id, Report::Lacks(job.into_filing(), news(cut)), name);
                }
                Act::Explored(cut) => break Report::Explored(news(cut)),
                Act::Rows(rows) => break Report::Rows(Some((Val { what: What::Rows(job.tag), paid }, rows))),
                Act::Nothing => break Report::Rows(None),
                Act::Made(value) => break Report::Made(Val { what: What::Made(value), paid }),
                Act::Fail(cut, code) => break Report::Failed(news(cut), Fail(code)),
                Act::On { place, ok, failed, missing } => match had.get(place).copied().flatten() {
                    Some(Ok(_)) => ok,
                    Some(Err(_)) => failed,
                    None => missing,
                },
                Act::Bounds { at_least, then, older } => if bounds >= at_least { then } else { older },
            };
            for act in branch.into_iter().rev() {
                job.acts.push_front(act);
            }
        };
        (id, report, name)
    }

    fn arrived(&mut self, at: usize, fx: &mut Effects<Job, Val, Fail>) -> Saw {
        let issue = self.air.remove(at);
        let touches = |bad: &Span| bad.object == issue.span.object && bad.start < issue.span.end && issue.span.start < bad.end;
        let code = self.bad.iter().find(|(bad, _)| touches(bad)).map(|(_, code)| *code);
        if code.is_none() {
            self.successful.push(issue.span);
        }
        self.alive += issue.drawn;
        let paid = Rc::new(Charge { bytes: issue.drawn, till: Rc::clone(&self.till) });
        let needing = if self.owner.joined(issue.flight) { Vec::new() } else { self.owner.needing(issue.flight) };
        let result = match code {
            None => Ok(Val { what: What::Bytes(issue.span), paid: Some(paid) }),
            Some(code) => Err(Fail(code)),
        };
        let (owner, bank, scan) = (&mut self.owner, &mut self.bank, self.scan);
        locked(|| owner.arrive(&mut bank.account(scan), issue.flight, result, fx));
        if let Some(code) = code {
            self.failed(&needing, code);
        }
        Saw::Nothing
    }

    /// After the failure of a value or of a read that stood alone: every job that could not do
    /// without it has failed in the same transition.
    fn failed(&mut self, needing: &[JobId], code: u32) {
        if needing.is_empty() {
            return;
        }
        self.needed.get_or_insert(code);
        let waits = self.config.ordered && self.config.limit.is_some();
        assert!(waits || self.owner.ended().is_some(), "a needed failure with {code} did not end the scan at once\n{}", self.story());
        for job in needing {
            let place = self.owner.place(*job);
            let done = self.owner.ended().is_some() || matches!(place, None | Some(Place::Finished | Place::Made));
            assert!(done, "{job:?} needed what failed with {code} and is still {place:?}\n{}", self.story());
        }
    }

    fn mint(&mut self, bytes: usize) -> Rc<Charge> {
        self.alive += bytes;
        Rc::new(Charge { bytes, till: Rc::clone(&self.till) })
    }

    /// What a shell does after it has unlocked: drop what was let go, give memory back, wake.
    fn after(&mut self, fx: Effects<Job, Val, Fail>) {
        let Effects { mut wake, jobs, values, errors } = fx;
        drop((jobs, values, errors));
        let back = self.till.take();
        self.alive -= back;
        self.bank.give(back, &mut wake);
        for Who(worker) in wake {
            if !(self.base..self.base + self.workers.len() as u64).contains(&worker) {
                self.foreign.push(Who(worker));
                continue;
            }
            let worker = worker - self.base;
            if let Some((doing @ Doing::Asleep(_), _)) = self.workers.get_mut(worker as usize) {
                *doing = Doing::Free;
            }
        }
    }

    /// Every rule that holds after every transition.
    pub fn check(&self) {
        if let Err(wrong) = self.owner.audit() {
            panic!("audit of the owner: {wrong}\n{}", self.story());
        }
        if let Err(wrong) = self.bank.audit() {
            panic!("audit of the bank: {wrong}\n{}", self.story());
        }
        let held: usize = self.workers.iter().map(|(doing, _)| match doing {
            Doing::Holding(tasks) => tasks.iter().map(|task| task.room).sum(),
            _ => 0,
        }).sum();
        let air: usize = self.air.iter().map(|issue| issue.drawn).sum();
        let owed = self.alive + air + held + self.external;
        assert_eq!(self.bank.taken(), self.air.len() + self.peer_flights, "lost or invented slot\n{}", self.story());
        assert_eq!(self.bank.drawn(), owed, "the bank has drawn what nobody holds\n{}", self.story());
        assert_eq!(self.owner.ended().is_some(), self.bank.ended(self.scan), "owner and bank disagree about the end");
        for (index, (doing, bounds)) in self.workers.iter().enumerate() {
            let Doing::Asleep(_) = doing else { continue };
            assert!(self.owner.ended().is_none(), "worker {index} sleeps through the end\n{}", self.story());
            let (mut owner, mut bank, mut fx) = (self.owner.clone(), self.bank.clone(), Effects::new());
            let caller = Caller { who: Who(self.base + index as u64), reads: self.reads, advice: *bounds, debt: false };
            let next = locked(|| owner.step(&mut bank.account(self.scan), caller, &mut fx));
            let nothing = matches!(next, Next::Idle | Next::NeedMemory(_));
            assert!(nothing, "worker {index} sleeps and a step would give it {next:?}\n{}", self.story());
        }
    }

    /// The events so far and the state, for a failure message.
    pub fn story(&self) -> String {
        format!("events: {:?}\nworkers: {:?}\nair: {:?}\n{:#?}\n{:?}", self.trace, self.workers, self.air, self.owner, self.bank)
    }

    /// Everything that tells two states apart.
    pub fn key(&self) -> String {
        format!(
            "{:?}{:?}{:?}{:?}{}{}{}{:?}{:?}",
            self.owner, self.bank, self.workers, self.air, self.bounds, self.tightenings, self.cancels, self.delivered, self.needed
        )
    }
}

fn number(end: &Result<(), Stop<Fail>>) -> Ended {
    match end {
        Ok(()) => Ok(()),
        Err(Stop::Failed(Fail(code))) => Err(Stop::Failed(*code)),
        Err(Stop::Cancelled) => Err(Stop::Cancelled),
        Err(Stop::Fault(fault)) => Err(Stop::Fault(*fault)),
    }
}

impl World {
    pub fn raise_memory(&mut self, bytes: usize) {
        let mut fx = Effects::new();
        self.bank.set_memory(bytes, &mut fx.wake);
        self.after(fx);
        self.check();
    }
}
