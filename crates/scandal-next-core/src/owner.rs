//! The owner: everything of a scan that changes and that two workers can see.

use alloc::string::String;
use alloc::vec::Vec;

use crate::bank::Teller;
use crate::ids::{FlightId, JobId, Name, RunId};
use crate::state::{At, RunState, State};
use crate::work::{Caller, Config, Effects, Fault, New, Next, Place, Report, Role, Stop};

/// The one owner of a contiguous part of a scan.
///
/// It holds the jobs with what they want, the bytes that still have to travel, the reads in the air
/// and the order of output. It is plain data: no lock, no clock, no callback, and it looks at no job,
/// value or error. It changes only in the four transitions below. Each of them leaves every index
/// equal to what [`Owner::audit`] computes afresh, wakes the sleepers for whom something changed, and
/// puts what it lets go of into the [`Effects`]. A shell calls `report` and `step` of one worker in
/// one lock section.
///
/// The rules, all of them answers computed from the jobs and their wants:
///
/// - **Settled.** A want is settled when its bytes are here or its value is made, or either has failed.
/// - **Ready.** A job that is here is ready when one of its `News` wants is settled, or it has a
///   `Must` want and all of those are settled, or it has neither kind. A maker is ready only while
///   some want names it. Any other job that is here is filed.
/// - **Live and held.** A want is live while its job is filed and held while the job is ready or out.
///   A held want is kept and is owed its failures, and no read is issued for it.
/// - **Issue.** A queued run is issued only by a path of live wants from a job with rows: its own
///   job is filed and has rows, or is a filed maker that a live want of such a path names. Runs that
///   block a job go first (`Must`, or `News` of a job without `Must`), by position; other news next;
///   speculation last. Neighbours that may be issued too are joined into one read.
/// - **Bounds.** A caller issues no read for a job that rechecks and was judged under older bounds
///   than the caller's own. It takes that job to judge it again, and the section in which it reports
///   the job can issue for it, whatever newer bounds other callers have shown. So a host that
///   tightens without pause costs each read one more judgement by the caller that issues it, and
///   cannot stop it.
/// - **Failure.** A job cannot do without a `Must` want of its own, and a job with rows cannot do
///   without what a maker it must have must have, and so on, also while jobs on the way are ready or
///   out. When a read that stood alone fails, or a value fails, every such job fails in that
///   transition. When a read fails that had joined several runs, those that some job cannot do
///   without are issued again, each alone, and the others have failed. Other wants see the error in
///   its place.
/// - **End.** Without a limit, or with a limit and no order, a job with rows that fails ends the scan
///   at once. Under an ordered limit its failure waits for its turn. The first end stands. After the
///   end the owner keeps only its flights, each until it lands.
#[derive(Clone, Debug)]
pub struct Owner<J, V, E> {
    pub(crate) state: State<J, V, E>,
}

impl<J, V: Clone, E: Clone> Owner<J, V, E> {
    /// An owner with these first jobs, as if a report had brought them.
    pub fn new(config: Config, root: Vec<New<J>>) -> Self {
        Owner { state: State::new(config, root) }
    }

    /// Chooses for one caller, in this order: rows that are due; reads, if the caller takes any; jobs
    /// to judge again whose reads the caller's bounds held back; a packet of ready jobs, makers first,
    /// then nearest the output, explorers as [`Config::ahead`] allows. The room of each job in a
    /// packet is drawn as it is taken, and a refusal ends the packet there. Otherwise the caller is
    /// put on the list of sleepers and gets `Idle`, or `NeedMemory` if memory was all that was missing.
    pub fn step(&mut self, bank: &mut impl Teller, caller: Caller, fx: &mut Effects<J, V, E>) -> Next<J, V, E> {
        let state = &mut self.state;
        state.open(bank, fx);
        if state.end.is_none() {
            if let Some(next) = state.deliver(bank, caller.who, fx) {
                state.close(bank, fx);
                return next;
            }
            let (mut again, mut short) = (Vec::new(), None);
            if caller.reads > 0 {
                let issues = state.issue(bank, caller, &mut again, &mut short, &mut fx.wake);
                if !issues.is_empty() {
                    state.close(bank, fx);
                    return Next::Reads(issues);
                }
            }
            let tasks = state.take(bank, caller, again, &mut short);
            state.close(bank, fx);
            if !tasks.is_empty() {
                return Next::Packet(tasks);
            }
            if state.end.is_none() {
                if !state.sleepers.contains(&caller.who) {
                    state.sleepers.push(caller.who);
                }
                return short.map_or(Next::Idle, Next::NeedMemory);
            }
        }
        match &state.end {
            Some(end) => Next::Done(end.clone()),
            None => Next::Idle,
        }
    }

    /// Takes back jobs that were out, with what their runs came to, and empties `reports`.
    /// `advice` is the version of the bounds under which the workers chose the wants they report.
    /// A report for a job that is gone, has failed meanwhile or belongs to an ended scan is let go.
    pub fn report(
        &mut self,
        bank: &mut impl Teller,
        advice: u64,
        reports: &mut Vec<(JobId, Report<J, V, E>)>,
        fx: &mut Effects<J, V, E>,
    ) {
        let state = &mut self.state;
        state.open(bank, fx);
        for (id, report) in reports.drain(..) {
            if let Err(fault) = state.take_back(bank, id, report, advice, fx) {
                state.stop(bank, Err(Stop::Fault(fault)), fx);
            }
        }
        state.close(bank, fx);
    }

    /// A read has come back, also after the end: its slot is free. Its value settles every run of the
    /// flight. An error fails them if the read stood alone; if it had joined several runs, those that
    /// some job cannot do without are queued again to be read alone. An arrival for a flight that the
    /// owner does not know is let go.
    pub fn arrive(&mut self, bank: &mut impl Teller, flight: FlightId, result: Result<V, E>, fx: &mut Effects<J, V, E>) {
        let state = &mut self.state;
        state.open(bank, fx);
        state.land(bank, flight, result, fx);
        state.close(bank, fx);
    }

    /// Ends the scan: by the host, by a panic, or because another part ended. Everything but the
    /// flights goes to `fx`, every sleeper is woken, and the first end stands.
    pub fn end(&mut self, bank: &mut impl Teller, stop: Stop<E>, fx: &mut Effects<J, V, E>) {
        let state = &mut self.state;
        state.stop(bank, Err(stop), fx);
        state.close(bank, fx);
    }

    /// Computes every index and sum again from the jobs, their wants and the runs, and compares.
    pub fn audit(&self) -> Result<(), String> {
        self.state.audit()
    }

    /// How the scan ended, if it has.
    pub fn ended(&self) -> Option<&Result<(), Stop<E>>> {
        self.state.end.as_ref()
    }

    /// Where a job is, if it exists.
    pub fn place(&self, job: JobId) -> Option<Place> {
        self.state.place(job)
    }

    /// The job that makes the value of this name, if the owner knows one.
    pub fn maker(&self, name: Name) -> Option<JobId> {
        self.state.makers.get(&name).copied()
    }

    /// Whether a live want names a run of this flight, computed afresh. True for every flight in the
    /// transition that issues it.
    pub fn wanted(&self, flight: FlightId) -> bool {
        let Some(flight) = self.state.flights.get(flight.0) else { return false };
        let live = |run: &RunId| self.state.run(*run).is_some_and(|run| self.state.standing(run.job, 0).is_some());
        flight.runs.iter().any(live)
    }

    /// The jobs that cannot do without this flight: those with a `Must` want on one of its runs, and
    /// those that must have a value whose maker is such a job, and so on. Computed afresh. They fail
    /// with the flight only if it was not [`Owner::joined`].
    pub fn needing(&self, flight: FlightId) -> Vec<JobId> {
        let mut needing = Vec::new();
        let Some(flight) = self.state.flights.get(flight.0) else { return needing };
        for run in flight.runs.iter().filter(|run| self.state.run_needed(**run)) {
            if let Some(run) = self.state.run(*run) {
                self.state.dependents(run.job, 0, &mut needing);
            }
        }
        needing
    }

    /// The same for a shared value: the jobs that fail if its maker reports a failure now.
    pub fn needing_value(&self, name: Name) -> Vec<JobId> {
        let mut needing = Vec::new();
        let Some(maker) = self.maker(name).and_then(|maker| self.state.job(maker)) else { return needing };
        for &(user, place) in &maker.users {
            if self.state.needs(user, place, 0) {
                self.state.dependents(user, 0, &mut needing);
            }
        }
        needing
    }

    /// Whether the read was issued for more than one run. Its failure is then final only for runs
    /// that every job can do without.
    pub fn joined(&self, flight: FlightId) -> bool {
        self.state.flights.get(flight.0).is_some_and(|flight| flight.joined)
    }

    /// Numbers of things, for tests and counters.
    pub fn counts(&self) -> Counts {
        let mut counts = Counts { sleepers: self.state.sleepers.len(), ..Counts::default() };
        for (id, _) in self.state.jobs.iter() {
            match self.state.place(JobId(id)) {
                Some(Place::Filed) => counts.filed += 1,
                Some(Place::Ready) => counts.ready += 1,
                Some(Place::Out) => counts.out += 1,
                Some(Place::Made) => counts.made += 1,
                Some(Place::Finished) => counts.finished += 1,
                None => {}
            }
        }
        for (_, run) in self.state.runs.iter() {
            match run.state {
                RunState::Queued => counts.queued += 1,
                RunState::Flying(_) => counts.flying += 1,
                RunState::Here(_) => counts.here += 1,
            }
        }
        counts
    }
}

/// Numbers of things in an owner.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct Counts {
    pub filed: usize,
    pub ready: usize,
    pub out: usize,
    pub made: usize,
    pub finished: usize,
    pub queued: usize,
    pub flying: usize,
    pub here: usize,
    pub sleepers: usize,
}

impl<J, V: Clone, E: Clone> State<J, V, E> {
    /// Files the first jobs, once.
    fn open(&mut self, bank: &mut impl Teller, fx: &mut Effects<J, V, E>) {
        if self.root.is_empty() || self.end.is_some() {
            return;
        }
        let root = core::mem::take(&mut self.root);
        if let Err(fault) = self.file(bank, None, None, root, 0, fx) {
            self.stop(bank, Err(Stop::Fault(fault)), fx);
        }
    }

    /// One report. The job must be out; if it is gone, has failed meanwhile or the scan has ended,
    /// the report is let go.
    fn take_back(
        &mut self,
        bank: &mut impl Teller,
        id: JobId,
        report: Report<J, V, E>,
        advice: u64,
        fx: &mut Effects<J, V, E>,
    ) -> Result<(), Fault> {
        let out = self.job(id).filter(|entry| matches!(entry.at, At::Out)).map(|entry| (entry.role, entry.rows.clone()));
        let waits = self.remaining.is_some() && self.config.ordered;
        match (out, report) {
            (Some((_, rows)), Report::Lacks(filing, news)) => self.file(bank, Some(rows), Some((id, filing)), news, advice, fx),
            (Some((Role::Explore, rows)), Report::Explored(news)) => {
                self.remove(id, fx);
                self.file(bank, Some(rows), None, news, advice, fx)
            }
            (Some((Role::Batch, _)), Report::Rows(Some((value, made)))) => Ok(self.finish(id, Ok((value, made)), fx)),
            (Some((Role::Batch, _)), Report::Rows(None)) => Ok(self.remove(id, fx)),
            (Some((Role::Make(_), _)), Report::Made(value)) => Ok(self.made(bank, id, Ok(value), fx)),
            (Some((Role::Explore, rows)), Report::Failed(news, error)) if waits => {
                // The error stands on the rows that the jobs cut before it leave.
                let cut = news.iter().filter(|new| !matches!(new.role, Role::Make(_)));
                let edge = cut.map(|new| new.filing.rows.end).max().unwrap_or(rows.start);
                let fault = if (rows.start..rows.end).contains(&edge) {
                    self.stand(id, edge);
                    self.file(bank, Some(rows.start..edge), None, news, advice, fx)
                } else {
                    fx.jobs.extend(news.into_iter().map(|new| new.filing.job));
                    Err(Fault::Rows)
                };
                self.fail(bank, id, error, fx);
                fault
            }
            (Some((role, _)), Report::Failed(news, error)) => {
                fx.jobs.extend(news.into_iter().map(|new| new.filing.job));
                match role {
                    Role::Make(_) => self.made(bank, id, Err(error), fx),
                    _ => self.fail(bank, id, error, fx),
                }
                Ok(())
            }
            (out, report) => {
                let wrong = out.is_some() && self.end.is_none();
                match report {
                    Report::Lacks(filing, news) => {
                        fx.jobs.push(filing.job);
                        fx.jobs.extend(news.into_iter().map(|new| new.filing.job));
                    }
                    Report::Explored(news) => fx.jobs.extend(news.into_iter().map(|new| new.filing.job)),
                    Report::Rows(rows) => fx.values.extend(rows.map(|(value, _)| value)),
                    Report::Made(value) => fx.values.push(value),
                    Report::Failed(news, error) => {
                        fx.jobs.extend(news.into_iter().map(|new| new.filing.job));
                        fx.errors.push(error);
                    }
                }
                if wrong { Err(Fault::Role) } else { Ok(()) }
            }
        }
    }

    /// Moves a job with rows to a later first position inside its range.
    fn stand(&mut self, id: JobId, start: u64) {
        let Some(entry) = self.jobs.get_mut(id.0) else { return };
        let old = core::mem::replace(&mut entry.rows.start, start);
        self.order.remove(&old);
        self.order.insert(start, id);
    }

    /// A read has landed.
    fn land(&mut self, bank: &mut impl Teller, id: FlightId, result: Result<V, E>, fx: &mut Effects<J, V, E>) {
        let Some(flight) = self.flights.remove(id.0) else {
            match result {
                Ok(value) => fx.values.push(value),
                Err(error) => fx.errors.push(error),
            }
            return;
        };
        bank.landed(&mut fx.wake);
        match result {
            Ok(value) => {
                for run in flight.runs {
                    self.settle(bank, run, Ok(value.clone()), fx);
                }
                fx.values.push(value);
            }
            Err(error) => {
                for run in flight.runs {
                    // Of a read that had joined several runs, those that somebody must have are read again alone.
                    if flight.joined && self.run_needed(run) {
                        if let Some(run) = self.runs.get_mut(run.0) {
                            (run.state, run.alone) = (RunState::Queued, true);
                        }
                        self.queue(run);
                    } else {
                        self.settle(bank, run, Err(error.clone()), fx);
                    }
                }
                fx.errors.push(error);
            }
        }
    }

    /// The jobs that fail if `id` fails: itself, and if it is a maker those that must have its value.
    fn dependents(&self, id: JobId, depth: u32, into: &mut Vec<JobId>) {
        let Some(entry) = self.job(id) else { return };
        if into.contains(&id) || depth > 16 {
            return;
        }
        into.push(id);
        if let Role::Make(_) = entry.role {
            for &(user, place) in &entry.users {
                if self.needs(user, place, depth + 1) {
                    self.dependents(user, depth + 1, into);
                }
            }
        }
    }
}
