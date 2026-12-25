//! The tables of an owner, and the one way to change them.
//!
//! What is true is in the jobs, their wants, the runs and the flights. Everything else here is an
//! index: a copy kept for speed of an answer that [`crate::answers`] computes from them. The fields
//! are private to this file. Other files read, and change a job or a run only through
//! [`Table::change`] and [`Table::change_run`], which take it out of every index, apply the change,
//! and put it back where the answers now say, with everything whose answers depend on it. So no
//! transition has an index line, and a new index is a line in `lift` and a line in `place`.

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;
use core::ops::Range;

use crate::ids::{FlightId, JobId, Name, RunId, Slab, Span};
use crate::work::{Effects, Role, Want};

/// A job, wherever its payload is.
#[derive(Clone, Debug)]
pub(crate) struct Entry<J, V, E> {
    pub(crate) role: Role,
    pub(crate) rows: Range<u64>,
    pub(crate) cost: u64,
    pub(crate) room: usize,
    pub(crate) rechecks: bool,
    /// The bounds under which its wants were chosen.
    pub(crate) judged: u64,
    pub(crate) at: At<J, V, E>,
    /// What it wants, kept while it is out. One place per want of its last filing.
    wants: Vec<Bound>,
    /// Index, for a `Make`: the wants that name it, as (job, place).
    users: Vec<(JobId, u32)>,
}

impl<J, V, E> Entry<J, V, E> {
    /// A job that is here and wants nothing yet.
    pub(crate) fn new(role: Role, rows: Range<u64>, job: J) -> Self {
        Entry { role, rows, cost: 0, room: 0, rechecks: false, judged: 0, at: At::Here(job), wants: Vec::new(), users: Vec::new() }
    }

    pub(crate) fn wants(&self) -> &[Bound] {
        &self.wants
    }

    pub(crate) fn users(&self) -> &[(JobId, u32)] {
        &self.users
    }
}

/// Where the payload of a job is.
#[derive(Clone, Debug)]
pub(crate) enum At<J, V, E> {
    /// With the owner: filed or ready, by its wants.
    Here(J),
    /// With a worker.
    Out,
    /// A shared value, or why there is none.
    Made(Result<V, E>),
    /// Rows with their number, or a failure, waiting for their turn.
    Finished(Result<(V, u64), E>),
}

impl<J, V, E> At<J, V, E> {
    /// Hands the payload to the caller of the transition.
    pub(crate) fn spill(self, fx: &mut Effects<J, V, E>) {
        match self {
            At::Here(job) => fx.jobs.push(job),
            At::Out => {}
            At::Made(Ok(value)) | At::Finished(Ok((value, _))) => fx.values.push(value),
            At::Made(Err(error)) | At::Finished(Err(error)) => fx.errors.push(error),
        }
    }
}

/// Hands a value or an error to the caller of the transition.
pub(crate) fn spill<J, V, E>(result: Result<V, E>, fx: &mut Effects<J, V, E>) {
    match result {
        Ok(value) => fx.values.push(value),
        Err(error) => fx.errors.push(error),
    }
}

/// A want and what it is tied to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct Bound {
    pub(crate) want: Want,
    pub(crate) source: Source,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Source {
    Run(RunId),
    Maker(JobId),
    /// A value that nobody makes. The filing was a fault and the scan has ended.
    Nothing,
}

/// Bytes that one job waits for.
#[derive(Clone, Debug)]
pub(crate) struct Run<V, E> {
    pub(crate) span: Span,
    pub(crate) job: JobId,
    pub(crate) state: RunState<V, E>,
    /// A read that had joined this run with others failed, so it is read by itself.
    pub(crate) alone: bool,
    /// Index: the key under which it is in `dispatch`, and so whether it is in `places`.
    key: Option<Urgency>,
}

impl<V, E> Run<V, E> {
    pub(crate) fn key(&self) -> Option<Urgency> {
        self.key
    }
}

#[derive(Clone, Debug)]
pub(crate) enum RunState<V, E> {
    Queued,
    Flying(FlightId),
    Here(Result<V, E>),
}

/// A read in the air.
#[derive(Clone, Debug)]
pub(crate) struct Flight {
    /// Index: the runs whose state names this flight, in the order in which they took off.
    pub(crate) runs: Vec<RunId>,
    /// Whether it was issued for more than one run.
    pub(crate) joined: bool,
}

/// How soon a run should be read: whether it blocks its job (0), is other news (1) or speculation (2),
/// then the position of the job that waits.
pub(crate) type Urgency = (u8, u64);

/// Where a job stands among the ready and the finished: makers in front, then by first row.
pub(crate) type Position = (u8, u64);

/// How deep makers may want makers before the chain counts as a circle.
pub(crate) const DEPTH: u32 = 16;

/// The jobs, runs and flights of an owner with their indexes.
#[derive(Clone, Debug)]
pub(crate) struct Table<J, V, E> {
    jobs: Slab<Entry<J, V, E>>,
    runs: Slab<Run<V, E>>,
    flights: Slab<Flight>,
    /// Explorers and batches by first position.
    order: BTreeMap<u64, JobId>,
    makers: BTreeMap<Name, JobId>,
    /// Ready batches and makers.
    work: BTreeSet<(Position, JobId)>,
    /// Ready explorers.
    interest: BTreeSet<(Position, JobId)>,
    /// Queued runs that may be issued, by urgency and by place.
    dispatch: BTreeSet<(Urgency, RunId)>,
    places: BTreeSet<(u32, u64, RunId)>,
    finished: BTreeSet<(Position, JobId)>,
    /// Makers that no want names, oldest first.
    kept: VecDeque<JobId>,
    /// Jobs that are out.
    out: usize,
}

impl<J, V, E> Table<J, V, E> {
    pub(crate) fn new() -> Self {
        Table {
            jobs: Slab::new(),
            runs: Slab::new(),
            flights: Slab::new(),
            order: BTreeMap::new(),
            makers: BTreeMap::new(),
            work: BTreeSet::new(),
            interest: BTreeSet::new(),
            dispatch: BTreeSet::new(),
            places: BTreeSet::new(),
            finished: BTreeSet::new(),
            kept: VecDeque::new(),
            out: 0,
        }
    }

    pub(crate) fn job(&self, id: JobId) -> Option<&Entry<J, V, E>> {
        self.jobs.get(id.0)
    }

    pub(crate) fn run(&self, id: RunId) -> Option<&Run<V, E>> {
        self.runs.get(id.0)
    }

    pub(crate) fn flight(&self, id: FlightId) -> Option<&Flight> {
        self.flights.get(id.0)
    }

    pub(crate) fn jobs(&self) -> impl Iterator<Item = (JobId, &Entry<J, V, E>)> {
        self.jobs.iter().map(|(id, entry)| (JobId(id), entry))
    }

    pub(crate) fn runs(&self) -> impl Iterator<Item = (RunId, &Run<V, E>)> {
        self.runs.iter().map(|(id, run)| (RunId(id), run))
    }

    pub(crate) fn flights(&self) -> impl Iterator<Item = (FlightId, &Flight)> {
        self.flights.iter().map(|(id, flight)| (FlightId(id), flight))
    }

    pub(crate) fn order(&self) -> &BTreeMap<u64, JobId> {
        &self.order
    }

    pub(crate) fn makers(&self) -> &BTreeMap<Name, JobId> {
        &self.makers
    }

    pub(crate) fn work(&self) -> &BTreeSet<(Position, JobId)> {
        &self.work
    }

    pub(crate) fn interest(&self) -> &BTreeSet<(Position, JobId)> {
        &self.interest
    }

    pub(crate) fn dispatch(&self) -> &BTreeSet<(Urgency, RunId)> {
        &self.dispatch
    }

    pub(crate) fn places(&self) -> &BTreeSet<(u32, u64, RunId)> {
        &self.places
    }

    pub(crate) fn finished(&self) -> &BTreeSet<(Position, JobId)> {
        &self.finished
    }

    pub(crate) fn kept(&self) -> &VecDeque<JobId> {
        &self.kept
    }

    pub(crate) fn out(&self) -> usize {
        self.out
    }

    /// Adds a job.
    pub(crate) fn add(&mut self, entry: Entry<J, V, E>) -> JobId {
        let id = JobId(self.jobs.insert(entry));
        self.place(id);
        id
    }

    /// Adds queued bytes for a want of `job` that the caller is about to tie.
    pub(crate) fn add_run(&mut self, span: Span, job: JobId) -> RunId {
        RunId(self.runs.insert(Run { span, job, state: RunState::Queued, alone: false, key: None }))
    }

    /// Adds a read that no run has joined yet.
    pub(crate) fn add_flight(&mut self, joined: bool) -> FlightId {
        FlightId(self.flights.insert(Flight { runs: Vec::new(), joined }))
    }

    /// Takes a read out. Its runs say that they fly until the caller changes each.
    pub(crate) fn land(&mut self, id: FlightId) -> Option<Flight> {
        self.flights.remove(id.0)
    }

    /// The one way to change a job. `wants` replaces its wants, if given: runs that no want of the
    /// job names any more go to `fx`, and makers gain and lose it as a user. Then the job stands in
    /// every index where the answers put it, and so does what depends on it and may now answer
    /// otherwise: its runs and the makers it names, when its wants or its standing changed, and its
    /// users, when it became made or stopped being so.
    pub(crate) fn change<R>(
        &mut self,
        id: JobId,
        wants: Option<Vec<Bound>>,
        fx: &mut Effects<J, V, E>,
        change: impl FnOnce(&mut Entry<J, V, E>) -> R,
    ) -> Option<R> {
        self.jobs.get(id.0)?;
        let standing = self.standing(id, 0);
        self.lift(id);
        let entry = self.jobs.get_mut(id.0)?;
        let made = matches!(entry.at, At::Made(_));
        let result = change(entry);
        let made = made != matches!(entry.at, At::Made(_));
        let old = wants.map(|wants| core::mem::replace(&mut entry.wants, wants));
        if let Some(old) = &old {
            self.retie(id, old, fx);
        }
        self.place(id);
        if old.is_some() || standing != self.standing(id, 0) {
            self.below(id, 0);
        }
        for bound in old.iter().flatten() {
            if let Source::Maker(maker) = bound.source {
                self.refresh(maker, 1);
            }
        }
        if made {
            for at in 0..self.jobs.get(id.0).map_or(0, |entry| entry.users.len()) {
                if let Some(&(user, _)) = self.jobs.get(id.0).and_then(|entry| entry.users.get(at)) {
                    self.refresh(user, 0);
                }
            }
        }
        Some(result)
    }

    /// The one way to change a run. Its job follows if the change made it ready or not ready.
    pub(crate) fn change_run<R>(&mut self, id: RunId, change: impl FnOnce(&mut Run<V, E>) -> R) -> Option<R> {
        let job = self.runs.get(id.0)?.job;
        let ready = self.ready(job);
        self.lift_run(id);
        let run = self.runs.get_mut(id.0)?;
        let result = change(run);
        if let RunState::Flying(flight) = run.state {
            if let Some(flight) = self.flights.get_mut(flight.0) {
                flight.runs.push(id);
            }
        }
        self.rekey(id);
        if ready != self.ready(job) {
            self.refresh(job, 0);
        }
        Some(result)
    }

    /// Takes a job out with its wants, and returns where its payload was. Only a maker that no want
    /// names may go.
    pub(crate) fn remove(&mut self, id: JobId, fx: &mut Effects<J, V, E>) -> Option<At<J, V, E>> {
        self.change(id, Some(Vec::new()), fx, |_| ())?;
        self.lift(id);
        self.kept.retain(|kept| *kept != id);
        self.jobs.remove(id.0).map(|entry| entry.at)
    }

    /// Takes everything out but the flights, which keep no runs.
    pub(crate) fn clear(&mut self, fx: &mut Effects<J, V, E>) {
        for entry in self.jobs.drain() {
            entry.at.spill(fx);
        }
        for run in self.runs.drain() {
            if let RunState::Here(result) = run.state {
                spill(result, fx);
            }
        }
        for (_, flight) in self.flights.iter_mut() {
            flight.runs.clear();
        }
        let flights = core::mem::replace(&mut self.flights, Slab::new());
        *self = Table { flights, ..Table::new() };
    }

    /// The wants of a job have been replaced: makers lose and gain it as a user, and the runs that
    /// only the old wants named go.
    fn retie(&mut self, id: JobId, old: &[Bound], fx: &mut Effects<J, V, E>) {
        for (place, bound) in old.iter().enumerate() {
            let user = (id, u32::try_from(place).unwrap_or(u32::MAX));
            if let Some(maker) = maker(bound).and_then(|maker| self.jobs.get_mut(maker.0)) {
                if let Some(at) = maker.users.iter().position(|it| *it == user) {
                    maker.users.swap_remove(at);
                }
            }
        }
        let wants = self.jobs.get(id.0).map_or(Vec::new(), |entry| entry.wants.clone());
        for (place, bound) in wants.iter().enumerate() {
            let user = (id, u32::try_from(place).unwrap_or(u32::MAX));
            if let Some(maker) = maker(bound).and_then(|maker| self.jobs.get_mut(maker.0)) {
                maker.users.push(user);
            }
        }
        for bound in old {
            let Source::Run(run) = bound.source else { continue };
            if wants.iter().any(|bound| bound.source == Source::Run(run)) {
                continue;
            }
            self.lift_run(run);
            if let Some(Run { state: RunState::Here(result), .. }) = self.runs.remove(run.0) {
                spill(result, fx);
            }
        }
    }

    /// Takes a job out of the indexes whose keys its own fields decide.
    fn lift(&mut self, id: JobId) {
        let Some(entry) = self.jobs.get(id.0) else { return };
        let key = (Self::position(entry), id);
        match entry.role {
            Role::Make(name) => drop(self.makers.remove(&name)),
            Role::Batch | Role::Explore => drop(self.order.remove(&entry.rows.start)),
        }
        self.out -= usize::from(matches!(entry.at, At::Out));
        self.work.remove(&key);
        self.interest.remove(&key);
        self.finished.remove(&key);
    }

    /// Puts a job into every index where the answers say it belongs.
    fn place(&mut self, id: JobId) {
        let Some(entry) = self.jobs.get(id.0) else { return };
        let key = (Self::position(entry), id);
        let explores = matches!(entry.role, Role::Explore);
        let finished = matches!(entry.at, At::Finished(_));
        match entry.role {
            Role::Make(name) => drop(self.makers.insert(name, id)),
            Role::Batch | Role::Explore => drop(self.order.insert(entry.rows.start, id)),
        }
        self.out += usize::from(matches!(entry.at, At::Out));
        let (ready, unused) = (self.ready(id), self.unused(id));
        set(&mut self.work, key, ready && !explores);
        set(&mut self.interest, key, ready && explores);
        set(&mut self.finished, key, finished);
        match (unused, self.kept.iter().position(|kept| *kept == id)) {
            (true, None) => self.kept.push_back(id),
            (false, Some(at)) => drop(self.kept.remove(at)),
            _ => {}
        }
    }

    /// Puts a job where the answers now say, and what stands below it.
    fn refresh(&mut self, id: JobId, depth: u32) {
        self.lift(id);
        self.place(id);
        self.below(id, depth);
    }

    /// Puts the runs of a job and the makers it names where the answers now say: they stand where it stands.
    fn below(&mut self, id: JobId, depth: u32) {
        for at in 0..self.jobs.get(id.0).map_or(0, |entry| entry.wants.len()) {
            match self.jobs.get(id.0).and_then(|entry| entry.wants.get(at)).map(|bound| bound.source) {
                Some(Source::Run(run)) => self.rekey(run),
                Some(Source::Maker(maker)) if depth < DEPTH => self.refresh(maker, depth + 1),
                _ => {}
            }
        }
    }

    /// Takes a run out of the queue and out of its flight.
    fn lift_run(&mut self, id: RunId) {
        let Some(run) = self.runs.get_mut(id.0) else { return };
        if let Some(key) = run.key.take() {
            self.dispatch.remove(&(key, id));
            self.places.remove(&(run.span.object, run.span.start, id));
        }
        if let RunState::Flying(flight) = run.state {
            if let Some(flight) = self.flights.get_mut(flight.0) {
                flight.runs.retain(|run| *run != id);
            }
        }
    }

    /// Puts a run into the queue under its urgency, or takes it out.
    fn rekey(&mut self, id: RunId) {
        let urgency = self.urgency(id);
        let Some(run) = self.runs.get_mut(id.0) else { return };
        if run.key == urgency {
            return;
        }
        let place = (run.span.object, run.span.start, id);
        if let Some(old) = run.key.take() {
            self.dispatch.remove(&(old, id));
            self.places.remove(&place);
        }
        if let Some(new) = urgency {
            run.key = Some(new);
            self.dispatch.insert((new, id));
            self.places.insert(place);
        }
    }
}

fn maker(bound: &Bound) -> Option<JobId> {
    if let Source::Maker(maker) = bound.source { Some(maker) } else { None }
}

fn set<T: Ord>(index: &mut BTreeSet<T>, key: T, member: bool) {
    if member {
        index.insert(key);
    } else {
        index.remove(&key);
    }
}
