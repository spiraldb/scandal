//! The tables of an owner, and the one way to change them.
//!
//! What is true is in the jobs, their wants, the runs and the flights. Everything else here is an
//! index: a copy kept for speed of an answer that [`crate::answers`] computes from them. The fields
//! are private to this module. Other files read, and change a job or a run only through
//! [`Table::change`] and [`Table::change_run`], which apply the change and then put the job where
//! the answers now say, with everything whose answers depend on it. A job carries the [`Stand`]
//! under which the indexes hold it, so putting it elsewhere touches only the indexes whose key
//! changed. No transition has an index line, and a new index is a field of `Stand` and a line in `stand_at`.

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;
use core::ops::Range;

use crate::ids::{FlightId, JobId, Name, RunId, Slab, Span};
use crate::work::{Effects, Role, Want};

mod change;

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
    /// Index: where it stands in the indexes of the table.
    stand: Stand,
}

/// Where the answers put a job: its key in each index, and how its wants stand.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) struct Stand {
    /// Its key in `order`, if it has rows.
    pub(crate) order: Option<u64>,
    /// The list that holds it and its position there, if it is ready or finished.
    pub(crate) list: Option<(List, Position)>,
    pub(crate) out: bool,
    pub(crate) kept: bool,
    /// How urgent its wants are, if they are live. Its runs and the makers it names follow this.
    pub(crate) standing: Option<Urgency>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum List {
    /// Ready batches and makers.
    Work,
    /// Ready explorers.
    Interest,
    Finished,
}

impl<J, V, E> Entry<J, V, E> {
    /// A job that is here and wants nothing yet.
    pub(crate) fn new(role: Role, rows: Range<u64>, job: J) -> Self {
        Entry { role, rows, cost: 0, room: 0, rechecks: false, judged: 0, at: At::Here(job), wants: Vec::new(), users: Vec::new(), stand: Stand::default() }
    }

    pub(crate) fn wants(&self) -> &[Bound] {
        &self.wants
    }

    pub(crate) fn users(&self) -> &[(JobId, u32)] {
        &self.users
    }

    pub(crate) fn stand(&self) -> Stand {
        self.stand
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
}
