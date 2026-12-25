//! The owner's tables, and the answers that are computed from them.
//!
//! What is true is in the jobs, their wants, the runs and the flights. Everything under "indexes" in
//! [`State`] is a copy kept for speed, which `audit` computes again.

use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::vec::Vec;
use core::ops::Range;

use crate::ids::{FlightId, JobId, Name, RunId, Slab, Span, Who};
use crate::work::{Config, Kind, New, Place, Role, Stop, Want};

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
    pub(crate) wants: Vec<Bound>,
    /// Index, for a `Make`: the wants that name it, as (job, place).
    pub(crate) users: Vec<(JobId, u32)>,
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
    pub(crate) key: Option<Urgency>,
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
    pub(crate) runs: Vec<RunId>,
    /// Whether it was issued for more than one run.
    pub(crate) joined: bool,
}

/// How soon a run should be read: whether it blocks its job (0), is other news (1) or speculation (2),
/// then the position of the job that waits.
pub(crate) type Urgency = (u8, u64);

/// Everything an owner holds.
#[derive(Clone, Debug)]
pub(crate) struct State<J, V, E> {
    pub(crate) config: Config,
    pub(crate) jobs: Slab<Entry<J, V, E>>,
    pub(crate) runs: Slab<Run<V, E>>,
    pub(crate) flights: Slab<Flight>,
    /// The first jobs, until the first transition files them.
    pub(crate) root: Vec<New<J>>,
    /// Rows that may still be handed out under the limit.
    pub(crate) remaining: Option<u64>,
    pub(crate) end: Option<Result<(), Stop<E>>>,
    pub(crate) sleepers: Vec<Who>,
    // Indexes.
    /// Explorers and batches by first position.
    pub(crate) order: BTreeMap<u64, JobId>,
    pub(crate) makers: BTreeMap<Name, JobId>,
    /// Ready batches by position, and ready makers in front of them at position 0.
    pub(crate) work: BTreeSet<(u64, JobId)>,
    /// Ready explorers by position.
    pub(crate) interest: BTreeSet<(u64, JobId)>,
    /// Queued runs that may be issued, by urgency and by place.
    pub(crate) dispatch: BTreeSet<(Urgency, RunId)>,
    pub(crate) places: BTreeSet<(u32, u64, RunId)>,
    /// Finished jobs by position.
    pub(crate) finished: BTreeSet<(u64, JobId)>,
    /// Makers that no want names, oldest first.
    pub(crate) kept: VecDeque<JobId>,
    /// Jobs that are out.
    pub(crate) out: usize,
}

/// How deep makers may want makers before the chain counts as a circle.
const DEPTH: u32 = 16;

impl<J, V, E> State<J, V, E> {
    pub(crate) fn new(config: Config, root: Vec<New<J>>) -> Self {
        State {
            config,
            jobs: Slab::new(),
            runs: Slab::new(),
            flights: Slab::new(),
            root,
            remaining: config.limit,
            end: None,
            sleepers: Vec::new(),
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

    /// Whether a want has what it asked for, or knows that it never will.
    pub(crate) fn settled(&self, bound: &Bound) -> bool {
        match bound.source {
            Source::Run(run) => self.run(run).is_some_and(|run| matches!(run.state, RunState::Here(_))),
            Source::Maker(maker) => self.job(maker).is_some_and(|maker| matches!(maker.at, At::Made(_))),
            Source::Nothing => false,
        }
    }

    /// Whether a job that is here can run.
    pub(crate) fn ready(&self, id: JobId) -> bool {
        let Some(entry) = self.job(id) else { return false };
        if !matches!(entry.at, At::Here(_)) || (matches!(entry.role, Role::Make(_)) && entry.users.is_empty()) {
            return false;
        }
        let mut must = (0, 0);
        let mut news = (0, 0);
        for bound in &entry.wants {
            let settled = u32::from(self.settled(bound));
            match bound.want.kind {
                Kind::Must => must = (must.0 + 1, must.1 + settled),
                Kind::News => news = (news.0 + 1, news.1 + settled),
                Kind::Spec => {}
            }
        }
        news.1 > 0 || if must.0 > 0 { must.0 == must.1 } else { news.0 == 0 }
    }

    /// The job that must be judged again before a caller with these bounds may issue a read for `id`,
    /// if there is one on every path of live wants that leads to a job with rows.
    pub(crate) fn stale(&self, id: JobId, advice: u64, depth: u32) -> Option<JobId> {
        let entry = self.job(id)?;
        let Role::Make(_) = entry.role else {
            return (entry.rechecks && entry.judged < advice).then_some(id);
        };
        let mut stale = None;
        for &(user, _) in &entry.users {
            if depth < DEPTH && self.standing(user, depth + 1).is_some() {
                stale = Some(self.stale(user, advice, depth + 1)?);
            }
        }
        stale
    }

    /// Where a job is, for a caller.
    pub(crate) fn place(&self, id: JobId) -> Option<Place> {
        Some(match self.job(id)?.at {
            At::Here(_) if self.ready(id) => Place::Ready,
            At::Here(_) => Place::Filed,
            At::Out => Place::Out,
            At::Made(_) => Place::Made,
            At::Finished(_) => Place::Finished,
        })
    }

    /// How much the job depends on the want at this place: 0 if it blocks the job, 1 for other news, 2 for speculation.
    pub(crate) fn class(entry: &Entry<J, V, E>, kind: Kind) -> u8 {
        match kind {
            Kind::Must => 0,
            Kind::News if !entry.wants.iter().any(|bound| bound.want.kind == Kind::Must) => 0,
            Kind::News => 1,
            Kind::Spec => 2,
        }
    }

    /// If the wants of this job are live: how urgent they are at most, and for which position.
    /// A batch or explorer stands for itself while it is filed. A filed maker stands where the most
    /// urgent live want stands that names it.
    pub(crate) fn standing(&self, id: JobId, depth: u32) -> Option<Urgency> {
        let entry = self.job(id)?;
        if !matches!(entry.at, At::Here(_)) || depth > DEPTH || self.ready(id) {
            return None;
        }
        let Role::Make(_) = entry.role else {
            return Some((0, entry.rows.start));
        };
        let user = |&(user, place): &(JobId, u32)| {
            let (class, position) = self.standing(user, depth + 1)?;
            let entry = self.job(user)?;
            let bound = entry.wants.get(place as usize)?;
            Some((class.max(Self::class(entry, bound.want.kind)), position))
        };
        entry.users.iter().filter_map(user).min()
    }

    /// How urgent a run is, if it may be issued now.
    pub(crate) fn urgency(&self, id: RunId) -> Option<Urgency> {
        let run = self.run(id)?;
        if !matches!(run.state, RunState::Queued) {
            return None;
        }
        let (class, position) = self.standing(run.job, 0)?;
        let entry = self.job(run.job)?;
        let tied = entry.wants.iter().filter(|bound| bound.source == Source::Run(id));
        let own = tied.map(|bound| Self::class(entry, bound.want.kind)).min()?;
        Some((class.max(own), position))
    }

    /// The key of a ready job in `work` or `interest`, and of a job in `finished`.
    pub(crate) fn position(entry: &Entry<J, V, E>) -> u64 {
        if matches!(entry.role, Role::Make(_)) { 0 } else { entry.rows.start }
    }

    /// Whether this job cannot do without the want at `place`, for itself or for a job that needs its value.
    pub(crate) fn needs(&self, id: JobId, place: u32, depth: u32) -> bool {
        let Some(entry) = self.job(id) else { return false };
        let must = entry.wants.get(place as usize).is_some_and(|bound| bound.want.kind == Kind::Must);
        must && self.needed(id, depth)
    }

    /// Whether some batch or explorer cannot do without this job: every one can do without a maker
    /// that only news and speculation name.
    pub(crate) fn needed(&self, id: JobId, depth: u32) -> bool {
        let Some(entry) = self.job(id) else { return false };
        match entry.role {
            Role::Make(_) if depth > DEPTH => false,
            Role::Make(_) => entry.users.iter().any(|&(user, place)| self.needs(user, place, depth + 1)),
            _ => true,
        }
    }

    /// Whether some job cannot do without this run.
    pub(crate) fn run_needed(&self, id: RunId) -> bool {
        let Some(run) = self.run(id) else { return false };
        let Some(entry) = self.job(run.job) else { return false };
        let tied = entry.wants.iter().any(|bound| bound.source == Source::Run(id) && bound.want.kind == Kind::Must);
        tied && self.needed(run.job, 0)
    }

    /// Whether this job is the first position or something that the first position cannot do without.
    pub(crate) fn heads(&self, id: JobId, depth: u32) -> bool {
        let Some(entry) = self.job(id) else { return false };
        match entry.role {
            Role::Make(_) => depth < DEPTH && entry.users.iter().any(|&(user, place)| self.needs(user, place, depth + 1) && self.heads(user, depth + 1)),
            _ => self.order.first_key_value().is_some_and(|(_, head)| *head == id),
        }
    }

    /// The explorer that may be started now, if any: the first ready one, while fewer jobs with rows
    /// than `ahead` have been started, or when it is the first position.
    pub(crate) fn startable(&self) -> Option<(u64, JobId)> {
        let &first = self.interest.first()?;
        let started = self.order.len() - self.interest.len();
        let head = self.order.first_key_value().is_some_and(|(_, head)| *head == first.1);
        (started < self.config.ahead || head).then_some(first)
    }

    /// Whether a step could give some caller something.
    pub(crate) fn offers(&self) -> bool {
        self.due().is_some() || !self.work.is_empty() || !self.dispatch.is_empty() || self.startable().is_some()
    }

    /// The finished job whose turn it is.
    pub(crate) fn due(&self) -> Option<JobId> {
        if self.config.ordered {
            let (_, &head) = self.order.first_key_value()?;
            return matches!(self.job(head)?.at, At::Finished(_)).then_some(head);
        }
        self.finished.first().map(|&(_, id)| id)
    }
}

/// Removes one occurrence of `item`.
pub(crate) fn forget<T: PartialEq>(list: &mut Vec<T>, item: &T) {
    if let Some(at) = list.iter().position(|it| it == item) {
        list.swap_remove(at);
    }
}
