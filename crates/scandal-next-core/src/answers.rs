//! The answers: what follows from the jobs, their wants and the runs. Nothing here is stored.
//!
//! [`crate::table`] puts things into its indexes by these functions and `audit` checks the indexes
//! with the same ones, so an index cannot mean anything else.

use alloc::vec::Vec;

use crate::ids::{JobId, RunId};
use crate::table::{At, Bound, DEPTH, Entry, List, Position, RunState, Source, Stand, Table, Urgency};
use crate::work::{Kind, Place, Role};

impl<J, V, E> Table<J, V, E> {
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
        if !matches!(entry.at, At::Here(_)) || (matches!(entry.role, Role::Make(_)) && entry.users().is_empty()) {
            return false;
        }
        let mut must = (0, 0);
        let mut news = (0, 0);
        for bound in entry.wants() {
            let settled = u32::from(self.settled(bound));
            match bound.want.kind {
                Kind::Must => must = (must.0 + 1, must.1 + settled),
                Kind::News => news = (news.0 + 1, news.1 + settled),
                Kind::Spec => {}
            }
        }
        news.1 > 0 || if must.0 > 0 { must.0 == must.1 } else { news.0 == 0 }
    }

    /// Whether a maker is kept only for a while: no want names it and no worker has it.
    pub(crate) fn unused(&self, id: JobId) -> bool {
        let unused = |entry: &Entry<J, V, E>| {
            entry.users().is_empty() && matches!(entry.role, Role::Make(_)) && !matches!(entry.at, At::Out)
        };
        self.job(id).is_some_and(unused)
    }

    /// Where a job belongs in the indexes.
    pub(crate) fn stand(&self, id: JobId) -> Stand {
        let Some(entry) = self.job(id) else { return Stand::default() };
        let ready = self.ready(id);
        let list = match (&entry.at, entry.role) {
            (At::Finished(_), _) => Some(List::Finished),
            (_, Role::Explore) if ready => Some(List::Interest),
            _ if ready => Some(List::Work),
            _ => None,
        };
        Stand {
            order: (!matches!(entry.role, Role::Make(_))).then_some(entry.rows.start),
            list: list.map(|list| (list, Self::position(entry))),
            out: matches!(entry.at, At::Out),
            kept: self.unused(id),
            standing: self.standing_of(id, ready, 0),
        }
    }

    /// The job that must be judged again before a caller with these bounds may issue a read for `id`:
    /// the job itself if it rechecks and was judged under older bounds, or for a maker such a job on
    /// every path of live wants that leads to a job with rows.
    pub(crate) fn stale(&self, id: JobId, advice: u64, depth: u32) -> Option<JobId> {
        let entry = self.job(id)?;
        if entry.rechecks && entry.judged < advice {
            return Some(id);
        }
        let Role::Make(_) = entry.role else { return None };
        let mut stale = None;
        for &(user, _) in entry.users() {
            if depth < DEPTH && self.standing(user, depth + 1).is_some() {
                stale = Some(self.stale(user, advice, depth + 1)?);
            }
        }
        stale
    }

    /// Where a job is, for a caller.
    pub(crate) fn where_is(&self, id: JobId) -> Option<Place> {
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
            Kind::News if !entry.wants().iter().any(|bound| bound.want.kind == Kind::Must) => 0,
            Kind::News => 1,
            Kind::Spec => 2,
        }
    }

    /// If the wants of this job are live: how urgent they are at most, and for which position.
    /// A batch or explorer stands for itself while it is filed. A filed maker stands where the most
    /// urgent live want stands that names it.
    pub(crate) fn standing(&self, id: JobId, depth: u32) -> Option<Urgency> {
        self.standing_of(id, self.ready(id), depth)
    }

    /// The same for a job that is known to be ready or not.
    fn standing_of(&self, id: JobId, ready: bool, depth: u32) -> Option<Urgency> {
        let entry = self.job(id)?;
        if !matches!(entry.at, At::Here(_)) || depth > DEPTH || ready {
            return None;
        }
        let Role::Make(_) = entry.role else {
            return Some((0, entry.rows.start));
        };
        let user = |&(user, place): &(JobId, u32)| {
            let (class, position) = self.standing(user, depth + 1)?;
            let entry = self.job(user)?;
            let bound = entry.wants().get(place as usize)?;
            Some((class.max(Self::class(entry, bound.want.kind)), position))
        };
        entry.users().iter().filter_map(user).min()
    }

    /// How urgent a run is, if it may be issued now.
    pub(crate) fn urgency(&self, id: RunId) -> Option<Urgency> {
        let run = self.run(id)?;
        if !matches!(run.state, RunState::Queued) {
            return None;
        }
        let (class, position) = self.standing(run.job, 0)?;
        let entry = self.job(run.job)?;
        let tied = entry.wants().iter().filter(|bound| bound.source == Source::Run(id));
        let own = tied.map(|bound| Self::class(entry, bound.want.kind)).min()?;
        Some((class.max(own), position))
    }

    /// Where a job stands among the ready and the finished: makers in front, then by first row.
    pub(crate) fn position(entry: &Entry<J, V, E>) -> Position {
        if matches!(entry.role, Role::Make(_)) { (0, 0) } else { (1, entry.rows.start) }
    }

    /// Whether this job cannot do without the want at `place`, for itself or for a job that needs its value.
    pub(crate) fn needs(&self, id: JobId, place: u32, depth: u32) -> bool {
        let Some(entry) = self.job(id) else { return false };
        let must = entry.wants().get(place as usize).is_some_and(|bound| bound.want.kind == Kind::Must);
        must && self.needed(id, depth)
    }

    /// Whether some batch or explorer cannot do without this job: every one can do without a maker
    /// that only news and speculation name.
    pub(crate) fn needed(&self, id: JobId, depth: u32) -> bool {
        let Some(entry) = self.job(id) else { return false };
        match entry.role {
            Role::Make(_) if depth > DEPTH => false,
            Role::Make(_) => entry.users().iter().any(|&(user, place)| self.needs(user, place, depth + 1)),
            _ => true,
        }
    }

    /// Whether some job cannot do without this run.
    pub(crate) fn run_needed(&self, id: RunId) -> bool {
        let Some(run) = self.run(id) else { return false };
        let Some(entry) = self.job(run.job) else { return false };
        let tied = entry.wants().iter().any(|bound| bound.source == Source::Run(id) && bound.want.kind == Kind::Must);
        tied && self.needed(run.job, 0)
    }

    /// Whether this job is the first position or something that the first position cannot do without.
    pub(crate) fn heads(&self, id: JobId, depth: u32) -> bool {
        let Some(entry) = self.job(id) else { return false };
        match entry.role {
            Role::Make(_) => {
                let heads = |&(user, place): &(JobId, u32)| self.needs(user, place, depth + 1) && self.heads(user, depth + 1);
                depth < DEPTH && entry.users().iter().any(heads)
            }
            _ => self.order().first_key_value().is_some_and(|(_, head)| *head == id),
        }
    }

    /// The jobs that fail if `id` fails: itself, and if it is a maker those that must have its value.
    pub(crate) fn dependents(&self, id: JobId, depth: u32, into: &mut Vec<JobId>) {
        let Some(entry) = self.job(id) else { return };
        if into.contains(&id) || depth > DEPTH {
            return;
        }
        into.push(id);
        if let Role::Make(_) = entry.role {
            for &(user, place) in entry.users() {
                if self.needs(user, place, depth + 1) {
                    self.dependents(user, depth + 1, into);
                }
            }
        }
    }
}
