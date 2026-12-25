//! The changes: the only code that writes a job, a run, a flight or an index.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use super::{At, Bound, DEPTH, Entry, Flight, Run, RunState, Source, Table, spill};
use crate::ids::{FlightId, JobId, RunId, Slab, Span};
use crate::work::{Effects, Role};

impl<J, V, E> Table<J, V, E> {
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
