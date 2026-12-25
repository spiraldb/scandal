//! The changes: the only code that writes a job, a run, a flight or an index.

use alloc::collections::BTreeSet;
use alloc::vec::Vec;

use super::{At, Bound, DEPTH, Entry, Flight, List, Position, Run, RunState, Source, Stand, Table, spill};
use crate::ids::{FlightId, JobId, RunId, Slab, Span};
use crate::work::{Effects, Role};

impl<J, V, E> Table<J, V, E> {
    /// Adds a job. It stands in no index but that of the makers until the change that ties its wants.
    pub(crate) fn add(&mut self, entry: Entry<J, V, E>) -> JobId {
        let name = if let Role::Make(name) = entry.role { Some(name) } else { None };
        let id = JobId(self.jobs.insert(entry));
        if let Some(name) = name {
            self.makers.insert(name, id);
        }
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
        let entry = self.jobs.get_mut(id.0)?;
        let made = matches!(entry.at, At::Made(_));
        let result = change(entry);
        let made = made != matches!(entry.at, At::Made(_));
        let old = wants.map(|wants| core::mem::replace(&mut entry.wants, wants));
        if let Some(old) = &old {
            self.retie(id, old, fx);
        }
        if self.place(id) | old.is_some() {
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

    /// The one way to change a run. Its place in the queue and in its flight follows, and its job.
    pub(crate) fn change_run<R>(&mut self, id: RunId, change: impl FnOnce(&mut Run<V, E>) -> R) -> Option<R> {
        let flying = |run: &Run<V, E>| if let RunState::Flying(flight) = run.state { Some(flight) } else { None };
        let run = self.runs.get_mut(id.0)?;
        let (job, was) = (run.job, flying(run));
        let result = change(run);
        let now = flying(run);
        if was != now {
            if let Some(flight) = was.and_then(|flight| self.flights.get_mut(flight.0)) {
                flight.runs.retain(|run| *run != id);
            }
            if let Some(flight) = now.and_then(|flight| self.flights.get_mut(flight.0)) {
                flight.runs.push(id);
            }
        }
        self.rekey(id);
        self.refresh(job, 0);
        Some(result)
    }

    /// Takes a job out with its wants, and returns where its payload was. Only a maker that no want
    /// names may go.
    pub(crate) fn remove(&mut self, id: JobId, fx: &mut Effects<J, V, E>) -> Option<At<J, V, E>> {
        self.change(id, Some(Vec::new()), fx, |_| ())?;
        self.stand_at(id, Stand::default());
        let entry = self.jobs.remove(id.0)?;
        if let Role::Make(name) = entry.role {
            self.makers.remove(&name);
        }
        Some(entry.at)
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
        let want = |table: &Self, place: usize| table.jobs.get(id.0).and_then(|entry| entry.wants.get(place)).copied();
        for place in 0.. {
            let Some(bound) = want(self, place) else { break };
            let user = (id, u32::try_from(place).unwrap_or(u32::MAX));
            if let Some(maker) = maker(&bound).and_then(|maker| self.jobs.get_mut(maker.0)) {
                maker.users.push(user);
            }
        }
        for bound in old {
            let Source::Run(run) = bound.source else { continue };
            let named = |bound: &Bound| bound.source == Source::Run(run);
            if self.jobs.get(id.0).is_some_and(|entry| entry.wants.iter().any(named)) {
                continue;
            }
            self.unqueue(run);
            if let Some(Run { state: RunState::Here(result), .. }) = self.runs.remove(run.0) {
                spill(result, fx);
            }
        }
    }

    /// Puts a job into the indexes where the answers say it belongs. Returns whether its standing
    /// changed, which is what its runs and the makers it names follow.
    fn place(&mut self, id: JobId) -> bool {
        let now = self.stand(id);
        self.stand_at(id, now)
    }

    /// Moves a job from the stand it has to `now`, touching only the indexes whose key differs.
    fn stand_at(&mut self, id: JobId, now: Stand) -> bool {
        let Some(entry) = self.jobs.get_mut(id.0) else { return false };
        let was = core::mem::replace(&mut entry.stand, now);
        if was.order != now.order {
            if let Some(key) = was.order {
                self.order.remove(&key);
            }
            if let Some(key) = now.order {
                self.order.insert(key, id);
            }
        }
        if was.list != now.list {
            if let Some((list, position)) = was.list {
                self.list(list).remove(&(position, id));
            }
            if let Some((list, position)) = now.list {
                self.list(list).insert((position, id));
            }
        }
        self.out = self.out + usize::from(now.out) - usize::from(was.out);
        match (was.kept, now.kept) {
            (false, true) => self.kept.push_back(id),
            (true, false) => self.kept.retain(|kept| *kept != id),
            _ => {}
        }
        was.standing != now.standing
    }

    fn list(&mut self, list: List) -> &mut BTreeSet<(Position, JobId)> {
        match list {
            List::Work => &mut self.work,
            List::Interest => &mut self.interest,
            List::Finished => &mut self.finished,
        }
    }

    /// Puts a job where the answers now say, and what stands below it if its standing changed.
    fn refresh(&mut self, id: JobId, depth: u32) {
        if self.place(id) {
            self.below(id, depth);
        }
    }

    /// Puts the runs of a job and the makers it names where the answers now say: they stand where it stands.
    fn below(&mut self, id: JobId, depth: u32) {
        for at in 0.. {
            match self.jobs.get(id.0).and_then(|entry| entry.wants.get(at)).map(|bound| bound.source) {
                Some(Source::Run(run)) => self.rekey(run),
                Some(Source::Maker(maker)) if depth < DEPTH => self.refresh(maker, depth + 1),
                Some(_) => {}
                None => break,
            }
        }
    }

    /// Takes a run out of the queue and out of its flight.
    fn unqueue(&mut self, id: RunId) {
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
