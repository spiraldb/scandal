//! Filing: the one way a job, its wants and its reads come to exist, change and go.

use alloc::collections::{BTreeSet, VecDeque};
use alloc::vec::Vec;
use core::ops::Range;

use crate::bank::Teller;
use crate::ids::{JobId, RunId, Span};
use crate::state::{At, Bound, Entry, Run, RunState, Source, State, forget};
use crate::work::{Effects, Fault, Filing, Key, Kind, New, Role, Want};

impl<J, V: Clone, E: Clone> State<J, V, E> {
    /// Files new jobs, and before them the job that reports them if it goes on. All of them must lie
    /// inside `within`, apart and in rising order. Makers come to exist before any want is tied, so a
    /// want can name a maker of the same report.
    pub(crate) fn file(
        &mut self,
        bank: &mut impl Teller,
        within: Option<Range<u64>>,
        again: Option<(JobId, Filing<J>)>,
        news: Vec<New<J>>,
        advice: u64,
        fx: &mut Effects<J, V, E>,
    ) -> Result<(), Fault> {
        if let Err(fault) = Self::apart(within, again.as_ref().map(|(_, filing)| &filing.rows), &news) {
            fx.jobs.extend(again.map(|(_, filing)| filing.job));
            fx.jobs.extend(news.into_iter().map(|new| new.filing.job));
            return Err(fault);
        }
        let mut placed: Vec<(JobId, Vec<Want>)> = Vec::new();
        if let Some((id, filing)) = again {
            placed.push((id, self.refile(id, filing, advice, fx)));
        }
        for New { role, filing } in news {
            let known = if let Role::Make(name) = role { self.makers.get(&name).copied() } else { None };
            match known {
                // A value that failed is made again from the new recipe.
                Some(maker) if self.job(maker).is_some_and(|entry| matches!(entry.at, At::Made(Err(_)))) => {
                    placed.push((maker, self.refile(maker, filing, advice, fx)));
                }
                Some(_) => fx.jobs.push(filing.job),
                None => placed.push(self.insert(role, filing, advice)),
            }
        }
        let mut fault = Ok(());
        for (id, wants) in placed {
            fault = fault.and(self.tie(bank, id, wants, fx));
        }
        fault
    }

    /// Whether the rows of a report lie inside the job that made it, apart and in rising order.
    fn apart(within: Option<Range<u64>>, again: Option<&Range<u64>>, news: &[New<J>]) -> Result<(), Fault> {
        let rows = news.iter().filter(|new| !matches!(new.role, Role::Make(_))).map(|new| &new.filing.rows);
        let mut rows: Vec<&Range<u64>> = again.into_iter().chain(rows).collect();
        rows.sort_by_key(|rows| rows.start);
        let mut edge = within.as_ref().map_or(0, |within| within.start);
        for rows in rows {
            if rows.start < edge || rows.end < rows.start {
                return Err(Fault::Rows);
            }
            edge = rows.end.max(rows.start + 1);
        }
        match within {
            Some(within) if edge > within.end.max(within.start + 1) => Err(Fault::Rows),
            _ => Ok(()),
        }
    }

    /// A job that did not exist. Its wants are tied afterwards.
    fn insert(&mut self, role: Role, filing: Filing<J>, advice: u64) -> (JobId, Vec<Want>) {
        let Filing { job, rows, wants, room, cost, rechecks } = filing;
        let (start, at) = (rows.start, At::Here(job));
        let entry = Entry { role, rows, cost, room, rechecks, judged: advice, at, wants: Vec::new(), users: Vec::new() };
        let id = JobId(self.jobs.insert(entry));
        match role {
            Role::Make(name) => {
                self.makers.insert(name, id);
                self.kept.push_back(id);
            }
            Role::Batch | Role::Explore => {
                self.order.insert(start, id);
            }
        }
        (id, wants)
    }

    /// A job comes back from a worker, or a failed maker gets a new recipe. Its old wants stay for `tie`.
    fn refile(&mut self, id: JobId, filing: Filing<J>, advice: u64, fx: &mut Effects<J, V, E>) -> Vec<Want> {
        let Filing { job, rows, wants, room, cost, rechecks } = filing;
        let Some(entry) = self.jobs.get_mut(id.0) else {
            fx.jobs.push(job);
            return Vec::new();
        };
        let old = core::mem::replace(&mut entry.at, At::Here(job));
        let rowed = !matches!(entry.role, Role::Make(_));
        let moved = (rowed && entry.rows.start != rows.start).then_some((entry.rows.start, rows.start));
        if rowed {
            entry.rows = rows;
        }
        (entry.cost, entry.room, entry.rechecks, entry.judged) = (cost, room, rechecks, advice);
        match old {
            At::Out => self.out -= 1,
            At::Here(job) => fx.jobs.push(job),
            At::Made(Ok(value)) | At::Finished(Ok((value, _))) => fx.values.push(value),
            At::Made(Err(error)) | At::Finished(Err(error)) => fx.errors.push(error),
        }
        if let Some((old, new)) = moved {
            self.order.remove(&old);
            self.order.insert(new, id);
        }
        wants
    }

    /// Ties the wants of a job to runs and makers, keeping the runs that its old wants had and that
    /// the new ones can use, and lets go of the rest. Then puts the job where it now belongs.
    fn tie(&mut self, bank: &mut impl Teller, id: JobId, wants: Vec<Want>, fx: &mut Effects<J, V, E>) -> Result<(), Fault> {
        let Some(entry) = self.jobs.get_mut(id.0) else { return Ok(()) };
        let old = core::mem::take(&mut entry.wants);
        let mut tied: Vec<Bound> = Vec::with_capacity(wants.len());
        let mut fault = Ok(());
        let mut failed = None;
        for (place, want) in wants.into_iter().enumerate() {
            let place = u32::try_from(place).unwrap_or(u32::MAX);
            let source = match want.key {
                Key::Bytes(span) => {
                    let known = old.iter().chain(&tied).find_map(|bound| match bound.source {
                        Source::Run(run) if self.keeps(run, &span) => Some(run),
                        _ => None,
                    });
                    let state = RunState::Queued;
                    Source::Run(known.unwrap_or_else(|| RunId(self.runs.insert(Run { span, job: id, state, alone: false, key: None }))))
                }
                Key::Value(name) => match self.makers.get(&name) {
                    Some(&maker) if maker != id => {
                        if let Some(entry) = self.jobs.get_mut(maker.0) {
                            entry.users.push((id, place));
                            if let (Kind::Must, At::Made(Err(error))) = (want.kind, &entry.at) {
                                failed = Some(error.clone());
                            }
                        }
                        remove(&mut self.kept, maker);
                        Source::Maker(maker)
                    }
                    _ => {
                        fault = Err(Fault::Unnamed);
                        Source::Nothing
                    }
                },
            };
            tied.push(Bound { want, source });
        }
        let makers: Vec<JobId> = old.iter().filter_map(|bound| if let Source::Maker(maker) = bound.source { Some(maker) } else { None }).collect();
        self.release(id, old, &tied, fx);
        if let Some(entry) = self.jobs.get_mut(id.0) {
            entry.wants = tied;
        }
        self.touch(id);
        for maker in makers {
            self.touch(maker);
        }
        // A want that must have a value which failed, and whose report brought no new recipe.
        if let Some(error) = failed {
            self.failing(bank, id, error, fx);
        }
        fault
    }

    /// Whether a want for `span` can use this run of the same job: the same queued bytes, or bytes
    /// that are in the air or have come and cover it. Bytes that failed are read again.
    fn keeps(&self, run: RunId, span: &Span) -> bool {
        self.run(run).is_some_and(|run| match run.state {
            RunState::Queued => run.span == *span,
            RunState::Flying(_) | RunState::Here(Ok(_)) => run.span.contains(span),
            RunState::Here(Err(_)) => false,
        })
    }

    /// Lets go of wants that a job no longer has: queued runs go, flying ones land for nobody, bytes
    /// that are here go to the caller, and makers lose a user.
    pub(crate) fn release(&mut self, id: JobId, old: Vec<Bound>, kept: &[Bound], fx: &mut Effects<J, V, E>) {
        for (place, bound) in old.iter().enumerate() {
            match bound.source {
                Source::Run(run) if !kept.iter().any(|bound| bound.source == Source::Run(run)) => self.drop_run(run, fx),
                Source::Maker(maker) => {
                    let place = u32::try_from(place).unwrap_or(u32::MAX);
                    if let Some(entry) = self.jobs.get_mut(maker.0) {
                        forget(&mut entry.users, &(id, place));
                    }
                    self.unused(maker);
                }
                Source::Run(_) | Source::Nothing => {}
            }
        }
    }

    /// Takes a run out of every table.
    fn drop_run(&mut self, id: RunId, fx: &mut Effects<J, V, E>) {
        let Some(run) = self.runs.remove(id.0) else { return };
        if let Some(key) = run.key {
            self.dispatch.remove(&(key, id));
            self.places.remove(&(run.span.object, run.span.start, id));
        }
        match run.state {
            RunState::Queued => {}
            RunState::Flying(flight) => {
                if let Some(flight) = self.flights.get_mut(flight.0) {
                    forget(&mut flight.runs, &id);
                }
            }
            RunState::Here(Ok(value)) => fx.values.push(value),
            RunState::Here(Err(error)) => fx.errors.push(error),
        }
    }

    /// A maker that no want names goes on the list of those that are kept for a while.
    pub(crate) fn unused(&mut self, id: JobId) {
        let Some(entry) = self.job(id) else { return };
        let idle = entry.users.is_empty() && matches!(entry.role, Role::Make(_)) && !matches!(entry.at, At::Out);
        if idle && !self.kept.contains(&id) {
            self.kept.push_back(id);
            self.touch(id);
        }
    }

    /// Lets go of kept makers that have failed, and of the oldest beyond the number to keep.
    pub(crate) fn trim_kept(&mut self, fx: &mut Effects<J, V, E>) {
        let failed = |state: &Self, id: &JobId| state.job(*id).is_some_and(|entry| matches!(entry.at, At::Made(Err(_))));
        while let Some(at) = self.kept.iter().position(|id| failed(self, id)) {
            if let Some(id) = self.kept.remove(at) {
                self.remove(id, fx);
            }
        }
        while self.kept.len() > self.config.keep {
            if let Some(oldest) = self.kept.pop_front() {
                self.remove(oldest, fx);
            }
        }
    }

    /// Takes a job out of every table, with its wants, and lets go of its payload.
    pub(crate) fn remove(&mut self, id: JobId, fx: &mut Effects<J, V, E>) {
        match self.take_out(id, fx) {
            Some(At::Here(job)) => fx.jobs.push(job),
            Some(At::Made(Ok(value)) | At::Finished(Ok((value, _)))) => fx.values.push(value),
            Some(At::Made(Err(error)) | At::Finished(Err(error))) => fx.errors.push(error),
            Some(At::Out) | None => {}
        }
    }

    /// Takes a job out of every table, with its wants, and returns where its payload was.
    pub(crate) fn take_out(&mut self, id: JobId, fx: &mut Effects<J, V, E>) -> Option<At<J, V, E>> {
        let entry = self.jobs.get_mut(id.0)?;
        let wants = core::mem::take(&mut entry.wants);
        let position = Self::position(entry);
        self.work.remove(&(position, id));
        self.interest.remove(&(position, id));
        self.finished.remove(&(position, id));
        remove(&mut self.kept, id);
        self.release(id, wants, &[], fx);
        let entry = self.jobs.remove(id.0)?;
        match entry.role {
            Role::Make(name) => {
                self.makers.remove(&name);
            }
            Role::Batch | Role::Explore => {
                self.order.remove(&entry.rows.start);
            }
        }
        if matches!(entry.at, At::Out) {
            self.out -= 1;
        }
        Some(entry.at)
    }

    /// Puts a job where its wants now say it belongs: among the ready or not, and its queued runs in
    /// the queue or out of it. The makers that it names follow, because they stand where it stands.
    pub(crate) fn touch(&mut self, id: JobId) {
        self.touch_at(id, 0);
    }

    fn touch_at(&mut self, id: JobId, depth: u32) {
        let Some(entry) = self.job(id) else { return };
        let key = (Self::position(entry), id);
        let explores = matches!(entry.role, Role::Explore);
        let sources: Vec<Source> = entry.wants.iter().map(|bound| bound.source).collect();
        let ready = self.ready(id);
        set(&mut self.work, key, ready && !explores);
        set(&mut self.interest, key, ready && explores);
        for source in sources {
            match source {
                Source::Run(run) => self.queue(run),
                Source::Maker(maker) if depth < 16 => self.touch_at(maker, depth + 1),
                _ => {}
            }
        }
    }

    /// Puts a run into the queue under its urgency, or takes it out.
    pub(crate) fn queue(&mut self, id: RunId) {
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

fn set<T: Ord>(index: &mut BTreeSet<T>, key: T, member: bool) {
    if member {
        index.insert(key);
    } else {
        index.remove(&key);
    }
}

fn remove(kept: &mut VecDeque<JobId>, id: JobId) {
    if let Some(at) = kept.iter().position(|kept| *kept == id) {
        kept.remove(at);
    }
}
