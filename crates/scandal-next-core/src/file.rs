//! Filing: how a job and its wants come to exist, change and go.

use alloc::vec::Vec;
use core::ops::Range;

use crate::bank::Teller;
use crate::ids::{JobId, RunId, Span};
use crate::state::State;
use crate::table::{At, Bound, Entry, RunState, Source};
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
            let known = if let Role::Make(name) = role { self.table.makers().get(&name).copied() } else { None };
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
        let mut entry = Entry::new(role, rows, job);
        (entry.cost, entry.room, entry.rechecks, entry.judged) = (cost, room, rechecks, advice);
        (self.table.add(entry), wants)
    }

    /// A job comes back from a worker, or a failed maker gets a new recipe. Its old wants stay for `tie`.
    fn refile(&mut self, id: JobId, filing: Filing<J>, advice: u64, fx: &mut Effects<J, V, E>) -> Vec<Want> {
        let Filing { job, rows, wants, room, cost, rechecks } = filing;
        if self.job(id).is_none() {
            fx.jobs.push(job);
            return Vec::new();
        }
        let old = self.table.change(id, None, fx, |entry| {
            if !matches!(entry.role, Role::Make(_)) {
                entry.rows = rows;
            }
            (entry.cost, entry.room, entry.rechecks, entry.judged) = (cost, room, rechecks, advice);
            core::mem::replace(&mut entry.at, At::Here(job))
        });
        if let Some(old) = old {
            old.spill(fx);
        }
        wants
    }

    /// Ties the wants of a job to runs and makers, keeping the runs that its old wants had and that
    /// the new ones can use.
    fn tie(&mut self, bank: &mut impl Teller, id: JobId, wants: Vec<Want>, fx: &mut Effects<J, V, E>) -> Result<(), Fault> {
        if self.job(id).is_none() {
            return Ok(());
        }
        let mut tied: Vec<Bound> = Vec::with_capacity(wants.len());
        let mut fault = Ok(());
        let mut failed = None;
        for want in wants {
            let source = match want.key {
                Key::Bytes(span) => {
                    let old = self.job(id).map_or(&[][..], |entry| entry.wants());
                    let known = old.iter().chain(&tied).find_map(|bound| match bound.source {
                        Source::Run(run) if self.keeps(run, &span) => Some(run),
                        _ => None,
                    });
                    Source::Run(known.unwrap_or_else(|| self.table.add_run(span, id)))
                }
                Key::Value(name) => match self.table.makers().get(&name) {
                    Some(&maker) if maker != id => {
                        // A want that must have a value which failed, and whose report brought no new recipe.
                        if let (Kind::Must, Some(At::Made(Err(error)))) = (want.kind, self.job(maker).map(|entry| &entry.at)) {
                            failed = Some(error.clone());
                        }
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
        self.table.change(id, Some(tied), fx, |_| ());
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

    /// Lets go of kept makers that have failed, and of the oldest beyond the number to keep.
    pub(crate) fn trim_kept(&mut self, fx: &mut Effects<J, V, E>) {
        let failed = |state: &Self, id: &JobId| state.job(*id).is_some_and(|entry| matches!(entry.at, At::Made(Err(_))));
        while let Some(id) = self.table.kept().iter().copied().find(|id| failed(self, id)) {
            self.remove(id, fx);
        }
        while self.table.kept().len() > self.config.keep {
            let Some(&oldest) = self.table.kept().front() else { break };
            self.remove(oldest, fx);
        }
    }

    /// Takes a job out with its wants, and lets go of its payload.
    pub(crate) fn remove(&mut self, id: JobId, fx: &mut Effects<J, V, E>) {
        if let Some(at) = self.table.remove(id, fx) {
            at.spill(fx);
        }
    }
}
