//! Settling: what arrives, what is made, what fails, what is finished and handed out, and the end.

use alloc::vec::Vec;

use crate::bank::Teller;
use crate::ids::{JobId, RunId, Who};
use crate::state::{Front, State};
use crate::table::{At, RunState, Source, spill};
use crate::work::{Effects, Fault, Kind, Next, Output, Role, Stop};

impl<J, V: Clone, E: Clone> State<J, V, E> {
    /// The bytes of a run have come, or will not.
    pub(crate) fn settle(&mut self, bank: &mut impl Teller, id: RunId, result: Result<V, E>, fx: &mut Effects<J, V, E>) {
        let Some(job) = self.run(id).map(|run| run.job) else { return spill(result, fx) };
        let error = result.as_ref().err().cloned();
        self.table.change_run(id, |run| run.state = RunState::Here(result));
        let Some(error) = error else { return };
        let must = |bound: &crate::table::Bound| bound.source == Source::Run(id) && bound.want.kind == Kind::Must;
        if self.job(job).is_some_and(|entry| entry.wants().iter().any(must)) {
            self.failing(bank, job, error, fx);
        } else {
            fx.errors.push(error);
        }
    }

    /// A job cannot go on: one of the wants it must have has failed.
    pub(crate) fn failing(&mut self, bank: &mut impl Teller, id: JobId, error: E, fx: &mut Effects<J, V, E>) {
        match self.job(id).map(|entry| entry.role) {
            Some(Role::Make(_)) => self.made(bank, id, Err(error), fx),
            Some(_) => self.fail(bank, id, error, fx),
            None => fx.errors.push(error),
        }
    }

    /// A shared value is made, or has failed. The jobs that must have a value that failed fail with it.
    pub(crate) fn made(&mut self, bank: &mut impl Teller, id: JobId, result: Result<V, E>, fx: &mut Effects<J, V, E>) {
        if self.job(id).is_none() {
            return spill(result, fx);
        }
        let error = result.as_ref().err().cloned();
        let old = self.table.change(id, Some(Vec::new()), fx, |entry| core::mem::replace(&mut entry.at, At::Made(result)));
        if let Some(old) = old {
            old.spill(fx);
        }
        let Some(error) = error else { return };
        let users = self.job(id).map_or(Vec::new(), |entry| entry.users().to_vec());
        for (user, place) in users {
            let must = |bound: &crate::table::Bound| bound.source == Source::Maker(id) && bound.want.kind == Kind::Must;
            if self.job(user).and_then(|entry| entry.wants().get(place as usize)).is_some_and(must) {
                self.failing(bank, user, error.clone(), fx);
            }
        }
        fx.errors.push(error);
    }

    /// A job with rows has failed. Under an ordered limit the failure waits for its turn; otherwise
    /// the scan ends here.
    pub(crate) fn fail(&mut self, bank: &mut impl Teller, id: JobId, error: E, fx: &mut Effects<J, V, E>) {
        if self.remaining.is_some() && self.config.ordered {
            self.finish(id, Err(error), fx);
        } else {
            self.stop(bank, Err(Stop::Failed(error)), fx);
        }
    }

    /// A job with rows is done: its rows or its failure wait for their turn, and its wants go.
    pub(crate) fn finish(&mut self, id: JobId, result: Result<(V, u64), E>, fx: &mut Effects<J, V, E>) {
        if self.job(id).is_none() {
            return spill(result.map(|(value, _)| value), fx);
        }
        let old = self.table.change(id, Some(Vec::new()), fx, |entry| core::mem::replace(&mut entry.at, At::Finished(result)));
        if let Some(old) = old {
            old.spill(fx);
        }
    }

    /// Hands out the rows whose turn it is, or ends the scan with the failure whose turn it is.
    pub(crate) fn deliver(&mut self, bank: &mut impl Teller, who: Who, fx: &mut Effects<J, V, E>) -> Option<Next<J, V, E>> {
        let id = self.due()?;
        let failed = matches!(self.job(id)?.at, At::Finished(Err(_)));
        if failed {
            if let Some(At::Finished(Err(error))) = self.table.remove(id, fx) {
                self.stop(bank, Err(Stop::Failed(error)), fx);
            }
            return self.end.clone().map(Next::Done);
        }
        let sequence = bank.deliver(0, who)?;
        let at = self.job(id)?.rows.start;
        let Some(At::Finished(Ok((value, made)))) = self.table.remove(id, fx) else { return None };
        let rows = self.remaining.map_or(made, |remaining| remaining.min(made));
        self.remaining = self.remaining.map(|remaining| remaining - rows);
        Some(Next::Output(Output { value, rows, at, sequence }))
    }

    /// Under a limit: lets go of every job whose rows can no longer be handed out, because finished
    /// rows that come before it fill the limit. Without order every finished row comes before.
    pub(crate) fn trim(&mut self, fx: &mut Effects<J, V, E>) {
        let Some(remaining) = self.remaining else { return };
        let rows = |id: &JobId| match self.job(*id).map(|entry| &entry.at) {
            Some(At::Finished(Ok((_, rows)))) => Some(*rows),
            _ => None,
        };
        let order = self.table.order();
        let mut certain = if self.config.ordered { 0 } else { order.values().filter_map(rows).sum() };
        let mut late = Vec::new();
        for id in order.values() {
            if certain >= remaining && (self.config.ordered || rows(id).is_none()) {
                late.push(*id);
            } else if self.config.ordered {
                certain += rows(id).unwrap_or(0);
            }
        }
        for id in late {
            self.remove(id, fx);
        }
    }

    /// Ends the scan. The first end stands. Everything goes to the caller but the flights, which stay
    /// until they land, and every sleeper is woken.
    pub(crate) fn stop(&mut self, bank: &mut impl Teller, end: Result<(), Stop<E>>, fx: &mut Effects<J, V, E>) {
        if self.end.is_some() {
            if let Err(Stop::Failed(error)) = end {
                fx.errors.push(error);
            }
            return;
        }
        self.end = Some(end);
        bank.end(&mut fx.wake);
        fx.wake.append(&mut self.sleepers);
        fx.jobs.extend(self.root.drain(..).map(|new| new.filing.job));
        self.table.clear(fx);
    }

    /// Whether jobs remain and nothing can ever move them: none is ready, out or due, and no read is
    /// queued for a live want or in the air for anybody.
    fn stuck(&self) -> bool {
        let moving = self.table.out() > 0 || self.offers() || self.table.flights().any(|(_, flight)| !flight.runs.is_empty());
        !moving && !self.table.order().is_empty()
    }

    /// What stood first on offer when a transition began, if anybody sleeps.
    pub(crate) fn mark(&self) -> Option<Front> {
        (!self.sleepers.is_empty()).then(|| self.front())
    }

    /// What every transition does last: lets go of what a limit or the number of kept makers no
    /// longer allows, ends a scan that has nothing left or is stuck, and wakes the sleepers if
    /// something else stands first on offer than when it began.
    pub(crate) fn close(&mut self, bank: &mut impl Teller, before: Option<Front>, fx: &mut Effects<J, V, E>) {
        if self.end.is_none() {
            self.trim(fx);
            self.trim_kept(fx);
            if self.table.order().is_empty() && self.root.is_empty() {
                self.stop(bank, Ok(()), fx);
            } else if self.stuck() {
                self.stop(bank, Err(Stop::Fault(Fault::Stuck)), fx);
            }
        }
        let Some(before) = before else { return };
        let now = self.front();
        let new = (now.0.is_some() && now.0 != before.0) || (now.1.is_some() && now.1 != before.1) || (now.2.is_some() && now.2 != before.2);
        if new {
            fx.wake.append(&mut self.sleepers);
        }
    }
}
