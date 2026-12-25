//! Settling: what arrives, what is made, what fails, what is finished and handed out, and the end.

use alloc::vec::Vec;

use crate::bank::Teller;
use crate::ids::{JobId, RunId, Who};
use crate::state::{At, RunState, Source, State};
use crate::work::{Effects, Fault, Kind, Next, Output, Role, Stop};

impl<J, V: Clone, E: Clone> State<J, V, E> {
    /// The bytes of a run have come, or will not.
    pub(crate) fn settle(&mut self, bank: &mut impl Teller, id: RunId, result: Result<V, E>, fx: &mut Effects<J, V, E>) {
        let Some(run) = self.runs.get_mut(id.0) else {
            match result {
                Ok(value) => fx.values.push(value),
                Err(error) => fx.errors.push(error),
            }
            return;
        };
        let (job, error) = (run.job, result.as_ref().err().cloned());
        run.state = RunState::Here(result);
        self.touch(job);
        let Some(error) = error else { return };
        let must = |entry: &crate::state::Entry<J, V, E>| {
            entry.wants.iter().any(|bound| bound.source == Source::Run(id) && bound.want.kind == Kind::Must)
        };
        if self.job(job).is_some_and(must) {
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

    /// A shared value is made, or has failed. Every job that names it is looked at again, and those
    /// that must have a value that failed fail with it.
    pub(crate) fn made(&mut self, bank: &mut impl Teller, id: JobId, result: Result<V, E>, fx: &mut Effects<J, V, E>) {
        let Some(entry) = self.jobs.get_mut(id.0) else {
            match result {
                Ok(value) => fx.values.push(value),
                Err(error) => fx.errors.push(error),
            }
            return;
        };
        let error = result.as_ref().err().cloned();
        let old = core::mem::replace(&mut entry.at, At::Made(result));
        let wants = core::mem::take(&mut entry.wants);
        let users = entry.users.clone();
        match old {
            At::Here(job) => fx.jobs.push(job),
            At::Out => self.out -= 1,
            At::Made(Ok(value)) | At::Finished(Ok((value, _))) => fx.values.push(value),
            At::Made(Err(error)) | At::Finished(Err(error)) => fx.errors.push(error),
        }
        self.release(id, wants, &[], fx);
        self.touch(id);
        self.unused(id);
        for (user, place) in users {
            self.touch(user);
            let must = |entry: &crate::state::Entry<J, V, E>| {
                let bound = entry.wants.get(place as usize);
                bound.is_some_and(|bound| bound.source == Source::Maker(id) && bound.want.kind == Kind::Must)
            };
            if let (Some(error), true) = (&error, self.job(user).is_some_and(must)) {
                self.failing(bank, user, error.clone(), fx);
            }
        }
        fx.errors.extend(error);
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
        let Some(entry) = self.jobs.get_mut(id.0) else {
            match result {
                Ok((value, _)) => fx.values.push(value),
                Err(error) => fx.errors.push(error),
            }
            return;
        };
        let old = core::mem::replace(&mut entry.at, At::Finished(result));
        let wants = core::mem::take(&mut entry.wants);
        let key = (Self::position(entry), id);
        match old {
            At::Here(job) => fx.jobs.push(job),
            At::Out => self.out -= 1,
            At::Made(Ok(value)) | At::Finished(Ok((value, _))) => fx.values.push(value),
            At::Made(Err(error)) | At::Finished(Err(error)) => fx.errors.push(error),
        }
        self.release(id, wants, &[], fx);
        self.touch(id);
        self.finished.insert(key);
    }

    /// Hands out the rows whose turn it is, or ends the scan with the failure whose turn it is.
    pub(crate) fn deliver(&mut self, bank: &mut impl Teller, who: Who, fx: &mut Effects<J, V, E>) -> Option<Next<J, V, E>> {
        let id = self.due()?;
        let failed = matches!(self.job(id)?.at, At::Finished(Err(_)));
        if failed {
            if let Some(At::Finished(Err(error))) = self.take_out(id, fx) {
                self.stop(bank, Err(Stop::Failed(error)), fx);
            }
            return self.end.clone().map(Next::Done);
        }
        let sequence = bank.deliver(0, who)?;
        let at = self.job(id)?.rows.start;
        let Some(At::Finished(Ok((value, made)))) = self.take_out(id, fx) else { return None };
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
        let mut certain = if self.config.ordered { 0 } else { self.order.values().filter_map(rows).sum() };
        let mut late = Vec::new();
        for id in self.order.values() {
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
    /// until they land.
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
        for entry in self.jobs.drain() {
            match entry.at {
                At::Here(job) => fx.jobs.push(job),
                At::Out => {}
                At::Made(Ok(value)) | At::Finished(Ok((value, _))) => fx.values.push(value),
                At::Made(Err(error)) | At::Finished(Err(error)) => fx.errors.push(error),
            }
        }
        for run in self.runs.drain() {
            match run.state {
                RunState::Here(Ok(value)) => fx.values.push(value),
                RunState::Here(Err(error)) => fx.errors.push(error),
                RunState::Queued | RunState::Flying(_) => {}
            }
        }
        for (_, flight) in self.flights.iter_mut() {
            flight.runs.clear();
        }
        self.order.clear();
        self.makers.clear();
        self.work.clear();
        self.interest.clear();
        self.dispatch.clear();
        self.places.clear();
        self.finished.clear();
        self.kept.clear();
        self.out = 0;
    }

    /// Whether jobs remain and nothing can ever move them: none is ready, out or due, and no read is
    /// queued for a live want or in the air for anybody.
    fn stuck(&self) -> bool {
        let moving = self.out > 0 || self.offers() || self.flights.iter().any(|(_, flight)| !flight.runs.is_empty());
        !moving && !self.order.is_empty()
    }

    /// What every transition does last: lets go of what a limit or the number of kept makers no
    /// longer allows, ends a scan that has nothing left or is stuck, and wakes the sleepers if a step could give
    /// one of them something.
    pub(crate) fn close(&mut self, bank: &mut impl Teller, fx: &mut Effects<J, V, E>) {
        if self.end.is_none() {
            self.trim(fx);
            self.trim_kept(fx);
            if self.order.is_empty() && self.root.is_empty() {
                self.stop(bank, Ok(()), fx);
            } else if self.stuck() {
                self.stop(bank, Err(Stop::Fault(Fault::Stuck)), fx);
            }
        }
        if self.end.is_some() || self.offers() {
            fx.wake.append(&mut self.sleepers);
        }
    }
}
