//! Choosing: which reads a caller may perform now, and which jobs it takes.

use alloc::vec::Vec;

use crate::bank::Teller;
use crate::ids::{FlightId, Id, JobId, RunId, Span};
use crate::state::{At, Flight, RunState, Source, State};
use crate::work::{Caller, Issue, Task};

/// The smallest id, for the lower end of a range of places.
const FIRST: RunId = RunId(Id { index: 0, generation: 0 });

impl<J, V: Clone, E: Clone> State<J, V, E> {
    /// Issues reads for the caller, most urgent first, as long as the bank pays and has slots.
    /// A run whose job would have to be judged again under the caller's bounds is not issued; the job
    /// goes to `again`. A refusal of memory stops there, so that later positions do not pass earlier
    /// ones, and leaves the missing bytes in `short`.
    pub(crate) fn issue(
        &mut self,
        bank: &mut impl Teller,
        caller: Caller,
        again: &mut Vec<JobId>,
        short: &mut Option<usize>,
        wake: &mut Vec<crate::ids::Who>,
    ) -> Vec<Issue> {
        let mut issues = Vec::new();
        let mut after = None;
        while issues.len() < caller.reads {
            let next = match after {
                None => self.dispatch.first().copied(),
                Some(last) => self.dispatch.range((core::ops::Bound::Excluded(last), core::ops::Bound::Unbounded)).next().copied(),
            };
            let Some((urgency, seed)) = next else { break };
            let Some(run) = self.run(seed) else { break };
            if let Some(stale) = self.stale(run.job, caller.advice, 0) {
                if !again.contains(&stale) {
                    again.push(stale);
                }
                after = Some((urgency, seed));
                continue;
            }
            let debt = caller.debt && urgency.0 == 0 && self.heads(run.job, 0);
            let (span, runs) = if debt || run.alone { (run.span, alloc::vec![seed]) } else { self.join(seed, run.span, caller.advice) };
            let bytes = usize::try_from(span.len()).unwrap_or(usize::MAX);
            if !bank.draw(bytes, debt, caller.who) {
                *short = Some(bytes);
                break;
            }
            if !bank.slot(caller.who) {
                bank.give(bytes, wake);
                break;
            }
            let joined = runs.len() > 1;
            let flight = FlightId(self.flights.insert(Flight { runs: runs.clone(), joined }));
            for id in runs {
                let Some(run) = self.runs.get_mut(id.0) else { continue };
                run.state = RunState::Flying(flight);
                if let Some(key) = run.key.take() {
                    self.dispatch.remove(&(key, id));
                    self.places.remove(&(run.span.object, run.span.start, id));
                }
            }
            issues.push(Issue { flight, span, drawn: bytes });
            after = None;
        }
        issues
    }

    /// The seed and its neighbours in the queue that lie no further than the gap from what is joined
    /// so far, to both sides. Runs that are read alone or would have to be judged again stay out.
    fn join(&self, seed: RunId, mut span: Span, advice: u64) -> (Span, Vec<RunId>) {
        let gap = self.config.gap;
        let mut runs = alloc::vec![seed];
        let joins = |state: &Self, id: RunId| state.run(id).filter(|run| !run.alone && state.stale(run.job, advice, 0).is_none()).map(|run| run.span);
        loop {
            let before = runs.len();
            for &(object, start, id) in self.places.range((span.object, span.start, FIRST)..) {
                if object != span.object || start > span.end.saturating_add(gap) {
                    break;
                }
                if let (false, Some(other)) = (runs.contains(&id), joins(self, id)) {
                    span.end = span.end.max(other.end);
                    runs.push(id);
                }
            }
            for &(object, _, id) in self.places.range(..(span.object, span.start, FIRST)).rev() {
                let Some(other) = joins(self, id).filter(|_| object == span.object) else { break };
                if other.end.saturating_add(gap) < span.start {
                    break;
                }
                span.start = other.start;
                span.end = span.end.max(other.end);
                runs.push(id);
            }
            if runs.len() == before {
                return (span, runs);
            }
        }
    }

    /// Takes the jobs to judge again, or else a packet of ready jobs: makers first, then batches by
    /// position, then explorers as far as they may be started, until the packet holds its time of
    /// work, and one job only under a limit. The room of a ready job is drawn as it is taken.
    pub(crate) fn take(
        &mut self,
        bank: &mut impl Teller,
        caller: Caller,
        again: Vec<JobId>,
        short: &mut Option<usize>,
    ) -> Vec<Task<J, V, E>> {
        let mut tasks = Vec::new();
        for id in again {
            tasks.extend(self.hand(id, 0));
        }
        let mut cost = 0;
        while tasks.is_empty() || (cost < self.config.packet && self.remaining.is_none()) {
            let Some((_, id)) = self.work.first().copied().or_else(|| self.startable()) else { break };
            let Some(entry) = self.job(id) else { break };
            let (room, price) = (entry.room, entry.cost.max(1));
            if room > 0 && !bank.draw(room, caller.debt && self.heads(id, 0), caller.who) {
                *short = Some(room);
                break;
            }
            tasks.extend(self.hand(id, room));
            cost += price;
        }
        tasks
    }

    /// Moves a job that is here to its caller, with a copy of what its wants have.
    fn hand(&mut self, id: JobId, room: usize) -> Option<Task<J, V, E>> {
        let entry = self.jobs.get_mut(id.0)?;
        if !matches!(entry.at, At::Here(_)) {
            return None;
        }
        let At::Here(job) = core::mem::replace(&mut entry.at, At::Out) else { return None };
        self.out += 1;
        let entry = self.job(id)?;
        let have = entry.wants.iter().map(|bound| match bound.source {
            Source::Run(run) => match &self.run(run)?.state {
                RunState::Here(result) => Some(result.clone()),
                _ => None,
            },
            Source::Maker(maker) => match &self.job(maker)?.at {
                At::Made(result) => Some(result.clone()),
                _ => None,
            },
            Source::Nothing => None,
        });
        let have = have.collect();
        self.touch(id);
        Some(Task { id, job, have, room })
    }
}
