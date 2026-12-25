//! Choosing: which reads a caller may perform now, and which jobs it takes.

use alloc::vec::Vec;
use core::ops::Bound::{Excluded, Unbounded};

use crate::bank::{Lack, Teller};
use crate::ids::{Id, JobId, RunId, Span};
use crate::state::State;
use crate::table::{At, RunState, Source};
use crate::work::{Caller, Effects, Issue, Task};

/// The smallest id, for the lower end of a range of places.
const FIRST: RunId = RunId(Id { index: 0, generation: 0 });

fn bytes(span: Span) -> usize {
    usize::try_from(span.len()).unwrap_or(usize::MAX)
}

impl<J, V: Clone, E: Clone> State<J, V, E> {
    /// Issues reads for the caller, most urgent first, as long as the bank has slots and pays.
    /// A run whose job would have to be judged again under the caller's bounds is not issued; the job
    /// goes to `again`. A read joins its neighbours only if the bank has the memory for them too. A
    /// refusal stops there, so that later positions do not pass earlier ones, and leaves the missing
    /// bytes in `short` if memory was refused. Only a caller on debt goes on past a refusal of
    /// memory, as far as the runs of the first position reach.
    pub(crate) fn issue(&mut self, bank: &mut impl Teller, caller: Caller, again: &mut Vec<JobId>, short: &mut Option<usize>) -> Vec<Issue> {
        let mut issues = Vec::new();
        let head = self.head().and_then(|head| self.job(head)).map(|entry| (0, entry.rows.start));
        let mut after = None;
        while issues.len() < caller.reads {
            let next = match after {
                None => self.table.dispatch().first().copied(),
                Some(last) => self.table.dispatch().range((Excluded(last), Unbounded)).next().copied(),
            };
            let Some((urgency, seed)) = next else { break };
            after = Some((urgency, seed));
            let Some(run) = self.run(seed) else { continue };
            if let Some(stale) = self.table.stale(run.job, caller.advice, 0) {
                if !again.contains(&stale) {
                    again.push(stale);
                }
                continue;
            }
            let own = run.span;
            let debt = caller.debt && urgency.0 == 0 && self.table.heads(run.job, 0);
            let (span, runs) = if debt || run.alone { (own, alloc::vec![seed]) } else { self.join(seed, own, caller.advice) };
            let drawn = match bank.fly(bytes(own), bytes(span) - bytes(own), debt, caller.who) {
                Ok(drawn) => drawn,
                Err(lack) => {
                    if lack == Lack::Memory {
                        *short = Some(bytes(own));
                    }
                    if lack == Lack::Memory && caller.debt && Some(urgency) == head {
                        continue;
                    }
                    break;
                }
            };
            let (span, runs) = if drawn == bytes(span) { (span, runs) } else { (own, alloc::vec![seed]) };
            let flight = self.table.add_flight(runs.len() > 1);
            for id in runs {
                self.table.change_run(id, |run| run.state = RunState::Flying(flight));
            }
            issues.push(Issue { flight, span, drawn });
        }
        issues
    }

    /// The seed and its neighbours in the queue that lie no further than the gap from what is joined
    /// so far, to both sides, up to the most bytes of a joined read. Runs that are read alone or
    /// would have to be judged again stay out.
    fn join(&self, seed: RunId, mut span: Span, advice: u64) -> (Span, Vec<RunId>) {
        let gap = self.config.gap;
        let mut runs = alloc::vec![seed];
        let joins = |state: &Self, id: RunId| {
            state.run(id).filter(|run| !run.alone && state.table.stale(run.job, advice, 0).is_none()).map(|run| run.span)
        };
        loop {
            let before = runs.len();
            for &(object, start, id) in self.table.places().range((span.object, span.start, FIRST)..) {
                if object != span.object || start > span.end.saturating_add(gap) {
                    break;
                }
                let Some(other) = joins(self, id).filter(|_| !runs.contains(&id)) else { continue };
                if other.end.max(span.end) - span.start <= self.config.join {
                    span.end = span.end.max(other.end);
                    runs.push(id);
                }
            }
            for &(object, _, id) in self.table.places().range(..(span.object, span.start, FIRST)).rev() {
                let Some(other) = joins(self, id).filter(|_| object == span.object) else { break };
                if other.end.saturating_add(gap) < span.start || span.end.max(other.end) - other.start > self.config.join {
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

    /// Takes the jobs to judge again, and a packet of ready jobs: makers first, then batches by
    /// position, then explorers as far as they may be started, until the packet holds its time of
    /// work, and one job only under a limit. The room of a ready job is drawn as it is taken, and a
    /// refusal ends the packet. A caller on debt takes the first position and the makers that it
    /// cannot do without before anything that could be refused.
    pub(crate) fn take(
        &mut self,
        bank: &mut impl Teller,
        caller: Caller,
        again: Vec<JobId>,
        short: &mut Option<usize>,
        fx: &mut Effects<J, V, E>,
    ) -> Vec<Task<J, V, E>> {
        let mut tasks = Vec::new();
        for id in again {
            tasks.extend(self.hand(id, 0, fx));
        }
        let (one, mut cost) = (self.remaining.is_some(), 0);
        let owed = if caller.debt { self.owed() } else { Vec::new() };
        let mut owed = owed.into_iter();
        while tasks.is_empty() || (cost < self.config.packet && !one) {
            let debt = owed.next();
            let Some(id) = debt.or_else(|| self.next()) else { break };
            let Some(entry) = self.job(id) else { break };
            let (room, price) = (entry.room, entry.cost.max(1));
            if room > 0 && !bank.draw(room, debt.is_some(), caller.who) {
                *short = Some(room);
                break;
            }
            tasks.extend(self.hand(id, room, fx));
            cost += price;
        }
        tasks
    }

    /// The ready jobs that debt is for: the makers that the first position cannot do without, and
    /// the first position itself.
    fn owed(&self) -> Vec<JobId> {
        let makers = self.table.work().iter().take_while(|(position, _)| position.0 == 0).map(|&(_, id)| id);
        let makers = makers.filter(|id| self.table.heads(*id, 0));
        makers.chain(self.head().filter(|head| self.table.ready(*head))).collect()
    }

    /// Moves a job that is here to its caller, with a copy of what its wants have.
    fn hand(&mut self, id: JobId, room: usize, fx: &mut Effects<J, V, E>) -> Option<Task<J, V, E>> {
        let entry = self.job(id)?;
        if !matches!(entry.at, At::Here(_)) {
            return None;
        }
        let have = entry.wants().iter().map(|bound| match bound.source {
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
        let At::Here(job) = self.table.change(id, None, fx, |entry| core::mem::replace(&mut entry.at, At::Out))? else { return None };
        Some(Task { id, job, have, room })
    }
}
