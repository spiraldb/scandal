//! What an owner holds, and what a step could give.

use alloc::vec::Vec;

use crate::ids::{JobId, RunId, Who};
use crate::table::{At, Entry, Position, Run, Table};
use crate::work::{Config, New, Stop};

/// Everything an owner holds.
#[derive(Clone, Debug)]
pub(crate) struct State<J, V, E> {
    pub(crate) config: Config,
    pub(crate) table: Table<J, V, E>,
    /// The first jobs, until the first transition files them.
    pub(crate) root: Vec<New<J>>,
    /// Rows that may still be handed out under the limit.
    pub(crate) remaining: Option<u64>,
    pub(crate) end: Option<Result<(), Stop<E>>>,
    pub(crate) sleepers: Vec<Who>,
}

/// What stands first on offer: the rows that are due, the first read in the queue, the first ready job.
pub(crate) type Front = (Option<JobId>, Option<RunId>, Option<JobId>);

impl<J, V, E> State<J, V, E> {
    pub(crate) fn new(config: Config, root: Vec<New<J>>) -> Self {
        State { config, table: Table::new(), root, remaining: config.limit, end: None, sleepers: Vec::new() }
    }

    pub(crate) fn job(&self, id: JobId) -> Option<&Entry<J, V, E>> {
        self.table.job(id)
    }

    pub(crate) fn run(&self, id: RunId) -> Option<&Run<V, E>> {
        self.table.run(id)
    }

    /// The first position, if a job stands there.
    pub(crate) fn head(&self) -> Option<JobId> {
        self.table.order().first_key_value().map(|(_, head)| *head)
    }

    /// The explorer that may be started now, if any: the first ready one, while fewer jobs with rows
    /// than `ahead` have been started, or when it is the first position.
    pub(crate) fn startable(&self) -> Option<(Position, JobId)> {
        let &first = self.table.interest().first()?;
        let started = self.table.order().len() - self.table.interest().len();
        (started < self.config.ahead || self.head() == Some(first.1)).then_some(first)
    }

    /// The finished job whose turn it is.
    pub(crate) fn due(&self) -> Option<JobId> {
        if self.config.ordered {
            let head = self.head()?;
            return matches!(self.job(head)?.at, At::Finished(_)).then_some(head);
        }
        self.table.finished().first().map(|&(_, id)| id)
    }

    /// The ready job that a packet starts with: a maker, else the batch nearest the output, else the
    /// explorer that may be started.
    pub(crate) fn next(&self) -> Option<JobId> {
        self.table.work().first().copied().or_else(|| self.startable()).map(|(_, id)| id)
    }

    /// What stands first on offer. A caller that a step gave nothing was refused each of these by the
    /// bank or found none, and what stands behind them is reached only past them. So a sleeper has
    /// nothing to gain from a transition that leaves all three as they were, until the bank wakes it.
    pub(crate) fn front(&self) -> Front {
        (self.due(), self.table.dispatch().first().map(|&(_, run)| run), self.next())
    }

    /// Whether a step could give some caller something.
    pub(crate) fn offers(&self) -> bool {
        self.front() != (None, None, None)
    }
}
