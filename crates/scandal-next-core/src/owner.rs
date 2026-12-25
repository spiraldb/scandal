//! The owner: everything of a scan that changes and that two workers can see.

use alloc::string::String;
use alloc::vec::Vec;

use crate::bank::Teller;
use crate::ids::{FlightId, JobId, Name};
use crate::work::{Caller, Config, Effects, New, Next, Place, Report, Stop};

/// The one owner of a contiguous part of a scan.
///
/// It holds the jobs with what they want, the bytes that still have to travel, the reads in the air
/// and the order of output. It is plain data: no lock, no clock, no callback, and it looks at no job,
/// value or error. It changes only in the four transitions below. Each of them leaves every index
/// equal to what [`Owner::audit`] computes afresh, wakes the sleepers for whom something changed, and
/// puts what it lets go of into the [`Effects`].
///
/// The rules, all of them answers computed from the jobs and their wants:
///
/// - A want is settled when its bytes are here, its value is made (or either has failed), or its room is paid.
/// - A filed job is ready when one of its `News` wants is settled, or it has a `Must` want and all of
///   those are settled, or it has neither kind. It is also ready when it rechecks, its wants were
///   chosen under older bounds than the owner has seen, and one of its reads is still queued.
/// - A want is live while its job is filed. While the job is ready or out the want is held: kept,
///   and owed its failures, but no read is issued for it.
/// - A read is issued only for a queued run that a live want names, directly or through `Make` jobs
///   that live wants name. Runs that block a job go first, by position, and speculative ones last.
/// - When bytes or a value fail, every job that has a `Must` want on them, wherever it is, fails in
///   that transition. Without a limit the scan ends there. With one, the failure waits for its turn.
///   Other wants see the error in its place. A later `Must` want on something failed tries it again.
#[derive(Clone, Debug)]
pub struct Owner<J, V, E> {
    pub(crate) state: crate::state::State<J, V, E>,
}

impl<J, V: Clone, E: Clone> Owner<J, V, E> {
    /// An owner with these first jobs, as if a report had brought them.
    pub fn new(config: Config, root: Vec<New<J>>) -> Self {
        todo!("{config:?} {}", root.len())
    }

    /// Chooses for one caller, in this order: rows that are due; a ready job that only waits for
    /// room, if it can be paid; reads, if the caller takes any; a packet of ready jobs, nearest the
    /// output first, explorers only while fewer batches exist than `ahead`. Otherwise the caller is
    /// put on the list of sleepers and gets `Idle`, or `NeedMemory` if memory was all that was missing.
    pub fn step(&mut self, bank: &mut impl Teller, caller: Caller, fx: &mut Effects<J, V, E>) -> Next<J, V, E> {
        todo!("{caller:?} {}", fx.wake.len() + usize::from(bank.end(&mut fx.wake)))
    }

    /// Takes back jobs that were out, with what their runs came to, and empties `reports`.
    /// `advice` is the version of the bounds under which the workers chose the wants they report.
    /// A report for a job that is gone, has failed meanwhile or belongs to an ended scan is let go.
    pub fn report(
        &mut self,
        bank: &mut impl Teller,
        advice: u64,
        reports: &mut Vec<(JobId, Report<J, V, E>)>,
        fx: &mut Effects<J, V, E>,
    ) {
        todo!("{advice} {} {}", reports.len(), fx.wake.len() + usize::from(bank.end(&mut fx.wake)))
    }

    /// A read has come back. Its value settles every run of the flight; an error fails them, except
    /// that a flight which had joined runs somebody must have with others is read again for the first.
    /// An arrival for a flight that is gone is let go.
    pub fn arrive(&mut self, bank: &mut impl Teller, flight: FlightId, result: Result<V, E>, fx: &mut Effects<J, V, E>) {
        todo!("{flight:?} {} {}", result.is_ok(), fx.wake.len() + usize::from(bank.end(&mut fx.wake)))
    }

    /// Ends the scan: by the host, by a panic, or because another part ended. Everything goes to `fx`,
    /// every sleeper is woken, and the first end stands.
    pub fn end(&mut self, bank: &mut impl Teller, stop: Stop<E>, fx: &mut Effects<J, V, E>) {
        todo!("{} {}", matches!(stop, Stop::Cancelled), fx.wake.len() + usize::from(bank.end(&mut fx.wake)))
    }

    /// Computes every index and sum again from the jobs, their wants and the runs, and compares.
    pub fn audit(&self) -> Result<(), String> {
        todo!()
    }

    /// How the scan ended, if it has.
    pub fn ended(&self) -> Option<&Result<(), Stop<E>>> {
        todo!()
    }

    /// Where a job is, if it exists.
    pub fn place(&self, job: JobId) -> Option<Place> {
        todo!("{job:?}")
    }

    /// The job that makes the value of this name, if the owner knows one.
    pub fn maker(&self, name: Name) -> Option<JobId> {
        todo!("{name:?}")
    }

    /// Whether a live want names a run of this flight, computed afresh. True for every flight in the
    /// transition that issues it.
    pub fn wanted(&self, flight: FlightId) -> bool {
        todo!("{flight:?}")
    }

    /// The jobs that cannot do without this flight: those with a `Must` want on one of its runs, or
    /// on a value whose `Make` has, and so on. Computed afresh.
    pub fn needing(&self, flight: FlightId) -> Vec<JobId> {
        todo!("{flight:?}")
    }

    /// The same for a shared value.
    pub fn needing_value(&self, name: Name) -> Vec<JobId> {
        todo!("{name:?}")
    }

    /// Memory that the owner has drawn for `Room` wants and not yet handed out with a task.
    pub fn room(&self) -> usize {
        todo!()
    }

    /// Numbers of things, for tests and counters.
    pub fn counts(&self) -> Counts {
        todo!()
    }
}

/// Numbers of things in an owner.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub struct Counts {
    pub filed: usize,
    pub ready: usize,
    pub out: usize,
    pub made: usize,
    pub finished: usize,
    pub queued: usize,
    pub flying: usize,
    pub here: usize,
    pub sleepers: usize,
}
