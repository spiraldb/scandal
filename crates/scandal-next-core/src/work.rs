//! What crosses between an owner and its callers: jobs with their wants, reports, and what a step returns.
//!
//! The owner moves a job `J`, a value `V` and an error `E` and never looks at one. A value is whatever
//! settles a want: the bytes of a read, a made value, finished rows.

use alloc::vec::Vec;
use core::ops::Range;

use crate::ids::{FlightId, JobId, Name, Span, Who};

/// How much a job depends on a want.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Kind {
    /// The job cannot finish without it. If it fails, the job fails.
    Must,
    /// The job looks again as soon as it settles, well or badly.
    News,
    /// Worth reading while the device has nothing better to do. The job never waits for it.
    Spec,
}

/// What a want names.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Key {
    /// Bytes of an object. They settle when a read that covers them arrives.
    Bytes(Span),
    /// A shared value. It settles when the `Make` job of that name reports it.
    Value(Name),
}

/// One thing that a job lacks.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Want {
    pub key: Key,
    pub kind: Kind,
}

impl Want {
    pub fn must(key: Key) -> Self {
        Want { key, kind: Kind::Must }
    }

    pub fn news(key: Key) -> Self {
        Want { key, kind: Kind::News }
    }

    pub fn spec(key: Key) -> Self {
        Want { key, kind: Kind::Spec }
    }
}

/// What a job is to the owner.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Role {
    /// Finds work in its rows and reports it as new jobs. It has a place in the output order and makes no rows.
    Explore,
    /// Makes the rows of its range.
    Batch,
    /// Makes the shared value of this name. It has no rows; it stands where its most urgent want stands.
    Make(Name),
}

/// A job as it is handed to the owner: the payload and everything the owner has to know about it.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Filing<J> {
    pub job: J,
    /// Its positions in the output order. Unused for a `Make`.
    pub rows: Range<u64>,
    /// Everything it lacks, the whole list. A place in this list is a place in [`Task::have`], also
    /// when two wants name the same thing: each keeps its kind and gets its place filled.
    /// With no `Must` and no `News` among them the job is ready at once.
    ///
    /// Bytes that the last filing of this job named, or bytes inside them, are not read again while
    /// they are queued (the same span), in the air or here. Bytes that failed are read again by any
    /// want that names them again, so a job drops a want whose failure it has seen. Private runs of
    /// different jobs may overlap and are then read twice, unless one read joins them.
    pub wants: Vec<Want>,
    /// Bytes of memory that its next run needs to work in, one sum. They are drawn when a worker
    /// takes the job because it is ready, and leave with the task.
    pub room: usize,
    /// Expected nanoseconds of its next run, for sizing packets.
    pub cost: u64,
    /// Whether its wants were chosen under the host's bounds, so that tighter bounds may change them.
    pub rechecks: bool,
}

/// A job that did not exist before.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct New<J> {
    pub role: Role,
    pub filing: Filing<J>,
}

/// What one run of a job came to.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Report<J, V, E> {
    /// It goes on later. The filing replaces its range (inside the old one) and all of its wants.
    /// The new jobs lie inside the old range too: batches cut on the way, remainders, and a fresh
    /// `Make` for every value that a want of this report names. The owner lets the fresh one go if it
    /// knows a maker of that name that is in work, made or kept, and takes it in place of one that
    /// failed: a value that failed is made again from the new recipe, which reads its inputs again.
    Lacks(Filing<J>, Vec<New<J>>),
    /// An explorer is done, and these jobs cover what is left of its rows.
    Explored(Vec<New<J>>),
    /// A batch is done: its rows and their number, or nothing.
    Rows(Option<(V, u64)>),
    /// A `Make` is done.
    Made(V),
    /// The job failed. An explorer says what it had cut before. Under an ordered limit those jobs are
    /// filed and the error stands on the rows after them, of which they must leave at least one.
    /// Otherwise the scan ends at once and what was cut is let go.
    Failed(Vec<New<J>>, E),
}

/// A job handed to a worker, with what it asked for.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Task<J, V, E> {
    pub id: JobId,
    pub job: J,
    /// One place per want of the last filing: `None` while it has not settled. Bytes come as the value
    /// of the whole read that covered them, which the caller cuts.
    pub have: Vec<Option<Result<V, E>>>,
    /// Bytes of memory drawn for it, as its filing asked. They leave the owner with the task: the
    /// caller puts them into what the job allocates. Nothing for a job that is only handed out to be
    /// judged again under newer bounds.
    pub room: usize,
}

/// A read to perform. The bytes drawn for it leave the owner with it: the caller puts them into the
/// allocation that receives the bytes, or gives them back to the bank if there is none.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Issue {
    pub flight: FlightId,
    pub span: Span,
    pub drawn: usize,
}

/// Rows handed out.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Output<V> {
    pub value: V,
    /// How many of its rows count. Fewer than the batch made when a limit cuts it.
    pub rows: u64,
    /// The first position of the batch.
    pub at: u64,
    /// Its number in the order of delivery, from zero.
    pub sequence: u64,
}

/// Who asks, and what they can take.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Caller {
    pub who: Who,
    /// How many reads the caller will take now. Zero for a caller that does no I/O.
    pub reads: usize,
    /// The version of the host's bounds that the caller has compiled. It only rises. The caller
    /// passes the same number to the `report` and the `step` of one lock section.
    pub advice: u64,
    /// Whether the first position and everything it cannot do without (its reads, the makers it must
    /// have and theirs, the room of each) may draw memory that the bank does not have.
    pub debt: bool,
}

/// What a step gives its caller.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Next<J, V, E> {
    /// Jobs to run, each to be reported.
    Packet(Vec<Task<J, V, E>>),
    /// Reads to perform, each to arrive once.
    Reads(Vec<Issue>),
    Output(Output<V>),
    /// Nothing for this caller, and nobody was woken by its asking. It is on the list of sleepers
    /// and is woken when something else stands first on offer, or when the bank has what it refused.
    Idle,
    /// The same, and memory was refused: so many bytes. The bank wakes the caller when memory comes
    /// back. A host that allows debt steps it again with [`Caller::debt`] instead of waiting.
    NeedMemory(usize),
    /// The scan has ended, and how. Every caller is told the same.
    Done(Result<(), Stop<E>>),
}

/// Why a scan ended early.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Stop<E> {
    /// The first failure that some job could not do without.
    Failed(E),
    /// The host ended it.
    Cancelled,
    /// A report or the owner's own state broke a rule.
    Fault(Fault),
}

/// A rule that a report broke.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Fault {
    /// Jobs remain, none can run, nothing is in the air or can be issued, and no memory is missing.
    Stuck,
    /// A report put rows outside the job that made it, or two jobs on the same rows, or left no rows
    /// for the error of an explorer to stand on.
    Rows,
    /// A want names a value for which no `Make` exists and the report brings none.
    Unnamed,
    /// A report that its job's role does not allow, such as rows from a `Make`.
    Role,
}

/// What a transition leaves for its caller to do after it has unlocked: wake these, drop those.
/// A transition drops no job, value or error itself.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Effects<J, V, E> {
    pub wake: Vec<Who>,
    pub jobs: Vec<J>,
    pub values: Vec<V>,
    pub errors: Vec<E>,
}

impl<J, V, E> Effects<J, V, E> {
    pub fn new() -> Self {
        Effects { wake: Vec::new(), jobs: Vec::new(), values: Vec::new(), errors: Vec::new() }
    }
}

impl<J, V, E> Default for Effects<J, V, E> {
    fn default() -> Self {
        Self::new()
    }
}

/// How an owner runs its scan.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Config {
    /// Whether rows are handed out in order of position.
    pub ordered: bool,
    /// How many rows the scan may hand out, if it has a limit. Without order any rows count and a
    /// failure ends the scan at once. With order a failure waits for its turn, and goes if the rows
    /// before it fill the limit.
    pub limit: Option<u64>,
    /// How many jobs with rows may have been started before explorers stop being started: batches,
    /// explorers that wait or are out, and rows that wait for their turn all count. The explorer at
    /// the first position is started whatever the count.
    pub ahead: usize,
    /// Expected nanoseconds of work in one packet.
    pub packet: u64,
    /// Reads that lie no further apart than this are joined when they are issued. The gap is paid for.
    pub gap: u64,
    /// The most bytes that a joined read covers. A run that is longer is read by itself.
    pub join: u64,
    /// How many shared values are kept after their last want has gone.
    pub keep: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config { ordered: true, limit: None, ahead: 8, packet: 1_000_000, gap: 0, join: 8 << 20, keep: 8 }
    }
}

/// Where a job is.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Place {
    /// Waits for wants. Only now can its reads be issued.
    Filed,
    /// Can run. Its wants are held.
    Ready,
    /// With a worker. Its wants are held.
    Out,
    /// A shared value that is made, or failed.
    Made,
    /// Rows or a failure that wait for their turn.
    Finished,
}
