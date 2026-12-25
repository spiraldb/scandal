//! The payloads of the scripted world: jobs that follow a script, values and errors that are numbers.
//! Each of them panics if it is dropped inside a transition.

use std::cell::Cell;
use std::collections::VecDeque;
use std::ops::Range;
use std::rc::Rc;

use scandal_next_core::{Filing, Key, Name, New, Role, Span, Want};

thread_local! {
    static LOCKED: Cell<bool> = const { Cell::new(false) };
}

/// Runs one transition. A job, value or error that is dropped inside panics.
pub fn locked<R>(transition: impl FnOnce() -> R) -> R {
    LOCKED.with(|locked| locked.set(true));
    let result = transition();
    LOCKED.with(|locked| locked.set(false));
    result
}

fn dropped(what: &str) {
    if LOCKED.with(Cell::get) && !std::thread::panicking() {
        LOCKED.with(|locked| locked.set(false));
        panic!("a {what} was dropped inside a transition");
    }
}

/// An error: a number.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Fail(pub u32);

impl Drop for Fail {
    fn drop(&mut self) {
        dropped("error");
    }
}

/// What a value stands for.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum What {
    /// The bytes of one read.
    Bytes(Span),
    /// A shared value: the number its script gave.
    Made(u64),
    /// The rows of the batch with this tag.
    Rows(u32),
}

/// Memory drawn from the bank for one allocation. It goes back when the last value that holds it is dropped.
#[derive(Debug)]
pub struct Charge {
    pub bytes: usize,
    pub till: Rc<Cell<usize>>,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.till.set(self.till.get() + self.bytes);
    }
}

/// A value: what it stands for, and the charge of its allocation. Equal when they stand for the same.
#[derive(Clone, Debug)]
pub struct Val {
    pub what: What,
    pub paid: Option<Rc<Charge>>,
}

impl PartialEq for Val {
    fn eq(&self, other: &Self) -> bool {
        self.what == other.what
    }
}

impl Eq for Val {}

impl std::hash::Hash for Val {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.what.hash(state);
    }
}

impl Drop for Val {
    fn drop(&mut self) {
        dropped("value");
    }
}

/// What a job has at one place of its wants when it runs.
pub type Had = Option<Result<What, u32>>;

/// One run of a job.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum Act {
    /// Come back with these wants (the whole list), having cut these jobs. `rows` narrows the job.
    Lacks { wants: Vec<Want>, news: Vec<Job>, rows: Option<Range<u64>> },
    /// An explorer ends and leaves these jobs.
    Explored(Vec<Job>),
    /// A batch ends with so many rows.
    Rows(u64),
    /// A batch ends with none.
    Nothing,
    /// A `Make` ends with this value.
    Made(u64),
    /// The job fails with this code, having cut these jobs before.
    Fail(Vec<Job>, u32),
    /// Does one of three scripts by what the job has at a place of its wants: a value, an error, nothing yet.
    On { place: usize, ok: Vec<Act>, failed: Vec<Act>, missing: Vec<Act> },
    /// Does one of two scripts by the bounds that its worker had compiled: at least this version, or older.
    Bounds { at_least: u64, then: Vec<Act>, older: Vec<Act> },
}

/// A scripted job. Each run does the next act; a job without acts left ends as its role ends
/// (an explorer with no jobs, a batch with one row, a `Make` with the value 0).
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct Job {
    pub tag: u32,
    pub role: Role,
    pub rows: Range<u64>,
    /// The wants it is filed with first.
    pub wants: Vec<Want>,
    pub cost: u64,
    /// Bytes of memory that each of its runs asks for.
    pub room: usize,
    pub rechecks: bool,
    pub acts: VecDeque<Act>,
}

impl Drop for Job {
    fn drop(&mut self) {
        dropped("job");
    }
}

impl Job {
    fn new(tag: u32, role: Role, rows: Range<u64>) -> Self {
        Job { tag, role, rows, wants: Vec::new(), cost: 1_000, room: 0, rechecks: false, acts: VecDeque::new() }
    }

    /// A batch over these positions.
    pub fn batch(tag: u32, rows: Range<u64>) -> Self {
        Job::new(tag, Role::Batch, rows)
    }

    /// An explorer over these positions.
    pub fn explore(tag: u32, rows: Range<u64>) -> Self {
        Job::new(tag, Role::Explore, rows)
    }

    /// The maker of the shared value `name`.
    pub fn make(tag: u32, name: u64) -> Self {
        Job::new(tag, Role::Make(Name(name)), 0..0)
    }

    /// The wants it is filed with first.
    pub fn wants(mut self, wants: impl IntoIterator<Item = Want>) -> Self {
        self.wants = wants.into_iter().collect();
        self
    }

    /// Adds an act to the end of its script.
    pub fn then(mut self, act: Act) -> Self {
        self.acts.push_back(act);
        self
    }

    /// Its wants depend on the host's bounds.
    pub fn rechecks(mut self) -> Self {
        self.rechecks = true;
        self
    }

    /// Bytes of memory that each of its runs asks for.
    pub fn room(mut self, bytes: usize) -> Self {
        self.room = bytes;
        self
    }

    /// Expected nanoseconds of a run.
    pub fn cost(mut self, cost: u64) -> Self {
        self.cost = cost;
        self
    }

    /// The job as the owner takes it.
    pub fn into_new(self) -> New<Job> {
        let role = self.role;
        New { role, filing: self.into_filing() }
    }

    /// The job as the owner takes it back.
    pub fn into_filing(self) -> Filing<Job> {
        Filing { rows: self.rows.clone(), wants: self.wants.clone(), room: self.room, cost: self.cost, rechecks: self.rechecks, job: self }
    }
}

/// Bytes `start..end` of `object`.
pub fn bytes(object: u32, start: u64, end: u64) -> Key {
    Key::Bytes(Span::new(object, start, end))
}

/// The shared value `name`.
pub fn value(name: u64) -> Key {
    Key::Value(Name(name))
}
