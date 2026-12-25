//! The core of `scandal-next`: one owner of everything in a scan that changes and that two workers can see.
//!
//! There are four things. An [`Owner`] holds the jobs of a scan, what they want, the bytes that still
//! have to travel and the order of output. A [`Bank`] holds what owners compete for. Work is a job
//! that a worker takes in a packet, runs with no way to reach the owner, and reports. A job that
//! cannot go on comes back with its wants.
//!
//! The owner never locks, waits, reads a clock or calls back, and never inspects what a job, a value or
//! an error is. A shell puts one lock around each owner and one around the bank, calls a transition,
//! unlocks, and then does what the [`Effects`] say. Formats, rows, evidence and memory accounting
//! inside allocations live elsewhere.
//!
//! The independent packet queues in [`stage`] use standard library mutexes.
//! [`event`] leaves parking and delivery of wakes to the host.
#![forbid(unsafe_code)]

extern crate alloc;

pub mod event;
pub mod stage;

mod answers;
mod audit;
mod bank;
mod file;
mod ids;
mod issue;
mod owner;
mod settle;
mod state;
mod table;
mod work;

pub use bank::{Account, Bank, Lack, Teller};
pub use ids::{FlightId, JobId, Name, ScanId, Span, Who};
pub use owner::{Counts, Owner};
pub use work::{
    Caller, Config, Effects, Fault, Filing, Issue, Key, Kind, New, Next, Output, Place, Report, Role, Stop, Task, Want,
};
