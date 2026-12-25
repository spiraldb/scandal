//! A scan runs declarations in keyed blocks. Only the host performs I/O.
#![forbid(unsafe_code)]

mod bank;
mod block;
mod ids;
mod reads;
mod region;
mod scan;
pub mod seam;
mod token;

pub use bank::{Account, Bank, Lack, Teller};
pub use ids::{ScanId, Span, Who};
pub use reads::{Budget, Read};
pub use region::{Cell, Error, Input, Inputs, Plan, Selection, Step, Value};
pub use scan::{Batch, Device, Scan, SleepKey, Turned, Worker};
