//! A scan runs declarations in keyed blocks. Only the host performs I/O.
#![forbid(unsafe_code)]

pub mod event;
pub mod fetch;
pub mod stage;
mod bank;
mod block;
mod ids;
pub mod output;
mod reads;
mod region;
mod scan;
pub mod seam;
pub mod scope;
mod token;

pub use bank::{Account, Bank, Lack, Teller};
pub use ids::{ScanId, Span, Who};
pub use reads::{Budget, Read};
pub use region::{Cell, Error, Input, Inputs, Plan, Selection, Step, Value};
pub use event::SleepKey;
pub use scan::{Batch, Device, Scan, Turned, Worker, Config};
pub mod link;
pub use link::{Estimate, Link};

// Count lock acquisitions in the calling thread for the physical work run.
#[cfg(feature = "counts")]
std::thread_local! { static LOCKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }

pub fn lock_count() -> u64 {
    #[cfg(feature = "counts")]
    return LOCKS.get();
    #[cfg(not(feature = "counts"))]
    0
}

trait Counted: Sized { fn counted(self) -> Self; }
impl<T,E> Counted for Result<T,E> {
    fn counted(self) -> Self {
        #[cfg(feature = "counts")]
        if self.is_ok() { LOCKS.set(LOCKS.get() + 1); }
        self
    }
}
