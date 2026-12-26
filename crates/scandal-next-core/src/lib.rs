//! A scan drives a frontier through keyed scopes. Only the host performs I/O.
#![forbid(unsafe_code)]

pub mod event;
pub mod stage;
mod bank;
mod ids;
mod engine;
pub mod seam;

pub use bank::{Account, Bank, Lack, Teller};
pub use ids::{ScanId, Who};
pub type Budget = std::sync::Arc<std::sync::Mutex<Bank>>;
pub use event::SleepKey;
pub use engine::{Scan, Turned, Worker, Config};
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
        LOCKS.update(|n| n + 1);
        self
    }
}

#[cfg(test)]
extern crate self as scandal_next_core;
#[cfg(test)]
#[path = "../tests/toy/mod.rs"]
mod toy;
