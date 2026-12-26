//! A scan drives a frontier through keyed scopes. Only the host performs I/O.
#![forbid(unsafe_code)]

#[cfg(feature="counts")]
pub use engine::timeline;
pub mod stage;
pub mod cursor;
mod bank;
mod engine;
pub mod seam;

pub use bank::{Bank,Reservation};
#[cfg(all(loom, feature = "loom"))]
pub type Budget<K> = std::sync::Arc<loom::sync::Mutex<Bank<K>>>;
#[cfg(not(all(loom, feature = "loom")))]
pub type Budget<K> = std::sync::Arc<std::sync::Mutex<Bank<K>>>;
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
