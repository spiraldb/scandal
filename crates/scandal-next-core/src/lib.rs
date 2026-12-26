//! A scan drives a frontier through keyed scopes. Only the host performs I/O.
#![forbid(unsafe_code)]

#[cfg(feature="counts")]
pub use engine::timeline;
pub mod stage;
pub mod cursor;
mod bank;
mod engine;
pub mod seam;

pub use bank::Bank;
#[cfg(all(loom, feature = "loom"))]
pub type Budget<K> = std::sync::Arc<loom::sync::Mutex<Bank<K>>>;
#[cfg(not(all(loom, feature = "loom")))]
pub type Budget<K> = std::sync::Arc<std::sync::Mutex<Bank<K>>>;
pub use engine::{Scan, Turned, Worker, Config};
pub mod link;
pub use link::{Estimate, Link, Work};

// Count lock acquisitions in the calling thread for the physical work run.
#[cfg(feature = "counts")]
std::thread_local! { static LOCKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }

pub fn lock_count() -> u64 {
    #[cfg(feature = "counts")]
    return LOCKS.get();
    #[cfg(not(feature = "counts"))]
    0
}

/// Visits to any lock that the workers of a scan share, by all threads of the process.
#[cfg(feature = "counts")]
pub mod visits {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

    #[repr(align(128))]
    struct Lane(AtomicU64);
    static LANES: [Lane; 64] = [const { Lane(AtomicU64::new(0)) }; 64];
    static THREADS: AtomicUsize = AtomicUsize::new(0);
    std::thread_local! { static LANE: usize = THREADS.fetch_add(1, Relaxed) % LANES.len(); }

    pub fn one() { LANES[LANE.with(|n| *n)].0.fetch_add(1, Relaxed); }
    pub fn total() -> u64 { LANES.iter().map(|lane| lane.0.load(Relaxed)).sum() }
}

trait Counted: Sized { fn counted(self) -> Self; }
impl<T,E> Counted for Result<T,E> {
    fn counted(self) -> Self {
        #[cfg(feature = "counts")]
        { LOCKS.update(|n| n + 1); visits::one(); }
        self
    }
}

#[cfg(test)]
extern crate self as scandal_next_core;
#[cfg(test)]
#[path = "../tests/toy/mod.rs"]
mod toy;
