//! A scan drives a frontier through keyed scopes. Only the host performs I/O.
#![forbid(unsafe_code)]

#[cfg(all(test, loom, feature = "loom"))]
mod sleep_tests;
pub mod event;
pub mod fetch;
pub mod stage;
mod bank;
mod ids;
pub mod output;
mod scan;
pub mod seam;
pub mod scope;

pub use bank::{Account, Bank, Lack, Teller};
pub use ids::{ScanId, Who};
pub type Budget = std::sync::Arc<std::sync::Mutex<Bank>>;
pub use event::SleepKey;
pub use scan::{Scan, Turned, Worker, Config};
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

#[cfg(feature = "counts")]
std::thread_local! {
    static TRAFFIC: std::cell::Cell<[u64;3]> = const { std::cell::Cell::new([0;3]) };
}

/// Stage locks, output locks and a lower bound on shared writes on this thread.
pub fn traffic() -> [u64;3] {
    #[cfg(feature = "counts")]
    return TRAFFIC.get();
    #[cfg(not(feature = "counts"))]
    [0;3]
}

#[inline]
fn shared_write() {
    #[cfg(feature = "counts")]
    TRAFFIC.update(|[q,o,w]| [q,o,w+1]);
}

trait Counted: Sized { #[track_caller] fn counted(self) -> Self; }
impl<T,E> Counted for Result<T,E> {
    fn counted(self) -> Self {
        #[cfg(feature = "counts")]
        if self.is_ok() {
            LOCKS.set(LOCKS.get() + 1);
            let path = std::panic::Location::caller().file();
            // Both acquisition and unlock write the shared mutex word.
            let queue = u64::from(path.ends_with("/stage.rs"));
            let output = u64::from(path.contains("/output/"));
            let shared = queue+output+u64::from(path.ends_with("/scan.rs") || path.contains("/fetch"));
            TRAFFIC.update(|[q,o,w]| [q+queue,o+output,w+2*shared]);
        }
        self
    }
}
