#![cfg_attr(
    test,
    allow(
        clippy::clone_on_ref_ptr,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Workers take prefixes of ranges of work and subscribe to landings. Only the host performs I/O.
#![deny(unsafe_code)]

pub mod row_set;
pub mod work;
pub use work::Worker;
pub mod seam;

pub mod link;
pub use link::{Estimate, Link};

/// Visits to any lock that the workers of a scan share, by all threads of the process.
#[cfg(feature = "counts")]
pub mod visits {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};

    #[repr(align(128))]
    struct Lane(AtomicU64);
    static LANES: [Lane; 64] = [const { Lane(AtomicU64::new(0)) }; 64];
    static THREADS: AtomicUsize = AtomicUsize::new(0);
    std::thread_local! { static LANE: usize = THREADS.fetch_add(1, Relaxed) % LANES.len(); }

    pub fn one() {
        LANES[LANE.with(|n| *n)].0.fetch_add(1, Relaxed);
    }
    pub fn total() -> u64 {
        LANES.iter().map(|lane| lane.0.load(Relaxed)).sum()
    }
}
