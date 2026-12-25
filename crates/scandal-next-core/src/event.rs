//! Register before the final look at work and end. The host must retain a
//! wake racing with park (e.g. unpark), and drive every selected worker again.
//! Keep the key through park and drop it before reusing the same identity.

#[cfg(not(all(loom, feature = "loom")))]
use core::sync::atomic::{AtomicU64, Ordering::{Acquire, AcqRel, SeqCst}, fence};
#[cfg(all(loom, feature = "loom"))]
use loom::sync::atomic::{AtomicU64, Ordering::{Acquire, AcqRel, SeqCst}, fence};

#[derive(Default)]
pub struct EventCount {
    workers: AtomicU64,
    host: AtomicU64,
}

#[must_use]
pub struct SleepKey<'a> {
    set: &'a AtomicU64,
    bit: u64,
}

impl EventCount {
    /// One live registration per worker, numbered 0..64.
    pub fn register(&self, worker: usize) -> SleepKey<'_> {
        assert!(worker < 64);
        SleepKey::new(&self.workers, 1 << worker)
    }

    pub fn register_host(&self) -> SleepKey<'_> {
        SleepKey::new(&self.host, 1)
    }

    /// After publication, skip sampling queues when nobody is idle.
    /// Paired fences ensure either this sees the bit or the last look sees
    /// the publication. Never use a cached result across publications.
    pub fn has_workers(&self) -> bool {
        fence(SeqCst);
        self.workers.load(Acquire) != 0
    }

    /// Publish first. Even an empty set participates in the release
    /// sequence so a later registration sees the publication on recheck.
    #[must_use]
    pub fn notify(&self) -> Option<usize> {
        let mut mask = self.workers.load(Acquire);
        loop {
            let rest = mask & mask.wrapping_sub(1);
            match self.workers.compare_exchange_weak(mask, rest, AcqRel, Acquire) {
                Ok(_) => return (mask != 0).then(|| mask.trailing_zeros() as usize),
                Err(actual) => mask = actual,
            }
        }
    }

    /// True if the host needs a wake.
    #[must_use]
    pub fn notify_host(&self) -> bool {
        self.host.swap(0, AcqRel) != 0
    }

    /// On end, wake every worker in the mask and the host if registered.
    #[must_use]
    pub fn notify_all(&self) -> (u64, bool) {
        (self.workers.swap(0, AcqRel), self.notify_host())
    }
}

impl<'a> SleepKey<'a> {
    fn new(set: &'a AtomicU64, bit: u64) -> Self {
        assert_eq!(set.fetch_or(bit, AcqRel) & bit, 0);
        fence(SeqCst);
        Self { set, bit }
    }

    /// False once a wake was selected. True still needs a retained permit.
    pub fn waiting(&self) -> bool {
        self.set.load(Acquire) & self.bit != 0
    }
}

impl Drop for SleepKey<'_> {
    fn drop(&mut self) {
        if self.waiting() {
            self.set.fetch_and(!self.bit, AcqRel);
        }
    }
}

#[cfg(all(test, loom, feature = "loom"))]
mod models;
