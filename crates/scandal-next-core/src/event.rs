//! Register before the final look at work and end. The host must retain a
//! wake racing with park (e.g. unpark), and drive every selected worker again.
//! Keep the key through park and drop it before reusing the same identity.

#[cfg(not(all(loom, feature = "loom")))]
use core::sync::atomic::{AtomicU64, Ordering::{Acquire, AcqRel, SeqCst}, fence};
#[cfg(all(loom, feature = "loom"))]
use loom::sync::atomic::{AtomicU64, Ordering::{Acquire, AcqRel, SeqCst}, fence};

#[derive(Default, Debug)]
pub struct EventCount {
    workers: AtomicU64,
    host: AtomicU64,
    selected: AtomicU64,
    host_wake: AtomicU64,
    credit: AtomicU64,
    refused: AtomicU64,
}

#[derive(Debug)]
#[must_use]
pub struct SleepKey<'a> {
    set: &'a AtomicU64,
    bit: u64,
}

impl EventCount {
    // Arm before inspecting the head and subscribers. Either the inspection
    // sees a change or the changer schedules another I/O turn.
    pub(crate) fn arm(&self) { self.refused.store(1, SeqCst); fence(SeqCst); }
    pub(crate) fn reconsider(&self) {
        fence(SeqCst);
        if self.refused.load(SeqCst) != 0 && self.refused.swap(0,SeqCst) != 0 { self.grant(); }
    }

    pub(crate) fn grant(&self) {
        self.credit.store(1, SeqCst);
        self.signal();
    }

    pub(crate) fn retry(&self) -> bool { self.credit.load(Acquire) != 0 }

    pub(crate) fn granted(&self) -> bool { crate::shared_write(); self.credit.swap(0, AcqRel) != 0 }

    pub(crate) fn signal(&self) {
        if let Some(id) = self.notify() { self.selected.fetch_or(1 << id, AcqRel); }
    }

    pub(crate) fn signal_host(&self) {
        if self.notify_host() { self.host_wake.store(1, SeqCst); }
    }

    pub(crate) fn end(&self) {
        let (workers, host) = self.notify_all();
        if workers != 0 { self.selected.fetch_or(workers, AcqRel); }
        if host { self.host_wake.store(1, SeqCst); }
    }

    pub fn take_host_wake(&self) -> bool { self.host_wake.swap(0, AcqRel) != 0 }

    /// The host retains a permit for each worker in this mask.
    pub fn take_wakes(&self) -> u64 { crate::shared_write(); self.selected.swap(0, AcqRel) }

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
        crate::shared_write();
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
