//! A miss subscribes to a wake. No count of calls promised by the host.
use super::{AcqRel, AtomicUsize};

pub struct Ask {
    armed: AtomicUsize,
    wake: Box<dyn Fn() + Send + Sync>,
}

impl Ask {
    pub fn new(wake: impl Fn() + Send + Sync + 'static) -> Self {
        Self {
            armed: AtomicUsize::new(1),
            wake: Box::new(wake),
        }
    }

    /// Arm before sampling. Even a concurrent positive sample leaves the
    /// listener armed. Only a notification can consume the registration.
    pub fn arm(&self, now: impl FnOnce() -> usize) -> usize {
        self.armed.swap(1, AcqRel);
        now()
    }

    /// Publish even to an observer that arms after the last wake.
    pub fn changed(&self, now: impl FnOnce() -> usize) {
        if now() > 0 && self.armed.swap(0, AcqRel) != 0 {
            (self.wake)()
        }
    }
}
