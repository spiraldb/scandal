//! How many reads a host was last told it could have. It is called when there could be more.
use super::{AcqRel, Acquire, AtomicUsize};

pub struct Ask { told: AtomicUsize, wake: Box<dyn Fn() + Send + Sync> }

impl Ask {
    pub fn new(wake: impl Fn() + Send + Sync + 'static) -> Self { Self { told: AtomicUsize::new(0), wake: Box::new(wake) } }

    /// What `now` says, which the host hears. It looks again after it has said so: a change
    /// either finds the lower number here, or was made before that look.
    pub fn told(&self, now: impl Fn() -> usize) -> usize {
        let mut n = now();
        loop {
            self.told.swap(n, AcqRel);
            let again = now();
            if again <= n { return n }
            n = again;
        }
    }

    /// The host has made use of one that it was told of.
    pub fn used(&self) { let _ = self.told.try_update(AcqRel, Acquire, |n| n.checked_sub(1)); }

    /// After whatever could raise the number, outside all locks. Everything that `now` looks at
    /// has changed before this.
    pub fn changed(&self, now: impl Fn() -> usize) {
        let n = now();
        if n > 0 && self.told.fetch_max(n, AcqRel) < n { (self.wake)() }
    }
}
