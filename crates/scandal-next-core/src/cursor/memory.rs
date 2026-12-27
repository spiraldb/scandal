//! What one scan may hold between planning a handoff and letting go of it.
use std::sync::{Arc,Weak};
use std::sync::atomic::{AtomicUsize,Ordering::Relaxed};
use crossbeam_queue::SegQueue;

pub struct Memory {
    total: usize, drawn: AtomicUsize,
    parked: SegQueue<Weak<dyn Fn() + Send + Sync>>,
}

struct Charge(Arc<Memory>,usize);

impl Drop for Charge {
    fn drop(&mut self) {
        self.0.drawn.fetch_sub(self.1,Relaxed);
        while let Some(wait) = self.0.parked.pop() {
            if let Some(wake) = wait.upgrade() { wake() }
        }
    }
}

impl Memory {
    pub fn new(total: usize) -> Arc<Self> {
        Arc::new(Self { total, drawn: AtomicUsize::new(0), parked: SegQueue::new() })
    }

    pub fn drawn(&self) -> usize { self.drawn.load(Relaxed) }

    /// Subscribe before retrying. A concurrent return either finds us
    /// here or is already visible to that retry.
    pub fn on_release(&self, wake: &Arc<dyn Fn() + Send + Sync>) { self.parked.push(Arc::downgrade(wake)) }

    /// One reservation covers all the columns delivered together. What
    /// is required goes through, and so does the only one there is.
    pub fn fund(self: &Arc<Self>, bytes: usize, required: bool) -> Option<Arc<dyn Send + Sync>> {
        assert!(bytes > 0);
        self.drawn.try_update(Relaxed,Relaxed,|drawn| {
            (required || drawn == 0 || bytes <= self.total.saturating_sub(drawn)).then(|| drawn + bytes)
        }).ok()?;
        Some(Arc::new(Charge(self.clone(),bytes)))
    }
}
