//! What one scan may hold between planning a handoff and letting go of it.
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use crate::bank::Balance;
use crate::engine::credit::Charge;

pub struct Memory { total: usize, balance: Arc<Balance> }

impl Memory {
    pub fn new(total: usize) -> Self { Self { total, balance: Arc::default() } }

    pub fn drawn(&self) -> usize { self.balance.drawn.load(Relaxed) }

    /// Subscribe before retrying. A concurrent return either finds us
    /// here or is already visible to that retry.
    pub fn on_release(&self, wake: &Arc<dyn Fn() + Send + Sync>) { self.balance.parked.push(Arc::downgrade(wake)) }

    /// One reservation covers all the columns delivered together. What
    /// is required goes through, and so does the only one there is.
    pub fn fund(&self, bytes: usize, required: bool) -> Option<impl FnOnce() + Send + Sync + use<>> {
        assert!(bytes > 0);
        let drawn = self.drawn();
        if !required && drawn != 0 && bytes > self.total.saturating_sub(drawn) { return None }
        self.balance.draw(bytes);
        let charge = Charge::direct(&self.balance, bytes, false);
        Some(move || drop(charge))
    }
}
