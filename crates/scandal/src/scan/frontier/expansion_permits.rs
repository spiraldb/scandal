//! A expansion permit follows a subtree until the last descendant retires.
//! Only the counter and notifier are shared with a expansion permit. A queued child
//! therefore cannot keep the frontier that owns it alive.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::Frontier;
use crate::sync::WaitQueue;

#[derive(Debug)]
pub(super) struct ExpansionPermitPool {
    limit: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl Default for ExpansionPermitPool {
    fn default() -> Self {
        Self {
            limit: AtomicUsize::new(usize::MAX),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ExpansionPermit {
    pool: Arc<ExpansionPermitPool>,
    waiters: WaitQueue,
}

impl Drop for ExpansionPermit {
    fn drop(&mut self) {
        self.pool.active.fetch_sub(1, Ordering::AcqRel);
        let _ = self.waiters.notify_all();
    }
}

impl Frontier {
    pub(crate) fn set_max_expansion_permits_per_scan(&self, limit: usize) {
        self.expansion_permits
            .limit
            .store(limit.max(1), Ordering::Release);
        self.notify_waiters();
    }

    pub(crate) fn expansion_permit_counts(&self) -> (usize, usize) {
        (
            self.expansion_permits.active.load(Ordering::Acquire),
            self.expansion_permits.peak.load(Ordering::Acquire),
        )
    }

    pub(crate) fn max_expansion_permits_per_scan(&self) -> usize {
        self.expansion_permits.limit.load(Ordering::Acquire)
    }

    /// Called under the frontier lock. Drop may return capacity concurrently.
    pub(super) fn try_acquire_expansion_permit(
        &self,
        needed: bool,
        reserve_head: bool,
    ) -> Option<Option<Arc<ExpansionPermit>>> {
        let limit = self.max_expansion_permits_per_scan();
        if !needed || limit == usize::MAX {
            return Some(None);
        }
        let available = limit.saturating_sub(usize::from(reserve_head));
        if self.expansion_permits.active.load(Ordering::Acquire) >= available {
            return None;
        }
        let active = self.expansion_permits.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.expansion_permits
            .peak
            .fetch_max(active, Ordering::Relaxed);
        Some(Some(Arc::new(ExpansionPermit {
            pool: Arc::clone(&self.expansion_permits),
            waiters: self.waiters.clone(),
        })))
    }
}
