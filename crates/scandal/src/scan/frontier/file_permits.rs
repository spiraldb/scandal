//! A file permit follows a subtree until the last descendant retires.
//! Only the counter and notifier are shared with a file permit. A queued child
//! therefore cannot keep the frontier that owns it alive.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::Frontier;
use crate::sync::WaitQueue;

#[derive(Debug)]
pub(super) struct FilePermitPool {
    limit: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl Default for FilePermitPool {
    fn default() -> Self {
        Self {
            limit: AtomicUsize::new(usize::MAX),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }
}

#[derive(Debug)]
pub(crate) struct FilePermit {
    pool: Arc<FilePermitPool>,
    waiters: WaitQueue,
}

impl Drop for FilePermit {
    fn drop(&mut self) {
        self.pool.active.fetch_sub(1, Ordering::AcqRel);
        let _ = self.waiters.notify_all();
    }
}

impl Frontier {
    pub(crate) fn set_max_active_files_per_scan(&self, limit: usize) {
        self.file_permits
            .limit
            .store(limit.max(1), Ordering::Release);
        self.notify_waiters();
    }

    pub(crate) fn file_permit_counts(&self) -> (usize, usize) {
        (
            self.file_permits.active.load(Ordering::Acquire),
            self.file_permits.peak.load(Ordering::Acquire),
        )
    }

    pub(crate) fn max_active_files_per_scan(&self) -> usize {
        self.file_permits.limit.load(Ordering::Acquire)
    }

    /// Called under the frontier lock. Drop may return capacity concurrently.
    pub(super) fn try_acquire_file_permit(
        &self,
        needed: bool,
        reserve_head: bool,
    ) -> Option<Option<Arc<FilePermit>>> {
        let limit = self.max_active_files_per_scan();
        if !needed || limit == usize::MAX {
            return Some(None);
        }
        let available = limit.saturating_sub(usize::from(reserve_head));
        if self.file_permits.active.load(Ordering::Acquire) >= available {
            return None;
        }
        let active = self.file_permits.active.fetch_add(1, Ordering::AcqRel) + 1;
        self.file_permits.peak.fetch_max(active, Ordering::Relaxed);
        Some(Some(Arc::new(FilePermit {
            pool: Arc::clone(&self.file_permits),
            waiters: self.waiters.clone(),
        })))
    }
}
