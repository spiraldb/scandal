//! A write spends one job and its payload weight until the backend
//! finishes. Building, waiting and writing are phases of that same job.
use super::{CacheWriteJob, KvCacheStats};
use crate::sync::{WaitQueue, Waiter};
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

pub(super) struct Pending {
    pub(super) job: CacheWriteJob,
    pub(super) permit: WritePermit,
}

/// The weak reference lets a queued job own credit without owning the
/// sink. Only a live sink can admit work against returned credit.
pub(super) struct WritePermit {
    queue: Weak<Mutex<Queue>>,
    weight: usize,
}

impl WritePermit {
    pub(super) fn resize(&mut self, bytes: usize) -> bool {
        let weight = bytes.max(1);
        if weight == self.weight {
            return true;
        }
        let Some(queue) = self.queue.upgrade() else {
            return false;
        };
        let mut queue = queue.lock();
        let other = queue.bytes - self.weight;
        if weight > queue.limit - other {
            return false;
        }
        queue.bytes = other + weight;
        self.weight = weight;
        true
    }
}
impl Drop for WritePermit {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.upgrade() {
            let mut queue = queue.lock();
            debug_assert!(queue.jobs > 0 && queue.bytes >= self.weight);
            queue.bytes -= self.weight;
            queue.jobs -= 1;
        }
    }
}

struct Queue {
    ready: VecDeque<Pending>,
    jobs: usize,
    bytes: usize,
    limit: usize,
    closed: bool,
}

/// Bounded non-blocking admission for background cache writes.
pub struct CacheWriteSink {
    queue: Arc<Mutex<Queue>>,
    max_jobs: usize,
    wake: WaitQueue,
}

impl fmt::Debug for CacheWriteSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let queue = self.queue.lock();
        f.debug_struct("CacheWriteSink")
            .field("max_jobs", &self.max_jobs)
            .field("max_bytes", &queue.limit)
            .field("jobs", &queue.jobs)
            .field("bytes", &queue.bytes)
            .field("closed", &queue.closed)
            .finish()
    }
}

impl Default for CacheWriteSink {
    fn default() -> Self {
        Self::new(1024, 64 * 1024 * 1024)
    }
}

impl CacheWriteSink {
    /// Bound all outstanding jobs, including payload factories and active puts.
    /// Weights are estimates before encoding and exact sizes for encoded bytes.
    #[must_use]
    pub fn new(max_jobs: usize, max_bytes: usize) -> Self {
        Self {
            queue: Arc::new(Mutex::new(Queue {
                ready: VecDeque::new(),
                jobs: 0,
                bytes: 0,
                limit: max_bytes,
                closed: false,
            })),
            max_jobs,
            wake: WaitQueue::new(),
        }
    }

    /// Whether the sink has stopped accepting writes.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.queue.lock().closed
    }

    /// Drain already published jobs. A factory still building a payload
    /// at close cannot append it after the driver exits.
    pub fn close(&self) {
        self.queue.lock().closed = true;
        let _ = self.wake.notify_all();
    }

    /// Enqueue a caller-owned job if capacity remains.
    pub fn try_enqueue(&self, job: CacheWriteJob, stats: &KvCacheStats) -> bool {
        self.try_enqueue_with(job.payload.estimated_bytes(), stats, || job)
    }

    pub(in crate::cache) fn try_enqueue_with(
        &self,
        estimate: usize,
        stats: &KvCacheStats,
        make: impl FnOnce() -> CacheWriteJob,
    ) -> bool {
        let admitted = self.admit(estimate, make);
        if !admitted {
            stats.writes_dropped_full.fetch_add(1, Ordering::Relaxed);
        }
        admitted
    }

    fn admit(&self, estimate: usize, make: impl FnOnce() -> CacheWriteJob) -> bool {
        let weight = estimate.max(1);
        let mut permit = {
            let mut queue = self.queue.lock();
            if queue.closed || queue.jobs >= self.max_jobs || weight > queue.limit - queue.bytes {
                return false;
            }
            queue.jobs += 1;
            queue.bytes += weight;
            WritePermit {
                queue: Arc::downgrade(&self.queue),
                weight,
            }
        };
        // Factories and payload destructors may reenter the sink.
        let job = make();
        if !permit.resize(job.payload.estimated_bytes()) {
            return false;
        }
        {
            let mut queue = self.queue.lock();
            if queue.closed {
                return false;
            }
            queue.ready.push_back(Pending { job, permit });
        }
        let _ = self.wake.notify_one();
        true
    }

    pub(super) fn pop_next(&self) -> Option<Pending> {
        self.queue.lock().ready.pop_front()
    }

    /// Outstanding jobs across construction, queueing and backend execution.
    #[must_use]
    pub fn pending_jobs(&self) -> usize {
        self.queue.lock().jobs
    }

    /// Payload weight held by all outstanding jobs.
    #[must_use]
    pub fn pending_bytes(&self) -> usize {
        self.queue.lock().bytes
    }

    pub(super) fn waiter(&self) -> Waiter {
        self.wake.waiter()
    }

    #[cfg(feature = "tokio")]
    pub(super) fn notify_waiters(&self) {
        let _ = self.wake.notify_all();
    }
}
