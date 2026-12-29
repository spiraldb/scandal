//! Accounting for a host that queues calls to next_read. Only the scan counts reads in flight.
use std::sync::Arc;
use std::sync::atomic::Ordering::AcqRel;

use super::{Read, Scan};
#[cfg(all(scandal_loom, feature = "loom"))]
use loom::sync::atomic::AtomicUsize;
#[cfg(not(all(scandal_loom, feature = "loom")))]
use std::sync::atomic::AtomicUsize;

/// A host can queue the same pull for either driver.
pub trait ReadSource {
    fn more_reads(&self) -> usize;
    fn next_read(&self, now: u64) -> Option<Read>;
}

impl ReadSource for Scan {
    fn more_reads(&self) -> usize {
        Scan::more_reads(self)
    }
    fn next_read(&self, now: u64) -> Option<Read> {
        Scan::next_read(self, now)
    }
}

impl<T: ReadSource> ReadSource for Arc<T> {
    fn more_reads(&self) -> usize {
        (**self).more_reads()
    }
    fn next_read(&self, now: u64) -> Option<Read> {
        (**self).next_read(now)
    }
}

/// One per scan. The host schedules each returned reader on its own executor.
#[derive(Default)]
pub struct ReaderQueue(Arc<AtomicUsize>);

/// A queued call, with no read or place on the scheduler reserved.
pub struct QueuedReader(Arc<AtomicUsize>);

impl ReaderQueue {
    /// After stepping or completing a read, including before parking. A single observation
    /// covers at most that many calls, even if they all finish before submission returns.
    pub fn fill<'a, S: ReadSource>(
        &'a self,
        scan: &S,
    ) -> impl ExactSizeIterator<Item = QueuedReader> + use<'a, S> {
        self.reserve(scan.more_reads())
    }

    fn reserve(&self, wanted: usize) -> Submissions<'_> {
        // Publish to readers already queued too. Either they leave first and we replace
        // them, or they acquire this publication before they ask the scan.
        let queued = if wanted == 0 {
            0
        } else {
            self.0.fetch_max(wanted, AcqRel)
        };
        Submissions {
            queue: &self.0,
            left: wanted.saturating_sub(queued),
        }
    }
}

/// Return any calls the host could not submit.
struct Submissions<'a> {
    queue: &'a Arc<AtomicUsize>,
    left: usize,
}

impl Iterator for Submissions<'_> {
    type Item = QueuedReader;

    fn next(&mut self) -> Option<QueuedReader> {
        self.left = self.left.checked_sub(1)?;
        Some(QueuedReader(Arc::clone(self.queue)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left, Some(self.left))
    }
}

impl ExactSizeIterator for Submissions<'_> {}

impl Drop for Submissions<'_> {
    fn drop(&mut self) {
        if self.left != 0 {
            self.queue.fetch_sub(self.left, AcqRel);
        }
    }
}

impl Drop for QueuedReader {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AcqRel);
    }
}

impl QueuedReader {
    /// Only when the task runs. Stop counting it *before* looking. A new want just
    /// after a miss must never see a reader that has already looked.
    pub fn next_read(self, scan: &impl ReadSource, now: u64) -> Option<Read> {
        self.start(|| scan.next_read(now))
    }

    fn start<T>(self, ask: impl FnOnce() -> T) -> T {
        drop(self);
        ask()
    }
}

#[cfg(all(test, not(all(scandal_loom, feature = "loom"))))]
mod tests {
    use super::*;

    #[test]
    fn fast_misses_cannot_refill_a_stale_batch() {
        let queue = ReaderQueue::default();
        let mut calls = 0;
        for reader in queue.reserve(3) {
            calls += 1;
            assert!(calls <= 3, "scheduling again from the same count");
            reader.start(|| ());
        }
        assert_eq!(calls, 3);
    }

    #[test]
    fn cancellation_returns_queued_and_unsubmitted_calls() {
        let queue = ReaderQueue::default();
        let mut batch = queue.reserve(3);
        let task = batch.next().unwrap();
        assert_eq!(queue.reserve(3).len(), 0);
        drop(batch);
        assert_eq!(queue.reserve(3).len(), 2);
        drop(task);
        assert_eq!(queue.reserve(3).len(), 3);
    }

    #[test]
    fn demand_between_a_miss_and_task_exit_gets_a_reader() {
        let queue = ReaderQueue::default();
        let reader = queue.reserve(1).next().unwrap();
        let replacement = reader.start(|| {
            // The task has observed an empty scan. Before it can return None, a
            // worker makes one read available, checks demand once and parks.
            queue.reserve(1).next()
        });
        assert!(replacement.is_some());
    }
}

#[cfg(all(test, scandal_loom, feature = "loom"))]
mod models {
    use super::*;
    use loom::thread;
    use std::sync::atomic::Ordering::Relaxed;

    #[test]
    fn loom_a_queued_reader_sees_new_work_or_is_replaced() {
        loom::model(|| {
            let queue = ReaderQueue::default();
            let reader = queue.reserve(1).next().unwrap();
            let work = Arc::new(AtomicUsize::new(0));
            let seen = work.clone();
            let task = thread::spawn(move || reader.start(|| seen.load(Relaxed)));
            work.store(1, Relaxed);
            let replacement = queue.reserve(1).next();
            assert!(task.join().unwrap() == 1 || replacement.is_some());
        });
    }
}
