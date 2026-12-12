// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Out-of-band non-blocking cache write queue (`CacheWriteSink`) and background encoding/put
//! driver (`CacheWriteDriver`).
//!
//! Scan workers enqueue raw `RowSet`s, `ArrayRef`s, or partial aggregate scalars in strictly $O(1)$
//! time without blocking or running serialization on the query hot path. Serialization and
//! `KvCache::put` I/O execute asynchronously inside [`CacheWriteDriver`].

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use parking_lot::Mutex;
use vortex_array::ArrayRef;
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::kernel::RowSet;
use crate::sync::waiter::WaitQueue;

use super::codec::{encode_aggregate_partials, encode_array, encode_row_set};
use super::{CacheKey, KvCache, KvCacheStats};

/// Deferred payload serialized off the reader thread inside [`CacheWriteDriver`].
#[derive(Clone)]
pub enum CacheWritePayload {
    /// Already-encoded raw bytes (e.g. metadata blob or block segment).
    Raw(ByteBuffer),
    /// Surviving row bitmap for [`super::CacheNamespace::PredicateBitmap`].
    RowSet(RowSet),
    /// Materialized scan result array for [`super::CacheNamespace::ScanResult`].
    Array {
        array: ArrayRef,
        session: VortexSession,
    },
    /// Partial aggregate scalars for [`super::CacheNamespace::AggregatePartial`].
    AggregatePartials {
        partials: Vec<Option<Scalar>>,
        session: VortexSession,
    },
}

impl fmt::Debug for CacheWritePayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Raw(buf) => f.debug_tuple("Raw").field(&buf.len()).finish(),
            Self::RowSet(rs) => f.debug_tuple("RowSet").field(&rs.len()).finish(),
            Self::Array { array, .. } => f
                .debug_struct("Array")
                .field("dtype", array.dtype())
                .field("len", &array.len())
                .finish(),
            Self::AggregatePartials { partials, .. } => f
                .debug_struct("AggregatePartials")
                .field("count", &partials.len())
                .finish(),
        }
    }
}

impl CacheWritePayload {
    /// Fast $O(1)$ memory footprint estimate used for bounded queue accounting.
    #[must_use]
    pub fn estimated_bytes(&self) -> usize {
        match self {
            Self::Raw(buf) => buf.len().max(1),
            Self::RowSet(rs) => match rs {
                RowSet::Empty => 8,
                RowSet::Range(_) => 24,
                RowSet::Runs(runs) => 16usize.saturating_add(runs.len().saturating_mul(16)),
                RowSet::Bitmap { mask, .. } => 32usize.saturating_add(mask.len().div_ceil(8)),
                RowSet::Roaring(rb) => 32usize.saturating_add(rb.serialized_size()),
                RowSet::Indices(idx) => 16usize.saturating_add(idx.len().saturating_mul(8)),
            },
            Self::Array { array, .. } => usize::try_from(array.nbytes())
                .unwrap_or(usize::MAX)
                .saturating_add(64),
            Self::AggregatePartials { partials, .. } => 32usize.saturating_add(
                partials
                    .iter()
                    .map(|opt| opt.as_ref().map_or(1, |s| s.approx_nbytes() + 32))
                    .fold(0usize, usize::saturating_add),
            ),
        }
    }

    /// Serializes this payload into a version-tagged [`ByteBuffer`].
    pub fn encode(self) -> VortexResult<ByteBuffer> {
        match self {
            Self::Raw(buf) => Ok(buf),
            Self::RowSet(rs) => encode_row_set(&rs),
            Self::Array { array, session } => encode_array(&array, &session),
            Self::AggregatePartials { partials, session } => {
                encode_aggregate_partials(&partials, &session)
            }
        }
    }
}

/// Out-of-band write request enqueued into [`CacheWriteSink`].
#[derive(Clone, Debug)]
pub struct CacheWriteJob {
    pub key: CacheKey,
    pub payload: CacheWritePayload,
    pub ttl_secs: Option<u64>,
    pub priority: u8,
}

impl CacheWriteJob {
    /// Constructs a new [`CacheWriteJob`].
    #[must_use]
    pub const fn new(
        key: CacheKey,
        payload: CacheWritePayload,
        ttl_secs: Option<u64>,
        priority: u8,
    ) -> Self {
        Self {
            key,
            payload,
            ttl_secs,
            priority,
        }
    }
}

struct QueuedItem {
    job: CacheWriteJob,
    charged_bytes: usize,
}

#[derive(Default)]
struct SinkQueue {
    items: VecDeque<QueuedItem>,
    queued_bytes: usize,
}

/// Bounded, non-blocking FIFO queue decoupling scan workers from cache serialization and `put` I/O.
pub struct CacheWriteSink {
    queue: Mutex<SinkQueue>,
    max_queued_jobs: usize,
    max_queued_bytes: usize,
    closed: AtomicBool,
    wake: WaitQueue,
}

impl fmt::Debug for CacheWriteSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheWriteSink")
            .field("max_queued_jobs", &self.max_queued_jobs)
            .field("max_queued_bytes", &self.max_queued_bytes)
            .field("pending_jobs", &self.pending_jobs())
            .field("pending_bytes", &self.pending_bytes())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl Default for CacheWriteSink {
    fn default() -> Self {
        Self::new(1_024, 64 * 1024 * 1024)
    }
}

impl CacheWriteSink {
    /// Creates a bounded [`CacheWriteSink`] accepting up to `max_queued_jobs` and `max_queued_bytes`.
    #[must_use]
    pub fn new(max_queued_jobs: usize, max_queued_bytes: usize) -> Self {
        Self {
            queue: Mutex::new(SinkQueue::default()),
            max_queued_jobs,
            max_queued_bytes,
            closed: AtomicBool::new(false),
            wake: WaitQueue::new(),
        }
    }

    /// Returns `true` if [`Self::close`] has been called.
    #[inline]
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Closes the sink so future [`Self::try_enqueue`] calls return `false` and any parked
    /// [`CacheWriteDriver::run`] loop drains remaining items and exits cleanly.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.wake.notify_all();
    }

    /// Enqueues `job` in strictly $O(1)$ without blocking.
    ///
    /// Returns `false` immediately if the sink is closed (`!stats.writes_dropped_full` bumped) or
    /// if adding `job` would exceed `max_queued_jobs` or `max_queued_bytes` (incrementing
    /// `stats.writes_dropped_full`).
    pub fn try_enqueue(&self, job: CacheWriteJob, stats: &KvCacheStats) -> bool {
        if self.is_closed() {
            return false;
        }
        if self.max_queued_jobs == 0 || self.max_queued_bytes == 0 {
            stats.writes_dropped_full.fetch_add(1, Ordering::Relaxed);
            return false;
        }

        let est_bytes = job.payload.estimated_bytes().max(1);
        if est_bytes > self.max_queued_bytes {
            stats.writes_dropped_full.fetch_add(1, Ordering::Relaxed);
            return false;
        }

        {
            let mut guard = self.queue.lock();
            if self.is_closed() {
                return false;
            }
            if guard.items.len() >= self.max_queued_jobs
                || guard.queued_bytes.saturating_add(est_bytes) > self.max_queued_bytes
            {
                drop(guard);
                stats.writes_dropped_full.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            guard.queued_bytes = guard.queued_bytes.saturating_add(est_bytes);
            guard.items.push_back(QueuedItem {
                job,
                charged_bytes: est_bytes,
            });
        }

        let _ = self.wake.notify_one();
        true
    }

    /// Pops the oldest queued [`CacheWriteJob`] in $O(1)$, decrementing `pending_bytes`.
    pub fn pop_next(&self) -> Option<CacheWriteJob> {
        let mut guard = self.queue.lock();
        let item = guard.items.pop_front()?;
        guard.queued_bytes = guard.queued_bytes.saturating_sub(item.charged_bytes);
        Some(item.job)
    }

    /// Returns the number of jobs currently queued.
    #[must_use]
    pub fn pending_jobs(&self) -> usize {
        self.queue.lock().items.len()
    }

    /// Returns the estimated total bytes of jobs currently queued.
    #[must_use]
    pub fn pending_bytes(&self) -> usize {
        self.queue.lock().queued_bytes
    }

    #[inline]
    pub(crate) fn waiter(&self) -> crate::sync::Waiter {
        self.wake.waiter()
    }

    #[cfg(feature = "tokio")]
    #[inline]
    pub(crate) fn notify_waiters(&self) {
        let _ = self.wake.notify_all();
    }
}

/// RAII guard for a scoped background [`CacheWriteDriver`] task (e.g. owned by a [`crate::runtime::ScanRuntime`]).
///
/// Dropping this guard signals the spawned driver loop to drain any currently queued writes and
/// exit cleanly **without** calling [`CacheWriteSink::close`], so other runtimes or future scans
/// sharing the same [`super::ScanKvCache`] remain able to enqueue writes!
#[cfg(feature = "tokio")]
pub struct CacheWriterGuard {
    stop: Arc<AtomicBool>,
    sink: Arc<CacheWriteSink>,
    task: Option<tokio::task::JoinHandle<()>>,
}

#[cfg(feature = "tokio")]
impl fmt::Debug for CacheWriterGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CacheWriterGuard")
            .field("stopped", &self.stop.load(Ordering::Acquire))
            .finish()
    }
}

#[cfg(feature = "tokio")]
impl CacheWriterGuard {
    pub(crate) fn new(
        stop: Arc<AtomicBool>,
        sink: Arc<CacheWriteSink>,
        task: tokio::task::JoinHandle<()>,
    ) -> Self {
        Self {
            stop,
            sink,
            task: Some(task),
        }
    }

    /// Signals the background writer to drain pending writes and exit, awaiting completion.
    pub async fn shutdown(mut self) {
        self.stop.store(true, Ordering::Release);
        self.sink.notify_waiters();
        if let Some(handle) = self.task.take() {
            let _ = handle.await;
        }
    }
}

#[cfg(feature = "tokio")]
impl Drop for CacheWriterGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.sink.notify_waiters();
    }
}

/// Background driver that pops [`CacheWriteJob`]s from a [`CacheWriteSink`], encodes payloads off
/// the scan hot path, and writes them to a [`KvCache`] backend.
#[derive(Copy, Clone, Debug, Default)]
pub struct CacheWriteDriver;

impl CacheWriteDriver {
    /// Continuously drains `sink`, executing up to `max_concurrency` (`>= 1`) concurrent
    /// `backend.put(...)` futures until `sink.close()` is called and all queued jobs finish.
    pub async fn run(
        sink: Arc<CacheWriteSink>,
        backend: Arc<dyn KvCache>,
        stats: Arc<KvCacheStats>,
        max_concurrency: usize,
    ) {
        Self::run_until(sink, backend, stats, max_concurrency, None).await;
    }

    /// Continuously drains `sink`, exiting cleanly after draining pending jobs when either
    /// `sink.is_closed()` or `stop` becomes `true` (leaving `sink` open for shared handles).
    pub async fn run_until(
        sink: Arc<CacheWriteSink>,
        backend: Arc<dyn KvCache>,
        stats: Arc<KvCacheStats>,
        max_concurrency: usize,
        stop: Option<Arc<AtomicBool>>,
    ) {
        let limit = max_concurrency.max(1);
        let mut inflight = FuturesUnordered::new();
        let is_stopping = || {
            sink.is_closed()
                || stop
                    .as_ref()
                    .is_some_and(|flag| flag.load(Ordering::Acquire))
        };

        loop {
            while inflight.len() < limit {
                if let Some(job) = sink.pop_next() {
                    let b = Arc::clone(&backend);
                    let st = Arc::clone(&stats);
                    inflight.push(Self::execute_owned(job, b, st));
                } else {
                    break;
                }
            }

            if inflight.is_empty() {
                let waiter = sink.waiter();
                if let Some(job) = sink.pop_next() {
                    let b = Arc::clone(&backend);
                    let st = Arc::clone(&stats);
                    inflight.push(Self::execute_owned(job, b, st));
                    continue;
                }
                if is_stopping() {
                    break;
                }
                waiter.wait().await;
            } else if inflight.len() >= limit || is_stopping() {
                let _ = inflight.next().await;
            } else {
                let waiter = sink.waiter();
                if sink.pending_jobs() > 0 || is_stopping() {
                    continue;
                }
                let wait_fut = std::pin::pin!(waiter.wait());
                let _ = futures::future::select(inflight.next(), wait_fut).await;
            }
        }

        while inflight.next().await.is_some() {}
    }

    async fn execute_owned(
        job: CacheWriteJob,
        backend: Arc<dyn KvCache>,
        stats: Arc<KvCacheStats>,
    ) {
        Self::execute_one(job, backend.as_ref(), stats.as_ref()).await;
    }

    /// Deterministically encodes and flushes every job currently queued in `sink` without closing it.
    pub async fn drain_all_pending(
        sink: &CacheWriteSink,
        backend: &dyn KvCache,
        stats: &KvCacheStats,
    ) {
        while let Some(job) = sink.pop_next() {
            Self::execute_one(job, backend, stats).await;
        }
    }

    async fn execute_one(job: CacheWriteJob, backend: &dyn KvCache, stats: &KvCacheStats) {
        let bytes = match job.payload.encode() {
            Ok(b) => b,
            Err(_) => {
                stats.writes_failed.fetch_add(1, Ordering::Relaxed);
                return;
            }
        };
        let byte_len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        match backend
            .put(job.key, bytes, job.ttl_secs, job.priority)
            .await
        {
            Ok(()) => {
                stats.writes_completed.fetch_add(1, Ordering::Relaxed);
                stats.bytes_written.fetch_add(byte_len, Ordering::Relaxed);
            }
            Err(_) => {
                stats.writes_failed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}
