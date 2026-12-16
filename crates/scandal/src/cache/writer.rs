// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Bounded cache publication. Admission encodes into independent bytes before
//! returning to the producer. Only backend writes run in the background.
//! A paused backend therefore cannot pin scan inputs through array aliases.

use crate::kernel::row_set::RowSetRepr;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use vortex_array::ArrayRef;
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::kernel::RowSet;

use super::codec::{encode_aggregate_partials, encode_array, encode_row_set};
use super::{CacheKey, KvCache, KvCacheStats};

/// Input to a cache write. Only the encoded bytes can enter the queue.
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
            Self::RowSet(rs) => match rs.repr() {
                RowSetRepr::Empty => 8,
                RowSetRepr::Range(_) => 24,
                RowSetRepr::Runs(runs) => 16usize.saturating_add(runs.len().saturating_mul(16)),
                RowSetRepr::Bitmap { mask, .. } => 32usize.saturating_add(mask.len().div_ceil(8)),
                RowSetRepr::Roaring(rb) => 32usize.saturating_add(rb.serialized_size()),
                RowSetRepr::Indices(idx) => 16usize.saturating_add(idx.len().saturating_mul(8)),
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
            Self::Raw(buf) => Ok(ByteBuffer::copy_from(buf.as_slice())),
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

mod sink;
#[cfg(test)]
mod tests;
pub use sink::CacheWriteSink;
use sink::Pending;

/// RAII guard for a scoped background [`CacheWriteDriver`] task (e.g. owned by a `scandal_tokio::ScanRuntime`).
///
/// Dropping this guard aborts in-flight puts and leaves the shared sink open.
/// Use [`CacheWriterGuard::shutdown`] to drain a snapshot of pending writes.
#[cfg(feature = "tokio")]
pub struct CacheWriterGuard {
    stop: Arc<AtomicBool>,
    sink: Arc<CacheWriteSink>,
    task: tokio::task::JoinHandle<()>,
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
        Self { stop, sink, task }
    }

    /// Signals the background writer to drain pending writes and exit, awaiting completion.
    pub async fn shutdown(mut self) {
        self.stop.store(true, Ordering::Release);
        self.sink.notify_waiters();
        // Retain the abort right if the caller cancels shutdown.
        let _ = (&mut self.task).await;
    }
}

#[cfg(feature = "tokio")]
impl Drop for CacheWriterGuard {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Drives admitted writes to the [`KvCache`] backend.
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
        Self::drive(sink, backend, stats, max_concurrency, move || {
            Some(
                stop.as_ref()
                    .is_some_and(|flag| flag.load(Ordering::Acquire)),
            )
        })
        .await;
    }

    // A scoped owner can vanish even if a producer and backend keep this
    // task continuously runnable. Observe cancellation between completions.
    pub(super) async fn drive(
        sink: Arc<CacheWriteSink>,
        backend: Arc<dyn KvCache>,
        stats: Arc<KvCacheStats>,
        max_concurrency: usize,
        stop: impl Fn() -> Option<bool>,
    ) {
        let mut tail = None;
        let limit = max_concurrency.max(1);
        let mut inflight = FuturesUnordered::new();
        loop {
            // Observe closure before the final pop. Commit and close
            // serialize on the same lock. A wake covers later commits.
            let waiter = sink.waiter();
            let Some(drain) = stop() else { return };
            if drain && tail.is_none() {
                tail = Some(sink.take_pending());
            }
            let stopping = sink.is_closed() || tail.is_some();
            while inflight.len() < limit {
                let next = match &mut tail {
                    Some(jobs) => jobs.pop_front(),
                    None => sink.pop_next(),
                };
                let Some(item) = next else { break };
                inflight.push(Self::execute_one(item, backend.as_ref(), stats.as_ref()));
            }
            if inflight.is_empty() {
                if stopping {
                    break;
                }
                waiter.wait().await;
            } else if stopping || inflight.len() == limit {
                let _ = inflight.next().await;
            } else {
                let waiting = std::pin::pin!(waiter.wait());
                let _ = futures::future::select(inflight.next(), waiting).await;
            }
        }
    }

    /// Deterministically flushes every job currently queued in `sink` without closing it.
    pub async fn drain_all_pending(
        sink: &CacheWriteSink,
        backend: &dyn KvCache,
        stats: &KvCacheStats,
    ) {
        while let Some(job) = sink.pop_next() {
            Self::execute_one(job, backend, stats).await;
        }
    }

    async fn execute_one(item: Pending, backend: &dyn KvCache, stats: &KvCacheStats) {
        let byte_len = u64::try_from(item.bytes.len()).unwrap_or(u64::MAX);
        match backend
            .put(item.key, item.bytes, item.ttl_secs, item.priority)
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
