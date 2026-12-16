// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Ergonomic [`ScanKvCache`] coordinator combining a [`KvCache`] backend, [`CachePolicy`],
//! single-flight [`FlightTable`] lookup deduplication, lock-free [`KvCacheStats`], and
//! non-blocking out-of-band [`CacheWriteSink`].

use std::fmt;
use std::sync::Arc;
#[cfg(feature = "tokio")]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use futures::future::BoxFuture;
use vortex_buffer::ByteBuffer;
use vortex_error::vortex_err;

use crate::sync::flight::{FlightAcquire, FlightLeader, FlightPoll, FlightTable};

use super::policy::{CacheLookupCandidate, CachePolicy, CacheStoreCandidate, CostBenefitPolicy};
#[cfg(feature = "tokio")]
use super::writer::CacheWriterGuard;
use super::writer::{CacheWriteDriver, CacheWriteJob, CacheWritePayload, CacheWriteSink};
use super::{CacheKey, KvCache, KvCacheStats, KvCacheStatsSnapshot, StoreDecision};

const DEFAULT_WRITE_QUEUE_JOBS: usize = 1_024;
const DEFAULT_WRITE_QUEUE_BYTES: usize = 64 * 1024 * 1024;
#[cfg(feature = "tokio")]
const DEFAULT_WRITER_CONCURRENCY: usize = 4;

/// Shared scan-facing KV cache handle providing:
/// - **Single-flight `get` coalescing** via [`FlightTable`]: concurrent misses on the same
///   [`CacheKey`] issue at most one `backend.get(key)` RPC (and cleanly promote a follower if the
///   leader future cancels mid-flight!).
/// - **Graceful degradation**: any `KvCache::get` error increments `stats.errors` and degrades to a
///   clean cache miss (`None`) so transient cache outages never fail user queries.
/// - **Bounded writes**. [`Self::maybe_enqueue_write`] checks policy and reserves queue
///   capacity before encoding. Backend latency stays off the reader path.
#[derive(Clone)]
pub struct ScanKvCache {
    backend: Arc<dyn KvCache>,
    policy: Arc<dyn CachePolicy>,
    write_sink: Arc<CacheWriteSink>,
    stats: Arc<KvCacheStats>,
    flights: Arc<FlightTable<CacheKey, Option<ByteBuffer>>>,
}

impl fmt::Debug for ScanKvCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanKvCache")
            .field("backend", &self.backend.name())
            .field("policy", &self.policy)
            .field("write_sink", &self.write_sink)
            .field("stats", &self.stats.snapshot())
            .finish()
    }
}

struct TransientFlightGuard<'a> {
    flights: &'a FlightTable<CacheKey, Option<ByteBuffer>>,
    key: CacheKey,
}

impl Drop for TransientFlightGuard<'_> {
    fn drop(&mut self) {
        let _ = self.flights.remove(&self.key);
    }
}

impl ScanKvCache {
    /// Returns `true` when the underlying [`KvCache`] backend is purely in-memory.
    #[must_use]
    pub fn is_in_memory(&self) -> bool {
        self.backend.is_in_memory()
    }

    /// Creates a [`ScanKvCache`] wrapping `backend` with [`CostBenefitPolicy::default()`] and a
    /// `1,024`-job / `64 MiB` non-blocking write queue.
    #[must_use]
    pub fn new(backend: Arc<dyn KvCache>) -> Self {
        Self {
            backend,
            policy: Arc::new(CostBenefitPolicy::default()),
            write_sink: Arc::new(CacheWriteSink::new(
                DEFAULT_WRITE_QUEUE_JOBS,
                DEFAULT_WRITE_QUEUE_BYTES,
            )),
            stats: Arc::new(KvCacheStats::new()),
            flights: Arc::new(FlightTable::new()),
        }
    }

    /// Replaces the [`CachePolicy`] on this handle.
    #[must_use]
    pub fn with_policy(mut self, policy: Arc<dyn CachePolicy>) -> Self {
        self.policy = policy;
        self
    }

    /// Configures bounded out-of-band write queue capacity (`max_jobs`, `max_bytes`).
    #[must_use]
    pub fn with_write_queue_limits(mut self, max_jobs: usize, max_bytes: usize) -> Self {
        self.write_sink = Arc::new(CacheWriteSink::new(max_jobs, max_bytes));
        self
    }

    /// Borrows the underlying [`KvCache`] backend.
    #[must_use]
    pub fn backend(&self) -> &Arc<dyn KvCache> {
        &self.backend
    }

    /// Borrows the configured [`CachePolicy`].
    #[must_use]
    pub fn policy(&self) -> &Arc<dyn CachePolicy> {
        &self.policy
    }

    /// Borrows the out-of-band [`CacheWriteSink`].
    #[must_use]
    pub fn write_sink(&self) -> &Arc<CacheWriteSink> {
        &self.write_sink
    }

    /// Borrows the live atomic [`KvCacheStats`].
    #[must_use]
    pub fn stats_ref(&self) -> &Arc<KvCacheStats> {
        &self.stats
    }

    /// Captures a point-in-time [`KvCacheStatsSnapshot`].
    #[must_use]
    pub fn stats(&self) -> KvCacheStatsSnapshot {
        self.stats.snapshot()
    }

    /// Evaluates [`CachePolicy::should_lookup`] for `ctx`.
    #[inline]
    #[must_use]
    pub fn should_lookup(&self, ctx: &CacheLookupCandidate) -> bool {
        self.policy.should_lookup(ctx)
    }

    /// Looks up `key` with single-flight deduplication across concurrent callers.
    ///
    /// - Evicts the [`FlightTable`] slot immediately upon completion so `FlightTable` acts purely
    ///   as an in-flight RPC coalescer (never leaking unbounded memory alongside `backend`'s own
    ///   eviction/TTL policy!).
    /// - Degrades backend errors to `None` while incrementing `stats.errors`.
    pub async fn get_single_flight(&self, key: CacheKey) -> Option<ByteBuffer> {
        self.stats.lookups.fetch_add(1, Ordering::Relaxed);

        let outcome = if let std::task::Poll::Ready(hit) = self.backend.lookup_resident(key) {
            hit
        } else {
            match self.flights.acquire(key) {
                FlightAcquire::Hit(cached) => {
                    self.stats
                        .single_flight_coalesced
                        .fetch_add(1, Ordering::Relaxed);
                    cached
                }
                FlightAcquire::Leader(leader) => self.drive_leader(key, leader).await,
                FlightAcquire::Joined(mut follower) => {
                    self.stats
                        .single_flight_coalesced
                        .fetch_add(1, Ordering::Relaxed);
                    loop {
                        match follower.poll() {
                            FlightPoll::Ready(Ok(val)) => break val,
                            FlightPoll::Ready(Err(_)) => break None,
                            FlightPoll::Promoted(leader) => {
                                break self.drive_leader(key, leader).await;
                            }
                            FlightPoll::Pending(waiter) => {
                                waiter.wait().await;
                            }
                        }
                    }
                }
            }
        };

        match &outcome {
            Some(buf) => {
                self.stats.hits.fetch_add(1, Ordering::Relaxed);
                let len = u64::try_from(buf.len()).unwrap_or(u64::MAX);
                self.stats.bytes_read.fetch_add(len, Ordering::Relaxed);
            }
            None => {
                self.stats.misses.fetch_add(1, Ordering::Relaxed);
            }
        }
        outcome
    }

    async fn drive_leader(
        &self,
        key: CacheKey,
        leader: FlightLeader<CacheKey, Option<ByteBuffer>>,
    ) -> Option<ByteBuffer> {
        // Ensure that once `leader.complete(Ok(..))` transitions the slot to `FlightState::Ready`,
        // we immediately remove the slot from `self.flights` so `FlightTable` never retains entries
        // permanently past the in-flight window. Followers holding `Arc<FlightSlot>` still read
        // `FlightState::Ready` from their existing slot handle without losing the result!
        let _cleanup = TransientFlightGuard {
            flights: &self.flights,
            key,
        };
        match self.backend.get(key).await {
            Ok(opt_buf) => {
                leader.complete(Ok(opt_buf.clone()));
                opt_buf
            }
            Err(err) => {
                self.stats.errors.fetch_add(1, Ordering::Relaxed);
                let shared_err = Arc::new(vortex_err!("KvCache::get failed: {err}"));
                leader.complete(Err(shared_err));
                None
            }
        }
    }

    /// Evaluates [`CachePolicy::should_store`] on `candidate`; if admitted, invokes `make_payload`
    /// once after reserving capacity in [`CacheWriteSink`].
    ///
    /// Returns `true` iff the job was both admitted by policy and accepted into the write queue.
    pub fn maybe_enqueue_write(
        &self,
        candidate: &CacheStoreCandidate,
        make_payload: impl FnOnce() -> CacheWritePayload,
    ) -> bool {
        match self.policy.should_store(candidate) {
            StoreDecision::Skip => {
                self.stats
                    .writes_skipped_policy
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
            StoreDecision::Store { ttl_secs, priority } => {
                self.stats.writes_admitted.fetch_add(1, Ordering::Relaxed);
                self.write_sink
                    .try_enqueue_with(candidate.estimated_bytes, &self.stats, || {
                        CacheWriteJob::new(candidate.key, make_payload(), ttl_secs, priority)
                    })
            }
        }
    }

    /// Host runtime helper: spawns [`CacheWriteDriver::run`] onto the caller-supplied Tokio
    /// [`tokio::runtime::Handle`] (keeping core scan execution 100% free of ambient `tokio::spawn`).
    #[cfg(feature = "tokio")]
    pub fn spawn_background_writer(
        &self,
        handle: &tokio::runtime::Handle,
    ) -> tokio::task::JoinHandle<()> {
        self.spawn_background_writer_with_concurrency(handle, DEFAULT_WRITER_CONCURRENCY)
    }

    /// Host runtime helper: spawns [`CacheWriteDriver::run`] with an explicit `max_concurrency`.
    #[cfg(feature = "tokio")]
    pub fn spawn_background_writer_with_concurrency(
        &self,
        handle: &tokio::runtime::Handle,
        max_concurrency: usize,
    ) -> tokio::task::JoinHandle<()> {
        let sink = Arc::clone(&self.write_sink);
        let backend = Arc::clone(&self.backend);
        let stats = Arc::clone(&self.stats);
        handle.spawn(async move {
            CacheWriteDriver::run(sink, backend, stats, max_concurrency).await;
        })
    }

    /// Host runtime helper: spawns a scoped background [`CacheWriteDriver`] returning an RAII
    /// [`CacheWriterGuard`] that stops this writer task on drop without closing [`CacheWriteSink`]
    /// (safe when multiple `scandal_tokio::ScanRuntime` instances share one `Arc<ScanKvCache>`).
    #[cfg(feature = "tokio")]
    pub fn spawn_scoped_background_writer(
        &self,
        handle: &tokio::runtime::Handle,
    ) -> CacheWriterGuard {
        self.spawn_scoped_background_writer_with_concurrency(handle, DEFAULT_WRITER_CONCURRENCY)
    }

    /// Spawns a scoped background [`CacheWriteDriver`] with an explicit `max_concurrency`.
    #[cfg(feature = "tokio")]
    pub fn spawn_scoped_background_writer_with_concurrency(
        &self,
        handle: &tokio::runtime::Handle,
        max_concurrency: usize,
    ) -> CacheWriterGuard {
        let stop = Arc::new(AtomicBool::new(false));
        let owner = Arc::downgrade(&stop);
        let sink = Arc::clone(&self.write_sink);
        let sink_guard = Arc::clone(&self.write_sink);
        let backend = Arc::clone(&self.backend);
        let stats = Arc::clone(&self.stats);
        let task = handle.spawn(async move {
            CacheWriteDriver::drive(sink, backend, stats, max_concurrency, move || {
                owner.upgrade().map(|flag| flag.load(Ordering::Acquire))
            })
            .await;
        });
        CacheWriterGuard::new(stop, sink_guard, task)
    }

    /// Deterministically drains and flushes all currently queued writes in [`CacheWriteSink`].
    pub fn drain_writes_for_test(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            CacheWriteDriver::drain_all_pending(
                self.write_sink.as_ref(),
                self.backend.as_ref(),
                self.stats.as_ref(),
            )
            .await;
        })
    }
}
