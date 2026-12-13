//! RAII multi-stream scan lifecycle leases ([`SharedScanLease`] and [`StreamLease`]).
//!
//! Coordinates `N` concurrent host partition streams over a shared [`Arc<Scan>`] (and optional
//! [`Arc<SharedIoPump>`] + [`Arc<IoScope>`]):
//! - Dropping an individual stream early decrements `live_streams` without disturbing sibling
//!   partitions still reading from the same [`Scan`].
//! - As soon as `live_streams` reaches `0`, [`SharedScanLease`] immediately cancels [`Scan`]
//!   (whenever any stream aborted early or work remains), clears any attached announce
//!   [`IoScope`], and lets the [`SharedIoPump`] retire once its remaining reads drain.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::Mutex;

use scandal::io::IoScope;
use scandal::scan::{Scan, ScanAggState};
use vortex_error::{VortexResult, vortex_err};

use crate::shared_pump::{PartitionLease, SharedIoPump};

struct SharedScanLeaseInner {
    scan: Arc<Scan>,
    pump: Option<Arc<SharedIoPump>>,
    pump_lease: Mutex<Option<PartitionLease>>,
    announce_scope: Mutex<Option<Arc<IoScope>>>,
    live_streams: AtomicUsize,
    any_aborted: AtomicBool,
    closed: AtomicBool,
}

impl SharedScanLeaseInner {
    fn ensure_pump_lease_active(&self) {
        let Some(pump) = &self.pump else {
            return;
        };
        let mut guard = self.pump_lease.lock();
        if guard.is_none() && !self.closed.load(Ordering::Acquire) {
            let mut lease = pump.acquire_lease(Arc::clone(&self.scan));
            // `SharedScanLeaseInner` itself decides whether to call `scan.cancel()`, so mark the
            // underlying `SharedIoPump` partition count guard clean.
            lease.mark_completed_cleanly();
            *guard = Some(lease);
        }
    }

    fn finalize_on_zero(&self, force_cancel: bool) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let scope = self.announce_scope.lock().take();
        if let Some(sc) = scope {
            sc.clear();
            drop(sc);
        }
        if force_cancel || self.any_aborted.load(Ordering::Acquire) || !self.scan.is_exhausted() {
            self.scan.cancel();
        }
        let pump_lease = self.pump_lease.lock().take();
        if let Some(mut pl) = pump_lease {
            pl.release();
        }
    }
}

/// Shared coordinator tracking live host streams attached to an [`Arc<Scan>`] (and optional
/// [`Arc<SharedIoPump>`]).
#[derive(Clone)]
pub struct SharedScanLease {
    inner: Arc<SharedScanLeaseInner>,
}

impl fmt::Debug for SharedScanLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedScanLease")
            .field("live_streams", &self.live_streams())
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}

impl SharedScanLease {
    /// Creates a new `SharedScanLease` over `scan` with `live_streams == 0`.
    #[must_use]
    pub fn new(scan: Arc<Scan>) -> Self {
        Self {
            inner: Arc::new(SharedScanLeaseInner {
                scan,
                pump: None,
                pump_lease: Mutex::new(None),
                announce_scope: Mutex::new(None),
                live_streams: AtomicUsize::new(0),
                any_aborted: AtomicBool::new(false),
                closed: AtomicBool::new(false),
            }),
        }
    }

    /// Acquires an interest in the shared pump while any stream is active.
    #[must_use]
    pub fn with_pump(mut self, pump: Arc<SharedIoPump>) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.pump = Some(pump);
            return self;
        }
        Self {
            inner: Arc::new(SharedScanLeaseInner {
                scan: Arc::clone(&self.inner.scan),
                pump: Some(pump),
                pump_lease: Mutex::new(None),
                announce_scope: Mutex::new(self.inner.announce_scope.lock().clone()),
                live_streams: AtomicUsize::new(0),
                any_aborted: AtomicBool::new(false),
                closed: AtomicBool::new(false),
            }),
        }
    }

    /// Attaches an announce [`IoScope`] to clear and release as soon as `live_streams` reaches `0`.
    #[must_use]
    pub fn with_announce_scope(self, scope: Arc<IoScope>) -> Self {
        *self.inner.announce_scope.lock() = Some(scope);
        self
    }

    /// Atomically creates a `SharedScanLease` pre-populated with `initial_streams` [`StreamLease`]s
    /// so stream `0` dropping before stream `1` starts polling can never prematurely hit `0`.
    #[must_use]
    pub fn pre_leased(
        scan: Arc<Scan>,
        initial_streams: usize,
        pump: Option<Arc<SharedIoPump>>,
    ) -> (Self, Vec<StreamLease>) {
        let mut shared = Self::new(scan);
        if let Some(p) = pump {
            shared = shared.with_pump(p);
        }
        if initial_streams == 0 {
            shared.close();
            return (shared, Vec::new());
        }
        shared
            .inner
            .live_streams
            .store(initial_streams, Ordering::Release);
        shared.inner.ensure_pump_lease_active();
        let leases = (0..initial_streams)
            .map(|_| StreamLease {
                inner: Some(Arc::clone(&shared.inner)),
                completed_cleanly: false,
            })
            .collect();
        (shared, leases)
    }

    /// Acquires one new RAII [`StreamLease`], incrementing `live_streams`.
    #[must_use]
    pub fn acquire(&self) -> StreamLease {
        let prev = self.inner.live_streams.fetch_add(1, Ordering::AcqRel);
        if prev == 0 {
            self.inner.ensure_pump_lease_active();
        }
        StreamLease {
            inner: Some(Arc::clone(&self.inner)),
            completed_cleanly: false,
        }
    }

    /// Shared [`Scan`] governed by this lease.
    #[must_use]
    pub fn scan(&self) -> &Arc<Scan> {
        &self.inner.scan
    }

    /// Optional [`SharedIoPump`] attached to this lease.
    #[must_use]
    pub fn pump(&self) -> Option<&Arc<SharedIoPump>> {
        self.inner.pump.as_ref()
    }

    /// Number of currently live [`StreamLease`] handles.
    #[must_use]
    pub fn live_streams(&self) -> usize {
        self.inner.live_streams.load(Ordering::Acquire)
    }

    /// Returns `true` once `live_streams` has dropped to `0` (or [`Self::close`] was called).
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Explicitly cancels [`Scan`], clears any announce scope, and releases the [`SharedIoPump`].
    pub fn close(&self) {
        self.inner.finalize_on_zero(true);
    }
}

/// Per-stream RAII lease acquired from a [`SharedScanLease`].
///
/// Cloning a `StreamLease` increments `live_streams`; dropping the last active `StreamLease`
/// transitions `live_streams` from `1 -> 0` and immediately finalizes the scan and I/O pump.
pub struct StreamLease {
    inner: Option<Arc<SharedScanLeaseInner>>,
    completed_cleanly: bool,
}

impl fmt::Debug for StreamLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamLease")
            .field("active", &self.inner.is_some())
            .field("completed_cleanly", &self.completed_cleanly)
            .finish()
    }
}

impl Clone for StreamLease {
    fn clone(&self) -> Self {
        let inner = self.inner.as_ref().map(|shared| {
            shared.live_streams.fetch_add(1, Ordering::AcqRel);
            Arc::clone(shared)
        });
        Self {
            inner,
            completed_cleanly: false,
        }
    }
}

impl StreamLease {
    /// Drive one worker under the execution's existing pump lease. The
    /// execution must propagate failures to its other participants and
    /// cancel the scan if a local partial cannot be delivered.
    pub async fn drive_partial(&self) -> VortexResult<ScanAggState> {
        let pump = self
            .pump()
            .ok_or_else(|| vortex_err!("Aggregate lease needs a live pump"))?;
        let scan = self
            .scan()
            .ok_or_else(|| vortex_err!("Aggregate lease has been released"))?;
        pump.drive_partial(scan).await
    }

    /// Returns the shared [`Scan`] if this lease has not been released yet.
    #[must_use]
    pub fn scan(&self) -> Option<&Arc<Scan>> {
        self.inner.as_ref().map(|s| &s.scan)
    }

    /// Returns the attached [`SharedIoPump`], if any.
    #[must_use]
    pub fn pump(&self) -> Option<&Arc<SharedIoPump>> {
        self.inner.as_ref().and_then(|s| s.pump.as_ref())
    }

    /// Current live stream count on the parent [`SharedScanLease`].
    #[must_use]
    pub fn live_streams(&self) -> usize {
        self.inner
            .as_ref()
            .map_or(0, |s| s.live_streams.load(Ordering::Acquire))
    }

    /// Marks this stream as having reached natural end-of-stream (`Poll::Ready(None)`).
    pub fn mark_completed_cleanly(&mut self) {
        self.completed_cleanly = true;
    }

    /// Explicitly releases this stream lease early (idempotent).
    pub fn release(&mut self) {
        let Some(shared) = self.inner.take() else {
            return;
        };
        if !self.completed_cleanly {
            shared.any_aborted.store(true, Ordering::Release);
        }
        let prev = shared.live_streams.fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            shared.finalize_on_zero(false);
        }
    }
}

impl Drop for StreamLease {
    fn drop(&mut self) {
        self.release();
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use futures::StreamExt;
    use futures::future::{BoxFuture, pending};
    use tokio::sync::Notify;
    use tokio::time::timeout;
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::DType;
    use vortex_buffer::ByteBuffer;
    use vortex_error::SharedVortexResult;

    use object_store::memory::InMemory;
    use scandal::budget::SegmentBudget;
    use scandal::compile::Blueprint;

    use crate::{ObjectStoreDriver, ScanArrayStream, SharedIoPump};
    use scandal::host::HostIoDriver;
    use scandal::io::{
        ByteRead, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler, ObjectSpec,
        PhysicalRead, Priority, ReadResult, ReadTarget,
    };
    use scandal::plan::RowIdLeaf;
    use scandal::scan::{OrderMode, Scan};

    use super::SharedScanLease;

    #[tokio::test]
    async fn host_batch_target_cannot_join_distinct_ordered_segments()
    -> vortex_error::VortexResult<()> {
        let plan = RowIdLeaf::new(0, 9).into_plan();
        let dtype = plan.dtype().clone();
        let request =
            scandal::format::ScanSpec::new(Arc::new(Blueprint::project_all(&dtype, None)));
        let scan = Arc::new(
            Scan::builder(plan, request, OrderMode::RowOrdered)?
                .start_segments([3, 2, 4].into_iter())?,
        );
        let pump = SharedIoPump::new(
            Arc::clone(scan.scheduler()),
            Arc::new(StalledFirstRead::default()),
        );
        let mut stream = ScanArrayStream::new(scan, pump, dtype).with_target_batch_rows(1024);
        let mut sizes = Vec::new();
        while let Some(array) = stream.next().await {
            sizes.push(array?.len());
        }
        assert_eq!(sizes, [3, 2, 4]);
        Ok(())
    }

    #[derive(Debug, Default)]
    struct StalledFirstRead(Notify);

    impl HostIoDriver for StalledFirstRead {
        fn execute_read<'a>(
            &'a self,
            read: PhysicalRead,
        ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
            Box::pin(async move {
                if read.read == ByteRead::range(0, 64) {
                    self.0.notify_one();
                    return pending().await;
                }
                Ok(ReadResult::new(
                    BufferHandle::new_host(ByteBuffer::full(0x42, 64)),
                    None,
                ))
            })
        }

        fn drive_sync(&self, _scheduler: &IoScheduler, _max_batch: usize) -> usize {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn clean_stream_completion_releases_announcements_while_scan_and_lease_survive() {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
        let object = scheduler.register(ObjectSpec::nvme("announced", Some(128)));
        let driver = Arc::new(StalledFirstRead::default());
        let pump = SharedIoPump::new(
            Arc::clone(&scheduler),
            Arc::<StalledFirstRead>::clone(&driver),
        );
        let scan = Arc::new(
            Scan::open_with_scheduler(
                scandal::plan::ConstantLeaf::null(DType::Null, 10).into_plan(),
                scandal::format::ScanSpec::new(Arc::new(Blueprint::project_all(
                    &DType::Null,
                    None,
                ))),
                Arc::clone(&scheduler),
                OrderMode::Unordered,
            )
            .expect("valid scan"),
        );
        let shared = SharedScanLease::new(Arc::clone(&scan)).with_pump(Arc::clone(&pump));
        let mut stream = ScanArrayStream::new(Arc::clone(&scan), Arc::clone(&pump), DType::Null)
            .with_stream_lease(shared.acquire());
        let first = ReadTarget::new(object, ByteRead::range(0, 64));
        scan.announce_reads([IoRequest::new(IoRequestId(0), first, IoIntent::Announce)]);
        let scope = scheduler.scope();
        let mut session = scope.session();
        let _ = session.submit(first, IoIntent::Fetch(Priority::Demand));
        scope.flush(&mut session);
        pump.kick();
        timeout(Duration::from_secs(2), driver.0.notified())
            .await
            .expect("initial read stalled before dispatch");

        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            rows += batch.expect("stream batch").len();
        }
        assert_eq!(rows, 10);
        assert_eq!(scheduler.in_flight_reads(), 1);

        // The second read needs the only slot. No further kick or driver
        // completion will free it if the exhausted scan still retains the first.
        let next_scope = scheduler.scope();
        let mut next = next_scope.session();
        let _ = next.submit(
            ReadTarget::new(object, ByteRead::range(64, 64)),
            IoIntent::Fetch(Priority::Demand),
        );
        next_scope.flush(&mut next);
        pump.kick();
        drop(scope);
        let mut completions = Vec::new();
        timeout(Duration::from_secs(2), async {
            loop {
                let waiter = next_scope.inbox_waiter(&mut next);
                if next.poll_completions(&mut completions) != 0 {
                    break;
                }
                waiter.wait().await;
            }
        })
        .await
        .expect("exhausted scan retained the only read slot");
        assert_eq!(completions.len(), 1);
        assert!(completions[0].result.is_ok());
        assert_eq!(pump.metrics().physical_gets, 2);
        assert!(shared.is_closed());
        assert!(!scan.is_cancelled());
    }

    #[test]
    fn stream_lease_cancels_scan_clears_announce_scope_and_stops_pump_at_zero() {
        let budget = SegmentBudget::new(4 * 1024 * 1024);
        let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
        let obj = sched.register(ObjectSpec::nvme("lease_test.vortex", Some(64 * 1024)));
        // Outside a Tokio runtime the pump runs on the shared fallback executor.
        let driver = Arc::new(ObjectStoreDriver::new(Arc::new(InMemory::new()), None));
        let pump = SharedIoPump::new(Arc::clone(&sched), driver);

        let announce_scope = Arc::new(sched.scope());
        let mut sess = announce_scope.session();
        let _ = sess.submit(
            ReadTarget::new(obj, ByteRead::range(0, 4096)),
            IoIntent::Prefetch,
        );
        announce_scope.flush(&mut sess);
        let mut phys = Vec::new();
        assert_eq!(sched.take_reads(1, &mut phys), 1);
        sched.complete(
            phys[0].id,
            Ok(ReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(0x33, 4096)),
                None,
            )),
        );
        assert_eq!(budget.cached_bytes(), 4096);

        let plan = scandal::plan::ConstantLeaf::null(DType::Null, 100).into_plan();
        let bp = Arc::new(Blueprint::project_all(&DType::Null, None));
        let scan = Arc::new(
            Scan::open_with_scheduler(
                plan,
                scandal::format::ScanSpec::new(bp),
                Arc::clone(&sched),
                OrderMode::Unordered,
            )
            .expect("valid scan"),
        );

        let (shared, mut leases) =
            SharedScanLease::pre_leased(Arc::clone(&scan), 2, Some(Arc::clone(&pump)));
        let shared = shared.with_announce_scope(Arc::clone(&announce_scope));
        assert_eq!(shared.live_streams(), 2);
        assert_eq!(pump.active_partitions(), 1);
        pump.kick();
        assert!(pump.is_background_active());

        // Stream 0 finishes cleanly -> scan and pump remain active while Stream 1 is still live!
        let mut s0 = leases.pop().expect("s0");
        s0.mark_completed_cleanly();
        drop(s0);
        assert_eq!(shared.live_streams(), 1);
        assert!(!scan.is_cancelled());
        assert_eq!(budget.cached_bytes(), 4096);

        // Stream 1 drops early (e.g. GlobalLimitExec) -> live_streams hits 0, cancels scan, clears scope, stops pump!
        let s1 = leases.pop().expect("s1");
        drop(s1);
        assert_eq!(shared.live_streams(), 0);
        assert!(shared.is_closed());
        assert!(scan.is_cancelled());
        assert_eq!(budget.cached_bytes(), 0);
        assert_eq!(pump.active_partitions(), 0);
        let deadline = Instant::now() + Duration::from_secs(2);
        while pump.is_background_active() {
            assert!(
                Instant::now() < deadline,
                "idle fallback pump did not retire"
            );
            std::thread::yield_now();
        }
    }
}
