//! RAII multi-stream scan lifecycle leases ([`SharedScanLease`] and [`StreamLease`]).
//!
//! Coordinates `N` concurrent host partition streams over a shared [`Arc<Scan>`] (and optional
//! [`Arc<SharedIoPump>`] + [`Arc<IoScope>`]):
//! - Dropping an individual stream early decrements `live_streams` without disturbing sibling
//!   partitions still reading from the same [`Scan`].
//! - As soon as `live_streams` reaches `0`, [`SharedScanLease`] immediately cancels [`Scan`]
//!   (whenever any stream aborted early or work remains), clears any attached announce
//!   [`IoScope`], and stops the [`SharedIoPump`] non-blockingly when no active partitions remain.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::Mutex;

use scandal::io::IoScope;
use scandal::scan::Scan;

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
        } else if let Some(pump) = &self.pump
            && pump.active_partitions() == 0
        {
            pump.stop_background_nonblocking();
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

    /// Attaches a [`SharedIoPump`] to stop non-blockingly when `live_streams` reaches `0`.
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

    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::DType;
    use vortex_buffer::ByteBuffer;

    use object_store::memory::InMemory;
    use scandal::budget::SegmentBudget;
    use scandal::compile::Blueprint;

    use crate::{ObjectStoreDriver, SharedIoPump};
    use scandal::io::{
        ByteRead, IoIntent, IoLimits, IoScheduler, ObjectSpec, ReadResult, ReadTarget,
    };
    use scandal::plan::Plan;
    use scandal::scan::{OrderMode, Scan};

    use super::SharedScanLease;

    #[test]
    fn stream_lease_cancels_scan_clears_announce_scope_and_stops_pump_at_zero() {
        let budget = SegmentBudget::new(4 * 1024 * 1024);
        let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
        let obj = sched.register(ObjectSpec::nvme("lease_test.vortex", Some(64 * 1024)));
        // An async driver outside any Tokio runtime, so `kick` starts the fallback pump thread
        // and the test can watch the lease stop it.
        let driver = Arc::new(ObjectStoreDriver::new(Arc::new(InMemory::new()), None));
        let pump = SharedIoPump::new(Arc::clone(&sched), driver);

        let announce_scope = Arc::new(sched.scope());
        let mut sess = sched.session(&announce_scope);
        let _ = sess.submit(
            ReadTarget::new(obj, ByteRead::range(0, 4096)),
            IoIntent::Prefetch,
        );
        sched.flush(&mut sess, Some(&announce_scope));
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

        let plan = Arc::new(Plan::Concat {
            row_count: 100,
            dtype: DType::Null,
            children: Vec::new(),
        });
        let bp = Arc::new(Blueprint::project_all(&DType::Null, None));
        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            scandal::format::ScanRequest::new(bp),
            Arc::clone(&sched),
            OrderMode::Unordered,
        ));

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
        assert!(!pump.is_background_active());
    }
}
