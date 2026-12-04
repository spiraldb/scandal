//! Deterministic virtual-clock `SimObjectStore` for GET/byte-amplification assertions.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// Snapshot of virtual-clock S3 metrics.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct SimMetrics {
    pub get_count: u64,
    pub bytes_read: u64,
    pub ranges_requested: u64,
    pub virtual_ns: u64,
}

/// Deterministic virtual-clock `ObjectStore` wrapper (no real sleeps).
pub struct SimObjectStore {
    inner: Arc<dyn ObjectStore>,
    ttfb_ns: u64,
    bytes_per_sec: u64,
    get_count: AtomicU64,
    bytes_read: AtomicU64,
    ranges_requested: AtomicU64,
    virtual_ns: AtomicU64,
}

impl fmt::Debug for SimObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimObjectStore")
            .field("ttfb_ns", &self.ttfb_ns)
            .field("bytes_per_sec", &self.bytes_per_sec)
            .field("metrics", &self.metrics())
            .finish()
    }
}

impl SimObjectStore {
    /// Creates a new `SimObjectStore` wrapping `inner` with virtual `ttfb_ns` and `bytes_per_sec`.
    #[must_use]
    pub fn new(inner: Arc<dyn ObjectStore>, ttfb_ns: u64, bytes_per_sec: u64) -> Self {
        Self {
            inner,
            ttfb_ns,
            bytes_per_sec: bytes_per_sec.max(1),
            get_count: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            ranges_requested: AtomicU64::new(0),
            virtual_ns: AtomicU64::new(0),
        }
    }

    /// Returns a snapshot of the recorded metrics.
    #[must_use]
    pub fn metrics(&self) -> SimMetrics {
        SimMetrics {
            get_count: self.get_count.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
            ranges_requested: self.ranges_requested.load(Ordering::Relaxed),
            virtual_ns: self.virtual_ns.load(Ordering::Relaxed),
        }
    }

    /// Resets all counters to zero.
    pub fn reset_metrics(&self) {
        self.get_count.store(0, Ordering::Relaxed);
        self.bytes_read.store(0, Ordering::Relaxed);
        self.ranges_requested.store(0, Ordering::Relaxed);
        self.virtual_ns.store(0, Ordering::Relaxed);
    }

    fn record(&self, gets: u64, ranges: u64, bytes: u64) {
        self.get_count.fetch_add(gets, Ordering::Relaxed);
        self.ranges_requested.fetch_add(ranges, Ordering::Relaxed);
        self.bytes_read.fetch_add(bytes, Ordering::Relaxed);
        let xfer_ns =
            u64::try_from((u128::from(bytes) * 1_000_000_000) / u128::from(self.bytes_per_sec))
                .unwrap_or(u64::MAX);
        self.virtual_ns.fetch_add(
            gets.saturating_mul(self.ttfb_ns).saturating_add(xfer_ns),
            Ordering::Relaxed,
        );
    }
}

impl fmt::Display for SimObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SimObjectStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for SimObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let res = self.inner.get_opts(location, options).await?;
        let len = res.range.end.saturating_sub(res.range.start);
        self.record(1, 1, len);
        Ok(res)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let out = self.inner.get_ranges(location, ranges).await?;
        let total: u64 = out
            .iter()
            .map(|b| u64::try_from(b.len()).unwrap_or(u64::MAX))
            .sum();
        self.record(
            u64::try_from(ranges.len()).unwrap_or(u64::MAX),
            u64::try_from(ranges.len()).unwrap_or(u64::MAX),
            total,
        );
        Ok(out)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
