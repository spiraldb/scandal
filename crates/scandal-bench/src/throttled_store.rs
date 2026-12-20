//! `ThrottledObjectStore`: real-time TTFB + token-bucket bandwidth cap over `Arc<dyn ObjectStore>`.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use scandal::kernel::ObjectLatencyProfile;
use tokio::sync::Semaphore;

/// Snapshot of `ThrottledObjectStore` metrics.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ThrottledMetrics {
    pub heads: u64,
    pub gets: u64,
    pub bytes: u64,
    /// Union of charged GET ranges per immutable object, when enabled.
    pub unique_bytes: Option<u64>,
    pub max_in_flight: u64,
}

#[derive(Debug)]
struct TokenBucket {
    tokens: f64,
    capacity: f64,
    bytes_per_sec: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(bytes_per_sec: u64) -> Self {
        let rate = (bytes_per_sec.max(1)) as f64;
        Self {
            tokens: rate,
            capacity: rate,
            bytes_per_sec: rate,
            last_refill: Instant::now(),
        }
    }

    fn take(&mut self, bytes: u64) -> Duration {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.bytes_per_sec).min(self.capacity);
        self.last_refill = now;

        self.tokens -= bytes as f64;
        if self.tokens >= 0.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64((-self.tokens) / self.bytes_per_sec)
        }
    }
}

/// GET counters and ranges share the bucket lock so an outstanding read
/// can't contribute bytes to only one side of a sample.
struct Transfers {
    bucket: TokenBucket,
    gets: u64,
    bytes: u64,
    ranges: Option<FxHashMap<Path, Vec<Range<u64>>>>,
}

impl Transfers {
    fn unique_bytes(&mut self) -> Option<u64> {
        let ranges = self.ranges.as_mut()?;
        let mut total = 0;
        for reads in ranges.values_mut() {
            reads.sort_unstable_by_key(|range| range.start);
            let mut end = 0;
            for range in reads {
                total += range.end.saturating_sub(range.start.max(end));
                end = end.max(range.end);
            }
        }
        Some(total)
    }
}

/// `ObjectStore` wrapper enforcing configurable TTFB and token-bucket bandwidth.
pub struct ThrottledObjectStore {
    permits: Option<Semaphore>,
    inner: Arc<dyn ObjectStore>,
    ttfb: Duration,
    head_latency: Duration,
    transfers: Mutex<Transfers>,
    heads: AtomicU64,
    in_flight: AtomicU64,
    max_in_flight: AtomicU64,
}

impl fmt::Debug for ThrottledObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThrottledObjectStore")
            .field("ttfb", &self.ttfb)
            .field("metrics", &self.metrics())
            .finish()
    }
}

impl fmt::Display for ThrottledObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ThrottledObjectStore({})", self.inner)
    }
}

impl ThrottledObjectStore {
    /// Use the same remote latency and bandwidth as scan planning. Limit
    /// the initial and refill credit to one bandwidth-delay product.
    #[must_use]
    pub fn s3(inner: Arc<dyn ObjectStore>) -> Self {
        Self::with_profile(inner, ObjectLatencyProfile::object_store())
    }

    /// Use a shared bandwidth cap and one bandwidth-delay product of burst credit.
    #[must_use]
    pub fn with_profile(inner: Arc<dyn ObjectStore>, profile: ObjectLatencyProfile) -> Self {
        Self::new(
            inner,
            Duration::from_nanos(profile.rtt_ns),
            profile.bandwidth_bytes_per_sec,
        )
        .with_burst_bytes(profile.breakeven_bytes())
    }

    /// Creates a new `ThrottledObjectStore` with `ttfb` and `bytes_per_sec`.
    #[must_use]
    pub fn new(inner: Arc<dyn ObjectStore>, ttfb: Duration, bytes_per_sec: u64) -> Self {
        Self {
            permits: None,
            inner,
            ttfb,
            head_latency: ttfb,
            transfers: Mutex::new(Transfers {
                bucket: TokenBucket::new(bytes_per_sec),
                ranges: None,
                gets: 0,
                bytes: 0,
            }),
            heads: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            max_in_flight: AtomicU64::new(0),
        }
    }

    /// Limit actual GETs and HEADs after multi-range requests have been split.
    #[must_use]
    pub fn with_request_limit(mut self, requests: usize) -> Self {
        assert!(requests > 0);
        self.permits = Some(Semaphore::new(requests));
        self
    }

    /// Model cached object sizes independently of GET latency. HEAD still
    /// reaches the backing store and counts towards the request total.
    #[must_use]
    pub fn with_head_latency(mut self, latency: Duration) -> Self {
        self.head_latency = latency;
        self
    }

    /// Cap the initial and refill burst for a sustained-throughput experiment.
    /// Each new query starts with this many bytes of credit, independent of
    /// the time spent registering tables or warming caches.
    #[must_use]
    pub fn with_burst_bytes(mut self, bytes: u64) -> Self {
        let bucket = &mut self.transfers.get_mut().bucket;
        bucket.capacity = bytes as f64;
        bucket.tokens = bucket.capacity;
        self
    }

    /// Track charged GET ranges by path. Benchmark objects must remain
    /// immutable between resets.
    #[must_use]
    pub fn with_range_tracking(mut self) -> Self {
        self.transfers.get_mut().ranges = Some(FxHashMap::default());
        self
    }

    /// Returns a snapshot of recorded metrics.
    #[must_use]
    pub fn metrics(&self) -> ThrottledMetrics {
        let mut transfers = self.transfers.lock();
        ThrottledMetrics {
            heads: self.heads.load(Ordering::Relaxed),
            gets: transfers.gets,
            bytes: transfers.bytes,
            unique_bytes: transfers.unique_bytes(),
            max_in_flight: self.max_in_flight.load(Ordering::Relaxed),
        }
    }

    /// Resets all recorded metrics to zero.
    pub fn reset_metrics(&self) {
        let mut transfers = self.transfers.lock();
        if let Some(ranges) = &mut transfers.ranges {
            ranges.clear();
        }
        transfers.gets = 0;
        transfers.bytes = 0;
        self.heads.store(0, Ordering::Relaxed);
        self.max_in_flight.store(0, Ordering::Relaxed);
    }

    fn enter_in_flight(&self, count: u64) -> InFlightGuard<'_> {
        if count > 0 {
            let cur = self.in_flight.fetch_add(count, Ordering::Relaxed) + count;
            let _ = self.max_in_flight.fetch_max(cur, Ordering::Relaxed);
        }
        InFlightGuard {
            in_flight: &self.in_flight,
            count,
        }
    }

    async fn throttle(&self, head: bool, location: &Path, range: &Range<u64>) {
        let total_wait = if head {
            self.heads.fetch_add(1, Ordering::Relaxed);
            self.head_latency
        } else {
            let bytes = range.end.saturating_sub(range.start);
            let mut transfers = self.transfers.lock();
            if let Some(ranges) = &mut transfers.ranges {
                ranges
                    .entry(location.clone())
                    .or_default()
                    .push(range.clone());
            }
            transfers.gets += 1;
            transfers.bytes += bytes;
            self.ttfb.saturating_add(transfers.bucket.take(bytes))
        };
        if !total_wait.is_zero() {
            tokio::time::sleep(total_wait).await;
        }
    }
}

struct InFlightGuard<'a> {
    in_flight: &'a AtomicU64,
    count: u64,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        if self.count > 0 {
            self.in_flight.fetch_sub(self.count, Ordering::Relaxed);
        }
    }
}

#[async_trait]
impl ObjectStore for ThrottledObjectStore {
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
        let _permit = match &self.permits {
            Some(limit) => limit.acquire().await.ok(),
            None => None,
        };
        let _guard = self.enter_in_flight(1);
        let head = options.head;
        let mut result = self.inner.get_opts(location, options).await?;
        if head {
            // A local HEAD can carry a file descriptor and a full-file range.
            result.range = 0..0;
            result.payload = GetResultPayload::Stream(Box::pin(futures::stream::empty()));
        }
        self.throttle(head, location, &result.range).await;
        if matches!(result.payload, GetResultPayload::File(..)) {
            // Expose only the requested bytes. ObjectStoreReadAt can retain
            // an open descriptor and bypass all later simulated requests.
            let meta = result.meta.clone();
            let range = result.range.clone();
            let attributes = std::mem::take(&mut result.attributes);
            let extensions = std::mem::take(&mut result.extensions);
            let bytes = result.bytes().await?;
            return Ok(GetResult {
                payload: GetResultPayload::Stream(Box::pin(futures::stream::once(async move {
                    Ok(bytes)
                }))),
                meta,
                range,
                attributes,
                extensions,
            });
        }
        Ok(result)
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

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use vortex::VortexSessionDefault;
    use vortex_buffer::Alignment;
    use vortex_io::VortexReadAt;
    use vortex_io::object_store::ObjectStoreReadAt;
    use vortex_io::session::RuntimeSessionExt;
    use vortex_session::VortexSession;

    #[tokio::test]
    async fn request_limit_is_shared_and_released_on_cancellation() -> Result<()> {
        let path = Path::from("data");
        let store =
            ThrottledObjectStore::new(Arc::new(InMemory::new()), Duration::from_millis(1), 1024)
                .with_request_limit(1);
        store.put(&path, vec![1, 2].into()).await?;
        let mut first = Box::pin(store.get_range(&path, 0..1));
        let mut next = Box::pin(store.head(&path));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut next).is_pending());
        assert_eq!(store.metrics().heads, 0);
        drop(first);
        assert_eq!(next.await?.size, 2);
        assert_eq!(store.metrics().max_in_flight, 1);
        Ok(())
    }

    #[tokio::test]
    async fn range_tracking_counts_unique_get_bytes_per_object() -> Result<()> {
        let store = ThrottledObjectStore::new(Arc::new(InMemory::new()), Duration::ZERO, 1024);
        assert_eq!(store.metrics().unique_bytes, None);
        let store = store.with_range_tracking();
        let a = Path::from("a");
        let b = Path::from("b");
        for path in [&a, &b] {
            store.put(path, vec![0; 32].into()).await?;
        }
        store.head(&a).await?;
        assert_eq!(store.metrics().unique_bytes, Some(0));
        for range in [6..12, 0..8, 2..4, 16..20] {
            store.get_range(&a, range).await?;
        }
        assert_eq!(store.metrics().unique_bytes, Some(16));
        store.get_range(&b, 0..8).await?;
        assert_eq!(store.metrics().bytes, 28);
        assert_eq!(store.metrics().unique_bytes, Some(24));
        store.reset_metrics();
        assert_eq!(store.metrics().unique_bytes, Some(0));
        store.get_range(&a, 0..8).await?;
        assert_eq!(store.metrics().unique_bytes, Some(8));
        Ok(())
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn get_ranges_coalesces_adjacent_ranges_to_single_get() {
        let mem = Arc::new(InMemory::new());
        let path = Path::from("test.bin");
        let payload = vec![0xABu8; 512 * 1024];
        mem.put(&path, payload.into()).await.expect("put");

        let store = ThrottledObjectStore::new(mem, Duration::ZERO, 100 * 1024 * 1024);
        let ranges: Vec<Range<u64>> = (0..50u64)
            .map(|i| {
                let start = i * 8192;
                start..start + 4096
            })
            .collect();
        let out = store.get_ranges(&path, &ranges).await.expect("get_ranges");
        assert_eq!(out.len(), 50);
        let snap = store.metrics();
        assert_eq!(
            snap.gets, 1,
            "50 adjacent 4 KiB ranges must coalesce to 1 GET"
        );
        assert!(snap.bytes >= 49 * 8192 + 4096);
    }

    #[tokio::test]
    async fn local_head_preserves_size_without_charging_a_payload()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let fs = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = Path::from("metadata.bin");
        fs.put(&path, vec![1; 8192].into()).await?;
        let store = ThrottledObjectStore::new(fs, Duration::ZERO, 100 * 1024 * 1024);
        let result = store
            .get_opts(
                &path,
                GetOptions {
                    head: true,
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(result.meta.size, 8192);
        assert!(result.bytes().await?.is_empty());
        assert_eq!(store.metrics().heads, 1);
        assert_eq!(store.metrics().gets, 0);
        assert_eq!(store.metrics().bytes, 0);
        assert_eq!(store.get_range(&path, 4..12).await?.len(), 8);
        assert_eq!(store.metrics().gets, 1);
        assert_eq!(store.metrics().bytes, 8);
        Ok(())
    }

    #[tokio::test]
    async fn cached_metadata_does_not_remove_get_latency()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mem = Arc::new(InMemory::new());
        let path = Path::from("object");
        mem.put(&path, vec![1; 16].into()).await?;
        let store = ThrottledObjectStore::new(mem, Duration::from_secs(60), 1024)
            .with_head_latency(Duration::ZERO)
            .with_burst_bytes(8);
        let meta = tokio::time::timeout(Duration::from_secs(1), store.head(&path)).await??;
        assert_eq!(meta.size, 16);
        let get = store.get_range(&path, 0..8);
        assert!(
            tokio::time::timeout(Duration::from_millis(1), get)
                .await
                .is_err()
        );
        assert_eq!(store.metrics().heads, 1);
        assert_eq!(store.metrics().bytes, 8);
        assert_eq!(store.metrics().max_in_flight, 1);
        Ok(())
    }

    #[tokio::test]
    async fn vortex_range_after_the_footer_still_uses_the_store()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let fs = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = Path::from("two-ranges");
        fs.put(&path, Vec::from(&b"datameta"[..]).into()).await?;
        let store = Arc::new(ThrottledObjectStore::new(fs, Duration::ZERO, 1024));
        let session = VortexSession::default().with_tokio();
        let reader = ObjectStoreReadAt::new(
            Arc::<ThrottledObjectStore>::clone(&store),
            path,
            session.handle(),
        );
        for (offset, expected) in [(4, b"meta"), (0, b"data")] {
            let result = reader.read_at(offset, 4, Alignment::new(1)).await?;
            assert_eq!(result.to_host().await.as_slice(), expected);
        }
        assert_eq!(store.metrics().gets, 2);
        assert_eq!(store.metrics().bytes, 8);
        Ok(())
    }
}
