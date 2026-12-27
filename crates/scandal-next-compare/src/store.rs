//! Read-only local ObjectStore with a shared, processor-sharing download link.
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use parking_lot::Mutex;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::sleep;
use vortex_error::{VortexResult, vortex_err};

tokio::task_local! {
    pub static ASKED: u128;
}

#[derive(Debug)]
struct Link {
    last: Instant,
    active: usize,
    // Service a single continuously active transfer would have received.
    served: f64,
    capacity: f64,
}

impl Link {
    fn rate(&self) -> f64 {
        (self.capacity / self.active.max(1) as f64).min(90e6)
    }

    fn advance(&mut self, now: Instant) {
        self.served += (now - self.last).as_secs_f64() * self.rate();
        self.last = now;
    }
}

#[derive(Debug, Default)]
struct Held {
    live: AtomicU64,
    peak: AtomicU64,
}

struct Payload(Bytes, Arc<Held>);

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        self.1.live.fetch_sub(self.0.len() as u64, Relaxed);
    }
}

#[derive(Debug)]
pub struct Store {
    local: LocalFileSystem,
    pub path: Path,
    pub rate: u64,
    pub limit: usize,
    permits: Semaphore,
    link: Mutex<Link>,
    changed: watch::Sender<()>,
    start: Instant,
    seed: u64,
    trace: bool,
    reads: AtomicU64,
    bytes: AtomicU64,
    held: Arc<Held>,
}

pub struct Remote {
    pub runtime: Runtime,
    tasks: Mutex<JoinSet<()>>,
    pub store: Arc<Store>,
}

impl Remote {
    pub fn new(
        file: &str,
        rate: usize,
        limit: usize,
        seed: u64,
        trace: bool,
    ) -> VortexResult<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()?;
        let path = Path::from_filesystem_path(file).map_err(|e| vortex_err!("{e}"))?;
        let start = Instant::now();
        let rate = rate as u64 * 1_000_000;
        let store = Arc::new(Store {
            local: LocalFileSystem::new(),
            path,
            rate,
            limit,
            permits: Semaphore::new(limit),
            link: Mutex::new(Link {
                last: start,
                active: 0,
                served: 0.,
                capacity: rate as f64,
            }),
            changed: watch::channel(()).0,
            start,
            seed,
            trace,
            reads: 0.into(),
            bytes: 0.into(),
            held: Arc::default(),
        });
        Ok(Self {
            runtime,
            store,
            tasks: Mutex::default(),
        })
    }

    pub fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        let task = ASKED.scope(self.store.us(), task);
        self.tasks.lock().spawn_on(task, self.runtime.handle());
    }

    // Charge even speculative GETs that are still in flight at end of output.
    pub fn drain(&self) {
        let tasks = std::mem::take(&mut *self.tasks.lock());
        self.runtime.block_on(tasks.join_all());
    }
}

// Removing a cancelled transfer must also change the rates of the survivors.
struct Transfer<'a>(&'a Store);

impl Drop for Transfer<'_> {
    fn drop(&mut self) {
        let mut link = self.0.link.lock();
        link.advance(Instant::now());
        link.active -= 1;
        self.0.changed.send_replace(());
    }
}

impl Store {
    pub fn us(&self) -> u128 {
        self.start.elapsed().as_micros()
    }

    pub fn counts(&self) -> (u64, u64, u64) {
        (
            self.reads.load(Relaxed),
            self.bytes.load(Relaxed),
            self.held.peak.load(Relaxed),
        )
    }

    async fn transfer(&self, len: u64) {
        let mut changed = self.changed.subscribe();
        let end = {
            let mut link = self.link.lock();
            link.advance(Instant::now());
            link.active += 1;
            self.changed.send_replace(());
            link.served + len as f64
        };
        let _transfer = Transfer(self);
        loop {
            let wait = {
                changed.borrow_and_update();
                let mut link = self.link.lock();
                link.advance(Instant::now());
                if link.served >= end {
                    break;
                }
                Duration::from_secs_f64((end - link.served) / link.rate())
            };
            tokio::select! {
                _ = sleep(wait) => {},
                _ = changed.changed() => {},
            }
        }
    }
}

// SplitMix64, indexed by GET ordinal so paired scans draw the same sequence.
fn latency(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    match (x ^ (x >> 31)) % 1000 {
        0 => 500,
        1..=10 => 150,
        _ => 30,
    }
}

impl fmt::Display for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("local latency simulator")
    }
}

#[async_trait]
impl ObjectStore for Store {
    #[expect(
        clippy::expect_used,
        reason = "The comparison harness fails immediately on invalid setup or test data."
    )]
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let asked = ASKED.try_with(|t| *t).unwrap_or_else(|_| self.us());
        let _permit = self.permits.acquire().await.expect("open semaphore");
        let issued = self.us();
        let id = self.reads.fetch_add(1, Relaxed);
        let delay = latency(
            self.seed
                .wrapping_add((id + 1).wrapping_mul(0x9e3779b97f4a7c15)),
        );
        sleep(Duration::from_millis(delay)).await;
        let result = self.local.get_opts(path, opts).await?;
        let range = result.range.clone();
        let len = range.end - range.start;
        self.bytes.fetch_add(len, Relaxed);
        let meta = result.meta.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        let (data, ()) = tokio::join!(result.bytes(), self.transfer(len));
        let payload = Payload(data?, Arc::clone(&self.held));
        let live = self.held.live.fetch_add(len, Relaxed) + len;
        self.held.peak.fetch_max(live, Relaxed);
        if self.trace {
            eprintln!(
                "get {id} {} {len} {asked} {issued} {} {delay}",
                range.start,
                self.us()
            );
        }
        let bytes = Bytes::from_owner(payload);
        let payload = GetResultPayload::Stream(Box::pin(stream::once(async move { Ok(bytes) })));
        Ok(GetResult {
            meta,
            range,
            attributes,
            extensions,
            payload,
        })
    }

    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(object_store::Error::NotImplemented {
            operation: "put_opts".into(),
            implementer: "Store".into(),
        })
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(object_store::Error::NotImplemented {
            operation: "put_multipart_opts".into(),
            implementer: "Store".into(),
        })
    }
    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        Box::pin(stream::once(async {
            Err(object_store::Error::NotImplemented {
                operation: "delete_stream".into(),
                implementer: "Store".into(),
            })
        }))
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.local.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.local.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(object_store::Error::NotImplemented {
            operation: "copy_opts".into(),
            implementer: "Store".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;

    #[test]
    fn transfers_change_rate_when_another_download_ends() {
        let now = Instant::now();
        let mut link = Link {
            last: now,
            active: 20,
            served: 0.,
            capacity: 1e9,
        };
        link.advance(now + Duration::from_millis(10));
        assert_eq!(link.served, 500_000.);
        link.active = 10;
        link.advance(now + Duration::from_millis(20));
        assert_eq!(link.served, 1_400_000.);
    }

    #[test]
    #[expect(
        clippy::unwrap_used,
        reason = "The comparison harness fails immediately on invalid setup or test data."
    )]
    fn single_permit_and_slice_lifetime() {
        let file = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
        let remote = Remote::new(file, 1000, 1, 0, false).unwrap();
        let store = &remote.store;
        let start = Instant::now();
        let (first, second) = remote.runtime.block_on(async {
            tokio::join!(
                store.get_range(&store.path, 0..10),
                store.get_range(&store.path, 10..20)
            )
        });
        assert!(start.elapsed() >= Duration::from_millis(60));
        let slice = first.unwrap().slice(2..5);
        drop(second.unwrap());
        assert_eq!(store.counts(), (2, 20, 20));
        assert_eq!(store.held.live.load(Relaxed), 10);
        assert_eq!(slice, &include_bytes!("../Cargo.toml")[2..5]);
        drop(slice);
        assert_eq!(store.held.live.load(Relaxed), 0);
    }
}
