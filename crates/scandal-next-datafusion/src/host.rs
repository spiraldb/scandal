//! One scan and the threads that work on it.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Weak};
use std::time::Instant;

use scandal_next::condition::Conditions;
use scandal_next::plan::Plan;
use scandal_next::scan::{Config, Lookahead, Progress, Query, Scan, Wake};
use scandal_next::scan::Batch;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_err};

use crate::files::Files;

/// Reads at a time, each on a blocking thread.
const READERS: usize = 8;
/// Memory of one scan. DataFusion's memory pool is not asked yet.
const MEMORY: usize = 1 << 30;
/// Steps without a batch before other Tokio tasks get their turn.
const STEPS: usize = 8;

pub(crate) struct Host {
    pub scan: Scan,
    files: Arc<Files>,
    /// A permit for each [`Wake::Step`]. One that is given to a stream that goes away passes to another.
    steps: Semaphore,
    readers: AtomicUsize,
    /// Counts [`Wake::Reads`], so that a reader about to leave sees one that came too late to start another.
    news: AtomicU64,
    runtime: Handle,
    /// Partitions whose streams have not been dropped, those not yet started included.
    partitions: AtomicUsize,
}

impl Host {
    pub fn start(files: Arc<Files>, plan: Arc<Plan>, conditions: Conditions, query: impl FnOnce(Arc<Conditions>) -> Query, partitions: usize) -> VortexResult<Arc<Self>> {
        let start = Instant::now();
        let config = Config {
            workers: partitions,
            memory: MEMORY,
            lookahead: Lookahead::Adaptive,
            clock: Arc::new(move || u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)),
            link: scandal_next::scan::LinkEstimate::LOCAL_DISK,
        };
        let host = Arc::new(Self {
            scan: Scan::open(plan, query(Arc::new(conditions)), config)?,
            files,
            steps: Semaphore::new(0),
            readers: AtomicUsize::new(0),
            news: AtomicU64::new(0),
            runtime: Handle::try_current().map_err(|_| vortex_err!("a scan needs a Tokio runtime"))?,
            partitions: AtomicUsize::new(partitions),
        });
        let weak: Weak<Self> = Arc::downgrade(&host);
        host.scan.set_wake(Arc::new(move |wake| {
            let Some(host) = weak.upgrade() else { return };
            match wake {
                Wake::Step => host.steps.add_permits(1),
                Wake::Reads => {
                    host.news.fetch_add(1, SeqCst);
                    if host.add_reader() {
                        let runtime = host.runtime.clone();
                        runtime.spawn_blocking(move || host.read());
                    }
                }
            }
        }));
        Ok(host)
    }

    fn add_reader(&self) -> bool {
        self.readers.try_update(SeqCst, SeqCst, |n| (n < READERS).then_some(n + 1)).is_ok()
    }

    /// Reads until nothing is queued. Runs on a blocking thread.
    fn read(self: Arc<Self>) {
        let failing = Failing(&self);
        loop {
            let seen = self.news.load(SeqCst);
            // One at a time, so that the scan chooses as late as possible.
            while let Some(read) = self.scan.take_reads(1).pop() {
                self.scan.complete(read.id, self.files.read(read.span));
            }
            self.readers.fetch_sub(1, SeqCst);
            if self.news.load(SeqCst) == seen || !self.add_reader() {
                break;
            }
        }
        std::mem::forget(failing);
    }

    /// The next batch, stepped on the thread that polls. It waits without blocking that thread.
    pub async fn next(&self, ctx: &mut ExecutionCtx) -> VortexResult<Option<Batch>> {
        for steps in 1.. {
            match self.scan.step(ctx)? {
                Progress::Batch(batch) => return Ok(Some(batch)),
                Progress::Done => break,
                Progress::Continue if steps % STEPS == 0 => tokio::task::yield_now().await,
                Progress::Continue => {}
                Progress::Idle => self.steps.acquire().await.map_err(|_| vortex_err!("a reader of the scan panicked"))?.forget(),
            }
        }
        Ok(None)
    }

    pub fn is_over(&self) -> bool { self.partitions.load(SeqCst) == 0 }
}

/// Dropped only if a reader panics, which would leave streams waiting for it.
struct Failing<'a>(&'a Host);

impl Drop for Failing<'_> {
    fn drop(&mut self) { self.0.steps.close() }
}

/// The share of one partition. The scan is cancelled with the last one.
pub(crate) struct Share(pub Arc<Host>);

impl Drop for Share {
    fn drop(&mut self) {
        if self.0.partitions.fetch_sub(1, SeqCst) == 1 {
            self.0.scan.cancel();
        }
    }
}
