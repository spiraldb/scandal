//! One scan, the partitions that work on it, and its reads.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

use crossbeam_queue::SegQueue;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryLimit;
use parking_lot::Mutex;
use scandal_next::scan::{Batch, Config, Engine, LinkEstimate, Progress, Scan, Worker};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::files::Files;
use crate::trace::{self, Did, Event, now};

/// Steps without a batch before other Tokio tasks get their turn.
const STEPS: usize = 8;

/// One scan and its reads. Only partitions that are polled make it advance.
pub(crate) struct Host {
    pub scan: Scan,
    engine: Engine,
    /// A partition may never be polled after receiving an Arrow slice.
    /// Leave the rest with the host so any remaining caller can drain it.
    pub slices: SegQueue<(RecordBatch,usize)>,
    files: Arc<Files>,
    /// Reaches every partition that waits, because some may not be polled again.
    progress: Arc<Notify>,
    readers: Readers,
    /// Partitions that exist now.
    partitions: AtomicUsize,
    is_done: AtomicBool,
}

/// The tasks that read for one execution, on the runtime of whoever asked for them.
#[derive(Default)]
struct Readers {
    tasks: Mutex<JoinSet<()>>,
    /// Those that have not asked the scan for a read yet. They find out what to read when they run.
    coming: AtomicUsize,
    /// The scan has more reads to give than it said when it was last asked.
    wanted: Arc<AtomicBool>,
}

impl Host {
    /// `workers` is how many partitions step the scan at a time.
    pub fn start(files: Arc<Files>, session: &VortexSession, task: &TaskContext, workers: usize, engine: Option<Engine>, open: impl FnOnce(Config) -> VortexResult<Scan>) -> VortexResult<Arc<Self>> {
        let progress = Arc::new(Notify::new());
        let waiting = Arc::clone(&progress);
        let notify = Arc::new(move || { trace::notified(); waiting.notify_waiters() });
        let readers = Readers::default();
        let wanted = Arc::clone(&readers.wanted);
        // Whoever makes the scan want more looks at this right after.
        let reader = Arc::new(move || wanted.store(true, SeqCst));
        let mut config = Config { notify, reader, workers, objects: files.objects.clone(), ..Config::new(session.clone()) };
        if let Some(engine) = engine { config.engine = engine }
        if let MemoryLimit::Finite(bytes) = task.memory_pool().memory_limit() { config.memory = bytes }
        // What the session lets DataFusion's own readers have under way, and one for each partition.
        config.reads = task.session_config().options().execution.meta_fetch_concurrency.get().max(workers);
        if !files.are_local() { config.link = LinkEstimate::OBJECT_STORE }
        let engine = config.engine;
        if engine == Engine::Cursor && matches!(task.memory_pool().memory_limit(), MemoryLimit::Infinite) {
            config.memory = usize::MAX;
        }
        let scan = open(config)?;
        // Every partition, including late starters, observes the same error.
        if let Err(error) = files.validate() { scan.cancel(error); }
        Ok(Arc::new(Self {
            scan, engine,
            slices: SegQueue::new(),
            files,
            progress,
            readers,
            partitions: AtomicUsize::new(0),
            is_done: AtomicBool::new(false),
        }))
    }

    pub fn partition(self: &Arc<Self>) -> Partition {
        self.partitions.fetch_add(1, SeqCst);
        Partition { worker: self.scan.worker(), host: Arc::clone(self), events: vec![] }
    }

    /// Spend one of the partition's turns on a local read. The other reads
    /// still go to readers that ask when they start.
    #[cfg(target_os = "linux")]
    fn try_local(self: &Arc<Self>) -> bool {
        if !self.readers.wanted.load(SeqCst) || !self.files.are_local() { return false }
        let from = now();
        let Some(read) = self.scan.next_read(from) else { return false };
        let span = read.span();
        let (bytes, done) = self.files.cached(span);
        if done == bytes.len() {
            trace::landed(from, done);
            read.complete(now(), Ok(bytes.freeze()));
        } else {
            let reader = Reader { host: Arc::clone(self), has_asked: true, is_over: false };
            self.readers.tasks.lock().spawn_blocking(move || {
                let bytes = reader.host.files.finish(span, bytes, done);
                trace::landed(from, span.len as usize);
                read.complete(now(), bytes);
                let _ = reader.host.keep_reading();
                reader.finished();
            });
        }
        true
    }

    /// Keeps as many readers coming as the scan has reads for. After every step, and by every reader.
    fn keep_reading(self: &Arc<Self>) -> VortexResult<()> {
        if !self.readers.wanted.swap(false, SeqCst) { return Ok(()) }
        let runtime = Handle::try_current().map_err(|_| vortex_err!("a scan needs a Tokio runtime"))?;
        let mut tasks = self.readers.tasks.lock();
        while tasks.try_join_next().is_some() {}
        for _ in self.readers.coming.load(SeqCst)..self.scan.more_reads() {
            self.readers.coming.fetch_add(1, SeqCst);
            let mut reader = Reader { host: Arc::clone(self), has_asked: false, is_over: false };
            if self.files.are_local() {
                tasks.spawn_blocking_on(move || {
                    while let Some(read) = reader.next() {
                        let bytes = reader.host.files.read_blocking(read.span());
                        read.complete(now(), bytes);
                    }
                    reader.finished();
                }, &runtime);
            } else {
                tasks.spawn_on(async move {
                    while let Some(read) = reader.next() {
                        let bytes = reader.host.files.read(read.span()).await;
                        read.complete(now(), bytes);
                    }
                    reader.finished();
                }, &runtime);
            }
        }
        Ok(())
    }
}

/// One task that reads until the scan has nothing more for it.
struct Reader { host: Arc<Host>, has_asked: bool, is_over: bool }

impl Reader {
    fn finished(mut self) { self.is_over = true }

    fn next(&mut self) -> Option<scandal_next::scan::Read> {
        let read = self.host.scan.next_read(now());
        if !std::mem::replace(&mut self.has_asked, true) { self.host.readers.coming.fetch_sub(1, SeqCst); }
        // It runs on a runtime, and if that is on its way out the partitions hear of it.
        let _ = self.host.keep_reading();
        read
    }
}

/// A runtime that shuts down drops its tasks, and then what they had to read is wanted again.
/// A partition that is polled elsewhere finds other readers.
impl Drop for Reader {
    fn drop(&mut self) {
        if self.is_over { return }
        if std::thread::panicking() { self.host.scan.cancel(vortex_err!("a read panicked")) }
        if !self.has_asked { self.host.readers.coming.fetch_sub(1, SeqCst); }
        self.host.readers.wanted.store(true, SeqCst);
        self.host.progress.notify_waiters();
    }
}

/// The share of one partition. The last one to leave before the end cancels the scan.
pub(crate) struct Partition { worker: Worker, pub host: Arc<Host>, events: Vec<Event> }

impl Partition {
    /// The next batch, stepped on the thread that polls. It waits without blocking that thread.
    pub async fn next(&mut self) -> VortexResult<Option<Batch>> {
        let Self { worker, host, events } = self;
        let on = trace::is_on();
        let mut note = |did, from, why| if on { events.push(Event { did, from, to: now(), why }) };
        let mut left = STEPS;
        loop {
            if left == 0 {
                tokio::task::yield_now().await;
                left = STEPS;
            }
            left -= 1;
            // Hears of everything from here on, although it is not polled yet.
            let progress = host.progress.notified();
            let from = if on { now() } else { 0 };
            let done = worker.step(now, 0)?;
            note(match &done { Progress::Output(_) => Did::Output, Progress::Idle | Progress::Done => Did::Look, _ => Did::Work }, from, "");
            #[cfg(target_os = "linux")]
            if left > 0 && matches!(done, Progress::Continue | Progress::Idle) && host.try_local() {
                left -= 1;
            }
            host.keep_reading()?;
            match done {
                Progress::Output(batch) => return Ok(Some(batch)),
                Progress::Done => break,
                Progress::Continue | Progress::Reads(_) => {}
                Progress::Idle => {
                    let (why, from) = (trace::why(), if on { now() } else { 0 });
                    progress.await;
                    note(Did::Sleep, from, why);
                }
            }
            // A decode can wake another partition on this runtime. Let it run
            // before starting another turn. Keep the existing poll ceiling.
            if host.engine == Engine::Cursor && host.partitions.load(SeqCst)>1 {
                left = 0;
            }
        }
        if !host.is_done.load(SeqCst) {
            host.files.validate().inspect_err(|e| host.scan.cancel(e.clone()))?;
            host.is_done.store(true, SeqCst);
        }
        Ok(None)
    }

    /// Passes on what became of a batch. The scan is not complete for anyone if one was lost.
    pub fn exported<T>(&self, result: VortexResult<T>) -> VortexResult<T> {
        result.inspect_err(|error| self.host.scan.cancel(error.clone()))
    }
}

impl Drop for Partition {
    fn drop(&mut self) {
        trace::lane(std::mem::take(&mut self.events));
        let host = &self.host;
        let is_last = host.partitions.fetch_sub(1, SeqCst) == 1;
        if std::thread::panicking() {
            host.scan.cancel(vortex_err!("another partition panicked"));
        } else if is_last && !host.is_done.load(SeqCst) {
            host.scan.cancel(vortex_err!("every partition of this execution stopped before its end, and reset_state is needed for another"));
            while host.slices.pop().is_some() {}
        }
        // Nobody is left who would use what is still being read.
        if is_last { host.readers.tasks.lock().abort_all() }
    }
}
