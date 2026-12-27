//! One scan, the partitions that work on it, and its reads.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

use crossbeam_queue::SegQueue;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryLimit;
use parking_lot::Mutex;
use scandal_next::scan::{
    Batch, Config, Engine, LinkEstimate, Progress, QueuedReader, Read, ReaderQueue, Scan, Worker,
};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use vortex_buffer::ByteBuffer;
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
    pub slices: SegQueue<(RecordBatch, usize)>,
    files: Arc<Files>,
    local: bool,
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
    queue: ReaderQueue,
}

impl Host {
    /// `workers` is how many partitions step the scan at a time.
    pub fn start(
        files: Arc<Files>,
        session: &VortexSession,
        task: &TaskContext,
        workers: usize,
        engine: Option<Engine>,
        open: impl FnOnce(Config) -> VortexResult<Scan>,
    ) -> VortexResult<Arc<Self>> {
        let progress = Arc::new(Notify::new());
        let waiting = Arc::clone(&progress);
        let notify = Arc::new(move || {
            trace::notified();
            waiting.notify_waiters()
        });
        let readers = Readers::default();
        let mut config = Config {
            notify,
            workers,
            objects: files.objects.clone(),
            ..Config::new(session.clone())
        };
        if let Some(engine) = engine {
            config.engine = engine
        }
        if let MemoryLimit::Finite(bytes) = task.memory_pool().memory_limit() {
            config.memory = bytes
        }
        // What the session lets DataFusion's own readers have under way, and one for each partition.
        config.reads = task
            .session_config()
            .options()
            .execution
            .meta_fetch_concurrency
            .get()
            .max(workers);
        let local = files.are_local();
        if !local {
            config.link = LinkEstimate::OBJECT_STORE
        }
        let engine = config.engine;
        if engine == Engine::Cursor {
            let pool = task.memory_pool();
            if matches!(pool.memory_limit(), MemoryLimit::Infinite) {
                config.memory = usize::MAX
            }
            let id = Arc::as_ptr(pool).cast::<()>() as usize;
            config.bank = Some(scandal_next::scan::Memory::shared(id, config.memory));
        }
        let scan = open(config)?;
        // Every partition, including late starters, observes the same error.
        if let Err(error) = files.validate() {
            scan.cancel(error);
        }
        Ok(Arc::new(Self {
            scan,
            engine,
            slices: SegQueue::new(),
            files,
            local,
            progress,
            readers,
            partitions: AtomicUsize::new(0),
            is_done: AtomicBool::new(false),
        }))
    }

    pub fn partition(self: &Arc<Self>) -> Partition {
        self.partitions.fetch_add(1, SeqCst);
        Partition {
            worker: self.scan.worker(),
            host: Arc::clone(self),
            events: vec![],
        }
    }

    /// Spend this turn on a local read. Only a cache miss goes to a blocking task.
    #[cfg(target_os = "linux")]
    fn local_read(self: &Arc<Self>, read: Read) {
        let from = now();
        let span = match read.span_in(&self.files.objects) {
            Ok(span) => span,
            Err(e) => {
                read.complete(now(), Err(e));
                return;
            }
        };
        let (bytes, done) = self.files.cached(span);
        if done == bytes.len() {
            trace::landed(from, done);
            read.complete(now(), Ok(bytes.freeze()));
        } else {
            let reader = Reader::new(self, read);
            self.readers.tasks.lock().spawn_blocking(move || {
                let bytes = reader.files().finish(span, bytes, done);
                trace::landed(from, span.len as usize);
                reader.complete(bytes);
            });
        }
    }

    /// One batch after each step and completion, including the last step before waiting.
    fn keep_reading(self: &Arc<Self>) -> VortexResult<()> {
        let batch = self.readers.queue.fill(&self.scan);
        if batch.len() == 0 {
            return Ok(());
        }
        let runtime =
            Handle::try_current().map_err(|_| vortex_err!("a scan needs a Tokio runtime"))?;
        let mut tasks = self.readers.tasks.lock();
        while tasks.try_join_next().is_some() {}
        for queued in batch {
            let reader = Reader::new(self, queued);
            if self.local {
                tasks.spawn_blocking_on(
                    move || {
                        if let Some(reader) = reader.start() {
                            let bytes = reader
                                .work
                                .span_in(&reader.files().objects)
                                .and_then(|s| reader.files().read_blocking(s));
                            reader.complete(bytes);
                        }
                    },
                    &runtime,
                );
            } else {
                tasks.spawn_on(
                    async move {
                        if let Some(reader) = reader.start() {
                            let bytes = match reader.work.span_in(&reader.files().objects) {
                                Ok(span) => reader.files().read(span).await,
                                Err(e) => Err(e),
                            };
                            reader.complete(bytes);
                        }
                    },
                    &runtime,
                );
            }
        }
        Ok(())
    }
}

/// Drop order matters on cancellation. Return the queued call or the read (including a
/// partial local read) before waking a partition that can schedule its replacement.
struct Reader<T> {
    work: T,
    guard: OnCancel,
}

impl<T> Reader<T> {
    fn new(host: &Arc<Host>, work: T) -> Self {
        Self {
            work,
            guard: OnCancel {
                host: Arc::clone(host),
                done: false,
            },
        }
    }
}

impl Reader<QueuedReader> {
    fn start(mut self) -> Option<Reader<Read>> {
        let Some(work) = self.work.next_read(&self.guard.host.scan, now()) else {
            self.guard.done = true;
            return None;
        };
        Some(Reader {
            work,
            guard: self.guard,
        })
    }
}

impl Reader<Read> {
    fn files(&self) -> &Arc<Files> {
        &self.guard.host.files
    }

    fn complete(mut self, bytes: VortexResult<ByteBuffer>) {
        self.work.complete(now(), bytes);
        let host = &self.guard.host;
        if let Err(error) = host.keep_reading() {
            host.scan.cancel(error)
        }
        self.guard.done = true;
    }
}

/// A runtime can drop a task even before it has run. Another runtime may poll next.
struct OnCancel {
    host: Arc<Host>,
    done: bool,
}

impl Drop for OnCancel {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        if std::thread::panicking() {
            self.host.scan.cancel(vortex_err!("a read panicked"))
        }
        self.host.progress.notify_waiters();
    }
}

/// The share of one partition. The last one to leave before the end cancels the scan.
pub(crate) struct Partition {
    worker: Worker,
    pub host: Arc<Host>,
    events: Vec<Event>,
}

impl Partition {
    /// The next batch, stepped on the thread that polls. It waits without blocking that thread.
    pub async fn next(&mut self) -> VortexResult<Option<Batch>> {
        let Self {
            worker,
            host,
            events,
        } = self;
        let on = trace::is_on();
        let mut note = |did, from, why| {
            if on {
                events.push(Event {
                    did,
                    from,
                    to: now(),
                    why,
                })
            }
        };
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
            // A cursor seat can keep asking for local reads across turns.
            let pull = cfg!(target_os = "linux") && host.local && host.engine == Engine::Cursor;
            let done = worker.step(now, usize::from(pull))?;
            note(
                match &done {
                    Progress::Output(_) => Did::Output,
                    Progress::Idle | Progress::Done => Did::Look,
                    _ => Did::Work,
                },
                from,
                "",
            );
            #[cfg(target_os = "linux")]
            // Use the rest of this turn for a new local request before
            // keep_reading sends it to a blocking task. A reader that
            // already pulled above keeps its role on the next turn.
            if left > 0
                && host.local
                && matches!(done, Progress::Continue | Progress::Idle)
                && host.scan.more_reads() > 0
                && let Some(read) = host.scan.next_read(now())
            {
                left -= 1;
                host.local_read(read);
            }
            #[cfg(target_os = "linux")]
            let done = match done {
                Progress::Reads(reads) => {
                    for read in reads {
                        host.local_read(read)
                    }
                    Progress::Continue
                }
                step => step,
            };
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
            if host.engine == Engine::Cursor && host.partitions.load(SeqCst) > 1 {
                left = 0;
            }
        }
        if !host.is_done.load(SeqCst) {
            host.files
                .validate()
                .inspect_err(|e| host.scan.cancel(e.clone()))?;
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
        if is_last {
            host.readers.tasks.lock().abort_all()
        }
    }
}
