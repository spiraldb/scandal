//! One scan, the partitions that work on it, and its reads.

use std::sync::Arc;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryLimit;
use crossbeam_queue::SegQueue;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use scandal_next::scan::{Batch, Config, Engine, Progress, Read, Scan, Worker};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::device::desk;
use crate::files::Files;
use crate::trace::{self, Did, Event};

/// One scan and its reads. Only partitions that are polled make it advance or issue reads.
pub(crate) struct Host {
    pub scan: Scan,
    /// A partition may never be polled after receiving an Arrow slice.
    /// Leave the rest with the host so any remaining caller can drain it.
    pub slices: SegQueue<(RecordBatch,usize)>,
    files: Arc<Files>,
    engine: Engine,
    /// Reaches every partition that waits, because some may not be polled again.
    progress: Arc<Notify>,
    reads: usize,
    reading: AtomicUsize,
    /// Partitions that exist now.
    partitions: AtomicUsize,
    is_done: AtomicBool,
}

impl Host {
    /// `workers` is how many partitions step the scan at a time.
    pub fn start(files: Arc<Files>, session: &VortexSession, memory: MemoryLimit, workers: usize, engine: Option<Engine>, open: impl FnOnce(Config) -> VortexResult<Scan>) -> VortexResult<Arc<Self>> {
        let progress = Arc::new(Notify::new());
        let waiting = Arc::clone(&progress);
        let notify = Arc::new(move || { trace::notified(); waiting.notify_waiters() });
        let mut config = Config::new(session.clone());
        if let Some(engine) = engine { config.engine = engine }
        let engine = config.engine;
        let reads = config.reads;
        // The bank serves the process. The last limit that was stated holds for all.
        if let MemoryLimit::Finite(bytes) = memory { desk().bank.budget().lock().unwrap().set_memory(bytes) }
        let scan = open(Config { notify, workers, bank: Some(Arc::clone(&desk().bank)), objects: files.objects.clone(), ..config })?;
        // Every partition, including late starters, observes the same error.
        if let Err(error) = files.validate() { scan.cancel(error); }
        Ok(Arc::new(Self {
            engine,
            scan,
            slices: SegQueue::new(),
            files,
            progress,
            reads,
            reading: AtomicUsize::new(0),
            partitions: AtomicUsize::new(0),
            is_done: AtomicBool::new(false),
        }))
    }

    pub fn partition(self: &Arc<Self>) -> Partition {
        self.partitions.fetch_add(1, SeqCst);
        Partition { worker: self.scan.worker(), host: Arc::clone(self), turn_ns: 0, events: vec![] }
    }

    /// The clock of the bank, for every scan of the process.
    fn now(&self) -> u64 { desk().now() }

    /// On the runtime of whoever polls now. A runtime that shuts down may drop the task before it runs,
    /// and with it the read, which fails the scan.
    fn issue(self: &Arc<Self>, read: Read) -> VortexResult<()> {
        let runtime = Handle::try_current().map_err(|_| vortex_err!("a scan needs a Tokio runtime"))?;
        self.reading.fetch_add(1, SeqCst);
        let slot = Slot(Arc::clone(self));
        runtime.spawn_blocking(move || {
            let result = slot.0.files.read(read.span());
            let now = slot.0.now();
            drop(slot);
            read.complete(now, result);
        });
        Ok(())
    }
}

/// Room for one read. Partitions may have gone idle for want of it.
struct Slot(Arc<Host>);

impl Drop for Slot {
    fn drop(&mut self) {
        if self.0.reading.fetch_sub(1, SeqCst) >= self.0.reads {
            self.0.progress.notify_waiters();
        }
    }
}

/// The share of one partition. The last one to leave before the end cancels the scan.
pub(crate) struct Partition { worker: Worker, pub host: Arc<Host>, turn_ns: u64, events: Vec<Event> }

impl Partition {
    /// The next batch, stepped on the thread that polls. It waits without blocking that thread.
    pub async fn next(&mut self) -> VortexResult<Option<Batch>> {
        let Self { worker, host, turn_ns, events, .. } = self;
        let on = trace::is_on();
        let mut note = |did, from, why| if on { events.push(Event { did, from, to: trace::now(), why }) };
        loop {
            // Hears of everything from here on, although it is not polled yet.
            let progress = host.progress.notified();
            let started = (host.engine != Engine::Present || on).then(|| host.now());
            let done = worker.step(|| host.now(), host.reads.saturating_sub(host.reading.load(SeqCst)))?;
            note(match &done { Progress::Output(_) => Did::Output, Progress::Idle | Progress::Done => Did::Look, _ => Did::Work }, started.unwrap_or(0), "");
            match done {
                Progress::Output(batch) => return Ok(Some(batch)),
                Progress::Done => break,
                Progress::Reads(reads) => reads.into_iter().try_for_each(|read| host.issue(read))?,
                Progress::Continue => {
                    if let Some(started) = started && host.engine != Engine::Present {
                        let turn = host.now() - started;
                        *turn_ns = if *turn_ns == 0 { turn } else { turn_ns.midpoint(turn) };
                    }
                }
                Progress::Idle if host.engine != Engine::Present => {
                    let why = trace::why();
                    let work = desk().work.notified();
                    let from = if on { host.now() } else { 0 };
                    if desk().try_read(*turn_ns) {
                        note(Did::Read, from, "");
                        // One packet per poll, then look for CPU work again.
                        tokio::task::yield_now().await;
                    } else {
                        tokio::select! {
                            _ = progress => {}
                            _ = work => {}
                        }
                        note(Did::Sleep, from, why);
                    }
                    continue;
                }
                Progress::Idle => {
                    let (why, from) = (trace::why(), if on { host.now() } else { 0 });
                    progress.await;
                    note(Did::Sleep, from, why);
                    continue
                }
            }
            // A turn can wake peers on this executor. Return to the scheduler
            // before this partition takes another potentially long decode.
            if host.engine == Engine::Cursor && host.partitions.load(SeqCst) > 1 {
                tokio::task::yield_now().await;
            } else {
                tokio::task::coop::consume_budget().await;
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
        if std::thread::panicking() {
            host.scan.cancel(vortex_err!("another partition panicked"));
        } else if host.partitions.fetch_sub(1, SeqCst) == 1 && !host.is_done.load(SeqCst) {
            host.scan.cancel(vortex_err!("every partition of this execution stopped before its end, and reset_state is needed for another"));
            while host.slices.pop().is_some() {}
        }
    }
}
