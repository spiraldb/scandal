//! One scan, the partitions that work on it, and its reads.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryLimit;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use scandal_next::scan::{
    Batch, Config, Progress, QueuedReader, Read, ReaderQueue, Scan, Worker,
};
use tokio::runtime::Handle;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::files::{Files, LocalReader};
use std::{sync::OnceLock, time::Instant};
pub(crate) fn now() -> u64 {
    static STARTED: OnceLock<Instant> = OnceLock::new();
    u64::try_from(STARTED.get_or_init(Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Steps per turn, even when every step produces a batch.
const STEPS: usize = 8;

/// One scan and its reads. Only partitions that are polled make it advance.
pub(crate) struct Host {
    pub scan: Scan,
    files: Arc<Files>,
    local: bool,
    /// Reaches every partition that waits, because some may not be polled again.
    progress: Arc<Notify>,
    readers: Readers,
    /// Partitions that exist now.
    partitions: AtomicUsize,
    failure: OnceLock<Arc<DataFusionError>>,
    delivered: AtomicBool,
    before: Shared<BoxFuture<'static, VortexResult<()>>>,
    after: Shared<BoxFuture<'static, VortexResult<()>>>,
}

/// The tasks that read for one execution, on the runtime of whoever asked for them.
#[derive(Default)]
struct Readers {
    tasks: Mutex<JoinSet<()>>,
    queue: ReaderQueue,
    checked: Arc<Checked>,
}

// A descriptor can be lent only while a caller can use it. Neither the
// shared validation future nor a late completion owns an idle descriptor.
#[derive(Default)]
pub(crate) struct Checked(Mutex<Loans>);

#[derive(Default)]
struct Loans {
    active: usize,
    file: LocalReader,
    closed: bool,
}

struct Active<'a>(&'a Mutex<Loans>);

impl Checked {
    fn enter(&self) -> Active<'_> {
        self.0.lock().active += 1;
        Active(&self.0)
    }

    fn borrow(&self) -> Option<LocalReader> {
        self.0.lock().file.lend()
    }

    pub(crate) fn offer(&self, file: LocalReader) {
        let mut loans = self.0.lock();
        if loans.active != 0 && !loans.closed {
            loans.file = file;
        }
    }

    fn close(&self) {
        let mut loans = self.0.lock();
        loans.closed = true;
        loans.file = LocalReader::default();
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        let mut loans = self.0.lock();
        loans.active -= 1;
        if loans.active == 0 {
            loans.file = LocalReader::default();
        }
    }
}

pub(crate) fn memory_limit(limit: MemoryLimit) -> usize {
    match limit {
        MemoryLimit::Finite(bytes) => bytes,
        MemoryLimit::Infinite => usize::MAX,
        MemoryLimit::Unknown => Config::DEFAULT_MEMORY,
    }
}

impl Host {
    /// `workers` is how many partitions step the scan at a time.
    pub fn start(
        files: Arc<Files>,
        session: &VortexSession,
        task: &TaskContext,
        workers: usize,
        open: impl FnOnce(Config) -> VortexResult<Scan>,
    ) -> VortexResult<Arc<Self>> {
        let progress = Arc::new(Notify::new());
        let waiting = Arc::clone(&progress);
        let notify = Arc::new(move || waiting.notify_waiters());
        let readers = Readers::default();
        let mut config = Config {
            notify,
            workers,
            store: Some(Arc::clone(&files.1)),
            objects: scandal_next::scan::Sources::Pinned(Arc::clone(&files.0.pinned)),
            clock: now,
            ..Config::new(session.clone())
        };
        // Metadata prefetch is a planning option. Neither transport
        // advertises a hard read limit. The scan measures demand.
        config.reads = usize::MAX;
        let local = files.are_local();
        if !local {
            config.link = files.2.estimate()
        }
        let pool = task.memory_pool();
        config.memory = memory_limit(pool.memory_limit());
        let id = Arc::as_ptr(pool).cast::<()>() as usize;
        config.bank = Some(scandal_next::scan::Memory::shared(id, config.memory));
        let scan = open(config)?;
        // Any partition must be able to finish a check, even if the
        // partition that first polled it never gets another turn.
        let validation = |slot| {
            let files = Arc::clone(&files);
            async move { files.validate(slot).await }.boxed().shared()
        };
        Ok(Arc::new(Self {
            before: validation(local.then(|| Arc::clone(&readers.checked))),
            after: validation(None),
            scan,
            files,
            local,
            progress,
            readers,
            partitions: AtomicUsize::new(0),
            failure: OnceLock::new(),
            delivered: AtomicBool::new(false),
        }))
    }

    // The scan may already be done when conversion or final validation fails.
    fn abort(&self, error: DataFusionError) -> DataFusionError {
        let error = self.failure.get_or_init(|| Arc::new(error));
        self.readers.checked.close();
        self.scan.cancel(vortex_err!("{error}"));
        self.readers.tasks.lock().abort_all();
        self.progress.notify_waiters();
        DataFusionError::Shared(Arc::clone(error))
    }

    pub fn partition(self: &Arc<Self>) -> Partition {
        self.partitions.fetch_add(1, SeqCst);
        Partition {
            worker: self.scan.worker(),
            left: STEPS,
            host: Arc::clone(self),
        }
    }

    // One inline attempt costs one step of the same cooperative budget.
    fn try_local(self: &Arc<Self>) -> VortexResult<bool> {
        if !self.local || self.scan.more_reads() == 0 {
            return Ok(false);
        }
        let Some(mut file) = self.readers.checked.borrow() else {
            return Ok(false);
        };
        let Some(read) = self.scan.next_read(now()) else {
            return Ok(false);
        };
        let sent = now();
        let result = self
            .files
            .0
            .span(&read)
            .and_then(|span| self.files.try_local(span, &mut file, false));
        match result {
            Ok(None) => {
                let runtime = Handle::try_current()
                    .map_err(|_| vortex_err!("a scan needs a Tokio runtime"))?;
                let reader = Reader::new(self, read);
                let mut tasks = self.readers.tasks.lock();
                while tasks.try_join_next().is_some() {}
                if self.failure.get().is_none() {
                    tasks.spawn_blocking_on(move || reader.run_local(file), &runtime);
                }
            }
            Ok(Some(bytes)) => read.complete_timed(sent, now, Ok(bytes)),
            Err(error) => read.complete_timed(sent, now, Err(error)),
        }
        Ok(true)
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
        // A blocking call may finish after the last partition aborted
        // the tasks. Check under the same lock as abort_all.
        if self.partitions.load(SeqCst) == 0 || self.failure.get().is_some() {
            drop(tasks);
            drop(batch);
            // A new partition may have seen these reserved calls.
            self.progress.notify_waiters();
            return Ok(());
        }
        while tasks.try_join_next().is_some() {}
        for queued in batch {
            let reader = Reader::new(self, queued);
            if self.local {
                tasks.spawn_blocking_on(
                    move || {
                        if let Some(reader) = reader.start() {
                            reader.run_local(LocalReader::default());
                        }
                    },
                    &runtime,
                );
            } else {
                tasks.spawn_on(
                    async move {
                        if let Some(reader) = reader.start() {
                            let sent = now();
                            let bytes = match reader.files().0.span(&reader.work) {
                                Ok(span) => reader.files().read(span).await,
                                Err(e) => Err(e),
                            };
                            reader.complete(sent, bytes);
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
/// local read) before waking a partition that can schedule its replacement.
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
    fn run_local(self, mut file: LocalReader) {
        let Reader {
            work: mut read,
            mut guard,
        } = self;
        let host = &guard.host;
        loop {
            let sent = now();
            let bytes = host
                .files
                .0
                .span(&read)
                .and_then(|span| host.files.read_local(span, &mut file));
            if bytes.is_ok()
                && let Some(checked) = file.lend()
            {
                host.readers.checked.offer(checked);
            }
            read.complete_timed(sent, now, bytes);
            if host.partitions.load(SeqCst) == 0 || host.failure.get().is_some() {
                break;
            }
            // Claim our own next read first. Only outstanding demand
            // beyond it needs additional blocking workers.
            let next = host.scan.next_read(now());
            if let Err(error) = host.keep_reading() {
                host.abort(crate::to_df(error));
                break;
            }
            let Some(next) = next else { break };
            read = next;
        }
        guard.done = true;
    }

    fn files(&self) -> &Arc<Files> {
        &self.guard.host.files
    }

    fn complete(mut self, sent: u64, bytes: VortexResult<ByteBuffer>) {
        self.work.complete_timed(sent, now, bytes);
        let host = &self.guard.host;
        if let Err(error) = host.keep_reading() {
            host.abort(crate::to_df(error));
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
            self.host
                .abort(DataFusionError::Execution("a read panicked".into()));
        }
        self.host.progress.notify_waiters();
    }
}

/// A later partition can still consume the whole scan if none took a batch.
pub(crate) struct Partition {
    worker: Worker,
    left: usize,
    host: Arc<Host>,
}

impl Partition {
    /// The next batch, stepped on the thread that polls. It waits without blocking that thread.
    async fn take(&mut self) -> VortexResult<Option<Batch>> {
        let Self { worker, host, left } = self;
        let mut active = host.readers.checked.enter();
        host.before.clone().await?;
        loop {
            if *left == 0 {
                tokio::task::yield_now().await;
                *left = STEPS;
            }
            *left -= 1;
            // Hears of everything from here on, although it is not polled yet.
            let progress = host.progress.notified();
            let done = worker.step(now)?;
            if *left > 0
                && matches!(done, Progress::Continue | Progress::Idle)
                && host.try_local()?
            {
                *left -= 1;
            }
            host.keep_reading()?;
            match done {
                Progress::Output(batch) => {
                    worker.handoff(None);
                    if !host.delivered.load(SeqCst) {
                        host.delivered.store(true, SeqCst);
                    }
                    return Ok(Some(batch));
                }
                Progress::Done => break,
                Progress::Continue => {}
                Progress::Idle => {
                    tokio::pin!(progress);
                    if futures::poll!(&mut progress).is_pending() {
                        drop(active);
                        progress.await;
                        active = host.readers.checked.enter();
                    }
                }
            }
            // A decode can wake another partition on this runtime. Let it run
            // before starting another turn. Keep the existing poll ceiling.
            if host.partitions.load(SeqCst) > 1 {
                *left = 0;
            }
        }
        // A completed scan can no longer record a failure. Keep the
        // final validation result for partitions that arrive after it.
        host.readers.checked.close();
        host.after.clone().await?;
        Ok(None)
    }

    /// Conversion is part of taking a batch. A conversion failure, even
    /// after the last scan step, invalidates the result for every partition.
    pub async fn next<T>(&mut self, export: impl FnOnce(Batch) -> Result<T>) -> Result<Option<T>> {
        self.check()?;
        let batch = self
            .take()
            .await
            .map_err(|e| self.host.abort(crate::to_df(e)))?;
        self.export(|| batch.map(export).transpose())
    }

    fn check(&self) -> Result<()> {
        if let Some(error) = self.host.failure.get() {
            return Err(DataFusionError::Shared(Arc::clone(error)));
        }
        Ok(())
    }

    pub fn export<T>(&self, convert: impl FnOnce() -> Result<T>) -> Result<T> {
        self.check()?;
        let value = convert().map_err(|e| self.host.abort(e))?;
        self.check()?;
        Ok(value)
    }
}

impl Drop for Partition {
    fn drop(&mut self) {
        let host = &self.host;
        let is_last = host.partitions.fetch_sub(1, SeqCst) == 1;
        if std::thread::panicking() {
            host.abort(DataFusionError::Execution(
                "another partition panicked".into(),
            ));
            return;
        }
        if !is_last {
            return;
        }
        // Another partition can join while we wait for a submission.
        // Detach only the abandoned tasks and abort them after unlocking.
        let (abandoned, reset) = {
            let mut tasks = host.readers.tasks.lock();
            let reset = host.delivered.load(SeqCst) && host.after.peek().is_none();
            if host.partitions.load(SeqCst) != 0 {
                return;
            }
            (std::mem::take(&mut *tasks), reset)
        };
        if reset {
            host.abort(DataFusionError::Execution(
                "every partition of this execution stopped before its end, and reset_state is needed for another".into(),
            ));
        }
        drop(abandoned);
    }
}

#[cfg(test)]
#[test]
fn queued_directory_readers_leave_demand_in_the_scan() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let host = directory(&dir, 1).await;
        let mut partition = host.partition();
        host.before.clone().await.unwrap();
        let (release, wait) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let busy = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            let _ = wait.recv();
        });
        ready.await.unwrap();
        {
            let next = partition.next(|_| Ok(()));
            tokio::pin!(next);
            for _ in 0..100 {
                assert!(futures::poll!(&mut next).is_pending());
                if host.scan.more_reads() > 0 && host.readers.checked.0.lock().active == 0 {
                    break;
                }
            }
            assert_eq!(host.scan.stats().reads, 0);
            assert!(host.scan.more_reads() > 0);
            // The future is parked, still alive. A late offer must close
            // immediately, even before the next poll or cancellation.
            let mut reader = LocalReader::default();
            host.files
                .read_local(
                    scandal_next::plan::Span {
                        object: 0,
                        offset: 0,
                        len: 0,
                    },
                    &mut reader,
                )
                .unwrap();
            host.readers.checked.offer(reader);
            assert_eq!(host.readers.checked.0.lock().active, 0);
            #[cfg(target_os = "linux")]
            assert!(
                !std::fs::read_dir("/proc/self/fd")
                    .unwrap()
                    .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
                    .any(|p| p.starts_with(dir.path()))
            );
        }
        drop(partition);
        release.send(()).unwrap();
        busy.await.unwrap();
        let mut abandoned = std::mem::take(&mut *host.readers.tasks.lock());
        while abandoned.join_next().await.is_some() {}
        // A completion already running when abort_all was called now
        // tries to replenish demand. Nobody is consuming it yet.
        host.keep_reading().unwrap();
        assert!(host.readers.tasks.lock().is_empty());
        let mut partition = host.partition();
        let mut rows = 0;
        while let Some(n) = partition.next(|batch| Ok(batch.array.len())).await.unwrap() {
            rows += n;
        }
        assert_eq!(rows, 140_000);
    });
}

#[cfg(test)]
async fn directory(dir: &tempfile::TempDir, workers: usize) -> Arc<Host> {
    let _first = crate::tests::export_table(dir).await;
    let path = dir.path().join("t.parquet");
    let table = crate::NextTable::open([&path, &path]).await.unwrap();
    let table = &table.0;
    let query = scandal_next::scan::Query {
        rows: None,
        filter: None,
        emit: scandal_next::fields::Path::project(
            table.plan.dtype(),
            vec![scandal::FieldOrdinal(0).into()],
        )
        .unwrap(),
        ordered: false,
        wanted: scandal_next::scan::Wanted::All,
    };
    Host::start(
        Arc::clone(&table.files),
        &table.session,
        &TaskContext::default(),
        workers,
        |mut config| {
            config.batch_rows = 256;
            Scan::open(Arc::clone(&table.plan), query, config)
        },
    )
    .unwrap()
}

#[cfg(test)]
#[tokio::test]
async fn a_failed_export_aborts_reads_while_peers_are_alive() {
    let dir = tempfile::tempdir().unwrap();
    let host = directory(&dir, 2).await;
    let first = host.partition();
    let _peer = host.partition();
    let (send, wait) = tokio::sync::oneshot::channel::<()>();
    host.readers.tasks.lock().spawn(async move {
        let _ = wait.await;
    });
    let error: Result<()> = first.export(|| datafusion::common::internal_err!("bad export"));
    assert!(error.is_err());
    let mut tasks = std::mem::take(&mut *host.readers.tasks.lock());
    drop(send);
    assert!(tasks.join_next().await.unwrap().unwrap_err().is_cancelled());
}

#[cfg(test)]
#[tokio::test]
async fn ready_batches_share_one_poll_budget() {
    let dir = tempfile::tempdir().unwrap();
    let host = directory(&dir, 1).await;
    let mut partition = host.partition();
    // Drive the first read to completion. One decoded page now spans many batches.
    assert!(partition.next(|_| Ok(())).await.unwrap().is_some());
    for _ in 0..STEPS {
        let mut next = std::pin::pin!(partition.next(|_| Ok(())));
        match futures::poll!(&mut next) {
            std::task::Poll::Pending => return,
            std::task::Poll::Ready(batch) => assert!(batch.unwrap().is_some()),
        }
    }
    panic!("a single poll exhausted its budget without yielding");
}

#[cfg(test)]
#[tokio::test]
async fn a_departing_partition_cannot_abort_a_late_read() {
    let dir = tempfile::tempdir().unwrap();
    let host = directory(&dir, 2).await;
    let first = host.partition();
    let (send, wait) = tokio::sync::oneshot::channel::<()>();
    let _late = std::thread::scope(|s| {
        // Pause cleanup between the last departure and reader cancellation.
        let mut tasks = host.readers.tasks.lock();
        s.spawn(move || drop(first));
        while host.partitions.load(SeqCst) != 0 {
            std::thread::yield_now();
        }
        let late = host.partition();
        tasks.spawn(async move {
            let _ = wait.await;
        });
        late
    });
    let mut tasks = std::mem::take(&mut *host.readers.tasks.lock());
    drop(send);
    tasks.join_next().await.unwrap().unwrap();
}

#[cfg(test)]
#[test]
fn two_scans_share_one_blocking_thread_when_one_stops_polling() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let first = directory(&a, 1).await;
        let other = directory(&b, 1).await;
        let mut paused = first.partition();
        let mut active = other.partition();
        let mut rows = paused
            .next(|batch| Ok(batch.array.len()))
            .await
            .unwrap()
            .unwrap();
        // No further demand from the first consumer until the second has
        // finished validation, reads and the final check on that same pool.
        let mut other_rows = 0;
        while let Some(n) = active.next(|batch| Ok(batch.array.len())).await.unwrap() {
            other_rows += n;
        }
        assert_eq!(other_rows, 140_000);
        while let Some(n) = paused.next(|batch| Ok(batch.array.len())).await.unwrap() {
            rows += n;
        }
        assert_eq!(rows, other_rows);
    });
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn parked_and_finished_consumers_release_descriptors_even_on_late_completion() {
    let dir = tempfile::tempdir().unwrap();
    let host = directory(&dir, 1).await;
    let mut partition = host.partition();
    let slot = &host.readers.checked;
    let count = || {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
            .filter(|p| p.starts_with(dir.path()))
            .count()
    };
    let offer = || {
        let mut reader = LocalReader::default();
        host.files
            .read_local(
                scandal_next::plan::Span {
                    object: 0,
                    offset: 0,
                    len: 0,
                },
                &mut reader,
            )
            .unwrap();
        slot.offer(reader);
    };
    let active = slot.enter();
    offer();
    assert_eq!(count(), 1);
    drop(active);
    offer();
    assert_eq!(count(), 0);
    while partition.next(|_| Ok(())).await.unwrap().is_some() {}
    let _late = slot.enter();
    offer();
    assert_eq!(count(), 0);
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn a_failed_or_abandoned_partition_cannot_leave_a_lent_file() {
    for cause in ["export", "interrupt", "early stop", "panic"] {
        let dir = tempfile::tempdir().unwrap();
        let host = directory(&dir, 1).await;
        let mut partition = host.partition();
        assert!(partition.next(|_| Ok(())).await.unwrap().is_some());
        let mut tasks = std::mem::take(&mut *host.readers.tasks.lock());
        while tasks.join_next().await.is_some() {}
        let slot = &host.readers.checked;
        let active = slot.enter();
        let offer = || {
            let mut reader = LocalReader::default();
            host.files
                .read_local(
                    scandal_next::plan::Span {
                        object: 0,
                        offset: 0,
                        len: 0,
                    },
                    &mut reader,
                )
                .unwrap();
            slot.offer(reader);
        };
        offer();
        match cause {
            "export" => {
                let failure: Result<()> =
                    partition.export(|| datafusion::common::internal_err!("failed"));
                assert!(failure.is_err());
            }
            "interrupt" => {
                host.abort(DataFusionError::Execution("interrupted".into()));
            }
            "panic" => {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    let _partition = partition;
                    panic!("unwinding partition")
                }));
                assert!(result.is_err());
            }
            _ => drop(partition),
        }
        offer();
        assert!(
            !std::fs::read_dir("/proc/self/fd")
                .unwrap()
                .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
                .any(|p| p.starts_with(dir.path())),
            "{cause}"
        );
        drop(active);
    }
}
