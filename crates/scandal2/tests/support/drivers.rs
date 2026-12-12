//! Concurrent test hosts share a synchronous read script. Four independent read
//! helpers let three requests stall without occupying a compute worker.

use parking_lot::Condvar;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use scandal2::Action;
use scandal2::Completion;
use scandal2::Compute;
use scandal2::Read;
use tokio::runtime::Builder;
use tokio::sync::Notify;
use tokio::sync::mpsc as async_mpsc;
use tokio::task::JoinSet;

const READERS: usize = 4;
const STALL: Duration = Duration::from_secs(15);

/// Returning a read commits it to submission. Even after cancellation the
/// driver returns every committed completion. Scripted holds must be finite.
pub trait Host: Send + Sync + 'static {
    fn next(&self) -> Action;
    fn complete(&self, result: Completion);
    fn read(&self, read: Read) -> Completion;
    fn compute(&self, compute: Compute) -> Completion;
}

#[derive(Default)]
struct Progress {
    epoch: Mutex<u64>,
    changed: Condvar,
}

impl Progress {
    fn signal(&self) {
        *self.epoch.lock() += 1;
        self.changed.notify_all();
    }

    fn wait(&self, observed: u64) {
        let mut epoch = self.epoch.lock();
        let timeout = self
            .changed
            .wait_while_for(&mut epoch, |epoch| *epoch == observed, STALL);
        let stalled = timeout.timed_out() && *epoch == observed;
        drop(epoch);
        assert!(!stalled, "no threaded scan progress for {STALL:?}");
    }
}

pub fn threaded<T: Host>(host: Arc<T>, workers: usize) {
    assert!(workers > 0);
    let progress = Progress::default();
    let (submit, reads) = mpsc::sync_channel(READERS);
    let reads = Mutex::new(reads);
    thread::scope(|scope| {
        for _ in 0..READERS {
            scope.spawn(|| {
                loop {
                    let request = reads.lock().recv();
                    let Ok(read) = request else {
                        break;
                    };
                    host.complete(host.read(read));
                    progress.signal();
                }
            });
        }

        let host = &host;
        let progress = &progress;
        for _ in 0..workers {
            let submit = submit.clone();
            scope.spawn(move || {
                loop {
                    // Snapshot before polling so a completion racing Wait is visible.
                    let observed = *progress.epoch.lock();
                    match host.next() {
                        Action::Read(read) => submit.send(read).unwrap(),
                        Action::Compute(compute) => {
                            host.complete(host.compute(compute));
                            progress.signal();
                        }
                        Action::Wait => progress.wait(observed),
                        Action::Done => {
                            progress.signal();
                            break;
                        }
                    }
                }
            });
        }
        // Once the last worker exits, readers drain queued requests and exit.
        drop(submit);
    });
}

pub fn asynchronous<T: Host>(host: Arc<T>, workers: usize) {
    assert!(workers > 0);
    let runtime = Builder::new_multi_thread()
        .worker_threads(workers)
        .max_blocking_threads(READERS)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut tasks = JoinSet::new();
        let progress = Arc::new(Notify::new());
        let (submit, reads) = async_mpsc::channel(READERS);
        let reads = Arc::new(tokio::sync::Mutex::new(reads));
        for _ in 0..READERS {
            let host = Arc::clone(&host);
            let reads = Arc::clone(&reads);
            let progress = Arc::clone(&progress);
            tasks.spawn(async move {
                loop {
                    let request = reads.lock().await.recv().await;
                    let Some(read) = request else {
                        break;
                    };
                    let reader = Arc::clone(&host);
                    let result = tokio::task::spawn_blocking(move || reader.read(read))
                        .await
                        .unwrap();
                    host.complete(result);
                    progress.notify_waiters();
                }
            });
        }
        drop(reads);

        for _ in 0..workers {
            let host = Arc::clone(&host);
            let progress = Arc::clone(&progress);
            let submit = submit.clone();
            tasks.spawn(async move {
                loop {
                    // notify_waiters covers futures created before the poll,
                    // even if they have not been awaited yet.
                    let changed = progress.notified();
                    match host.next() {
                        Action::Read(read) => submit.send(read).await.unwrap(),
                        Action::Compute(compute) => {
                            host.complete(host.compute(compute));
                            progress.notify_waiters();
                            tokio::task::yield_now().await;
                        }
                        Action::Wait => tokio::time::timeout(STALL, changed)
                            .await
                            .expect("no asynchronous scan progress"),
                        Action::Done => {
                            progress.notify_waiters();
                            break;
                        }
                    }
                }
            });
        }
        drop(submit);
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    });
}
