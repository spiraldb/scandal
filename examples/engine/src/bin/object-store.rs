use std::path::Path;
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use scandal::format::Formats;
use scandal::plan::Span;
use scandal::scan::{Config, LinkEstimate, Progress, ReaderQueue, Scan};
use scandal::seam::Load;
use scandal::session::new_scan_session;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tutorial_engine::{daily_refunds, now, orders};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

const STEPS_PER_YIELD: usize = 8;

async fn fetch(store: &dyn ObjectStore, key: &ObjPath, span: Span) -> VortexResult<ByteBuffer> {
    let range = span.offset..span.offset + u64::from(span.len);
    let bytes = store
        .get_range(key, range)
        .await
        .map_err(|e| vortex_err!("{e}"))?;
    Ok(ByteBuffer::from(bytes))
}

struct Readers {
    scan: Scan,
    queue: ReaderQueue,
    wake: Arc<Notify>,
    store: Arc<dyn ObjectStore>,
    key: ObjPath,
}

impl Readers {
    fn spawn_readers(self: &Arc<Self>, reads: &mut JoinSet<()>) {
        while reads.try_join_next().is_some() {}
        for slot in self.queue.fill(&self.scan) {
            let readers = Arc::clone(self);
            reads.spawn(async move {
                // Claim the read only when the executor starts this task.
                let Some(mut read) = slot.next_read(&readers.scan, now()) else {
                    return;
                };
                loop {
                    let sent = now();
                    let bytes = fetch(readers.store.as_ref(), &readers.key, read.span()).await;
                    read.complete_timed(sent, now, bytes);
                    let next = readers.scan.next_read(now());
                    readers.wake.notify_one();
                    let Some(next) = next else { break };
                    read = next;
                }
            });
        }
    }
}

#[tokio::main]
async fn main() -> VortexResult<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let key = ObjPath::from("orders.parquet");
    let data = orders()?;
    let file_len = data.len() as u64;
    store
        .put(&key, data.into())
        .await
        .map_err(|e| vortex_err!("{e}"))?;

    let session = new_scan_session();
    let formats = Formats::new().file(scandal_parquet::Parquet);
    let reader = formats
        .of(Path::new("orders.parquet"))
        .ok_or_else(|| vortex_err!("unknown format"))?;

    let tail = Span::trailer(0, file_len);
    let plan = Load::new(&reader.open(tail, &session), &session, &[])
        .run_async(|s| fetch(store.as_ref(), &key, s), || async {})
        .await?;
    let plan = Arc::clone(plan.as_ref());

    let query = daily_refunds(&plan)?;
    let workers = 4;
    let progress = Arc::new(Notify::new());
    let reader_wake = Arc::new(Notify::new());
    let mut config = Config::new(session);
    config.workers = workers;
    config.reads = 32;
    config.link = LinkEstimate::OBJECT_STORE;
    config.clock = Arc::new(now);
    {
        let p = Arc::clone(&progress);
        config.notify = Arc::new(move || p.notify_waiters());
    }
    {
        let r = Arc::clone(&reader_wake);
        config.reader = Arc::new(move || r.notify_one());
    }

    let readers = Arc::new(Readers {
        scan: Scan::open(plan, query, config)?,
        queue: ReaderQueue::default(),
        wake: reader_wake,
        store,
        key,
    });

    // A memory reservation can become available while every worker is asleep.
    let driver = Arc::clone(&readers);
    let mut wake_driver = JoinSet::new(); // Dropping the set aborts the task on every exit.
    wake_driver.spawn(async move {
        let mut reads = JoinSet::new();
        loop {
            driver.spawn_readers(&mut reads);
            driver.wake.notified().await;
        }
    });

    let mut tasks = JoinSet::new();
    for _ in 0..workers {
        let readers = Arc::clone(&readers);
        let progress = Arc::clone(&progress);
        tasks.spawn(async move {
            let mut worker = readers.scan.worker();
            let mut rows = 0usize;
            let mut budget = STEPS_PER_YIELD;
            loop {
                if budget == 0 {
                    tokio::task::yield_now().await;
                    budget = STEPS_PER_YIELD;
                }
                budget -= 1;
                // Register before stepping so an early wake still counts.
                let notified = progress.notified();
                let step = worker.step(now)?;
                readers.wake.notify_one();
                match step {
                    Progress::Output(batch) => {
                        worker.handoff(None);
                        rows += batch.array.len();
                    }
                    Progress::Continue => {}
                    Progress::Idle => notified.await,
                    Progress::Done => return VortexResult::Ok(rows),
                }
            }
        });
    }

    let mut total = 0;
    while let Some(res) = tasks.join_next().await {
        total += res.map_err(|e| vortex_err!("{e}"))??;
    }
    assert_eq!(total, 1_000);
    println!("total: {total} rows ({} reads)", readers.scan.stats().reads);
    Ok(())
}
