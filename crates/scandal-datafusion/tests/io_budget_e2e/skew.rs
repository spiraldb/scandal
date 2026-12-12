//! SQL time to first row with three stragglers in the first four footer requests.
//! GETs include outstanding requests. Bytes count only ranges returned by the store.

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
};
use tokio::sync::{Notify, Semaphore};
use tokio::time::{sleep, timeout};

use super::{CountingObjectStore, Io, make_scandal_ctx, write_parquet_bytes};

type TestResult<T> = Result<T, Box<dyn Error>>;
const SQL: &str = "SELECT payload FROM events WHERE k = 42 LIMIT 1";
const FILES: usize = 2_048;
const HOLD: Duration = Duration::from_millis(100);

#[derive(Debug)]
pub(super) struct FooterGate {
    started: Notify,
    release: Semaphore,
    window_ready: Semaphore,
    held: AtomicUsize,
    outside_window: AtomicUsize,
}

impl FooterGate {
    fn new() -> Self {
        Self {
            started: Notify::new(),
            release: Semaphore::new(0),
            window_ready: Semaphore::new(0),
            held: AtomicUsize::new(0),
            outside_window: AtomicUsize::new(0),
        }
    }

    pub(super) async fn before_read(&self, path: &ObjectPath) {
        if path.as_ref() > "0004.parquet" {
            self.outside_window.fetch_add(1, Ordering::Relaxed);
        }
        // Give the match to the scan only once all four files have issued
        // reads. This removes the race with a fast in-memory second file.
        if path.as_ref() == "0002.parquet" {
            drop(self.window_ready.acquire().await);
        }
        if matches!(
            path.as_ref(),
            "0001.parquet" | "0003.parquet" | "0004.parquet"
        ) && !self.release.is_closed()
        {
            if self.held.fetch_add(1, Ordering::Relaxed) == 2 {
                self.window_ready.close();
            }
            self.started.notify_one();
            // Closing the semaphore releases all readers, including any late arrivals.
            drop(self.release.acquire().await);
        }
    }
}

struct Fixture {
    schema: Arc<Schema>,
    hit: Bytes,
    miss: Bytes,
}

impl Fixture {
    fn new() -> TestResult<Self> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("payload", DataType::Int64, false),
        ]));
        let encode = |key: i64| -> TestResult<Bytes> {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(vec![key])),
                    Arc::new(Int64Array::from(vec![key * 10])),
                ],
            )?;
            Ok(write_parquet_bytes(&batch, 1)?)
        };
        Ok(Self {
            hit: encode(42)?,
            miss: encode(0)?,
            schema,
        })
    }

    async fn run(&self, exact: bool, timed: bool) -> TestResult<Sample> {
        let gate = Arc::new(FooterGate::new());
        let store = Arc::new(CountingObjectStore {
            gate: Some(Arc::clone(&gate)),
            ..CountingObjectStore::new()
        });
        let mut entries = Vec::with_capacity(FILES);
        for file in 1..=FILES {
            let path = ObjectPath::from(format!("{file:04}.parquet"));
            let bytes = if file == 2 { &self.hit } else { &self.miss };
            store.put(&path, bytes.clone().into()).await?;
            entries.push(ScandalObjectEntry::with_size(path, bytes.len() as u64));
        }
        let config = ScandalTableConfig::new()
            .with_exact_lazy_schema(exact)
            .with_lazy_footer_concurrency(4);
        let provider = ScandalTableProvider::try_from_lazy_files(
            ScandalFormat::Parquet,
            Arc::clone(&self.schema),
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
            entries,
            config,
        )?;
        let ctx = make_scandal_ctx(4);
        ctx.register_table("events", Arc::new(provider))?;
        assert_eq!(store.snapshot(), Io::default());

        // In the untimed regression test, only the eager control needs a release
        // before output. Timed trials use the same delay for both paths.
        let release = async {
            gate.started.notified().await;
            if timed {
                sleep(HOLD).await;
            }
            gate.window_ready.close();
            gate.release.close();
        };
        let query = async {
            let start = Instant::now();
            let mut stream = ctx.sql(SQL).await?.execute_stream().await?;
            while let Some(batch) = stream.try_next().await? {
                if batch.num_rows() == 0 {
                    continue;
                }
                let elapsed = start.elapsed();
                let held = if gate.release.is_closed() {
                    0
                } else {
                    gate.held.load(Ordering::Relaxed)
                };
                let io = store.snapshot();
                if exact && !timed {
                    assert_eq!(gate.outside_window.load(Ordering::Relaxed), 0);
                }
                assert_eq!(batch.num_rows(), 1);
                let payload = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected Int64 payload")?;
                assert_eq!(payload, &Int64Array::from(vec![420]));
                return Ok::<_, Box<dyn Error>>(Sample { elapsed, io, held });
            }
            Err("no matching row".into())
        };
        let result = timeout(Duration::from_secs(30), async {
            tokio::pin!(query);
            tokio::select! {
                sample = &mut query => sample,
                () = release, if timed || !exact => query.await,
            }
        })
        .await;
        gate.window_ready.close();
        gate.release.close();
        result?
    }
}

#[derive(Debug)]
struct Sample {
    elapsed: Duration,
    io: Io,
    held: usize,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limit_returns_while_unrelated_footers_are_held() -> TestResult<()> {
    let fixture = Fixture::new()?;
    let lazy = fixture.run(true, false).await?;
    let eager = fixture.run(false, false).await?;
    assert_eq!(lazy.held, 3, "{lazy:?}");
    assert!(lazy.io.gets < FILES, "{lazy:?}");
    assert!(eager.io.gets >= FILES, "{eager:?}");
    assert!(lazy.io.bytes < eager.io.bytes, "{lazy:?} vs {eager:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual SQL time-to-first-row experiment, run with --ignored --nocapture"]
async fn skewed_footer_first_row_trials() -> TestResult<()> {
    const PATHS: &[bool] = &[true, false];
    let fixture = Fixture::new()?;
    println!("skew,trial,exact,files,hold_ms,first_row_us,heads,gets,bytes,held");
    for trial in 1..=5 {
        for offset in 0..PATHS.len() {
            let exact = PATHS[(trial - 1 + offset) % PATHS.len()];
            let Sample { elapsed, io, held } = fixture.run(exact, true).await?;
            println!(
                "skew,{trial},{exact},{FILES},{},{},{},{},{},{held}",
                HOLD.as_millis(),
                elapsed.as_micros(),
                io.heads,
                io.gets,
                io.bytes
            );
        }
    }
    Ok(())
}
