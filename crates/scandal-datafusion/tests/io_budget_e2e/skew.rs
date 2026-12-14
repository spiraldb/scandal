//! SQL time to first row with three stragglers in the first four footer requests.
//! GETs include outstanding requests. Bytes count only ranges returned by the store.

use std::error::Error;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use datafusion::physical_plan::{collect, displayable};
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
#[cfg(feature = "iceberg")]
use scandal_datafusion::{IcebergDataFormat, IcebergPartitionEntry};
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
    blocked_files: AtomicUsize,
    outside_window: AtomicUsize,
    release_on_data: bool,
}

impl FooterGate {
    fn new() -> Self {
        Self {
            started: Notify::new(),
            release: Semaphore::new(0),
            window_ready: Semaphore::new(0),
            blocked_files: AtomicUsize::new(0),
            outside_window: AtomicUsize::new(0),
            release_on_data: false,
        }
    }

    pub(super) fn after_read(&self, path: &ObjectPath, range: &Range<u64>) {
        // The first Parquet column begins immediately after the magic bytes.
        if self.release_on_data && path.as_ref() == "0002.parquet" && range.contains(&4) {
            self.release.close();
        }
    }

    pub(super) async fn before_read(&self, path: &ObjectPath) {
        if path.as_ref() > "0004.parquet" && !self.release.is_closed() {
            self.outside_window.fetch_add(1, Ordering::Relaxed);
            if self.release_on_data {
                // If the fast footer frees a slot, hold its replacement too.
                // A fast memory store must not race ahead of the data read.
                drop(self.release.acquire().await);
            }
        }
        // Give the match to the scan only once all four files have issued
        // reads. This removes the race with a fast in-memory second file.
        if path.as_ref() == "0002.parquet" {
            drop(self.window_ready.acquire().await);
        }
        // Count distinct stragglers so duplicate reads cannot open the gate.
        let bit = match path.as_ref() {
            "0001.parquet" => 1,
            "0003.parquet" => 2,
            "0004.parquet" => 4,
            _ => return,
        };
        if !self.release.is_closed() {
            if (self.blocked_files.fetch_or(bit, Ordering::Relaxed) | bit) == 0b111 {
                self.window_ready.close();
            }
            self.started.notify_one();
            // Closing the semaphore releases all readers, including any late arrivals.
            drop(self.release.acquire().await);
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Registration {
    SizeOnly,
    Default,
    Exact,
    Nullable,
    #[cfg(feature = "iceberg")]
    Iceberg,
}

const MODES: &[Registration] = &[
    Registration::SizeOnly,
    Registration::Default,
    Registration::Exact,
    Registration::Nullable,
    #[cfg(feature = "iceberg")]
    Registration::Iceberg,
];

struct Fixture {
    hit: Bytes,
    miss: Bytes,
}

impl Fixture {
    fn schema(nullable: bool) -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, nullable),
            Field::new("payload", DataType::Int64, nullable),
        ]))
    }

    fn new() -> TestResult<Self> {
        let schema = Self::schema(false);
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
        })
    }

    async fn register(
        &self,
        mode: Registration,
        store: Arc<CountingObjectStore>,
    ) -> TestResult<ScandalTableProvider> {
        let mut entries = Vec::with_capacity(FILES);
        for file in 1..=FILES {
            let path = ObjectPath::from(format!("{file:04}.parquet"));
            let bytes = if file == 2 { &self.hit } else { &self.miss };
            store.put(&path, bytes.clone().into()).await?;
            // Keep the size-only control identical to the parent revision.
            // Other modes include an immutable revision, as in a manifest.
            let entry = ScandalObjectEntry::with_size(path, bytes.len() as u64);
            entries.push(if matches!(mode, Registration::SizeOnly) {
                entry
            } else {
                entry.with_immutable_token("fixture")
            });
        }
        let config = ScandalTableConfig::new().with_lazy_footer_concurrency(4);
        let objects: Arc<dyn object_store::ObjectStore> = store;
        let provider = match mode {
            #[cfg(feature = "iceberg")]
            Registration::Iceberg => {
                // Row counts only. Every file remains a candidate for k = 42.
                let partitions = entries
                    .into_iter()
                    .map(|entry| IcebergPartitionEntry::new(IcebergDataFormat::Parquet, entry, 1));
                ScandalTableProvider::try_from_iceberg_partitions(
                    objects,
                    partitions,
                    config.with_arrow_schema(Self::schema(false)),
                )
                .await?
            }
            Registration::SizeOnly
            | Registration::Default
            | Registration::Exact
            | Registration::Nullable => {
                let schema = Self::schema(matches!(mode, Registration::Nullable));
                let config = if matches!(mode, Registration::Exact) {
                    config.with_exact_lazy_schema(true)
                } else {
                    config
                };
                ScandalTableProvider::try_from_lazy_files(
                    ScandalFormat::Parquet,
                    schema,
                    objects,
                    entries,
                    config,
                )?
            }
        };
        Ok(provider)
    }

    async fn run(&self, mode: Registration, timed: bool) -> TestResult<Sample> {
        let gate = Arc::new(FooterGate::new());
        let store = Arc::new(CountingObjectStore {
            gate: Some(Arc::clone(&gate)),
            ..CountingObjectStore::new()
        });
        let provider = timeout(
            Duration::from_secs(30),
            self.register(mode, Arc::clone(&store)),
        )
        .await
        .map_err(|_| format!("{mode:?} registration stalled"))??;
        let ctx = make_scandal_ctx(4);
        ctx.register_table("events", Arc::new(provider))?;
        assert_eq!(store.snapshot(), Io::default());

        // Only timed trials release stragglers before the query finishes.
        let release = async {
            gate.started.notified().await;
            sleep(HOLD).await;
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
                    gate.blocked_files.load(Ordering::Relaxed).count_ones()
                };
                let io = store.snapshot();
                if !timed {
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
                () = release, if timed => query.await,
            }
        })
        .await;
        gate.window_ready.close();
        gate.release.close();
        result.map_err(|_| format!("{mode:?} stalled with {:?}", store.snapshot()))?
    }
}

#[derive(Debug)]
struct Sample {
    elapsed: Duration,
    io: Io,
    held: u32,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limit_returns_while_unrelated_footers_are_held() -> TestResult<()> {
    let fixture = Fixture::new()?;
    for &mode in MODES {
        let sample = fixture.run(mode, false).await?;
        assert_eq!(sample.held, 3, "{mode:?} {sample:?}");
        assert_eq!(sample.io.heads, 0, "{mode:?} {sample:?}");
        // Three blocked reads plus the matching file's footer, indexes and two columns.
        assert!(sample.io.gets <= 12, "{mode:?} {sample:?}");
    }
    Ok(())
}

/// The directory advertises no bounds. Hold three footers, including the
/// winner, until a *data* read from the remaining file completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn best_first_reads_before_discovery_finishes_and_keeps_the_late_winner() -> TestResult<()> {
    let gate = Arc::new(FooterGate {
        release_on_data: true,
        ..FooterGate::new()
    });
    let store = Arc::new(CountingObjectStore {
        gate: Some(Arc::clone(&gate)),
        ..CountingObjectStore::new()
    });
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let encode = |keys: Int64Array| -> TestResult<Bytes> {
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(keys)])?;
        let mut writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(props))?;
        writer.write(&batch)?;
        Ok(Bytes::from(writer.into_inner()?))
    };
    let early = encode(Int64Array::from_iter_values(0..32_768))?;
    // Ensure the 64 KiB footer tail cannot itself open the gate.
    assert!(early.len() > 64 * 1024 + 4);
    let late = encode(Int64Array::from(vec![100_000]))?;
    let other = encode(Int64Array::from(vec![-1]))?;
    let mut entries = Vec::new();
    for file in 1..=32 {
        let bytes = match file {
            1 => &late,
            2 => &early,
            _ => &other,
        };
        let path = ObjectPath::from(format!("{file:04}.parquet"));
        store.put(&path, bytes.clone().into()).await?;
        entries.push(ScandalObjectEntry::with_size(path, bytes.len() as u64));
    }
    let provider = ScandalTableProvider::try_from_lazy_files(
        ScandalFormat::Parquet,
        schema,
        Arc::<CountingObjectStore>::clone(&store),
        entries,
        ScandalTableConfig::new().with_lazy_footer_concurrency(4),
    )?;
    let ctx = make_scandal_ctx(4);
    ctx.register_table("events", Arc::new(provider))?;
    let plan = ctx
        .sql("SELECT k FROM events ORDER BY k DESC LIMIT 3")
        .await?
        .create_physical_plan()
        .await?;
    let shown = displayable(plan.as_ref()).indent(true).to_string();
    assert!(shown.contains("zone_order=k(DESC)"), "{shown}");
    assert_eq!(store.snapshot(), Io::default());
    let result = timeout(Duration::from_secs(30), collect(plan, ctx.task_ctx())).await;
    let released = gate.release.is_closed();
    gate.window_ready.close();
    gate.release.close();
    let batches = result.map_err(|_| format!("Top-K stalled with {:?}", store.snapshot()))??;
    assert!(released);
    assert_eq!(gate.blocked_files.load(Ordering::Relaxed), 0b111);
    assert!(gate.outside_window.load(Ordering::Relaxed) <= 1);
    let mut keys = Vec::new();
    for batch in batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64 keys")?;
        keys.extend_from_slice(values.values());
    }
    assert_eq!(keys, [100_000, 32_767, 32_766]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual SQL time-to-first-row experiment, run with --ignored --nocapture"]
async fn skewed_footer_first_row_trials() -> TestResult<()> {
    let fixture = Fixture::new()?;
    println!("skew,trial,registration,files,hold_ms,first_row_us,heads,gets,bytes,held");
    for trial in 1..=5 {
        for offset in 0..MODES.len() {
            let mode = MODES[(trial - 1 + offset) % MODES.len()];
            let Sample { elapsed, io, held } = fixture.run(mode, true).await?;
            println!(
                "skew,{trial},{mode:?},{FILES},{},{},{},{},{},{held}",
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

/// Changing a projected payload must not cost a data read when the key's
/// physical footer already rules out the entire file.
#[tokio::test]
async fn unchanged_key_prunes_despite_payload_evolution() -> TestResult<()> {
    let batch = RecordBatch::try_new(
        Fixture::schema(false),
        vec![
            Arc::new(Int64Array::from_iter_values(0..32_768)),
            Arc::new(Int64Array::from_iter_values(32_768..65_536)),
        ],
    )?;
    let bytes = write_parquet_bytes(&batch, 4096)?;
    let measure = |evolved: bool| {
        let bytes = bytes.clone();
        async move {
            let store = Arc::new(CountingObjectStore::new());
            let path = ObjectPath::from("part.parquet");
            store.put(&path, bytes.clone().into()).await?;
            let schema = if evolved {
                Arc::new(Schema::new(vec![
                    Field::new("payload", DataType::Int64, true),
                    Field::new("k", DataType::Int64, false),
                ]))
            } else {
                Fixture::schema(false)
            };
            let provider = ScandalTableProvider::try_from_lazy_files(
                ScandalFormat::Parquet,
                schema,
                Arc::<CountingObjectStore>::clone(&store),
                [ScandalObjectEntry::with_size(path, bytes.len() as u64)],
                ScandalTableConfig::new(),
            )?;
            let ctx = make_scandal_ctx(1);
            ctx.register_table("events", Arc::new(provider))?;
            // Payload cannot supply a table-typed proof. Key alone suffices.
            let result = ctx
                .sql("SELECT payload FROM events WHERE k = 99999 AND payload > 1")
                .await?
                .collect()
                .await?;
            assert!(result.iter().all(|batch| batch.num_rows() == 0));
            Ok::<_, Box<dyn Error>>(store.snapshot())
        }
    };
    let baseline = measure(false).await?;
    assert!(
        baseline.gets > 0 && baseline.bytes < bytes.len() as u64 / 2,
        "{baseline:?}"
    );
    assert_eq!(measure(true).await?, baseline);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_eager_open_retires_the_probe_before_the_footer_arrives() -> TestResult<()> {
    let gate = Arc::new(FooterGate::new());
    let store = Arc::new(CountingObjectStore {
        gate: Some(Arc::clone(&gate)),
        ..CountingObjectStore::new()
    });
    let path = ObjectPath::from("0001.parquet");
    store.put(&path, Fixture::new()?.hit.into()).await?;
    let runtime = scandal_tokio::ScanRuntimeBuilder::new().build();
    let mut opening = Box::pin(ScandalTableProvider::try_from_object_store(
        ScandalFormat::Parquet,
        Arc::<CountingObjectStore>::clone(&store),
        [ScandalObjectEntry::new(path)],
        ScandalTableConfig::new().with_runtime(Arc::clone(&runtime)),
    ));
    timeout(Duration::from_secs(5), async {
        tokio::select! {
            () = gate.started.notified() => (),
            _ = &mut opening => panic!("footer was blocked"),
        }
    })
    .await?;
    assert_eq!(runtime.io_router().registered_count(), 1);
    drop(opening);
    assert_eq!(runtime.io_router().registered_count(), 0);
    gate.release.close();
    timeout(Duration::from_secs(5), async {
        while runtime.scheduler().in_flight_reads() != 0 || runtime.budget().total_bytes() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}
