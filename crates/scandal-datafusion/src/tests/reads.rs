//! Who reads, how many at a time, and what is left when a read or a runtime ends early.
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlanProperties;
use futures::FutureExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::Semaphore;

use crate::default_scandal_session;

use scandal::lookup::{AsyncHost, Lookup};
use scandal::scan::LinkEstimate;
use scandal::values::Store;

use super::*;

/// An object store that answers when the test lets it.
#[derive(Debug)]
struct Gate {
    inner: InMemory,
    open: Semaphore,
    live: AtomicUsize,
    most: AtomicUsize,
    asked: AtomicUsize,
    bytes: AtomicU64,
    waits: AtomicUsize,
    measure: bool,
    heads: AtomicUsize,
    lists: AtomicUsize,
    fails: AtomicBool,
}

impl Gate {
    fn new(measure: bool) -> Self {
        Self {
            measure,
            bytes: AtomicU64::new(0),
            waits: AtomicUsize::new(0),
            inner: InMemory::new(),
            open: Semaphore::new(1 << 20),
            live: AtomicUsize::new(0),
            most: AtomicUsize::new(0),
            asked: AtomicUsize::new(0),
            heads: AtomicUsize::new(0),
            lists: AtomicUsize::new(0),
            fails: AtomicBool::new(false),
        }
    }
    fn counts(&self) -> (usize, usize, usize, u64, usize) {
        (
            self.lists.swap(0, SeqCst),
            self.heads.swap(0, SeqCst),
            self.asked.swap(0, SeqCst),
            self.bytes.swap(0, SeqCst),
            self.waits.swap(0, SeqCst),
        )
    }
    fn free(&self) {
        self.open.add_permits(1 << 20)
    }
}

impl fmt::Display for Gate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("gate")
    }
}

struct Live<'a>(&'a AtomicUsize);
impl Drop for Live<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

#[async_trait]
impl ObjectStore for Gate {
    async fn put_opts(
        &self,
        at: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(at, payload, options).await
    }
    async fn put_multipart_opts(
        &self,
        at: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(at, options).await
    }
    async fn get_opts(&self, at: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        // A single-thread runtime polls all independent requests before
        // resuming the first one. Count the starts of non-overlapping waves.
        let active = self.live.fetch_add(1, SeqCst);
        let _live = Live(&self.live);
        if self.measure {
            if active == 0 {
                self.waits.fetch_add(1, SeqCst);
            }
            tokio::task::yield_now().await;
        }
        if options.head && self.fails.load(SeqCst) {
            return Err(object_store::Error::Generic {
                store: "gate",
                source: "head unavailable".into(),
            });
        }
        if options.head {
            self.heads.fetch_add(1, SeqCst);
            return self.inner.get_opts(at, options).await;
        }
        self.asked.fetch_add(1, SeqCst);
        self.most.fetch_max(active + 1, SeqCst);
        self.open.acquire().await.unwrap().forget();
        if self.fails.load(SeqCst) {
            return Err(object_store::Error::Generic {
                store: "gate",
                source: "the disk is gone".into(),
            });
        }
        let result = self.inner.get_opts(at, options).await?;
        self.bytes
            .fetch_add(result.range.end - result.range.start, SeqCst);
        Ok(result)
    }
    fn delete_stream(
        &self,
        at: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(at)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.lists.fetch_add(1, SeqCst);
        self.waits.fetch_add(1, SeqCst);
        if self.fails.load(SeqCst) {
            return Box::pin(futures::stream::iter([Err(object_store::Error::Generic {
                store: "gate",
                source: "list unavailable".into(),
            })]));
        }
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

const ROWS: usize = 400_000;

fn runtime() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}

/// One plain column in eight row groups behind a gate that is open for as long as the table is.
async fn gated(
    partitions: usize,
    concurrency: usize,
) -> (Arc<Gate>, SessionContext, Arc<dyn ExecutionPlan>) {
    gated_projection(partitions, concurrency, &["b"], "b").await
}

async fn gated_projection(
    partitions: usize,
    concurrency: usize,
    columns: &[&str],
    projection: &str,
) -> (Arc<Gate>, SessionContext, Arc<dyn ExecutionPlan>) {
    let values = Arc::new(Int64Array::from_iter_values(0..ROWS as i64)) as ArrayRef;
    let batch =
        RecordBatch::try_from_iter(columns.iter().map(|name| (*name, values.clone()))).unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_offset_index_disabled(true)
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::None)
        .set_max_row_group_row_count(Some(ROWS / 8))
        .build();
    let mut bytes = vec![];
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let gate = Arc::new(Gate::new(false));
    gate.put(&"t.parquet".into(), bytes.into()).await.unwrap();
    let config = SessionConfig::new()
        .with_target_partitions(partitions)
        .set_usize("datafusion.execution.meta_fetch_concurrency", concurrency);
    let ctx = SessionContext::new_with_config(config);
    ctx.register_object_store(&"gate://disk".try_into().unwrap(), gate.clone());
    let table = ScandalTable::open_in(
        &ctx.state(),
        ["gate://disk/t.parquet"],
        scandal_formats::defaults(),
    )
    .await
    .unwrap();
    ctx.register_table("t", Arc::new(table)).unwrap();
    let plan = ctx
        .sql(&format!("SELECT {projection} FROM t"))
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert_eq!(plan.output_partitioning().partition_count(), partitions);
    gate.open.forget_permits(usize::MAX);
    gate.asked.store(0, SeqCst);
    gate.most.store(0, SeqCst);
    (gate, ctx, plan)
}

type Stream = datafusion::execution::SendableRecordBatchStream;

async fn drain(stream: &mut Stream) -> Result<usize> {
    let mut rows = 0;
    while let Some(batch) = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the stream hangs")
    {
        rows += batch?.num_rows()
    }
    Ok(rows)
}

/// Polls it until as many reads are under way as it wants, none of which ends.
async fn begin(stream: &mut Stream, gate: &Gate) -> usize {
    let mut last = 0;
    for _ in 0..200 {
        assert!(
            stream.next().now_or_never().is_none(),
            "no byte is there yet"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
        last = gate.live.load(SeqCst);
    }
    last
}

#[test]
fn metadata_fetch_concurrency_does_not_throttle_scan_reads() {
    runtime().block_on(async {
        // Two skipped columns between reads prevent coalescing.
        let columns = ["a", "b", "c", "d", "e", "f", "g"];
        let (gate, ctx, plan) = gated_projection(1, 1, &columns, "a, d, g").await;
        let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
        // The scan can request several columns immediately or measure
        // one slow read first. The host must allow both schedules.
        let initial = begin(&mut stream, &gate).await;
        assert!(initial > 0);
        let mut rows = 0;
        if initial == 1 {
            gate.open.add_permits(1);
            tokio::time::timeout(Duration::from_secs(5), async {
                while gate.live.load(SeqCst) < 2 {
                    if let Some(Some(batch)) = stream.next().now_or_never() {
                        rows += batch.unwrap().num_rows();
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("scan reads stayed serialized");
        }
        assert!(gate.live.load(SeqCst) > 1);
        gate.free();
        assert_eq!(rows + drain(&mut stream).await.unwrap(), ROWS);
        assert_eq!(gate.live.load(SeqCst), 0);
    });
}

#[test]
fn one_partition_that_is_polled_ends_the_scan() {
    runtime().block_on(async {
        let (gate, ctx, plan) = gated(4, 4).await;
        let mut streams: Vec<_> = (0..4)
            .map(|p| plan.execute(p, ctx.task_ctx()).unwrap())
            .collect();
        // Every one begins, and all but one are never polled again.
        for stream in &mut streams {
            begin(stream, &gate).await;
        }
        gate.free();
        assert_eq!(drain(&mut streams[2]).await.unwrap(), ROWS);
    });
}

#[test]
fn a_failed_read_fails_every_partition() {
    runtime().block_on(async {
        let (gate, ctx, plan) = gated(2, 4).await;
        let mut streams = [0, 1].map(|p| plan.execute(p, ctx.task_ctx()).unwrap());
        begin(&mut streams[0], &gate).await;
        gate.fails.store(true, SeqCst);
        gate.free();
        for stream in &mut streams {
            let error = drain(stream).await.unwrap_err().to_string();
            assert!(error.contains("the disk is gone"), "{error}");
        }
    });
}

#[test]
fn the_last_partition_to_leave_cancels_the_reads() {
    runtime().block_on(async {
        let (gate, ctx, plan) = gated(2, 4).await;
        let mut streams = [0, 1].map(|p| plan.execute(p, ctx.task_ctx()).unwrap());
        assert!(begin(&mut streams[0], &gate).await > 0);
        let asked = gate.asked.load(SeqCst);
        let [first, second] = streams;
        drop(first);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(
            gate.live.load(SeqCst) > 0,
            "the other partition waits for them"
        );
        drop(second);
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(
            (gate.live.load(SeqCst), gate.asked.load(SeqCst)),
            (0, asked)
        );
        let stats = plan.downcast_ref::<ScandalExec>().unwrap().stats().unwrap();
        assert!(stats.reads >= asked as u64 && stats.bytes_read > 0);
        assert_eq!((stats.bytes_in_flight, stats.rows_delivered), (0, 0));
    });
}

/// The reads go with their runtime and are done again on the one that polls next.
#[test]
fn a_scan_outlives_the_runtime_that_read_for_it() {
    let (first, second) = (runtime(), runtime());
    let (gate, _ctx, mut stream) = first.block_on(async {
        let (gate, ctx, plan) = gated(1, 4).await;
        let mut stream = plan.execute(0, ctx.task_ctx()).unwrap();
        assert!(begin(&mut stream, &gate).await > 0);
        (gate, ctx, stream)
    });
    first.shutdown_background();
    assert_eq!(gate.live.load(SeqCst), 0);
    gate.free();
    assert_eq!(second.block_on(drain(&mut stream)).unwrap(), ROWS);
}

#[test]
fn two_scans_of_a_file_do_not_wait_for_each_other() {
    runtime().block_on(async {
        let (gate, ctx, plan) = gated(1, 2).await;
        let other = datafusion::physical_plan::execution_plan::reset_plan_states(Arc::clone(&plan))
            .unwrap();
        let mut streams = [plan, other].map(|plan| plan.execute(0, ctx.task_ctx()).unwrap());
        for stream in &mut streams {
            begin(stream, &gate).await;
        }
        let [kept, mut other] = streams;
        gate.free();
        // The first is not polled while the other runs to its end.
        assert_eq!(drain(&mut other).await.unwrap(), ROWS);
        drop(kept);
    });
}

#[test]
fn a_store_that_has_another_version_of_the_file_fails_the_scan() {
    runtime().block_on(async {
        let (gate, ctx, plan) = gated(1, 4).await;
        gate.put(&"t.parquet".into(), vec![0u8; 10].into())
            .await
            .unwrap();
        gate.free();
        assert!(
            drain(&mut plan.execute(0, ctx.task_ctx()).unwrap())
                .await
                .is_err()
        );
    });
}

#[tokio::test]
async fn discovery_reads_the_suffix_or_validates_a_shared_footer() {
    let (gate, ctx, _) = gated(1, 1).await;
    gate.free();
    let store = Store::new(usize::MAX);
    let state = ctx.state();
    let bind = || {
        ScandalTable::open_in_with_store(
            &state,
            ["gate://disk/t.parquet"],
            store.clone(),
            scandal_formats::defaults(),
        )
    };
    let cold = bind().await.unwrap();
    assert_eq!(gate.heads.load(SeqCst), 0);
    assert_eq!(gate.asked.load(SeqCst), 1);

    let warm = bind().await.unwrap();
    assert_eq!(gate.heads.load(SeqCst), 1);
    assert_eq!(gate.asked.load(SeqCst), 1);
    assert_eq!(cold.files().bytes_total(), warm.files().bytes_total());

    // A different revision cannot use the previously parsed metadata.
    gate.put(&"t.parquet".into(), "invalid".into())
        .await
        .unwrap();
    assert!(bind().await.is_err());
    assert_eq!(gate.asked.load(SeqCst), 2);
}

#[tokio::test]
async fn listing_ends_overlap_and_the_middle_waits_for_the_scan() {
    let (gate, ctx, _) = gated(1, 1).await;
    let bytes = gate
        .inner
        .get(&"t.parquet".into())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    gate.put(&"last.parquet".into(), bytes.clone().into())
        .await
        .unwrap();
    let state = ctx.state();
    let bind = ScandalTable::open_in_with_store(
        &state,
        [
            "gate://disk/t.parquet",
            "gate://disk/later.parquet",
            "gate://disk/last.parquet",
        ],
        // Exercise a new GET after deletion. The pinned snapshot can
        // otherwise be served entirely from resident values.
        Store::new(0),
        scandal_formats::defaults(),
    );
    let allow = async {
        while gate.live.load(SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
        gate.free();
    };
    let (table, ()) =
        tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(bind, allow) })
            .await
            .unwrap();
    let table = table.unwrap();
    assert_eq!(gate.asked.load(SeqCst), 2);
    assert!(table.files().bytes_total().is_none());
    ctx.register_table("both_files", Arc::new(table.clone()))
        .unwrap();
    gate.put(&"later.parquet".into(), bytes.clone().into())
        .await
        .unwrap();
    let plan = ctx
        .sql("SELECT b FROM both_files")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    assert!(table.files().bytes_total().is_none());
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        3 * ROWS
    );
    assert_eq!(table.files().bytes_total(), Some(3 * bytes.len() as u64));
    gate.delete(&"later.parquet".into()).await.unwrap();
    let error = ctx
        .sql("SELECT b FROM both_files")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("later.parquet"), "{error}");
}

#[tokio::test]
async fn a_late_partition_replaces_aborted_reads() {
    let (gate, ctx, plan) = gated(2, 1).await;
    let mut early = plan.execute(0, ctx.task_ctx()).unwrap();
    assert!(begin(&mut early, &gate).await > 0);
    drop(early);
    gate.free();
    let mut late = plan.execute(1, ctx.task_ctx()).unwrap();
    assert_eq!(drain(&mut late).await.unwrap(), ROWS);
}

#[tokio::test]
async fn sources_prefix_uses_one_listing_and_two_footers() {
    let (gate, ctx, _) = gated(1, 1).await;
    gate.free();
    let batch =
        RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![4])) as ArrayRef)])
            .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let bytes = writer.into_inner().unwrap();
    for i in 0..10_000 {
        gate.put(&format!("many/{i:04}.parquet").into(), bytes.clone().into())
            .await
            .unwrap();
    }
    let counts = || {
        (
            gate.lists.swap(0, SeqCst),
            gate.heads.swap(0, SeqCst),
            gate.asked.swap(0, SeqCst),
        )
    };
    counts();
    let table = ScandalTable::open_partitioned(
        &ctx.state(),
        ["gate://disk/many/"],
        &[],
        Some("filename"),
        scandal_formats::defaults(),
    )
    .await
    .unwrap();
    assert_eq!(table.files().len(), 10_000);
    assert_eq!(counts(), (1, 0, 2));
    ctx.register_parquet("native", "gate://disk/many/", Default::default())
        .await
        .unwrap();
    let native = counts();
    eprintln!("10k native LIST HEAD GET {native:?}");
    let union = ScandalTable::open_in(
        &ctx.state(),
        ["gate://disk/many/"],
        scandal_formats::defaults(),
    )
    .await
    .unwrap();
    let requests = counts();
    eprintln!("10k union LIST HEAD GET {requests:?}");
    assert!(native.0 + native.1 + native.2 >= requests.0 + requests.1 + requests.2);
    assert_eq!(union.files().len(), 10_000);
    let subset = ScandalTable::open_in(
        &ctx.state(),
        ["gate://disk/many/000?.parquet"],
        scandal_formats::defaults(),
    )
    .await
    .unwrap();
    assert_eq!(subset.files().len(), 10);
}

#[tokio::test]
async fn table_lookup_work() -> Result<()> {
    let gate = Arc::new(Gate::new(true));
    let ctx = SessionContext::new();
    ctx.register_object_store(&"gate://disk".try_into().unwrap(), gate.clone());
    let state = ctx.state();
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    // The stale hint names v1 (column old). Only v2 has x and part.
    // Missing v3 ends the sequence before the malformed v4.
    let mut manifest = 0;
    for (folder, remote) in [
        (
            "scandal-iceberg/tests/data/address/metadata",
            "events/metadata",
        ),
        ("scandal-lance-table/tests/data/_versions", "log/_versions"),
        (
            "scandal-lance-table/tests/data/_deletions",
            "log/_deletions",
        ),
    ] {
        for entry in std::fs::read_dir(root.join(folder))? {
            let entry = entry?;
            let bytes = std::fs::read(entry.path())?;
            let name = entry.file_name().into_string().unwrap();
            if name == "18446744073709551610.manifest" {
                manifest = bytes.len() as u64;
            }
            gate.put(&format!("{remote}/{name}").into(), bytes.into())
                .await?;
        }
    }
    let formats = scandal_formats::defaults();
    let options = crate::Options::new();
    // Counts are (LIST, HEAD, GET, bytes, sequential waits). The metadata,
    // list and manifest lengths below are the fixture's physical extents.
    let store = Store::new(usize::MAX);
    for warm in [false, true] {
        let table = ScandalTable::open_table_with_store(
            &state,
            "gate://disk/events",
            "iceberg",
            &options,
            formats.clone(),
            Arc::clone(&store),
        )
        .await?;
        assert_eq!(
            gate.counts(),
            if warm {
                (1, 0, 0, 0, 1)
            } else {
                (1, 0, 2, 2 + 1667, 3)
            }
        );
        ctx.register_table("events", Arc::new(table))?;
        for repeat in [false, true] {
            let _plan = ctx
                .sql("select x from events where part = 7")
                .await?
                .create_physical_plan()
                .await?;
            assert_eq!(
                gate.counts(),
                if warm || repeat {
                    (0, 0, 0, 0, 0)
                } else {
                    (0, 0, 3, 640 + 872 + 867, 2)
                }
            );
        }
        let _plan = ctx
            .sql("select x from events where part = 8")
            .await?
            .create_physical_plan()
            .await?;
        assert_eq!(gate.counts(), (0, 0, 0, 0, 0));
        ctx.deregister_table("events")?;
        let _table = ScandalTable::open_table_with_store(
            &state,
            "gate://disk/log",
            "lance",
            &options,
            formats.clone(),
            Arc::clone(&store),
        )
        .await?;
        assert_eq!(
            gate.counts(),
            if warm {
                (1, 1, 0, 0, 2)
            } else {
                (1, 1, 1, manifest, 3)
            }
        );
    }
    // A different revision of the same length must miss.
    gate.put(
        &"events/metadata/version-hint.text".into(),
        b"x\n".to_vec().into(),
    )
    .await?;
    let result = ScandalTable::open_table_with_store(
        &state,
        "gate://disk/events",
        "iceberg",
        &options,
        formats,
        store,
    )
    .await;
    assert!(result.err().unwrap().to_string().contains("version-hint"));
    assert_eq!(gate.counts(), (1, 0, 1, 2, 2));
    Ok(())
}

#[tokio::test]
async fn lookup_link_follows_the_resolved_object() -> Result<()> {
    let gate = Arc::new(Gate::new(true));
    let ctx = SessionContext::new();
    ctx.register_object_store(&"gate://disk".try_into().unwrap(), gate.clone());
    gate.put(&"list".into(), vec![0; 128].into()).await?;
    let dir = tempfile::tempdir()?;
    let local = dir.path().join("list");
    std::fs::write(&local, [0; 128])?;
    let (state, formats, session) = (
        ctx.state(),
        scandal_formats::defaults(),
        default_scandal_session(),
    );
    let host = crate::lookup::resolver(&state, &formats, &session, &Store::new(usize::MAX));
    for (path, remote) in [
        (format!("FILE://{}", local.display()), false),
        ("gate://disk/list".to_owned(), true),
    ] {
        let request = Lookup::whole_with_link(
            path,
            |_, link| Ok(Cell::ready(link)),
            |link| Ok(Lookup::Ready(*link)),
        );
        let (link, files) = request.run_async(&host).await.map_err(crate::to_df)?;
        assert_eq!(link, files.unwrap().2.estimate());
        assert_eq!(link == LinkEstimate::LOCAL_DISK, !remote);
        if remote {
            assert_ne!(link, LinkEstimate::OBJECT_STORE);
        }
    }
    gate.put(&"folder/a b".into(), vec![1; 32].into()).await?;
    let entries = host
        .list("gate://disk/folder")
        .await
        .map_err(crate::to_df)?;
    assert_eq!(entries[0].path, "gate://disk/folder/a%20b");
    let lookup = Lookup::whole(
        entries[0].path.clone(),
        |_| Ok(Cell::ready(())),
        |_| Ok(Lookup::Ready(())),
    );
    let pending = host.pending(&lookup);
    host.resume(&pending);
    let files = host
        .files(vec![entries[0].path.clone()])
        .map_err(crate::to_df)?;
    assert_eq!(
        files.0.pinned[0].get().unwrap().revision,
        entries[0].revision.clone().unwrap()
    );
    gate.fails.store(true, SeqCst);
    let path = "gate://disk/list";
    assert!(
        host.list(path)
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("list unavailable")
    );
    assert!(
        host.sizes(&[path.into()])
            .await
            .unwrap_err()
            .to_string()
            .contains("head unavailable")
    );
    Ok(())
}

#[tokio::test]
async fn check_paths_overlap_before_catalog_reads() -> Result<()> {
    let gate = Arc::new(Gate::new(true));
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(3));
    ctx.register_object_store(&"gate://disk".try_into().unwrap(), gate.clone());
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("t.duckdb");
    let cli = std::env::var("DUCKDB_BIN").unwrap_or_else(|_| "duckdb".into());
    assert!(
        std::process::Command::new(cli)
            .arg(&path)
            .args(["-c", "CREATE TABLE t AS SELECT 1 AS i; CHECKPOINT"])
            .status()?
            .success()
    );
    let bytes = std::fs::read(path)?;
    for i in 0..3 {
        gate.put(&format!("db/{i}.duckdb").into(), bytes.clone().into())
            .await?;
    }
    let options = crate::Options::from([("table".into(), "t".into())]);
    let formats = scandal_formats::defaults();
    let state = ctx.state();
    gate.open.forget_permits(usize::MAX);
    let release = async {
        for wave in 1..=2 {
            tokio::time::timeout(Duration::from_secs(5), async {
                while gate.asked.load(SeqCst) < wave * 3 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("all three files should start each read together");
            if wave == 1 {
                // One LIST, one wave of log checks, three blocked headers.
                assert_eq!(gate.waits.load(SeqCst), 3);
            }
            gate.open.add_permits(3);
        }
    };
    let (table, ()) = tokio::join!(
        ScandalTable::open_table(
            &state,
            "gate://disk/db/",
            "duckdb",
            &options,
            formats.clone()
        ),
        release,
    );
    assert_eq!(table?.files().len(), 3);
    let (list, heads, reads, _, _) = gate.counts();
    assert_eq!((list, heads, reads), (1, 9, 6));
    gate.free();
    let _single = ScandalTable::open_table(
        &ctx.state(),
        "gate://disk/db/0.duckdb",
        "duckdb",
        &options,
        formats,
    )
    .await?;
    let (_, heads, reads, _, _) = gate.counts();
    assert_eq!((heads, reads), (4, 2));
    Ok(())
}
