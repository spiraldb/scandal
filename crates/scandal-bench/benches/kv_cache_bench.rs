//! Cloud S3 (`50 ms` TTFB, `100 MiB/s`) KV-Cache benchmark over real Vortex and Parquet files.
//!
//! Workloads:
//! 1. Tier-2 Split Result Cache (`SELECT col_a WHERE tag < 2000`):
//!    - `cold (no kv)` vs `cold (kv + 100ms slow writer)` vs `warm (tier-2 hit)` (0 S3 GETs).
//! 2. Tier-2 Aggregate Result Cache (`COUNT(*), SUM(col_a) WHERE tag < 2000`):
//!    - `cold` vs `warm (tier-2 agg hit)` (0 S3 GETs).
//! 3. Tier-1 Cross-Query Conjunct Reuse (`SELECT col_b WHERE tag < 2000` after `col_a`):
//!    - `cold (no kv)` vs `warm (tier-1 bitmap hit)` (`tag` filter I/O skipped).
//! 4. `SecondHitPolicy` Lifecycle (`CostBenefitPolicy` wrapped in `SecondHitPolicy`):
//!    - Run 1 (skipped: `writes_completed == 0`), Run 2 (admitted: `writes_completed > 0`),
//!      Run 3 (warm: 0 S3 GETs).

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::builder::{Int32Builder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef as ArrowArrayRef, RecordBatch, StructArray as ArrowStructArray};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use futures::future::BoxFuture;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::cache::{
    AlwaysStorePolicy, CacheKey, CostBenefitPolicy, KvCache, MemoryKvCache, ScanKvCache,
    SecondHitPolicy,
};
use scandal::format::FileFormat;
use scandal::host::HostIoDriver;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder};
use scandal::plan::{
    AggRequest, BoundExpression, Emit, NodeIo, NumericalAggregateOpts, col, lit, lt,
};
use scandal::{CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal_bench::ThrottledObjectStore;
use scandal_bench::compat::PartitionStream;
use scandal_parquet::{ParquetFormat, ParquetSession};
use scandal_tokio::{ObjectStoreDriver, SharedIoPump};
use scandal_vortex::VortexFormat;
use vortex::VortexSessionDefault;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::{DType, FieldPath, Nullability, PType};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::{ByteBuffer, ByteBufferMut};
use vortex_error::VortexResult;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;
const NUM_ROWS: usize = 100_000;
const RG_ROWS: usize = 25_000;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct RowStat {
    workload: &'static str,
    format: &'static str,
    phase: &'static str,
    med_ms: f64,
    gets: u64,
    s3_mib: f64,
    kv_hits: u64,
    kv_writes: u64,
    rows: usize,
}

fn median_f64(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    vals[vals.len() / 2]
}

/// `KvCache` wrapper that injects a 100 ms delay on every `put` to prove
/// cold-path read latency is not stalled by slow out-of-band cache writers.
#[derive(Debug)]
struct SlowWriterKvCache {
    inner: Arc<MemoryKvCache>,
    delay: Duration,
}

impl SlowWriterKvCache {
    fn new(inner: Arc<MemoryKvCache>, delay: Duration) -> Self {
        Self { inner, delay }
    }
}

impl KvCache for SlowWriterKvCache {
    fn get(&self, key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
        self.inner.get(key)
    }

    fn put(
        &self,
        key: CacheKey,
        value: ByteBuffer,
        ttl_secs: Option<u64>,
        priority: u8,
    ) -> BoxFuture<'_, VortexResult<()>> {
        let inner = Arc::clone(&self.inner);
        let delay = self.delay;
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            inner.put(key, value, ttl_secs, priority).await
        })
    }
}

fn build_dataset() -> BenchResult<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("tag", DataType::Int32, false),
        Field::new("col_a", DataType::Int64, false),
        Field::new("col_b", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let mut tag_b = Int32Builder::with_capacity(NUM_ROWS);
    let mut col_a_b = Int64Builder::with_capacity(NUM_ROWS);
    let mut col_b_b = Int64Builder::with_capacity(NUM_ROWS);
    let mut pay_b = StringBuilder::with_capacity(NUM_ROWS, NUM_ROWS * 24);

    for i in 0..NUM_ROWS {
        let idx = i32::try_from(i)?;
        tag_b.append_value(idx);
        col_a_b.append_value(i64::from(idx) * 3 + 1);
        col_b_b.append_value(i64::from(idx) * 7 + 5);
        pay_b.append_value(format!("row-payload-{i:06}"));
    }

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(tag_b.finish()),
            Arc::new(col_a_b.finish()),
            Arc::new(col_b_b.finish()),
            Arc::new(pay_b.finish()),
        ],
    )?)
}

fn write_parquet_file(path: &Path, batch: &RecordBatch) -> BenchResult {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(RG_ROWS))
        .build();
    let tmp = path.with_extension("parquet.tmp");
    let file = std::fs::File::create(&tmp)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
    let mut off = 0usize;
    while off < batch.num_rows() {
        let len = (batch.num_rows() - off).min(RG_ROWS);
        writer.write(&batch.slice(off, len))?;
        off += len;
    }
    writer.close()?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

async fn write_vortex_file(
    session: &VortexSession,
    path: &Path,
    batch: &RecordBatch,
) -> BenchResult {
    let struct_field = Field::new_struct("root", batch.schema().fields().clone(), false);
    let struct_arrow: ArrowArrayRef = Arc::new(ArrowStructArray::from(batch.clone()));
    let vx_arr = session
        .arrow()
        .from_arrow_array(struct_arrow, &struct_field)?;
    let mut buf = ByteBufferMut::empty();
    let strategy = WriteStrategyBuilder::from_session(session).build();
    session
        .write_options()
        .with_strategy(strategy)
        .write(&mut buf, vx_arr.to_array_stream())
        .await?;
    let tmp = path.with_extension("vortex.tmp");
    std::fs::write(&tmp, buf.as_ref())?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Opens the file at `path` through `format` once, as a host that keeps opened files does: each
/// scan expands the opened node on its own scheduler, where `ident` names the same object.
fn open_file_plan(
    path: &Path,
    ident: ObjectIdentity,
    format: &dyn FileFormat,
) -> BenchResult<Arc<scandal::plan::Plan>> {
    let file_len = std::fs::metadata(path)?.len();
    let spec = ObjectSpec::new(
        ident,
        64,
        Some(CoalesceConfig::object_store()),
        Some(file_len),
    );
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let driver = scandal::host::LocalFileDriver::new();
    let obj_id = sched.register(spec.clone());
    driver.register_file(obj_id, path)?;
    let scope = sched.scope();
    let mut io_session = scope.session();
    let mut node_io = NodeIo::new(&scope, &mut io_session);
    let mut fut = format.open(&spec, &mut node_io);
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let node = loop {
        match fut.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(res) => break res?,
            std::task::Poll::Pending => {
                let _ = driver.drive_sync(&sched, 64);
            }
        }
    };
    Ok(Arc::new(scandal::plan::Plan::Lazy(node)))
}

#[allow(clippy::too_many_arguments)]
async fn run_scan_once(
    store: &Arc<ThrottledObjectStore>,
    obj_path: &ObjPath,
    ident: &ObjectIdentity,
    file_len: u64,
    plan: &Arc<scandal::plan::Plan>,
    request: &ScanRequest,
    vx_session: &VortexSession,
    kv: Option<&Arc<ScanKvCache>>,
) -> BenchResult<(f64, u64, f64, usize)> {
    let before = store.metrics();
    let t0 = Instant::now();

    let dyn_store: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let obj_id = sched.register(ObjectSpec::new(
        ident.clone(),
        64,
        Some(CoalesceConfig::object_store()),
        Some(file_len),
    ));
    assert_eq!(obj_id, ObjectId(1));
    let drv = Arc::new(ObjectStoreDriver::new(dyn_store, None));
    drv.register_path(obj_id, obj_path.clone());
    let pump = SharedIoPump::new(
        Arc::clone(&sched),
        Arc::clone(&drv) as Arc<dyn scandal::host::HostIoDriver>,
    );

    let mut builder = Scan::builder_with_scheduler(
        Arc::clone(plan),
        request.clone(),
        Arc::clone(&sched),
        ScanOrder::Unordered,
    )?
    .with_session(vx_session.clone());
    if let Some(kv_cache) = kv {
        builder = builder.with_kv_cache(Arc::clone(kv_cache));
    }
    let scan = builder.start();

    let rows = if matches!(request.emit(), Emit::Aggregate(_)) {
        let mut accumulators = pump.drive_aggregate(Arc::new(scan)).await?;
        let scalars = accumulators.finish()?;
        scalars
            .first()
            .and_then(|s| s.as_primitive().as_::<u64>())
            .map_or(0, |n| usize::try_from(n).unwrap_or(0))
    } else {
        let mut stream = PartitionStream::new(Arc::new(scan), Arc::clone(&pump));
        let mut count = 0usize;
        while let Some(rb) = stream.try_next().await? {
            count += rb.num_rows();
        }
        count
    };
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    pump.shutdown();

    let after = store.metrics();
    let gets = after.gets.saturating_sub(before.gets);
    #[allow(clippy::cast_precision_loss)]
    let s3_mib = (after.bytes.saturating_sub(before.bytes) as f64) / (1024.0 * 1024.0);
    Ok((elapsed_ms, gets, s3_mib, rows))
}

#[allow(clippy::too_many_arguments)]
async fn bench_format(
    fmt_name: &'static str,
    store: &Arc<ThrottledObjectStore>,
    obj_path: &ObjPath,
    ident: &ObjectIdentity,
    file_len: u64,
    plan: &Arc<scandal::plan::Plan>,
    request_scan_a: &ScanRequest,
    request_scan_b: &ScanRequest,
    request_agg: &ScanRequest,
    vx_session: &VortexSession,
    iters: usize,
    results: &mut Vec<RowStat>,
) -> BenchResult {
    // 1. Tier-2 Split Result Cache: cold (no kv) vs cold (kv + 100ms slow writer) vs warm (tier-2 hit)
    {
        let mut times = Vec::with_capacity(iters);
        let (mut gets, mut mib, mut rows) = (0, 0.0, 0);
        for _ in 0..iters {
            let (ms, g, m, r) = run_scan_once(
                store,
                obj_path,
                ident,
                file_len,
                plan,
                request_scan_a,
                vx_session,
                None,
            )
            .await?;
            times.push(ms);
            gets = g;
            mib = m;
            rows = r;
        }
        assert_eq!(rows, 2_000);
        results.push(RowStat {
            workload: "tier2_split",
            format: fmt_name,
            phase: "cold (no kv)",
            med_ms: median_f64(&mut times),
            gets,
            s3_mib: mib,
            kv_hits: 0,
            kv_writes: 0,
            rows,
        });

        let mem = Arc::new(MemoryKvCache::new(64 * 1024 * 1024));
        let slow = Arc::new(SlowWriterKvCache::new(mem, Duration::from_millis(100)));
        let kv = Arc::new(ScanKvCache::new(slow).with_policy(Arc::new(AlwaysStorePolicy::new())));
        let (cold_kv_ms, cold_kv_gets, cold_kv_mib, cold_kv_rows) = run_scan_once(
            store,
            obj_path,
            ident,
            file_len,
            plan,
            request_scan_a,
            vx_session,
            Some(&kv),
        )
        .await?;
        assert_eq!(cold_kv_rows, 2_000);
        kv.drain_writes_for_test().await;
        let st_cold = kv.stats();
        results.push(RowStat {
            workload: "tier2_split",
            format: fmt_name,
            phase: "cold (100ms writer)",
            med_ms: cold_kv_ms,
            gets: cold_kv_gets,
            s3_mib: cold_kv_mib,
            kv_hits: st_cold.hits,
            kv_writes: st_cold.writes_completed,
            rows: cold_kv_rows,
        });

        let mut warm_times = Vec::with_capacity(iters);
        let (mut w_gets, mut w_mib, mut w_rows) = (0, 0.0, 0);
        for _ in 0..iters {
            let (ms, g, m, r) = run_scan_once(
                store,
                obj_path,
                ident,
                file_len,
                plan,
                request_scan_a,
                vx_session,
                Some(&kv),
            )
            .await?;
            warm_times.push(ms);
            w_gets = g;
            w_mib = m;
            w_rows = r;
        }
        assert_eq!(w_gets, 0, "{fmt_name} tier2_split warm must do 0 S3 GETs");
        assert_eq!(w_rows, 2_000);
        let st_warm = kv.stats();
        results.push(RowStat {
            workload: "tier2_split",
            format: fmt_name,
            phase: "warm (tier-2 hit)",
            med_ms: median_f64(&mut warm_times),
            gets: w_gets,
            s3_mib: w_mib,
            kv_hits: st_warm.hits.saturating_sub(st_cold.hits),
            kv_writes: st_warm
                .writes_completed
                .saturating_sub(st_cold.writes_completed),
            rows: w_rows,
        });
    }

    // 2. Tier-2 Aggregate Result Cache: COUNT(*), SUM(col_a) WHERE tag < 2000
    {
        let kv = Arc::new(
            ScanKvCache::new(Arc::new(MemoryKvCache::new(64 * 1024 * 1024)))
                .with_policy(Arc::new(AlwaysStorePolicy::new())),
        );
        let (c_ms, c_gets, c_mib, c_rows) = run_scan_once(
            store,
            obj_path,
            ident,
            file_len,
            plan,
            request_agg,
            vx_session,
            Some(&kv),
        )
        .await?;
        assert_eq!(c_rows, 2_000);
        kv.drain_writes_for_test().await;
        let st_cold = kv.stats();
        results.push(RowStat {
            workload: "tier2_agg",
            format: fmt_name,
            phase: "cold",
            med_ms: c_ms,
            gets: c_gets,
            s3_mib: c_mib,
            kv_hits: st_cold.hits,
            kv_writes: st_cold.writes_completed,
            rows: c_rows,
        });

        let mut warm_times = Vec::with_capacity(iters);
        let (mut w_gets, mut w_mib, mut w_rows) = (0, 0.0, 0);
        for _ in 0..iters {
            let (ms, g, m, r) = run_scan_once(
                store,
                obj_path,
                ident,
                file_len,
                plan,
                request_agg,
                vx_session,
                Some(&kv),
            )
            .await?;
            warm_times.push(ms);
            w_gets = g;
            w_mib = m;
            w_rows = r;
        }
        assert_eq!(w_gets, 0, "{fmt_name} tier2_agg warm must do 0 S3 GETs");
        assert_eq!(w_rows, 2_000);
        let st_warm = kv.stats();
        results.push(RowStat {
            workload: "tier2_agg",
            format: fmt_name,
            phase: "warm (tier-2 agg hit)",
            med_ms: median_f64(&mut warm_times),
            gets: w_gets,
            s3_mib: w_mib,
            kv_hits: st_warm.hits.saturating_sub(st_cold.hits),
            kv_writes: st_warm
                .writes_completed
                .saturating_sub(st_cold.writes_completed),
            rows: w_rows,
        });
    }

    // 3. Tier-1 Cross-Query Conjunct Reuse: col_b WHERE tag < 2000 after col_a WHERE tag < 2000
    {
        let (c_ms, c_gets, c_mib, c_rows) = run_scan_once(
            store,
            obj_path,
            ident,
            file_len,
            plan,
            request_scan_b,
            vx_session,
            None,
        )
        .await?;
        assert_eq!(c_rows, 2_000);
        results.push(RowStat {
            workload: "tier1_conjunct",
            format: fmt_name,
            phase: "cold (no kv)",
            med_ms: c_ms,
            gets: c_gets,
            s3_mib: c_mib,
            kv_hits: 0,
            kv_writes: 0,
            rows: c_rows,
        });

        let kv = Arc::new(
            ScanKvCache::new(Arc::new(MemoryKvCache::new(64 * 1024 * 1024)))
                .with_policy(Arc::new(AlwaysStorePolicy::new())),
        );
        let _ = run_scan_once(
            store,
            obj_path,
            ident,
            file_len,
            plan,
            request_scan_a,
            vx_session,
            Some(&kv),
        )
        .await?;
        kv.drain_writes_for_test().await;
        let st_before = kv.stats();

        let (w_ms, w_gets, w_mib, w_rows) = run_scan_once(
            store,
            obj_path,
            ident,
            file_len,
            plan,
            request_scan_b,
            vx_session,
            Some(&kv),
        )
        .await?;
        kv.drain_writes_for_test().await;
        assert_eq!(w_rows, 2_000);
        let st_after = kv.stats();
        assert!(
            st_after.hits > st_before.hits,
            "{fmt_name} tier1_conjunct must record a KV hit"
        );
        results.push(RowStat {
            workload: "tier1_conjunct",
            format: fmt_name,
            phase: "warm (tier-1 bitmap hit)",
            med_ms: w_ms,
            gets: w_gets,
            s3_mib: w_mib,
            kv_hits: st_after.hits.saturating_sub(st_before.hits),
            kv_writes: st_after
                .writes_completed
                .saturating_sub(st_before.writes_completed),
            rows: w_rows,
        });
    }

    // 4. SecondHitPolicy Lifecycle: CostBenefitPolicy wrapped in SecondHitPolicy
    {
        let policy = Arc::new(SecondHitPolicy::new(CostBenefitPolicy::default()));
        let kv = Arc::new(
            ScanKvCache::new(Arc::new(MemoryKvCache::new(64 * 1024 * 1024))).with_policy(policy),
        );

        let (r1_ms, r1_gets, r1_mib, r1_rows) = run_scan_once(
            store,
            obj_path,
            ident,
            file_len,
            plan,
            request_scan_a,
            vx_session,
            Some(&kv),
        )
        .await?;
        kv.drain_writes_for_test().await;
        let st1 = kv.stats();
        assert_eq!(st1.writes_completed, 0, "{fmt_name} Run 1 must skip writes");
        results.push(RowStat {
            workload: "second_hit",
            format: fmt_name,
            phase: "run 1 (skipped)",
            med_ms: r1_ms,
            gets: r1_gets,
            s3_mib: r1_mib,
            kv_hits: st1.hits,
            kv_writes: st1.writes_completed,
            rows: r1_rows,
        });

        let (r2_ms, r2_gets, r2_mib, r2_rows) = run_scan_once(
            store,
            obj_path,
            ident,
            file_len,
            plan,
            request_scan_a,
            vx_session,
            Some(&kv),
        )
        .await?;
        kv.drain_writes_for_test().await;
        let st2 = kv.stats();
        assert!(
            st2.writes_completed > 0,
            "{fmt_name} Run 2 must admit writes"
        );
        results.push(RowStat {
            workload: "second_hit",
            format: fmt_name,
            phase: "run 2 (admitted)",
            med_ms: r2_ms,
            gets: r2_gets,
            s3_mib: r2_mib,
            kv_hits: st2.hits.saturating_sub(st1.hits),
            kv_writes: st2.writes_completed.saturating_sub(st1.writes_completed),
            rows: r2_rows,
        });

        let (r3_ms, r3_gets, r3_mib, r3_rows) = run_scan_once(
            store,
            obj_path,
            ident,
            file_len,
            plan,
            request_scan_a,
            vx_session,
            Some(&kv),
        )
        .await?;
        let st3 = kv.stats();
        assert_eq!(r3_gets, 0, "{fmt_name} Run 3 must hit KV with 0 S3 GETs");
        assert_eq!(r3_rows, 2_000);
        results.push(RowStat {
            workload: "second_hit",
            format: fmt_name,
            phase: "run 3 (warm hit)",
            med_ms: r3_ms,
            gets: r3_gets,
            s3_mib: r3_mib,
            kv_hits: st3.hits.saturating_sub(st2.hits),
            kv_writes: st3.writes_completed.saturating_sub(st2.writes_completed),
            rows: r3_rows,
        });
    }

    Ok(())
}

#[tokio::main]
async fn main() -> BenchResult {
    let mut iters: usize = 3;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--iters"
            && let Some(v) = args.next()
        {
            iters = v.parse()?;
        }
    }

    let tmp = tempfile::tempdir()?;
    let batch = build_dataset()?;

    let vx_session = VortexSession::default().with_tokio();
    let vx_path = tmp.path().join("kv_bench.vortex");
    write_vortex_file(&vx_session, &vx_path, &batch).await?;

    let pq_path = tmp.path().join("kv_bench.parquet");
    write_parquet_file(&pq_path, &batch)?;

    let local = Arc::new(LocalFileSystem::new_with_prefix(tmp.path())?);
    let store = Arc::new(ThrottledObjectStore::new(
        local,
        S3_TTFB,
        S3_BW_BYTES_PER_SEC,
    ));

    let vx_dtype = DType::struct_(
        [
            (
                "tag",
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ),
            (
                "col_a",
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ),
            (
                "col_b",
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ),
            ("payload", DType::Utf8(Nullability::NonNullable)),
        ],
        Nullability::NonNullable,
    );
    let filter: BoundExpression = lt(col("tag"), lit(2_000i32)).bind(&vx_dtype)?;
    let aggs = vec![
        AggRequest::row_count(),
        AggRequest::column(
            &vx_dtype,
            &FieldPath::from_name("col_a"),
            SumV2.bind(NumericalAggregateOpts::default()),
        )?,
    ];
    let request_scan_a = ScanRequest::project_columns(
        &vx_dtype,
        Some(filter.clone()),
        scandal::ColMask::from_indices(vec![scandal::FieldId(1)]),
    )?;
    let request_scan_b = ScanRequest::project_columns(
        &vx_dtype,
        Some(filter.clone()),
        scandal::ColMask::from_indices(vec![scandal::FieldId(2)]),
    )?;
    let request_agg = ScanRequest::new(Some(filter), Emit::Aggregate(aggs));

    let vx_obj = ObjPath::from("kv_bench.vortex");
    let vx_len = std::fs::metadata(&vx_path)?.len();
    let vx_ident = ObjectIdentity::versioned("s3://kv-bench/kv_bench.vortex", "v1");
    let vx_plan = open_file_plan(
        &vx_path,
        vx_ident.clone(),
        &VortexFormat::new(vx_session.clone()),
    )?;

    let pq_obj = ObjPath::from("kv_bench.parquet");
    let pq_len = std::fs::metadata(&pq_path)?.len();
    let pq_session = ParquetSession::new();
    let pq_ident = ObjectIdentity::versioned("s3://kv-bench/kv_bench.parquet", "v1");
    let pq_plan = open_file_plan(
        &pq_path,
        pq_ident.clone(),
        &ParquetFormat::new(pq_session.clone()),
    )?;

    let mut results = Vec::new();
    bench_format(
        "vortex",
        &store,
        &vx_obj,
        &vx_ident,
        vx_len,
        &vx_plan,
        &request_scan_a,
        &request_scan_b,
        &request_agg,
        &vx_session,
        iters,
        &mut results,
    )
    .await?;
    bench_format(
        "parquet",
        &store,
        &pq_obj,
        &pq_ident,
        pq_len,
        &pq_plan,
        &request_scan_a,
        &request_scan_b,
        &request_agg,
        &pq_session,
        iters,
        &mut results,
    )
    .await?;

    println!(
        "{:<15} | {:<7} | {:<23} | {:>8} | {:>4} | {:>7} | {:>7} | {:>9} | {:>6}",
        "workload", "format", "phase", "med_ms", "gets", "s3_mib", "kv_hits", "kv_writes", "rows"
    );
    println!("{}", "-".repeat(104));
    for r in &results {
        println!(
            "{:<15} | {:<7} | {:<23} | {:>8.2} | {:>4} | {:>7.3} | {:>7} | {:>9} | {:>6}",
            r.workload,
            r.format,
            r.phase,
            r.med_ms,
            r.gets,
            r.s3_mib,
            r.kv_hits,
            r.kv_writes,
            r.rows
        );
    }

    Ok(())
}
