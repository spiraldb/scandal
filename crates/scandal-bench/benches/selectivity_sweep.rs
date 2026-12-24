//! Selectivity sweep benchmark: `parquet-rs` vs `scandal-pq` vs `scandal-vx`
//! (`Adaptive`, `AlwaysEager`, `AlwaysLate`) across 9 selectivities from `0%` to `100%`
//! on both local `nvme` and simulated `s3_30ms` (`30 ms` TTFB, `100 MiB/s`).
//!
//! Generates & caches a deterministic `1,048,576`-row (`16 × 65,536`) × `20`-column table
//! under `target/bench-data/selectivity_sweep_v1/` with 12 wide string payload columns so
//! late-materialization crossover behavior is crystal clear.
//!
//! Output (one line per `(store, sel_pct, reader)`):
//! `sel_sweep store={store} sel_pct={pct} reader={reader} median_ms={:.3} gets={gets} bytes={bytes} rows={rows}`

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use parquet::arrow::arrow_reader::{
    ArrowPredicateFn, ArrowReaderMetadata, ArrowReaderOptions, RowFilter,
};
#[allow(deprecated)]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::format::FileFormat;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::kernel::LateMaterializationMode;
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest};
use scandal::plan::{IoContext, LazyNode, Plan, and, col, gt, lit, lt};
use scandal::{ColumnSelection, FieldOrdinal, IoLimits, IoScheduler, ObjectSpec};
use scandal_bench::ThrottledObjectStore;
use scandal_bench::compat::PartitionStream;
use scandal_parquet::{ParquetFormat, ParquetSession};
use scandal_tokio::{ObjectStoreDriver, SharedIoPump};
use scandal_vortex::VortexFormat;
use vortex::VortexSessionDefault;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const TOTAL_ROWS: usize = 524_288; // 64 * 8,192
const RG_ROWS: usize = 8_192;
const NUM_RGS: usize = TOTAL_ROWS / RG_ROWS;
const KEY_BASE: i32 = 100;
const BAND_WIDTH: i32 = 156; // 64 * 156 = 9,984 ≈ 10,000

/// `(label, exclusive threshold)` for `sel_key < threshold`.
const SELECTIVITIES: &[(&str, i32)] = &[
    ("0", 0),
    ("0.01", 1),
    ("0.1", 10),
    ("1", 100),
    ("5", 500),
    ("10", 1_000),
    ("25", 2_500),
    ("50", 5_000),
    ("100", 10_000),
];

/// Project `id` (0) + 10 wide string payload columns (8..18).
const PROJ_COLS: [usize; 11] = [0, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17];

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, Debug)]
struct CliArgs {
    iters: usize,
    stores: Vec<StoreKind>,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StoreKind {
    Nvme,
    S3_30ms,
}

impl StoreKind {
    fn label(self) -> &'static str {
        match self {
            Self::Nvme => "nvme",
            Self::S3_30ms => "s3_30ms",
        }
    }
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut iters = 3usize;
        let mut stores = vec![StoreKind::Nvme, StoreKind::S3_30ms];
        let mut i = 0;
        while i < raw.len() {
            match raw[i].as_str() {
                "--iters" if i + 1 < raw.len() => {
                    iters = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                "--stores" if i + 1 < raw.len() => {
                    stores = raw[i + 1]
                        .split(',')
                        .map(|s| match s.trim() {
                            "nvme" => Ok(StoreKind::Nvme),
                            "s3_30ms" | "s3" => Ok(StoreKind::S3_30ms),
                            other => Err(format!("unknown store: {other}")),
                        })
                        .collect::<Result<Vec<_>, _>>()?;
                    i += 2;
                }
                other => return Err(format!("unknown argument: {other}").into()),
            }
        }
        Ok(Self { iters, stores })
    }
}

struct Stat {
    median_ms: f64,
    gets: u64,
    bytes: u64,
    rows: usize,
}

fn median_f64(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    vals[vals.len() / 2]
}

#[inline]
fn rng_mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn table_schema() -> Arc<Schema> {
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sel_key", DataType::Int32, false),
        Field::new("cat", DataType::Int32, false),
        Field::new("n0", DataType::Float64, false),
        Field::new("n1", DataType::Float64, false),
        Field::new("n2", DataType::Float64, false),
        Field::new("n3", DataType::Int64, false),
        Field::new("n4", DataType::Int64, false),
    ];
    for c in 0..12 {
        fields.push(Field::new(format!("p{c}"), DataType::Utf8, false));
    }
    Arc::new(Schema::new(fields))
}

fn build_row_group_batch(schema: &Arc<Schema>, rg_idx: usize) -> BenchResult<RecordBatch> {
    let base = rg_idx * RG_ROWS;
    let band = i32::try_from((rg_idx * 37 + 13) % NUM_RGS).unwrap_or(0);
    let ids = Int64Array::from_iter_values((0..RG_ROWS).map(|i| (base + i) as i64));
    // Non-min/max-prunable clustered key: row 0 = 0 and row 1 = 20_000 pin every RG's
    // [min, max] = [0, 20_000], forcing filter evaluation while clustering matching rows
    // into a subset of zones proportional to selectivity.
    let sel_keys = Int32Array::from_iter_values((0..RG_ROWS).map(|i| {
        if i == 0 {
            return 0;
        }
        if i == 1 {
            return 20_000;
        }
        let row = (base + i) as u64;
        let jitter = i32::try_from(rng_mix(row ^ 0x51a1_0001) % (BAND_WIDTH as u64)).unwrap_or(0);
        KEY_BASE + band * BAND_WIDTH + jitter
    }));
    let cats = Int32Array::from_iter_values((0..RG_ROWS).map(|i| {
        let row = (base + i) as u64;
        i32::try_from(rng_mix(row ^ 0x22cc_0002) % 64).unwrap_or(0)
    }));
    let n0 = Float64Array::from_iter_values((0..RG_ROWS).map(|i| ((base + i) as f64) * 0.125));
    let n1 = Float64Array::from_iter_values(
        (0..RG_ROWS).map(|i| (rng_mix((base + i) as u64 ^ 3) % 10_000) as f64 * 0.01),
    );
    let n2 = Float64Array::from_iter_values(
        (0..RG_ROWS).map(|i| (rng_mix((base + i) as u64 ^ 4) % 100_000) as f64 * 0.001),
    );
    let n3 = Int64Array::from_iter_values((0..RG_ROWS).map(|i| ((base + i) * 7) as i64));
    let n4 = Int64Array::from_iter_values(
        (0..RG_ROWS).map(|i| (rng_mix((base + i) as u64 ^ 5) & 0xFFFF_FFFF) as i64),
    );

    let mut cols: Vec<arrow_array::ArrayRef> = vec![
        Arc::new(ids),
        Arc::new(sel_keys),
        Arc::new(cats),
        Arc::new(n0),
        Arc::new(n1),
        Arc::new(n2),
        Arc::new(n3),
        Arc::new(n4),
    ];

    // Realistic semi-structured payload strings (~68 bytes) with compressible prefixes and
    // unique per-row suffixes so payload I/O dominates filter I/O without becoming incompressible noise.
    const SVCS: [&str; 8] = [
        "checkout", "payments", "catalog", "search", "auth", "shipping", "billing", "gateway",
    ];
    for c in 0..12u64 {
        let mut strings: Vec<String> = Vec::with_capacity(RG_ROWS);
        for i in 0..RG_ROWS {
            let st = rng_mix(((base + i) as u64).wrapping_mul(31) ^ (c.wrapping_mul(997)));
            let svc = SVCS[usize::try_from(st & 7).unwrap_or(0)];
            let host = (st >> 3) & 63;
            let token = (st >> 9) & 0xFFFF_FFFF;
            strings.push(format!(
                "svc={svc} col=p{c:02} host=prod-{host:02} req={token:08x} path=/api/v2/item/{:04}",
                (st >> 41) & 4095
            ));
        }
        cols.push(Arc::new(StringArray::from(strings)));
    }

    Ok(RecordBatch::try_new(Arc::clone(schema), cols)?)
}

fn ensure_dataset(dir: &Path, vx_session: &VortexSession) -> BenchResult<(PathBuf, PathBuf)> {
    std::fs::create_dir_all(dir)?;
    let pq_path = dir.join("table.parquet");
    let vx_path = dir.join("table.vortex");
    if pq_path.exists() && vx_path.exists() {
        return Ok((pq_path, vx_path));
    }

    eprintln!(
        "Generating selectivity_sweep_v1 ({TOTAL_ROWS} rows × 20 cols) in {}...",
        dir.display()
    );
    let schema = table_schema();

    if !pq_path.exists() {
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_max_row_group_row_count(Some(RG_ROWS))
            .build();
        let tmp = pq_path.with_extension("parquet.tmp");
        let file = File::create(&tmp)?;
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))?;
        for rg in 0..NUM_RGS {
            let batch = build_row_group_batch(&schema, rg)?;
            writer.write(&batch)?;
        }
        writer.close()?;
        std::fs::rename(&tmp, &pq_path)?;
    }

    if !vx_path.exists() {
        let mut chunks = Vec::with_capacity(NUM_RGS);
        for rg in 0..NUM_RGS {
            let batch = build_row_group_batch(&schema, rg)?;
            chunks.push(
                vx_session
                    .arrow()
                    .from_arrow_record_batch(batch, schema.as_ref())?,
            );
        }
        let dt = chunks[0].dtype().clone();
        let sess_c = vx_session.clone();
        let tmp = vx_path.with_extension("vortex.tmp");
        let tmp_c = tmp.clone();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        rt.block_on(async move {
            let strategy = WriteStrategyBuilder::from_session(&sess_c)
                .with_row_block_size(8_192)
                .build();
            let stream =
                ArrayStreamAdapter::new(dt, futures::stream::iter(chunks.into_iter().map(Ok)));
            let mut f = tokio::fs::File::create(&tmp_c).await?;
            sess_c
                .write_options()
                .with_strategy(strategy)
                .write(&mut f, stream)
                .await?;
            tokio::io::AsyncWriteExt::flush(&mut f).await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })?;
        std::fs::rename(&tmp, &vx_path)?;
    }

    Ok((pq_path, vx_path))
}

async fn open_warm_node(
    format: &dyn FileFormat,
    store: StoreKind,
    local_path: &Path,
    obj_store: &Arc<dyn ObjectStore>,
    obj_path: &ObjPath,
    file_len: u64,
) -> BenchResult<Arc<dyn LazyNode>> {
    let (limits, spec) = match store {
        StoreKind::Nvme => (
            IoLimits::nvme(),
            ObjectSpec::nvme(format!("file://{obj_path}"), Some(file_len)),
        ),
        StoreKind::S3_30ms => (
            IoLimits::object_storage(),
            ObjectSpec::object_storage(format!("s3://bench/{obj_path}"), Some(file_len)),
        ),
    };
    let sched = Arc::new(IoScheduler::new(limits, None));
    let obj_id = sched.register(spec.clone());
    let drv: Arc<dyn HostIoDriver> = match store {
        StoreKind::Nvme => {
            let d = Arc::new(LocalFileDriver::new());
            d.register_file(obj_id, local_path)?;
            d
        }
        StoreKind::S3_30ms => {
            let d = Arc::new(ObjectStoreDriver::new(
                Arc::clone(obj_store),
                tokio::runtime::Handle::try_current().ok(),
            ));
            d.register_path(obj_id, obj_path.clone());
            d
        }
    };
    let pump = SharedIoPump::try_new(Arc::clone(&sched), drv)?;
    let node = {
        let scope = sched.scope();
        let mut io_sess = scope.session();
        let mut node_io = IoContext::new(&scope, &mut io_sess);
        let mut fut = format.open(&spec, &mut node_io);
        futures::future::poll_fn(|cx| {
            let poll = fut.as_mut().poll(cx);
            if poll.is_pending() {
                pump.kick();
            }
            poll
        })
        .await?
        .into_node()
    };
    pump.shutdown();
    Ok(node)
}

#[allow(clippy::too_many_arguments)]
async fn bench_scandal(
    format: &dyn FileFormat,
    session: &VortexSession,
    store: StoreKind,
    local_path: &Path,
    s3_store: Option<&Arc<ThrottledObjectStore>>,
    obj_store: &Arc<dyn ObjectStore>,
    obj_path: &ObjPath,
    file_len: u64,
    threshold: i32,
    late_mat: LateMaterializationMode,
    iters: usize,
) -> BenchResult<Stat> {
    let node = open_warm_node(format, store, local_path, obj_store, obj_path, file_len).await?;
    let proj = ColumnSelection::from_indices(PROJ_COLS.iter().map(|&c| FieldOrdinal(c)).collect());

    let mut times = Vec::with_capacity(iters);
    let mut last_gets = 0u64;
    let mut last_bytes = 0u64;
    let mut last_rows = 0usize;

    for iter in 0..=iters {
        if let Some(t) = s3_store {
            t.reset_metrics();
        }
        let (limits, spec) = match store {
            StoreKind::Nvme => (
                IoLimits::nvme(),
                ObjectSpec::nvme(format!("file://{obj_path}"), Some(file_len)),
            ),
            StoreKind::S3_30ms => (
                IoLimits::object_storage(),
                ObjectSpec::object_storage(format!("s3://bench/{obj_path}"), Some(file_len)),
            ),
        };
        let sched = Arc::new(IoScheduler::new(limits, None));
        let obj_id = sched.register(spec);
        let (drv, local_ref): (Arc<dyn HostIoDriver>, Option<Arc<LocalFileDriver>>) = match store {
            StoreKind::Nvme => {
                let d = Arc::new(LocalFileDriver::new());
                d.register_file(obj_id, local_path)?;
                (Arc::clone(&d) as Arc<dyn HostIoDriver>, Some(d))
            }
            StoreKind::S3_30ms => {
                let d = Arc::new(ObjectStoreDriver::new(
                    Arc::clone(obj_store),
                    tokio::runtime::Handle::try_current().ok(),
                ));
                d.register_path(obj_id, obj_path.clone());
                (d, None)
            }
        };
        let pump = SharedIoPump::try_new(Arc::clone(&sched), drv)?;

        let t0 = Instant::now();
        let plan = Arc::new(Plan::Lazy(Arc::clone(&node)));
        let pred = and(
            gt(col("sel_key"), lit(KEY_BASE - 1)),
            lt(col("sel_key"), lit(KEY_BASE + threshold)),
        )
        .bind(plan.dtype())?;
        let request = ScanRequest::project_columns(plan.dtype(), Some(pred), proj.clone())?;
        let scan = Arc::new(
            Scan::builder_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::Unordered)?
                .with_session(session.clone())
                .with_late_materialization_mode(late_mat)
                .start(),
        );
        let mut stream = PartitionStream::try_new(scan, Arc::clone(&pump))?;
        let mut rows = 0usize;
        while let Some(rb) = stream.try_next().await? {
            rows += rb.num_rows();
        }
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1_000.0;
        pump.shutdown();

        if iter > 0 {
            let (gets, bytes) = if let Some(t) = s3_store {
                let m = t.metrics();
                (m.gets, m.bytes)
            } else if let Some(lf) = local_ref {
                (lf.total_gets() as u64, lf.total_bytes())
            } else {
                (0, 0)
            };
            times.push(elapsed_ms);
            last_gets = gets;
            last_bytes = bytes;
            last_rows = rows;
        }
    }

    Ok(Stat {
        median_ms: median_f64(&mut times),
        gets: last_gets,
        bytes: last_bytes,
        rows: last_rows,
    })
}

#[allow(deprecated)]
async fn bench_parquet_rs(
    s3_store: Option<&Arc<ThrottledObjectStore>>,
    obj_store: &Arc<dyn ObjectStore>,
    obj_path: &ObjPath,
    file_len: u64,
    threshold: i32,
    iters: usize,
) -> BenchResult<Stat> {
    let warmup_reader =
        ParquetObjectReader::new(Arc::clone(obj_store), obj_path.clone()).with_file_size(file_len);
    let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
    let warmup_builder =
        ParquetRecordBatchStreamBuilder::new_with_options(warmup_reader, opts).await?;
    let meta = Arc::clone(warmup_builder.metadata());

    let mut times = Vec::with_capacity(iters);
    let mut last_gets = 0u64;
    let mut last_bytes = 0u64;
    let mut last_rows = 0usize;

    for iter in 0..=iters {
        if let Some(t) = s3_store {
            t.reset_metrics();
        }
        let t0 = Instant::now();
        let reader = ParquetObjectReader::new(Arc::clone(obj_store), obj_path.clone())
            .with_file_size(file_len);
        let arrow_meta = ArrowReaderMetadata::try_new(
            Arc::clone(&meta),
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional),
        )?;
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta);
        let schema_descr = builder.parquet_schema().clone();
        let proj = ProjectionMask::roots(&schema_descr, PROJ_COLS);
        let filter_proj = ProjectionMask::roots(&schema_descr, [1]);
        let pred = ArrowPredicateFn::new(filter_proj, move |batch: RecordBatch| {
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| {
                    arrow_schema::ArrowError::ComputeError("expected Int32Array sel_key".to_owned())
                })?;
            let mask = arrow_array::BooleanArray::from_iter((0..keys.len()).map(|i| {
                let v = keys.value(i);
                Some(v >= KEY_BASE && v < KEY_BASE + threshold)
            }));
            Ok(mask)
        });
        builder = builder
            .with_projection(proj)
            .with_row_filter(RowFilter::new(vec![Box::new(pred)]));
        let mut stream = builder.build()?;
        let mut rows = 0usize;
        while let Some(rb) = stream.try_next().await? {
            rows += rb.num_rows();
        }
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1_000.0;

        if iter > 0 {
            let (gets, bytes) = if let Some(t) = s3_store {
                let m = t.metrics();
                (m.gets, m.bytes)
            } else {
                (0, 0)
            };
            times.push(elapsed_ms);
            last_gets = gets;
            last_bytes = bytes;
            last_rows = rows;
        }
    }

    Ok(Stat {
        median_ms: median_f64(&mut times),
        gets: last_gets,
        bytes: last_bytes,
        rows: last_rows,
    })
}

fn main() -> BenchResult {
    let args = CliArgs::parse()?;
    let vx_session = VortexSession::default().with_tokio();
    let pq_session = ParquetSession::new();
    let cache_dir = PathBuf::from("target/bench-data/selectivity_sweep_v2");
    let (pq_path, vx_path) = ensure_dataset(&cache_dir, &vx_session)?;
    let abs_pq = std::fs::canonicalize(&pq_path)?;
    let abs_vx = std::fs::canonicalize(&vx_path)?;
    let pq_len = std::fs::metadata(&abs_pq)?.len();
    let vx_len = std::fs::metadata(&abs_vx)?.len();
    let pq_obj = ObjPath::from_filesystem_path(&abs_pq)?;
    let vx_obj = ObjPath::from_filesystem_path(&abs_vx)?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    let vx_fmt = VortexFormat::new(vx_session.clone());
    let pq_fmt = ParquetFormat::new(pq_session.clone());

    for &store in &args.stores {
        let s3_store = match store {
            StoreKind::Nvme => None,
            StoreKind::S3_30ms => Some(Arc::new(ThrottledObjectStore::s3(Arc::clone(&local)))),
        };
        let os: Arc<dyn ObjectStore> = match &s3_store {
            Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
            None => Arc::clone(&local),
        };

        for &(sel_pct, threshold) in SELECTIVITIES {
            let pq_native = rt.block_on(bench_parquet_rs(
                s3_store.as_ref(),
                &os,
                &pq_obj,
                pq_len,
                threshold,
                args.iters,
            ))?;
            let expected_rows = pq_native.rows;

            let results: Vec<(&str, Stat)> = vec![
                ("parquet-rs", pq_native),
                (
                    "scandal-pq",
                    rt.block_on(bench_scandal(
                        &pq_fmt,
                        &pq_session,
                        store,
                        &abs_pq,
                        s3_store.as_ref(),
                        &os,
                        &pq_obj,
                        pq_len,
                        threshold,
                        LateMaterializationMode::Adaptive,
                        args.iters,
                    ))?,
                ),
                (
                    "scandal-vx-adaptive",
                    rt.block_on(bench_scandal(
                        &vx_fmt,
                        &vx_session,
                        store,
                        &abs_vx,
                        s3_store.as_ref(),
                        &os,
                        &vx_obj,
                        vx_len,
                        threshold,
                        LateMaterializationMode::Adaptive,
                        args.iters,
                    ))?,
                ),
                (
                    "scandal-vx-eager",
                    rt.block_on(bench_scandal(
                        &vx_fmt,
                        &vx_session,
                        store,
                        &abs_vx,
                        s3_store.as_ref(),
                        &os,
                        &vx_obj,
                        vx_len,
                        threshold,
                        LateMaterializationMode::AlwaysFuseSingleRtt,
                        args.iters,
                    ))?,
                ),
                (
                    "scandal-vx-late",
                    rt.block_on(bench_scandal(
                        &vx_fmt,
                        &vx_session,
                        store,
                        &abs_vx,
                        s3_store.as_ref(),
                        &os,
                        &vx_obj,
                        vx_len,
                        threshold,
                        LateMaterializationMode::AlwaysLate,
                        args.iters,
                    ))?,
                ),
            ];

            for (reader, stat) in results {
                if stat.rows != expected_rows {
                    return Err(format!(
                        "row count mismatch store={} sel_pct={sel_pct} reader={reader}: got {}, expected {expected_rows}",
                        store.label(),
                        stat.rows
                    )
                    .into());
                }
                println!(
                    "sel_sweep store={} sel_pct={sel_pct} reader={reader} median_ms={:.3} gets={} bytes={} rows={}",
                    store.label(),
                    stat.median_ms,
                    stat.gets,
                    stat.bytes,
                    stat.rows
                );
            }
        }
    }

    Ok(())
}
