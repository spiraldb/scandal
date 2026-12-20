//! Iceberg positional-deletes benchmark comparing:
//! - `scandal-iceberg`: declarative `scandal-iceberg` layout with positional `DeleteSource`
//!   skipping deleted rows before wide column decode.
//! - `native-post-filter`: `parquet-rs` reading all projected columns across the 8 data files
//!   and filtering out deleted positions post-decode.
//!
//! Generates & caches under `target/bench-data/iceberg_deletes_v1/` an Iceberg Parquet table
//! (`1,048,576` rows across 8 Parquet data files of `131,072` rows each, 12 columns including
//! wide strings) with 4 positional-delete regimes: `0%`, `1%`, `10%`, `50%`.
//!
//! Output (one line per `(store, delete_pct, reader)`):
//! `iceberg_del store={store} delete_pct={pct} reader={reader} median_ms={:.3} gets={gets} bytes={bytes} rows={rows}`

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Instant;

use arrow_array::{BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::filter::filter_record_batch;
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
#[allow(deprecated)]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use rustc_hash::FxHashSet;
use scandal::format::FileFormat;
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest};
use scandal::plan::{IoContext, Plan};
use scandal::{ColumnSelection, FieldOrdinal, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal_bench::ThrottledObjectStore;
use scandal_bench::compat::PartitionStream;
use scandal_iceberg::{
    IcebergDataFile, IcebergDeletes, IcebergManifestEntry, IcebergTable, PosDeleteSource,
};
use scandal_parquet::{ParquetFormat, ParquetSession};
use scandal_tokio::{ObjectStoreDriver, SharedIoPump};
use vortex_session::VortexSession;

const NUM_FILES: usize = 8;
const ROWS_PER_FILE: usize = 131_072; // 8 * 131,072 = 1,048,576
const RG_ROWS: usize = 32_768;
const DELETE_PCTS: &[usize] = &[0, 1, 10, 50];
/// Project `id` (0) + 8 wide string payload columns (4..12).
const PROJ_COLS: [usize; 9] = [0, 4, 5, 6, 7, 8, 9, 10, 11];

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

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

struct CliArgs {
    iters: usize,
    stores: Vec<StoreKind>,
    compare_layouts: bool,
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut iters = 3usize;
        let mut compare_layouts = false;
        let mut stores = vec![StoreKind::Nvme, StoreKind::S3_30ms];
        let mut i = 0;
        while i < raw.len() {
            match raw[i].as_str() {
                "--compare-layouts" => {
                    compare_layouts = true;
                    i += 1;
                }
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
        Ok(Self {
            iters,
            stores,
            compare_layouts,
        })
    }
}

struct Stat {
    median_ms: f64,
    samples_ms: Vec<f64>,
    gets: u64,
    bytes: u64,
    rows: usize,
    id_sum: i128,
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
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Float64, false),
        Field::new("k2", DataType::Int64, false),
    ];
    for c in 0..8 {
        fields.push(Field::new(format!("payload_{c}"), DataType::Utf8, false));
    }
    Arc::new(Schema::new(fields))
}

fn build_file_batch(schema: &Arc<Schema>, file_idx: usize) -> BenchResult<RecordBatch> {
    let base = file_idx * ROWS_PER_FILE;
    let ids = Int64Array::from_iter_values((0..ROWS_PER_FILE).map(|i| (base + i) as i64));
    let k0 = Int32Array::from_iter_values(
        (0..ROWS_PER_FILE).map(|i| i32::try_from(rng_mix((base + i) as u64) % 1000).unwrap_or(0)),
    );
    let k1 = Float64Array::from_iter_values((0..ROWS_PER_FILE).map(|i| ((base + i) as f64) * 0.25));
    let k2 = Int64Array::from_iter_values((0..ROWS_PER_FILE).map(|i| ((base + i) * 3) as i64));

    let mut cols: Vec<arrow_array::ArrayRef> =
        vec![Arc::new(ids), Arc::new(k0), Arc::new(k1), Arc::new(k2)];

    const TENANTS: [&str; 8] = [
        "acme", "globex", "initech", "umbrella", "soylent", "stark", "wayne", "oscorp",
    ];
    for c in 0..8u64 {
        let mut strings = Vec::with_capacity(ROWS_PER_FILE);
        for i in 0..ROWS_PER_FILE {
            let st = rng_mix(((base + i) as u64).wrapping_mul(17) ^ c.wrapping_mul(131));
            let tenant = TENANTS[usize::try_from(st & 7).unwrap_or(0)];
            let shard = (st >> 3) & 63;
            let req = (st >> 9) & 0xFFFF_FFFF;
            strings.push(format!(
                "tenant={tenant} col=payload_{c} shard={shard:02} req={req:08x} event=order_updated_v2"
            ));
        }
        cols.push(Arc::new(StringArray::from(strings)));
    }
    Ok(RecordBatch::try_new(Arc::clone(schema), cols)?)
}

fn ensure_data_files(dir: &Path) -> BenchResult<Vec<PathBuf>> {
    std::fs::create_dir_all(dir)?;
    let schema = table_schema();
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(RG_ROWS))
        .build();

    let mut paths = Vec::with_capacity(NUM_FILES);
    for fidx in 0..NUM_FILES {
        let p = dir.join(format!("data_{fidx:02}.parquet"));
        if !p.exists() {
            eprintln!("Generating {} ({ROWS_PER_FILE} rows)...", p.display());
            let batch = build_file_batch(&schema, fidx)?;
            let tmp = p.with_extension("parquet.tmp");
            let file = File::create(&tmp)?;
            let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props.clone()))?;
            let mut off = 0;
            while off < batch.num_rows() {
                let len = (batch.num_rows() - off).min(RG_ROWS);
                writer.write(&batch.slice(off, len))?;
                off += len;
            }
            writer.close()?;
            std::fs::rename(&tmp, &p)?;
        }
        paths.push(p);
    }
    Ok(paths)
}

/// Deterministic per-file sorted positional delete vector at `pct`%.
/// Models realistic Iceberg retention/tenant/CDC deletes as contiguous row-block deletions
/// (aligned to row groups where `pct >= 25%`, plus contiguous page runs at smaller `pct`).
fn deleted_positions(file_idx: usize, pct: usize) -> Vec<u64> {
    if pct == 0 {
        return Vec::new();
    }
    let delete_count = ROWS_PER_FILE * pct / 100;
    let start = ((file_idx * RG_ROWS) % ROWS_PER_FILE).min(ROWS_PER_FILE - delete_count);
    (start as u64..(start + delete_count) as u64).collect()
}

fn file_spec(store: StoreKind, obj_path: &ObjPath, file_len: u64) -> ObjectSpec {
    match store {
        StoreKind::Nvme => ObjectSpec::new(
            ObjectIdentity::immutable(format!("file://{obj_path}"), "v1"),
            16,
            None,
            Some(file_len),
        ),
        StoreKind::S3_30ms => ObjectSpec::new(
            ObjectIdentity::immutable(format!("s3://bench/{obj_path}"), "v1"),
            128,
            None,
            Some(file_len),
        )
        .with_latency_profile(scandal::kernel::ObjectLatencyProfile::object_store()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn bench_scandal_iceberg(
    pq_session: &VortexSession,
    store: StoreKind,
    abs_paths: &[PathBuf],
    obj_paths: &[ObjPath],
    file_lens: &[u64],
    s3_store: Option<&Arc<ThrottledObjectStore>>,
    obj_store: &Arc<dyn ObjectStore>,
    deletes: &[Vec<u64>],
    iters: usize,
) -> BenchResult<Stat> {
    let format = Arc::new(ParquetFormat::new(pq_session.clone()));
    // Discover table dtype once from file 0.
    let dtype = {
        let limits = match store {
            StoreKind::Nvme => IoLimits::nvme(),
            StoreKind::S3_30ms => IoLimits::object_storage(),
        };
        let sched = Arc::new(IoScheduler::new(limits, None));
        let spec0 = file_spec(store, &obj_paths[0], file_lens[0]);
        let obj0 = sched.register(spec0.clone());
        let drv: Arc<dyn HostIoDriver> = match store {
            StoreKind::Nvme => {
                let d = Arc::new(LocalFileDriver::new());
                d.register_file(obj0, &abs_paths[0])?;
                d
            }
            StoreKind::S3_30ms => {
                let d = Arc::new(ObjectStoreDriver::new(
                    Arc::clone(obj_store),
                    tokio::runtime::Handle::try_current().ok(),
                ));
                d.register_path(obj0, obj_paths[0].clone());
                d
            }
        };
        let pump = SharedIoPump::try_new(Arc::clone(&sched), drv)?;
        let node = {
            let scope = sched.scope();
            let mut io_sess = scope.session();
            let mut node_io = IoContext::new(&scope, &mut io_sess);
            let mut fut = format.open(&spec0, &mut node_io);
            futures::future::poll_fn(|cx| {
                let poll = fut.as_mut().poll(cx);
                if poll.is_pending() {
                    pump.kick();
                }
                poll
            })
            .await?
        };
        let dt = node.dtype().clone();
        pump.shutdown();
        dt
    };

    let proj = ColumnSelection::from_indices(PROJ_COLS.iter().map(|&c| FieldOrdinal(c)).collect());

    let mut times = Vec::with_capacity(iters);
    let mut last_gets = 0u64;
    let mut last_bytes = 0u64;
    let mut last_rows = 0usize;
    let mut last_sum = 0i128;

    for iter in 0..=iters {
        if let Some(t) = s3_store {
            t.reset_metrics();
        }
        let limits = match store {
            StoreKind::Nvme => IoLimits::nvme(),
            StoreKind::S3_30ms => IoLimits::object_storage(),
        };
        let sched = Arc::new(IoScheduler::new(limits, None));
        let (drv, local_ref): (Arc<dyn HostIoDriver>, Option<Arc<LocalFileDriver>>) = match store {
            StoreKind::Nvme => {
                let d = Arc::new(LocalFileDriver::new());
                for i in 0..NUM_FILES {
                    let obj_id = sched.register(file_spec(store, &obj_paths[i], file_lens[i]));
                    d.register_file(obj_id, &abs_paths[i])?;
                }
                (Arc::clone(&d) as Arc<dyn HostIoDriver>, Some(d))
            }
            StoreKind::S3_30ms => {
                let d = Arc::new(ObjectStoreDriver::new(
                    Arc::clone(obj_store),
                    tokio::runtime::Handle::try_current().ok(),
                ));
                for i in 0..NUM_FILES {
                    let obj_id = sched.register(file_spec(store, &obj_paths[i], file_lens[i]));
                    d.register_path(obj_id, obj_paths[i].clone());
                }
                (d, None)
            }
        };
        let pump = SharedIoPump::try_new(Arc::clone(&sched), drv)?;

        let mut files = Vec::with_capacity(NUM_FILES);
        for i in 0..NUM_FILES {
            let mut manifest = IcebergManifestEntry::new(ROWS_PER_FILE as u64);
            if !deletes[i].is_empty() {
                let src = PosDeleteSource::from_positions(
                    deletes[i].clone(),
                    Arc::new(AtomicUsize::new(0)),
                );
                manifest = manifest.with_deletes(IcebergDeletes::Positional(Arc::new(src)));
            }
            files.push(Arc::new(IcebergDataFile::new(
                file_spec(store, &obj_paths[i], file_lens[i]),
                manifest,
                dtype.clone(),
                Arc::clone(&format) as Arc<dyn FileFormat>,
            )));
        }
        let table = Arc::new(IcebergTable::try_new(dtype.clone(), files)?);
        let plan = Arc::new(Plan::Lazy(table));
        let request = ScanRequest::project_columns(&dtype, None, proj.clone())?;

        let t0 = Instant::now();
        let scan = Arc::new(
            Scan::builder_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::Unordered)?
                .with_session(pq_session.clone())
                .start(),
        );
        let mut stream = PartitionStream::try_new(scan, Arc::clone(&pump))?;
        let mut rows = 0usize;
        let mut id_sum = 0i128;
        while let Some(rb) = stream.try_next().await? {
            let ids = rb
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected Int64Array id")?;
            for r in 0..ids.len() {
                id_sum += i128::from(ids.value(r));
            }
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
            last_sum = id_sum;
        }
    }

    Ok(Stat {
        median_ms: median_f64(&mut times.clone()),
        samples_ms: times,
        gets: last_gets,
        bytes: last_bytes,
        rows: last_rows,
        id_sum: last_sum,
    })
}

#[allow(deprecated)]
#[allow(clippy::too_many_arguments)]
async fn bench_native_post_filter(
    obj_paths: &[ObjPath],
    file_lens: &[u64],
    s3_store: Option<&Arc<ThrottledObjectStore>>,
    obj_store: &Arc<dyn ObjectStore>,
    deletes: &[Vec<u64>],
    iters: usize,
) -> BenchResult<Stat> {
    let delete_sets: Vec<FxHashSet<u64>> = deletes
        .iter()
        .map(|d| d.iter().copied().collect())
        .collect();
    let mut metas = Vec::with_capacity(NUM_FILES);
    for i in 0..NUM_FILES {
        let reader = ParquetObjectReader::new(Arc::clone(obj_store), obj_paths[i].clone())
            .with_file_size(file_lens[i]);
        let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let b = ParquetRecordBatchStreamBuilder::new_with_options(reader, opts).await?;
        metas.push(Arc::clone(b.metadata()));
    }

    let mut times = Vec::with_capacity(iters);
    let mut last_gets = 0u64;
    let mut last_bytes = 0u64;
    let mut last_rows = 0usize;
    let mut last_sum = 0i128;

    for iter in 0..=iters {
        if let Some(t) = s3_store {
            t.reset_metrics();
        }
        let t0 = Instant::now();
        let mut rows = 0usize;
        let mut id_sum = 0i128;
        for i in 0..NUM_FILES {
            let reader = ParquetObjectReader::new(Arc::clone(obj_store), obj_paths[i].clone())
                .with_file_size(file_lens[i]);
            let am = ArrowReaderMetadata::try_new(
                Arc::clone(&metas[i]),
                ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional),
            )?;
            let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, am);
            let proj = ProjectionMask::roots(builder.parquet_schema(), PROJ_COLS);
            let mut stream = builder.with_projection(proj).build()?;
            let mut pos = 0u64;
            let del_set = &delete_sets[i];
            while let Some(rb) = stream.try_next().await? {
                let n = rb.num_rows();
                let filtered = if del_set.is_empty() {
                    rb
                } else {
                    let mask = BooleanArray::from_iter(
                        (0..n).map(|r| Some(!del_set.contains(&(pos + r as u64)))),
                    );
                    filter_record_batch(&rb, &mask)?
                };
                pos += n as u64;
                let ids = filtered
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected Int64Array id")?;
                for r in 0..ids.len() {
                    id_sum += i128::from(ids.value(r));
                }
                rows += filtered.num_rows();
            }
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
            last_sum = id_sum;
        }
    }

    Ok(Stat {
        median_ms: median_f64(&mut times.clone()),
        samples_ms: times,
        gets: last_gets,
        bytes: last_bytes,
        rows: last_rows,
        id_sum: last_sum,
    })
}

fn main() -> BenchResult {
    let args = CliArgs::parse()?;
    let cache_dir = PathBuf::from("target/bench-data/iceberg_deletes_v2");
    let data_paths = ensure_data_files(&cache_dir)?;
    let abs_paths: Vec<PathBuf> = data_paths
        .iter()
        .map(std::fs::canonicalize)
        .collect::<Result<_, _>>()?;
    let file_lens: Vec<u64> = abs_paths
        .iter()
        .map(|p| std::fs::metadata(p).map(|m| m.len()))
        .collect::<Result<_, _>>()?;
    let obj_paths: Vec<ObjPath> = abs_paths
        .iter()
        .map(ObjPath::from_filesystem_path)
        .collect::<Result<_, _>>()?;

    let pq_session = ParquetSession::new();
    let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    for &store in &args.stores {
        let s3_store = match store {
            StoreKind::Nvme => None,
            StoreKind::S3_30ms => Some(Arc::new(ThrottledObjectStore::s3(Arc::clone(&local)))),
        };
        let os: Arc<dyn ObjectStore> = match &s3_store {
            Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
            None => Arc::clone(&local),
        };

        let cases = if args.compare_layouts {
            vec![(50, "contiguous"), (50, "alternating")]
        } else {
            DELETE_PCTS.iter().map(|&pct| (pct, "contiguous")).collect()
        };
        for (pct, layout) in cases {
            let deletes: Vec<Vec<u64>> = (0..NUM_FILES)
                .map(|f| {
                    if layout == "alternating" {
                        (0..ROWS_PER_FILE as u64).step_by(2).collect()
                    } else {
                        deleted_positions(f, pct)
                    }
                })
                .collect();
            let native = rt.block_on(bench_native_post_filter(
                &obj_paths,
                &file_lens,
                s3_store.as_ref(),
                &os,
                &deletes,
                args.iters,
            ))?;
            let scandal = rt.block_on(bench_scandal_iceberg(
                &pq_session,
                store,
                &abs_paths,
                &obj_paths,
                &file_lens,
                s3_store.as_ref(),
                &os,
                &deletes,
                args.iters,
            ))?;

            if scandal.rows != native.rows || scandal.id_sum != native.id_sum {
                return Err(format!(
                    "parity mismatch store={} delete_pct={pct}: scandal=({}, {}), native=({}, {})",
                    store.label(),
                    scandal.rows,
                    scandal.id_sum,
                    native.rows,
                    native.id_sum
                )
                .into());
            }

            for (reader, stat) in [("scandal-iceberg", scandal), ("native-post-filter", native)] {
                if args.compare_layouts {
                    println!("samples_ms={:?}", stat.samples_ms);
                }
                println!(
                    "iceberg_del store={} delete_pct={pct} reader={reader} median_ms={:.3} gets={} bytes={} rows={} layout={layout} id_sum={}",
                    store.label(),
                    stat.median_ms,
                    stat.gets,
                    stat.bytes,
                    stat.rows,
                    stat.id_sum
                );
            }
        }
    }

    Ok(())
}
