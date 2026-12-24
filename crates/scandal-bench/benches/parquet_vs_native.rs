//! Head-to-head benchmark: `scandal-parquet` vs `parquet-rs` across NVMe (`1..16` threads)
//! and `ThrottledObjectStore` (`s3_30ms`: 30ms TTFB, 100 MiB/s), including:
//! - Selective `l_shipdate + l_discount` float pruning (`FloatOrder::Ieee754` without `NanCount`),
//! - ClickBench `LIKE '%vortex%'` (`Plan::Dict` + `memchr::memmem::Finder` + skipped string decode),
//! - Tier-1.5 `clickbench_10m` (`10,000,000` rows) 1..16T NVMe scaling with `IoIntent::Hint(ReadHint::Prefetch)`.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::{BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use futures::future::{Either, poll_fn, select};
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{ArrowPredicateFn, ArrowReaderOptions, RowFilter};
#[allow(deprecated)]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::format::{FileFormat, ScanHints};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    AggRequest, AggregateFnVTableExt, CompareOperator, FloatOrder, NumericalAggregateOpts,
    ScalarCompareMode, and, col, compare_with_mode, gt_eq, like, lit,
};
use scandal::{
    ByteRead, CoalesceConfig, ColumnSelection, FieldOrdinal, IoContext, IoIntent, IoLimits,
    IoRequest, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalReadResult, Plan, ReadHint, RowSet,
};
use scandal_bench::open::expand_request;
use scandal_bench::{DatasetGen, DatasetKind, RunMetrics, ThrottledObjectStore};
use scandal_parquet::{ParquetFormat, ParquetSession};
use vortex::VortexSessionDefault;
use vortex::scalar::Scalar;
use vortex_array::VortexSessionExecute;
use vortex_array::buffer::BufferHandle;
use vortex_arrow::{ArrowExportOptions, CompactBuffers, ExecuteArrowExt};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const NVME_THREADS: [usize; 5] = [1, 2, 4, 8, 16];

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct ThreadUnparker(Thread);

impl Wake for ThreadUnparker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum FilterKind {
    None,
    /// `l_shipdate >= 10400 AND l_discount < 0.03` (`FloatOrder::Ieee754` without `NanCount`).
    LineitemShipDiscount,
    /// `SearchPhrase LIKE '%vortex%' AND URL LIKE '%vortex%'` (`Plan::Dict` + `Finder` + skipped decode).
    ClickbenchLikeVortex,
    /// 0-I/O footer aggregate: `SELECT COUNT(*), MIN(l_shipdate), MAX(l_shipdate) FROM lineitem`.
    LineitemAgg,
}

#[derive(Clone)]
struct QuerySpec {
    kind: DatasetKind,
    label: &'static str,
    project_cols: Vec<usize>,
    filter_kind: FilterKind,
}

struct PreparedCase {
    spec: QuerySpec,
    abs_pq: PathBuf,
    pq_size: u64,
    pq_obj_path: ObjPath,
    expected_rows: usize,
}

fn main() -> BenchResult {
    let only_cb10m_like = std::env::args().any(|a| a == "--cb10m-like");
    let only_statpopgen = std::env::args().any(|a| a == "--statpopgen");
    let only_lineitem_agg = std::env::args().any(|a| a == "--lineitem-agg");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    // Pre-warm Tokio's blocking pool once at startup (matching `standalone_vs_native.rs`).
    rt.block_on(async {
        let mut warm = Vec::with_capacity(20);
        for _ in 0..20 {
            warm.push(tokio::task::spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(1));
            }));
        }
        for w in warm {
            let _ = w.await;
        }
    });

    let cache_dir = PathBuf::from("target/bench-data");
    let gen_session = VortexSession::default().with_tokio();
    let pq_session = ParquetSession::new();

    if only_cb10m_like {
        let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let cb10m_path = ensure_clickbench_10m(&cache_dir)?;
        let abs_10m = std::fs::canonicalize(&cb10m_path)?;
        let sz_10m = std::fs::metadata(&abs_10m)?.len();
        let obj_10m = ObjPath::from_filesystem_path(&abs_10m)
            .map_err(|e| format!("cb10m obj path: {e:?}"))?;
        let spec_10m_like = QuerySpec {
            kind: DatasetKind::Clickbench1M,
            label: "cb10m_like",
            project_cols: vec![0, 3],
            filter_kind: FilterKind::ClickbenchLikeVortex,
        };
        let pq_10m_rows = rt.block_on(bench_parquet_rs(
            &spec_10m_like,
            "nvme",
            Arc::clone(&local),
            None,
            &obj_10m,
        ))?;
        println!(
            "{:<15} | {:>7} | {:>9} | {:>12} | {:>8} | {:>7} | {:>7} | {:>9}",
            "query", "threads", "wall_ms", "rows/s", "speedup", "cpu%", "io_w%", "front_w%"
        );
        let mut base_ms = 0.0_f64;
        for &threads in &[1usize, 2, 4, 8, 12, 16] {
            let m = rt.block_on(measure_scandal_nvme_scaling(
                &pq_session,
                &spec_10m_like,
                Arc::clone(&local),
                &obj_10m,
                &abs_10m,
                sz_10m,
                threads,
            ))?;
            assert_eq!(
                usize::try_from(m.rows).unwrap_or(0),
                pq_10m_rows,
                "10M row count mismatch at {}T on cb10m_like",
                threads
            );
            if threads == 1 {
                base_ms = m.wall_ms;
            }
            let speedup = if m.wall_ms > 0.0 {
                base_ms / m.wall_ms
            } else {
                1.0
            };
            println!(
                "{:<15} | {:>7} | {:>9.2} | {:>12.0} | {:>7.2}x | {:>6.1}% | {:>6.1}% | {:>8.1}%",
                spec_10m_like.label,
                threads,
                m.wall_ms,
                m.rows_per_sec,
                speedup,
                m.cpu_util_pct,
                m.io_wait_pct,
                m.frontier_wait_pct
            );
        }
        return Ok(());
    }

    // Ensure `statpopgen_5k` is regenerated if any stale tiny file exists (< 50 KiB).
    let statpopgen_pq = cache_dir.join("statpopgen_5k.parquet");
    if let Ok(meta) = std::fs::metadata(&statpopgen_pq)
        && meta.len() < 50 * 1024
    {
        let _ = std::fs::remove_file(&statpopgen_pq);
        let _ = std::fs::remove_file(cache_dir.join("statpopgen_5k.vortex"));
    }

    let mut specs = vec![
        QuerySpec {
            kind: DatasetKind::LineitemSf01,
            label: "lineitem_sf01",
            project_cols: vec![0, 1, 2],
            filter_kind: FilterKind::None,
        },
        QuerySpec {
            kind: DatasetKind::LineitemSf01,
            label: "lineitem_flt",
            project_cols: vec![0, 1, 2],
            filter_kind: FilterKind::LineitemShipDiscount,
        },
        QuerySpec {
            kind: DatasetKind::LineitemSf01,
            label: "lineitem_agg",
            project_cols: Vec::new(),
            filter_kind: FilterKind::LineitemAgg,
        },
        QuerySpec {
            kind: DatasetKind::Clickbench1M,
            label: "clickbench_1m",
            project_cols: vec![0, 3],
            filter_kind: FilterKind::None,
        },
        QuerySpec {
            kind: DatasetKind::Clickbench1M,
            label: "clickbench_like",
            project_cols: vec![0, 3],
            filter_kind: FilterKind::ClickbenchLikeVortex,
        },
        QuerySpec {
            kind: DatasetKind::Statpopgen5K,
            label: "statpopgen_5k",
            project_cols: vec![0],
            filter_kind: FilterKind::None,
        },
        QuerySpec {
            kind: DatasetKind::Wide1K,
            label: "wide_1k",
            project_cols: vec![0, 100, 200, 500, 999],
            filter_kind: FilterKind::None,
        },
    ];
    if only_statpopgen || only_lineitem_agg {
        specs.retain(|s| {
            (only_statpopgen && s.label == "statpopgen_5k")
                || (only_lineitem_agg && s.label == "lineitem_agg")
        });
    }

    println!("=== 1. Head-to-Head (`parquet-rs` vs `scandal-parquet`, NVMe 16T & S3 30ms) ===");
    println!(
        "{:<15} | {:<15} | {:<8} | {:>9} | {:>12} | {:>5} | {:>10} | {:>6} | {:>6} | {:>6}",
        "query", "engine", "store", "wall_ms", "rows/s", "gets", "bytes", "max_if", "cpu%", "io_w%"
    );
    println!("{}", "-".repeat(114));

    let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    let mut prepared = Vec::with_capacity(specs.len());

    for spec in specs {
        let paths = DatasetGen::ensure(&cache_dir, spec.kind, &gen_session)?;
        let abs_pq = std::fs::canonicalize(&paths.parquet)?;
        let pq_size = std::fs::metadata(&abs_pq)?.len();
        let pq_obj_path =
            ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("pq obj path: {e:?}"))?;

        let pq_nvme_rows = rt.block_on(bench_parquet_rs(
            &spec,
            "nvme",
            Arc::clone(&local),
            None,
            &pq_obj_path,
        ))?;

        let sc_nvme_rows = rt.block_on(bench_scandal_parquet(
            &pq_session,
            &spec,
            "nvme",
            Arc::clone(&local),
            None,
            &pq_obj_path,
            Some(&abs_pq),
            pq_size,
            16,
            32,
        ))?;
        assert_eq!(
            sc_nvme_rows, pq_nvme_rows,
            "scandal-parquet NVMe row count mismatch on {}",
            spec.label
        );

        let throttled_pq = Arc::new(ThrottledObjectStore::s3(Arc::clone(&local)));
        let pq_s3_rows = rt.block_on(bench_parquet_rs(
            &spec,
            "s3_30ms",
            Arc::clone(&throttled_pq) as Arc<dyn ObjectStore>,
            Some(&throttled_pq),
            &pq_obj_path,
        ))?;
        assert_eq!(
            pq_nvme_rows, pq_s3_rows,
            "parquet-rs NVMe vs S3 row count mismatch"
        );

        let throttled_sc = Arc::new(ThrottledObjectStore::s3(Arc::clone(&local)));
        let sc_s3_rows = rt.block_on(bench_scandal_parquet(
            &pq_session,
            &spec,
            "s3_30ms",
            Arc::clone(&throttled_sc) as Arc<dyn ObjectStore>,
            Some(&throttled_sc),
            &pq_obj_path,
            None,
            pq_size,
            8,
            64,
        ))?;
        assert_eq!(
            sc_s3_rows, pq_nvme_rows,
            "scandal-parquet S3 row count mismatch on {}",
            spec.label
        );

        prepared.push(PreparedCase {
            spec,
            abs_pq,
            pq_size,
            pq_obj_path,
            expected_rows: pq_nvme_rows,
        });
    }

    println!();
    println!(
        "=== 2. `scandal-parquet` NVMe Thread Scaling (`1 / 2 / 4 / 8 / 16` Workers, M5 Max) ==="
    );
    println!(
        "{:<15} | {:>7} | {:>9} | {:>12} | {:>8} | {:>7} | {:>7} | {:>9}",
        "query", "threads", "wall_ms", "rows/s", "speedup", "cpu%", "io_w%", "front_w%"
    );
    println!("{}", "-".repeat(96));

    for case in &prepared {
        if case.spec.filter_kind == FilterKind::LineitemAgg {
            continue;
        }
        let mut base_ms = 0.0_f64;
        for &threads in &NVME_THREADS {
            let m = rt.block_on(measure_scandal_nvme_scaling(
                &pq_session,
                &case.spec,
                Arc::clone(&local),
                &case.pq_obj_path,
                &case.abs_pq,
                case.pq_size,
                threads,
            ))?;
            assert_eq!(
                usize::try_from(m.rows).unwrap_or(0),
                case.expected_rows,
                "row count mismatch at {}T on {}",
                threads,
                case.spec.label
            );
            if threads == 1 {
                base_ms = m.wall_ms;
            }
            let speedup = if m.wall_ms > 0.0 {
                base_ms / m.wall_ms
            } else {
                1.0
            };
            println!(
                "{:<15} | {:>7} | {:>9.2} | {:>12.0} | {:>7.2}x | {:>6.1}% | {:>6.1}% | {:>8.1}%",
                case.spec.label,
                threads,
                m.wall_ms,
                m.rows_per_sec,
                speedup,
                m.cpu_util_pct,
                m.io_wait_pct,
                m.frontier_wait_pct
            );
        }
    }

    if only_statpopgen || only_lineitem_agg {
        return Ok(());
    }

    // Section 3: Tier-1.5 10M-row ClickBench scaling check (`10,000,000` rows, 10 RowGroups x 1M rows)!
    println!();
    println!(
        "=== 3. Tier-1.5 `clickbench_10m` (`10,000,000` rows, 10 RGs) NVMe Scaling vs `parquet-rs` ==="
    );
    let cb10m_path = ensure_clickbench_10m(&cache_dir)?;
    let abs_10m = std::fs::canonicalize(&cb10m_path)?;
    let sz_10m = std::fs::metadata(&abs_10m)?.len();
    let obj_10m =
        ObjPath::from_filesystem_path(&abs_10m).map_err(|e| format!("cb10m obj path: {e:?}"))?;

    let spec_10m_proj = QuerySpec {
        kind: DatasetKind::Clickbench1M,
        label: "cb10m_proj",
        project_cols: vec![0, 3],
        filter_kind: FilterKind::None,
    };
    let spec_10m_like = QuerySpec {
        kind: DatasetKind::Clickbench1M,
        label: "cb10m_like",
        project_cols: vec![0, 3],
        filter_kind: FilterKind::ClickbenchLikeVortex,
    };

    for spec_10m in [&spec_10m_proj, &spec_10m_like] {
        let pq_10m_rows = rt.block_on(bench_parquet_rs(
            spec_10m,
            "nvme",
            Arc::clone(&local),
            None,
            &obj_10m,
        ))?;
        println!(
            "{:<15} | {:>7} | {:>9} | {:>12} | {:>8} | {:>7} | {:>7} | {:>9}",
            "query", "threads", "wall_ms", "rows/s", "speedup", "cpu%", "io_w%", "front_w%"
        );
        let mut base_ms = 0.0_f64;
        for &threads in &NVME_THREADS {
            let m = rt.block_on(measure_scandal_nvme_scaling(
                &pq_session,
                spec_10m,
                Arc::clone(&local),
                &obj_10m,
                &abs_10m,
                sz_10m,
                threads,
            ))?;
            assert_eq!(
                usize::try_from(m.rows).unwrap_or(0),
                pq_10m_rows,
                "10M row count mismatch at {}T on {}",
                threads,
                spec_10m.label
            );
            if threads == 1 {
                base_ms = m.wall_ms;
            }
            let speedup = if m.wall_ms > 0.0 {
                base_ms / m.wall_ms
            } else {
                1.0
            };
            println!(
                "{:<15} | {:>7} | {:>9.2} | {:>12.0} | {:>7.2}x | {:>6.1}% | {:>6.1}% | {:>8.1}%",
                spec_10m.label,
                threads,
                m.wall_ms,
                m.rows_per_sec,
                speedup,
                m.cpu_util_pct,
                m.io_wait_pct,
                m.frontier_wait_pct
            );
        }
    }

    Ok(())
}

/// Deterministically generates and caches `target/bench-data/clickbench_10m.parquet`
/// (`10,000,000` rows across 10 RowGroups of `1,000,000` rows, Zstd-3 + PageIndex).
fn ensure_clickbench_10m(cache_dir: &Path) -> BenchResult<PathBuf> {
    std::fs::create_dir_all(cache_dir)?;
    let path = cache_dir.join("clickbench_10m.parquet");
    if let Ok(meta) = std::fs::metadata(&path)
        && meta.len() > 20 * 1024 * 1024
    {
        return Ok(path);
    }

    let rows: usize = 1_000_000;
    let schema = Arc::new(Schema::new(vec![
        Field::new("EventTime", DataType::Int64, false),
        Field::new("WatchID", DataType::Int64, false),
        Field::new("UserID", DataType::Int64, false),
        Field::new("URL", DataType::Utf8, false),
        Field::new("SearchPhrase", DataType::Utf8, false),
    ]));
    let url_pool: Vec<String> = (0..10_000)
        .map(|k| match k % 4 {
            0 => format!("https://example.com/news/tech/{k}"),
            1 => format!("https://example.com/shop/cart/{k}"),
            2 => format!("https://example.com/search?q=vortex&p={k}"),
            _ => format!("https://example.com/home/{k}"),
        })
        .collect();
    let url = Arc::new(StringArray::from_iter_values(
        (0..rows).map(|i| url_pool[i % url_pool.len()].as_str()),
    ));
    let phrase = Arc::new(StringArray::from_iter_values((0..rows).map(|i| {
        match i % 5 {
            0 => "google",
            1 => "vortex columnar",
            2 => "rust parquet",
            _ => "",
        }
    })));
    let user_id = Arc::new(Int64Array::from_iter_values(
        (0..1_000_000_i64).map(|i| i % 100_000),
    ));

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_dictionary_page_size_limit(64 * 1024)
        .set_max_row_group_row_count(Some(rows))
        .set_statistics_enabled(EnabledStatistics::Page)
        .build();
    let file = File::create(&path)?;
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))?;
    for rg in 0..10_i64 {
        let base = rg * 1_000_000;
        let event_time =
            Int64Array::from_iter_values((0..1_000_000_i64).map(|i| 1_372_636_800 + base + i));
        let watch_id = Int64Array::from_iter_values(
            (0..1_000_000_i64).map(|i| (base + i).wrapping_mul(6364136223846793005)),
        );
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(event_time),
                Arc::new(watch_id),
                Arc::clone(&user_id) as Arc<dyn arrow_array::Array>,
                Arc::clone(&url) as Arc<dyn arrow_array::Array>,
                Arc::clone(&phrase) as Arc<dyn arrow_array::Array>,
            ],
        )?;
        writer.write(&batch)?;
        writer.flush()?;
    }
    writer.close()?;
    Ok(path)
}

async fn bench_parquet_rs(
    spec: &QuerySpec,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
) -> BenchResult<usize> {
    let mut samples = Vec::with_capacity(3);
    let mut rows = 0usize;
    for iter in 0..4 {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let t0 = Instant::now();
        #[allow(deprecated)]
        let reader = ParquetObjectReader::new(Arc::clone(&store), path.clone());
        let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_options(reader, opts).await?;
        let parquet_schema = builder.parquet_schema().clone();
        match spec.filter_kind {
            FilterKind::None => {}
            FilterKind::LineitemShipDiscount => {
                let pred_1 = ArrowPredicateFn::new(
                    ProjectionMask::roots(&parquet_schema, [0]),
                    |batch: RecordBatch| {
                        let col = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .ok_or_else(|| {
                                arrow_schema::ArrowError::CastError(
                                    "expected Int32 l_shipdate".into(),
                                )
                            })?;
                        Ok(BooleanArray::from_iter(
                            col.iter().map(|v| v.map(|x| x >= 10_400)),
                        ))
                    },
                );
                let pred_2 = ArrowPredicateFn::new(
                    ProjectionMask::roots(&parquet_schema, [1]),
                    |batch: RecordBatch| {
                        let col = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .ok_or_else(|| {
                                arrow_schema::ArrowError::CastError(
                                    "expected Float64 l_discount".into(),
                                )
                            })?;
                        Ok(BooleanArray::from_iter(
                            col.iter().map(|v| v.map(|x| x < 0.03)),
                        ))
                    },
                );
                builder = builder
                    .with_row_filter(RowFilter::new(vec![Box::new(pred_1), Box::new(pred_2)]));
            }
            FilterKind::ClickbenchLikeVortex => {
                // Steelmanned `parquet-rs` `RowFilter` using pre-compiled `memchr::memmem::Finder`!
                let finder_phrase = memchr::memmem::Finder::new(b"vortex").into_owned();
                let pred_phrase = ArrowPredicateFn::new(
                    ProjectionMask::roots(&parquet_schema, [4]),
                    move |batch: RecordBatch| {
                        let col = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or_else(|| {
                                arrow_schema::ArrowError::CastError(
                                    "expected Utf8 SearchPhrase".into(),
                                )
                            })?;
                        Ok(BooleanArray::from_iter(col.iter().map(|v| {
                            v.map(|s| finder_phrase.find(s.as_bytes()).is_some())
                        })))
                    },
                );
                let finder_url = memchr::memmem::Finder::new(b"vortex").into_owned();
                let pred_url = ArrowPredicateFn::new(
                    ProjectionMask::roots(&parquet_schema, [3]),
                    move |batch: RecordBatch| {
                        let col = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .ok_or_else(|| {
                                arrow_schema::ArrowError::CastError("expected Utf8 URL".into())
                            })?;
                        Ok(BooleanArray::from_iter(col.iter().map(|v| {
                            v.map(|s| finder_url.find(s.as_bytes()).is_some())
                        })))
                    },
                );
                builder = builder.with_row_filter(RowFilter::new(vec![
                    Box::new(pred_phrase),
                    Box::new(pred_url),
                ]));
            }
            FilterKind::LineitemAgg => {}
        }
        let is_agg = spec.filter_kind == FilterKind::LineitemAgg;
        let proj = if is_agg {
            ProjectionMask::roots(&parquet_schema, [0])
        } else {
            ProjectionMask::roots(&parquet_schema, spec.project_cols.iter().copied())
        };
        let stream = builder.with_projection(proj).build()?;
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        if is_agg {
            let mut count = 0usize;
            let mut min_v: Option<i32> = None;
            let mut max_v: Option<i32> = None;
            for b in &batches {
                count += b.num_rows();
                let col = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or("expected Int32Array for l_shipdate")?;
                if let Some(lo) = col.values().iter().copied().min() {
                    min_v = Some(min_v.map_or(lo, |cur| cur.min(lo)));
                }
                if let Some(hi) = col.values().iter().copied().max() {
                    max_v = Some(max_v.map_or(hi, |cur| cur.max(hi)));
                }
            }
            if count != 600_000 || min_v != Some(8_000) || max_v != Some(10_505) {
                return Err(format!(
                    "parquet-rs lineitem_agg mismatch: count={count}, min={min_v:?}, max={max_v:?}"
                )
                .into());
            }
            rows = count;
        } else {
            rows = batches.iter().map(RecordBatch::num_rows).sum();
        }
        let elapsed = t0.elapsed();
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((elapsed, tm));
        }
    }
    samples.sort_unstable_by_key(|(d, _)| *d);
    let (med_elapsed, med_tm) = samples[1];
    print_h2h_row(
        spec.label,
        "parquet-rs",
        store_name,
        rows,
        med_elapsed,
        med_tm,
        None,
    );
    Ok(rows)
}

fn build_pre_open_request(
    spec: &QuerySpec,
    proj_mask: &ColumnSelection,
) -> BenchResult<Option<ScanRequest>> {
    match spec.filter_kind {
        FilterKind::None => Ok(None),
        FilterKind::LineitemAgg => {
            use vortex_array::aggregate_fn::fns::{max::Max, min::Min};
            let lineitem_dt = DatasetGen::lineitem_dtype();
            let mut aggs = vec![AggRequest::row_count()];
            if let Ok(r) = AggRequest::top_field(
                &lineitem_dt,
                FieldOrdinal(0),
                Min.bind(NumericalAggregateOpts::default()),
            ) {
                aggs.push(r);
            }
            if let Ok(r) = AggRequest::top_field(
                &lineitem_dt,
                FieldOrdinal(0),
                Max.bind(NumericalAggregateOpts::default()),
            ) {
                aggs.push(r);
            }
            Ok(Some(ScanRequest::new(
                None,
                scandal::plan::Emit::scalar_aggregate(aggs),
            )))
        }
        FilterKind::LineitemShipDiscount => {
            let dt = DatasetGen::lineitem_dtype();
            let flt = and(
                gt_eq(col("l_shipdate"), lit(10_400_i32)),
                compare_with_mode(
                    CompareOperator::Lt,
                    ScalarCompareMode::new(FloatOrder::Ieee754),
                    col("l_discount"),
                    lit(0.03_f64),
                ),
            )
            .bind(&dt)?;
            Ok(Some(ScanRequest::project_columns(
                &dt,
                Some(flt),
                proj_mask.clone(),
            )?))
        }
        FilterKind::ClickbenchLikeVortex => {
            let dt = DatasetGen::clickbench_dtype();
            let flt = and(
                like(col("SearchPhrase"), lit("%vortex%")),
                like(col("URL"), lit("%vortex%")),
            )
            .bind(&dt)?;
            Ok(Some(ScanRequest::project_columns(
                &dt,
                Some(flt),
                proj_mask.clone(),
            )?))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn bench_scandal_parquet(
    session: &VortexSession,
    spec: &QuerySpec,
    store_name: &str,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    location: &ObjPath,
    local_path: Option<&Path>,
    file_len: u64,
    num_workers: usize,
    io_concurrency: usize,
) -> BenchResult<usize> {
    let total_iters = if throttled.is_some() { 4 } else { 5 };
    let warmup_iters = if throttled.is_some() { 1 } else { 2 };
    let mut samples = Vec::with_capacity(3);
    let mut out_rows = 0usize;
    for iter in 0..total_iters {
        if let Some(t) = throttled {
            t.reset_metrics();
        }
        let metrics = run_single_scandal_parquet(
            session,
            spec,
            Arc::clone(&store),
            location,
            local_path,
            file_len,
            num_workers,
            io_concurrency,
        )
        .await?;
        out_rows = usize::try_from(metrics.rows).unwrap_or(0);
        let tm = throttled.map(|t| t.metrics());
        if iter >= warmup_iters {
            samples.push((metrics, tm));
        }
    }
    samples.sort_by(|a, b| a.0.wall_ms.total_cmp(&b.0.wall_ms));
    let (med, med_tm) = samples[1];
    print_h2h_row(
        spec.label,
        "scandal-pq",
        store_name,
        out_rows,
        Duration::from_secs_f64(med.wall_ms / 1000.0),
        med_tm,
        Some(&med),
    );
    Ok(out_rows)
}

async fn measure_scandal_nvme_scaling(
    session: &VortexSession,
    spec: &QuerySpec,
    store: Arc<dyn ObjectStore>,
    location: &ObjPath,
    local_path: &Path,
    file_len: u64,
    num_workers: usize,
) -> BenchResult<RunMetrics> {
    let mut samples = Vec::with_capacity(3);
    for iter in 0..4 {
        let m = run_single_scandal_parquet(
            session,
            spec,
            Arc::clone(&store),
            location,
            Some(local_path),
            file_len,
            num_workers,
            32,
        )
        .await?;
        if iter > 0 {
            samples.push(m);
        }
    }
    samples.sort_by(|a, b| a.wall_ms.total_cmp(&b.wall_ms));
    Ok(samples[1])
}

#[allow(clippy::too_many_arguments)]
async fn run_single_scandal_parquet(
    session: &VortexSession,
    spec: &QuerySpec,
    store: Arc<dyn ObjectStore>,
    location: &ObjPath,
    local_path: Option<&Path>,
    file_len: u64,
    num_workers: usize,
    io_concurrency: usize,
) -> BenchResult<RunMetrics> {
    let t0 = Instant::now();
    let is_local = local_path.is_some();
    let limits = if is_local {
        let mut l = IoLimits::nvme();
        l.concurrency = 4_096;
        l
    } else {
        IoLimits::object_storage()
    };
    let coalesce = if is_local {
        None
    } else {
        Some(CoalesceConfig::object_storage())
    };

    let scheduler = Arc::new(IoScheduler::new(limits, None));
    let obj_spec = ObjectSpec::new(
        ObjectIdentity::unique(location.as_ref()),
        if is_local {
            4_096
        } else {
            io_concurrency.max(1)
        },
        coalesce,
        Some(file_len),
    );

    let proj_mask = ColumnSelection::from_indices(
        spec.project_cols
            .iter()
            .copied()
            .map(FieldOrdinal)
            .collect(),
    );
    let pre_request = build_pre_open_request(spec, &proj_mask)?;

    #[cfg(unix)]
    let local_fd: Option<(Arc<File>, u64)> = match local_path {
        Some(p) => Some((Arc::new(File::open(p)?), file_len)),
        None => None,
    };
    #[cfg(not(unix))]
    let local_fd: Option<(Arc<File>, u64)> = None;

    // Step 1: Open & prune metadata + Bloom + page indexes through `IoScheduler` inside timed window!
    let is_agg = spec.filter_kind == FilterKind::LineitemAgg;
    let open_scope = scheduler.scope();
    let mut open_sess = open_scope.session();
    let (request, plan) = {
        let mut node_io = IoContext::new(&open_scope, &mut open_sess);
        let morsel_target = if is_agg {
            None
        } else if is_local && file_len < (2 << 20) {
            Some(20_000)
        } else {
            Some(65_536)
        };
        let format = ParquetFormat::new(session.clone());
        let hints = ScanHints {
            target_morsel_rows: morsel_target,
            ..ScanHints::default()
        };
        let open_fut = async {
            let node = format.open(&obj_spec, &mut node_io).await?.into_node();
            expand_request(
                node.as_ref(),
                session,
                pre_request,
                proj_mask,
                hints,
                &mut node_io,
            )
            .await
        };
        drive_open_future(
            open_fut,
            &scheduler,
            &store,
            location,
            #[cfg(unix)]
            local_fd.as_ref(),
            io_concurrency,
        )
        .await?
    };

    if is_agg {
        let scan = Arc::new(
            Scan::builder_with_scheduler(
                plan,
                request,
                Arc::clone(&scheduler),
                ScanOrder::Unordered,
            )?
            .with_session(session.clone())
            .start(),
        );
        let mut w = scan.worker();
        loop {
            match w.step()? {
                ScanWorkerProgress::Compute(work) => {
                    w.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(_) | ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    return Err("expected 0 leaf I/O on 0-I/O lineitem_agg!".into());
                }
                ScanWorkerProgress::Done => break,
            }
        }
        let scalars = w.finish_aggregates()?;
        if scalars.first() != Some(&Scalar::from(600_000_u64))
            || scalars.get(1)
                != Some(&Scalar::primitive(
                    8_000_i32,
                    vortex_array::dtype::Nullability::Nullable,
                ))
            || scalars.get(2)
                != Some(&Scalar::primitive(
                    10_505_i32,
                    vortex_array::dtype::Nullability::Nullable,
                ))
        {
            return Err(format!("scandal-parquet lineitem_agg mismatch: {scalars:?}").into());
        }
        let elapsed = t0.elapsed();
        let wall_ms = elapsed.as_secs_f64() * 1000.0;
        return Ok(RunMetrics {
            wall_ms,
            rows: 600_000,
            rows_per_sec: 600_000.0 / elapsed.as_secs_f64().max(1e-9),
            cpu_util_pct: 100.0,
            io_wait_pct: 0.0,
            frontier_wait_pct: 0.0,
            budget_wait_pct: 0.0,
        });
    }

    let morsel_cap = count_plan_morsels(&plan).max(1);
    let effective_nvme_workers = if is_local && morsel_cap == 1 {
        1
    } else {
        num_workers
    };
    let workers_n = effective_nvme_workers.max(1).min(morsel_cap);

    // Stage `IoIntent::Hint(ReadHint::Announce)` on S3 (for 1-2 GET cross-morsel coalescing) OR `IoIntent::Hint(ReadHint::Prefetch)`
    // on NVMe (so `pread` fills `DemandEntryState::Held` ahead of workers -> ~0% `io_wait_pct`!).
    let retain_scope = scheduler.scope();
    let mut retain_sess = retain_scope.session();
    if !is_local {
        let mut reqs = Vec::new();
        collect_announce_reads(&plan, &request.input_masks().total_cols, &mut reqs)?;
        if !reqs.is_empty() {
            for r in reqs {
                let _ = retain_sess.submit(r.target, IoIntent::Hint(ReadHint::Announce));
            }
            retain_scope.flush(&mut retain_sess);
        }
    } else {
        let unioned_flt: ColumnSelection;
        let pf_cols = if !request.input_masks().filter_cols.is_empty() && file_len >= (4 << 20) {
            unioned_flt = union_col_masks(&request.input_masks().filter_cols);
            &unioned_flt
        } else {
            &request.input_masks().total_cols
        };
        let mut reqs = Vec::new();
        collect_announce_reads(&plan, pf_cols, &mut reqs)?;
        if !reqs.is_empty() {
            for r in reqs {
                let _ = retain_sess.submit(r.target, IoIntent::Hint(ReadHint::Prefetch));
            }
            retain_scope.flush(&mut retain_sess);
        }
    }

    let scan = Arc::new(
        Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_session(session.clone())
            .start(),
    );

    let max_io = io_concurrency.max(1);
    let mut total_rows = 0_u64;
    let mut total_cpu = 0_u64;
    let mut total_io = 0_u64;

    // On sub-2MiB NVMe files (`lineitem_sf01` 137 KiB, `lineitem_flt`, `statpopgen_5k`), drain
    // queued `Prefetch` reads inline in ~15us with zero extra thread spawn; on >=2MiB NVMe files
    // (`clickbench_1m`, `clickbench_10m`), prime the initial wave for workers 0..W and run 2
    // background prefetcher threads ahead of the remaining morsels!
    let stop_prefetch = Arc::new(AtomicBool::new(false));
    #[cfg(unix)]
    let prefetcher_handles = if is_local && let Some((ref f, flen)) = local_fd {
        let mut prime = Vec::with_capacity(32);
        if flen <= (2 << 20) {
            loop {
                prime.clear();
                scheduler.take_reads(32, &mut prime);
                if prime.is_empty() {
                    break;
                }
                for pr in prime.drain(..) {
                    let res = exec_local_pread(f, flen, pr.read);
                    scheduler.complete(pr.id, res);
                }
            }
            Vec::new()
        } else {
            scheduler.take_reads(workers_n.saturating_mul(2).clamp(8, 32), &mut prime);
            for pr in prime.drain(..) {
                let res = exec_local_pread(f, flen, pr.read);
                scheduler.complete(pr.id, res);
            }
            if morsel_cap > 1 {
                let pf_n = (workers_n / 4).clamp(1, 2);
                let mut pumps = Vec::with_capacity(pf_n);
                for _ in 0..pf_n {
                    let sched_pf = Arc::clone(&scheduler);
                    let file_pf = Arc::clone(f);
                    let stop_pf = Arc::clone(&stop_prefetch);
                    pumps.push(tokio::task::spawn_blocking(move || {
                        let mut pf_reads = Vec::with_capacity(8);
                        while !stop_pf.load(Ordering::Relaxed) {
                            pf_reads.clear();
                            sched_pf.take_reads(8, &mut pf_reads);
                            if pf_reads.is_empty() {
                                std::thread::yield_now();
                                if stop_pf.load(Ordering::Relaxed) {
                                    break;
                                }
                                pf_reads.clear();
                                sched_pf.take_reads(8, &mut pf_reads);
                                if pf_reads.is_empty() {
                                    break;
                                }
                            }
                            for pr in pf_reads.drain(..) {
                                let res = exec_local_pread(&file_pf, flen, pr.read);
                                sched_pf.complete(pr.id, res);
                            }
                        }
                    }));
                }
                pumps
            } else {
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };

    if is_local && workers_n == 1 {
        let (rows_emitted, cpu_ns, wait_ns, arrow_rows) =
            run_worker_blocking(&scan, session, local_fd.as_ref())?;
        total_rows = u64::try_from(arrow_rows).unwrap_or(rows_emitted);
        total_cpu = cpu_ns;
        total_io = wait_ns;
    } else {
        let mut handles = Vec::with_capacity(workers_n);
        for _ in 0..workers_n {
            let scan_w = Arc::clone(&scan);
            let sess_w = session.clone();
            let local_fd_w = local_fd.clone();
            handles.push(tokio::task::spawn_blocking(move || {
                run_worker_blocking(&scan_w, &sess_w, local_fd_w.as_ref())
            }));
        }

        if local_fd.is_none() {
            let mut in_flight = FuturesUnordered::new();
            let mut phys_reads = Vec::new();
            loop {
                let drv_waiter = scan.scheduler().driver_waiter();
                while in_flight.len() < max_io {
                    phys_reads.clear();
                    scan.scheduler()
                        .take_reads(max_io - in_flight.len(), &mut phys_reads);
                    if phys_reads.is_empty() {
                        break;
                    }
                    for pr in phys_reads.drain(..) {
                        let store_c = Arc::clone(&store);
                        let loc_c = location.clone();
                        in_flight.push(async move {
                            let res = exec_object_store_read(&store_c, &loc_c, pr.read).await;
                            (pr.id, res)
                        });
                    }
                }

                if !in_flight.is_empty() {
                    let waiter_fut = drv_waiter.wait();
                    futures::pin_mut!(waiter_fut);
                    match select(in_flight.next(), waiter_fut).await {
                        Either::Left((Some((id, res)), _)) => {
                            scan.scheduler().complete(id, res);
                        }
                        Either::Left((None, _)) | Either::Right(((), _)) => {}
                    }
                } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
                    break;
                } else {
                    tokio::task::yield_now().await;
                }
            }
        } else {
            #[cfg(unix)]
            if let Some((ref file, flen)) = local_fd {
                let mut drv_reads = Vec::with_capacity(16);
                while !handles.iter().all(tokio::task::JoinHandle::is_finished) {
                    drv_reads.clear();
                    scan.scheduler().take_reads(16, &mut drv_reads);
                    if !drv_reads.is_empty() {
                        for pr in drv_reads.drain(..) {
                            let res = exec_local_pread(file, flen, pr.read);
                            scan.scheduler().complete(pr.id, res);
                        }
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
            }
        }

        for h in handles {
            let (rows_emitted, cpu_ns, wait_ns, arrow_rows) = h.await??;
            total_rows =
                total_rows.saturating_add(u64::try_from(arrow_rows).unwrap_or(rows_emitted));
            total_cpu = total_cpu.saturating_add(cpu_ns);
            total_io = total_io.saturating_add(wait_ns);
        }
    }

    stop_prefetch.store(true, Ordering::Relaxed);
    #[cfg(unix)]
    for pf in prefetcher_handles {
        let _ = pf.await;
    }
    drop(retain_scope);

    let elapsed = t0.elapsed();
    let wall_ms = elapsed.as_secs_f64() * 1000.0;
    let rows_per_sec = if elapsed.as_secs_f64() > 0.0 {
        (total_rows as f64) / elapsed.as_secs_f64()
    } else {
        0.0
    };
    let total_ns = total_cpu.saturating_add(total_io).max(1) as f64;
    Ok(RunMetrics {
        wall_ms,
        rows: total_rows,
        rows_per_sec,
        cpu_util_pct: (total_cpu as f64) * 100.0 / total_ns,
        io_wait_pct: (total_io as f64) * 100.0 / total_ns,
        frontier_wait_pct: 0.0,
        budget_wait_pct: 0.0,
    })
}

fn run_worker_blocking(
    scan: &Scan,
    session: &VortexSession,
    local_fd: Option<&(Arc<File>, u64)>,
) -> vortex::error::VortexResult<(u64, u64, u64, usize)> {
    let mut w = scan.worker();
    let mut exec_ctx = session.create_execution_ctx();
    let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let unparker = Arc::new(ThreadUnparker(std::thread::current()));
    let waker = Waker::from(unparker);
    let mut arrow_rows = 0usize;
    let mut inline_reads = Vec::new();
    let mut cpu_ns = 0_u64;
    let mut wait_ns = 0_u64;
    loop {
        let step_t0 = Instant::now();
        let step = w.step_inline()?;
        cpu_ns =
            cpu_ns.saturating_add(u64::try_from(step_t0.elapsed().as_nanos()).unwrap_or(u64::MAX));
        match step {
            ScanWorkerProgress::Compute(_) => unreachable!("inline step executes compute"),
            ScanWorkerProgress::Batch(arr) => {
                let arrow = arr.execute_arrow_with_options(None, &export_opts, &mut exec_ctx)?;
                let rb = RecordBatch::from(arrow.as_struct().clone());
                arrow_rows = arrow_rows.saturating_add(rb.num_rows());
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(waiter) => {
                let block_t0 = Instant::now();
                #[cfg(unix)]
                if let Some((file, flen)) = local_fd {
                    inline_reads.clear();
                    scan.scheduler().take_reads(8, &mut inline_reads);
                    if !inline_reads.is_empty() {
                        for pr in inline_reads.drain(..) {
                            let res = exec_local_pread(file, *flen, pr.read);
                            scan.scheduler().complete(pr.id, res);
                        }
                        wait_ns = wait_ns.saturating_add(
                            u64::try_from(block_t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                        );
                        continue;
                    }
                }
                let _ = (local_fd, &mut inline_reads);
                if let Some(_registration) = waiter.register_scoped(waker.clone()) {
                    std::thread::park();
                }
                wait_ns = wait_ns.saturating_add(
                    u64::try_from(block_t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                );
            }
            ScanWorkerProgress::Done => break,
        }
    }
    Ok((w.stats().rows_emitted, cpu_ns, wait_ns, arrow_rows))
}

fn count_plan_morsels(plan: &Plan) -> usize {
    match plan {
        Plan::Concat(scandal::plan::PartitionSequence::Stored(children)) => {
            children.iter().map(|c| count_plan_morsels(c)).sum()
        }
        Plan::Zoned { data, .. } | Plan::Indexed { data, .. } | Plan::Visibility { data, .. } => {
            count_plan_morsels(data)
        }
        _ => 1,
    }
}

fn union_col_masks(masks: &[ColumnSelection]) -> ColumnSelection {
    let mut ids = Vec::new();
    for m in masks {
        match m.indices() {
            Some(s) => ids.extend_from_slice(s),
            None => return ColumnSelection::all(),
        }
    }
    ColumnSelection::from_indices(ids)
}

async fn drive_open_future<F, T>(
    fut: F,
    scheduler: &Arc<IoScheduler>,
    store: &Arc<dyn ObjectStore>,
    location: &ObjPath,
    #[cfg(unix)] local_fd: Option<&(Arc<File>, u64)>,
    max_io: usize,
) -> vortex::error::VortexResult<T>
where
    F: std::future::Future<Output = vortex::error::VortexResult<T>>,
{
    futures::pin_mut!(fut);
    let mut in_flight = FuturesUnordered::new();
    let mut phys_reads = Vec::new();
    loop {
        let step = poll_fn(|cx| match fut.as_mut().poll(cx) {
            Poll::Ready(res) => Poll::Ready(Some(res)),
            Poll::Pending => Poll::Ready(None),
        })
        .await;
        if let Some(res) = step {
            return res;
        }

        #[cfg(unix)]
        if let Some((file, flen)) = local_fd {
            phys_reads.clear();
            scheduler.take_reads(max_io.max(1), &mut phys_reads);
            if !phys_reads.is_empty() {
                for pr in phys_reads.drain(..) {
                    let res = exec_local_pread(file, *flen, pr.read);
                    scheduler.complete(pr.id, res);
                }
                continue;
            }
        }

        while in_flight.len() < max_io.max(1) {
            phys_reads.clear();
            scheduler.take_reads(max_io.max(1) - in_flight.len(), &mut phys_reads);
            if phys_reads.is_empty() {
                break;
            }
            for pr in phys_reads.drain(..) {
                let store_c = Arc::clone(store);
                let loc_c = location.clone();
                in_flight.push(async move {
                    let res = exec_object_store_read(&store_c, &loc_c, pr.read).await;
                    (pr.id, res)
                });
            }
        }

        if let Some((id, res)) = in_flight.next().await {
            scheduler.complete(id, res);
        } else {
            tokio::task::yield_now().await;
        }
    }
}

fn collect_announce_reads(
    plan: &Plan,
    cols: &ColumnSelection,
    out: &mut Vec<IoRequest>,
) -> vortex::error::VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let rows = RowSet::from_range(0..leaf.row_count());
            leaf.reads(&rows, &scandal::plan::ReadBuffers::empty(), out)?;
        }
        Plan::Struct { row_count, fields } => {
            let rows = RowSet::from_range(0..*row_count);
            let masks = cols.to_field_masks(fields.dtype());
            for (_, child) in fields.field_plans(&masks)? {
                collect_leaf_reads(&child, &rows, out)?;
            }
        }
        Plan::Zoned { data, .. } | Plan::Indexed { data, .. } | Plan::Visibility { data, .. } => {
            collect_announce_reads(data, cols, out)?;
        }
        Plan::Concat(scandal::plan::PartitionSequence::Stored(children)) => {
            for c in children {
                collect_announce_reads(c, cols, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            let c_rows = RowSet::from_range(0..codes.row_domain().estimated_rows());
            collect_leaf_reads(codes, &c_rows, out)?;
            let v_rows = RowSet::from_range(0..values.row_domain().estimated_rows());
            collect_leaf_reads(values, &v_rows, out)?;
        }
        _ => {}
    }
    Ok(())
}

fn collect_leaf_reads(
    plan: &Plan,
    rows: &RowSet,
    out: &mut Vec<IoRequest>,
) -> vortex::error::VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let _ = leaf.reads(rows, &scandal::plan::ReadBuffers::empty(), out)?;
        }
        Plan::Dict { codes, values, .. } => {
            collect_leaf_reads(codes, rows, out)?;
            let v_rows = RowSet::from_range(0..values.row_domain().estimated_rows());
            collect_leaf_reads(values, &v_rows, out)?;
        }
        _ => {}
    }
    Ok(())
}

#[cfg(unix)]
fn exec_local_pread(
    file: &File,
    file_len: u64,
    read: ByteRead,
) -> Result<PhysicalReadResult, Arc<vortex::error::VortexError>> {
    let (offset, length, align, obj_len) = match read {
        ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } => (offset, usize::try_from(len).unwrap_or(0), alignment, None),
        ByteRead::Suffix { len_bytes: len } => {
            let l = u64::from(len).min(file_len);
            (
                file_len.saturating_sub(l),
                usize::try_from(l).unwrap_or(0),
                read.alignment(),
                Some(file_len),
            )
        }
    };
    let vec = scandal_bench::runner::pread_exact_uninit(file, length, offset)
        .map_err(|e| Arc::new(vortex::error::vortex_err!("pread error: {e}")))?;
    let bb = vortex::buffer::ByteBuffer::from(vec).aligned(align);
    Ok(PhysicalReadResult::new(BufferHandle::new_host(bb), obj_len))
}

async fn exec_object_store_read(
    store: &Arc<dyn ObjectStore>,
    loc: &ObjPath,
    read: ByteRead,
) -> Result<PhysicalReadResult, Arc<vortex::error::VortexError>> {
    match read {
        ByteRead::Range {
            byte_offset: offset,
            len_bytes: len,
            alignment,
        } => {
            let end = offset.saturating_add(u64::from(len));
            let bytes = store
                .get_range(loc, offset..end)
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let bb = vortex::buffer::ByteBuffer::from(bytes).aligned(alignment);
            Ok(PhysicalReadResult::new(BufferHandle::new_host(bb), None))
        }
        ByteRead::Suffix { len_bytes: len } => {
            let meta = store
                .head(loc)
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let start = meta.size.saturating_sub(u64::from(len));
            let bytes = store
                .get_range(loc, start..meta.size)
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let bb = vortex::buffer::ByteBuffer::from(bytes).aligned(read.alignment());
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(bb),
                Some(meta.size),
            ))
        }
    }
}

fn print_h2h_row(
    query: &str,
    engine: &str,
    store: &str,
    rows: usize,
    elapsed: Duration,
    throttled: Option<scandal_bench::ThrottledMetrics>,
    metrics: Option<&RunMetrics>,
) {
    let wall_ms = elapsed.as_secs_f64() * 1000.0;
    let rows_per_s = if elapsed.as_secs_f64() > 0.0 {
        (rows as f64) / elapsed.as_secs_f64()
    } else {
        0.0
    };
    let (gets, bytes, max_if) = match throttled {
        Some(m) => (m.gets, m.bytes, m.max_in_flight),
        None => (0, 0, 0),
    };
    let (cpu_str, io_str) = match metrics {
        Some(m) => (
            format!("{:>5.1}%", m.cpu_util_pct),
            format!("{:>5.1}%", m.io_wait_pct),
        ),
        None => ("   n/a".to_string(), "   n/a".to_string()),
    };
    println!(
        "{:<15} | {:<15} | {:<8} | {:>9.2} | {:>12.0} | {:>5} | {:>10} | {:>6} | {:>6} | {:>6}",
        query, engine, store, wall_ms, rows_per_s, gets, bytes, max_if, cpu_str, io_str
    );
}
