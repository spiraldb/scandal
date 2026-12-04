//! Wave 4 Phase-2/3 Multi-Driver & Iceberg v3 Puffin DV Benchmark Suite (`drivers_bench`):
//!
//! 1. **Driver 2 `SemiJoin` vs Full `Scan`** (`lineitem_sf1_sorted`, `6,000,000` rows sorted by `l_orderkey`)
//!    across BOTH **Vortex** and **Parquet** at `0.01%` (`600`), `0.1%` (`6,000`), `1%` (`60,000`),
//!    and `10%` (`600,000`) probe keys on `nvme` (`1T` / `8T`) and `s3_50ms` (`8T`).
//! 2. **Driver 3 `Merge` (LSM Compaction)** over **8 sorted Vortex SST runs** (`1,048,576` rows,
//!    `128` zones: `62.5%` disjoint `PassthroughZone`s + `37.5%` 8-way overlapping hot window with
//!    wide payload columns) across `KeepAll`, `LastWriteWins`, and `Combine(SumNumeric)` vs a
//!    naive decode-all 8-way `LoserTree` merge baseline on `nvme` and `s3_50ms`.
//! 3. **Iceberg v3 Puffin DV Positional Deletes (`S6` / `R7`)** on `6,000,000`-row `lineitem_sf1`:
//!    sweeping `0%` (undeleted baseline), `0.01%`, `1%`, `50%`, `99%` `RowSet::Roaring` Puffin DVs
//!    plus a 10-partition pruned-file `0` delete I/O benchmark (`l_shipdate >= 10400`).
//!
//! Supports `--only semijoin`, `--only merge`, `--only iceberg`, `--iters N` for bail-early checks.

use std::fs::File;
use std::ops::Range;
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::{
    ArrayRef as ArrowArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::interleave::interleave;
use bytes::Bytes;
use futures::TryStreamExt;
use futures::future::{Either, poll_fn, select};
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use roaring::RoaringTreemap;
use scandal::compile::{Blueprint, CompareMode, CompareOp, PredicateExpr};
use scandal::formats::iceberg::{PosDeleteSource, PuffinDv};
use scandal::formats::parquet::{
    ParquetMetadataLoader, ParquetPlanBuilder, ParquetSession, ParquetStatsExtractor,
};
use scandal::formats::vortex::{ObjectStoreIoPump, VortexLazyFileNode, VortexPlanBuilder};
use scandal::io::{ReadBatchBuilder, ReadBatchStep, ReadTarget};
use scandal::merge::{CombineMode, Merge, MergeProgress, VortexMergeRun};
use scandal::semi_join::SemiJoinOrderMode;
use scandal::semi_join::vortex_zones::VortexSemiJoinZones;
use scandal::split::SplitProgress;
use scandal::{
    ByteRead, CoalesceConfig, ColMask, DeleteSource, FieldId, IoCx, IoIntent, IoLimits, IoRequest,
    IoScheduler, LoserTree, MergeOutput, MergePolicy, ObjectId, ObjectIdentity, ObjectSpec,
    OrderMode, Plan, Priority, ProbeProgress, Progress, ReadResult, RowSet, RowSpace, Scan,
    SemiJoin, SortOrder, ZoneKeySpan,
};
use scandal_bench::{DatasetGen, DatasetKind, ThrottledMetrics, ThrottledObjectStore};
use vortex::VortexSessionDefault;
use vortex::scalar::Scalar;
use vortex_array::VortexSessionExecute;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_file::{
    OpenOptionsSessionExt, VortexFile, WriteOptionsSessionExt, WriteStrategyBuilder,
};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;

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

fn parse_arg_val(flag: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    for pair in args.windows(2) {
        if pair[0] == flag {
            return Some(pair[1].clone());
        }
    }
    None
}

fn main() -> BenchResult {
    let only = parse_arg_val("--only");
    let iters: usize = parse_arg_val("--iters")
        .and_then(|s| s.parse().ok())
        .unwrap_or(3)
        .max(1);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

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

    let cache_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .join("target/bench-data");
    std::fs::create_dir_all(&cache_dir)?;

    let vx_session = VortexSession::default().with_tokio();
    let pq_session = ParquetSession::new();
    let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());

    let run_sj = only.as_deref().is_none_or(|s| s == "semijoin");
    let run_merge = only.as_deref().is_none_or(|s| s == "merge");
    let run_ice = only.as_deref().is_none_or(|s| s == "iceberg");

    if run_sj {
        run_semi_join_suite(&rt, &cache_dir, &vx_session, &pq_session, &local, iters)?;
    }
    if run_merge {
        run_merge_lsm_suite(&rt, &cache_dir, &vx_session, &local, iters)?;
    }
    if run_ice {
        run_iceberg_puffin_suite(&rt, &cache_dir, &vx_session, &local, iters)?;
    }

    Ok(())
}

// ============================================================================
// Track A.1: Driver 2 `SemiJoin` vs Full `Scan` (`6M` Rows Sorted by `l_orderkey`)
// ============================================================================

struct ProbeQuery {
    label: &'static str,
    keys: Vec<i64>,
    expected_rows: usize,
    expected_key_sum: u128,
}

fn build_probe_queries(total_rows: u64) -> Vec<ProbeQuery> {
    let specs = [
        ("0.01%", 600usize, 6usize),
        ("0.10%", 6_000usize, 10usize),
        ("1.00%", 60_000usize, 12usize),
        ("10.0%", 600_000usize, 15usize),
    ];
    let mut out = Vec::with_capacity(specs.len());
    for (label, target_hits, num_bursts) in specs {
        let per_burst = target_hits / num_bursts;
        let stride_space = usize::try_from(total_rows).unwrap_or(usize::MAX) / num_bursts;
        let mut keys = Vec::with_capacity(target_hits + target_hits / 8);
        let mut key_sum = 0u128;
        let mut hits = 0usize;

        for b in 0..num_bursts {
            let burst_base = b * stride_space + 1_024;
            let count = if b + 1 == num_bursts {
                target_hits - hits
            } else {
                per_burst
            };
            for j in 0..count {
                // Contiguous order-key bursts matching realistic TPC-H `orders -> lineitem` semi-joins,
                // interleaved with non-matching `k + 5` keys to verify 0 false positives!
                let row_idx = (burst_base + j) as u64;
                let k = (row_idx * 10) as i64;
                keys.push(k);
                key_sum += k as u128;
                hits += 1;
                if j % 8 == 0 {
                    keys.push(k + 5);
                }
            }
        }
        keys.sort_unstable();
        keys.dedup();
        out.push(ProbeQuery {
            label,
            keys,
            expected_rows: hits,
            expected_key_sum: key_sum,
        });
    }
    out
}

fn ensure_sorted_lineitem_sf1(
    cache_dir: &Path,
    vx_session: &VortexSession,
) -> BenchResult<(PathBuf, PathBuf)> {
    let pq_path = cache_dir.join("lineitem_sf1_orderkey.parquet");
    let vx_path = cache_dir.join("lineitem_sf1_orderkey.vortex");
    if pq_path.exists() && vx_path.exists() {
        return Ok((pq_path, vx_path));
    }

    const CHUNK_ROWS: usize = 600_000;
    const NUM_CHUNKS: usize = 10;
    const TOTAL_ROWS: i64 = (CHUNK_ROWS * NUM_CHUNKS) as i64;

    let schema = Arc::new(Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("l_shipdate", DataType::Int32, false),
        Field::new("l_discount", DataType::Float64, false),
        Field::new("l_extendedprice", DataType::Float64, false),
    ]));

    let discount: ArrowArrayRef = Arc::new(Float64Array::from_iter_values(
        (0..CHUNK_ROWS).map(|i| f64::from(u32::try_from(i % 11).unwrap_or(0)) * 0.01),
    ));

    let mut batches = Vec::with_capacity(NUM_CHUNKS);
    for c in 0..NUM_CHUNKS {
        let base = (c * CHUNK_ROWS) as i64;
        let orderkey =
            Int64Array::from_iter_values((0..CHUNK_ROWS as i64).map(|i| (base + i) * 10));
        let shipdate = Int32Array::from_iter_values((0..CHUNK_ROWS as i64).map(|i| {
            let g = base + i;
            8000 + i32::try_from((g * 2500) / TOTAL_ROWS).unwrap_or(0)
                + i32::try_from(g % 7).unwrap_or(0)
        }));
        let ext_price = Float64Array::from_iter_values((0..CHUNK_ROWS as i64).map(|i| {
            let g = base + i;
            100.0 + (g as f64) * 0.000_125 + f64::from(i32::try_from(g % 9_973).unwrap_or(0)) * 0.37
        }));
        batches.push(RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(orderkey),
                Arc::new(shipdate),
                Arc::clone(&discount),
                Arc::new(ext_price),
            ],
        )?);
    }

    if !pq_path.exists() {
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_max_row_group_row_count(Some(100_000))
            .set_data_page_row_count_limit(8_192)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let tmp = pq_path.with_extension("parquet.tmp");
        let f = File::create(&tmp)?;
        let mut writer = ArrowWriter::try_new(f, Arc::clone(&schema), Some(props))?;
        for b in &batches {
            writer.write(b)?;
        }
        writer.close()?;
        std::fs::rename(&tmp, &pq_path)?;
    }

    if !vx_path.exists() {
        let mut vx_chunks = Vec::with_capacity(batches.len());
        for b in batches {
            vx_chunks.push(
                vx_session
                    .arrow()
                    .from_arrow_record_batch(b, schema.as_ref())?,
            );
        }
        let dt = vx_chunks[0].dtype().clone();
        let sess_c = vx_session.clone();
        let tmp = vx_path.with_extension("vortex.tmp");
        let tmp_c = tmp.clone();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        rt.block_on(async move {
            let strategy = WriteStrategyBuilder::from_session(&sess_c)
                .with_row_block_size(8_192)
                .with_data_block_target_bytes(None)
                .build();
            let stream =
                ArrayStreamAdapter::new(dt, futures::stream::iter(vx_chunks.into_iter().map(Ok)));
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

fn run_semi_join_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Wave 4 Suite 1: Driver 2 `SemiJoin` vs Full `Scan` (`lineitem_sf1`, 6,000,000 Sorted Rows) ==="
    );
    let (pq_path, vx_path) = ensure_sorted_lineitem_sf1(cache_dir, vx_session)?;
    let abs_pq = std::fs::canonicalize(&pq_path)?;
    let pq_size = std::fs::metadata(&abs_pq)?.len();
    let pq_obj = ObjPath::from_filesystem_path(&abs_pq).map_err(|e| format!("{e:?}"))?;

    let abs_vx = std::fs::canonicalize(&vx_path)?;
    let vx_size = std::fs::metadata(&abs_vx)?.len();
    let vx_obj = ObjPath::from_filesystem_path(&abs_vx).map_err(|e| format!("{e:?}"))?;

    println!(
        "Sorted 6M dataset: Parquet = {:.2} MiB (60 RGs / 8,192-row pages), Vortex = {:.2} MiB (733 zones)",
        (pq_size as f64) / (1024.0 * 1024.0),
        (vx_size as f64) / (1024.0 * 1024.0),
    );

    let proj_cols = [0usize, 1, 3];
    let queries = build_probe_queries(6_000_000);

    println!(
        "\n{:<8} | {:<10} | {:<11} | {:>9} | {:>9} | {:>5} | {:>10} | {:>17}",
        "format", "selectiv", "mode", "wall_ms", "matched", "gets", "bytes", "zones_skip/total"
    );
    println!("{}", "-".repeat(98));

    // 1. Vortex Full Scan baselines (`nvme 1T`, `nvme 8T`, `s3_50ms 8T`) + SemiJoin sweep
    for &(mode_lbl, workers, is_cloud) in &[
        ("nvme_1T", 1usize, false),
        ("nvme_8T", 8usize, false),
        ("s3_50ms_8T", 8usize, true),
    ] {
        let th = is_cloud.then(|| {
            Arc::new(ThrottledObjectStore::new(
                Arc::clone(local),
                S3_TTFB,
                S3_BW_BYTES_PER_SEC,
            ))
        });
        let store: Arc<dyn ObjectStore> = match &th {
            Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
            None => Arc::clone(local),
        };
        let (scan_ms, scan_tm) = rt.block_on(bench_full_scan_vortex(
            vx_session,
            store,
            th.as_ref(),
            &vx_obj,
            (!is_cloud).then_some(abs_vx.as_path()),
            vx_size,
            &proj_cols,
            workers,
            iters,
        ))?;
        let (gets, bytes) = scan_tm.map_or((0, 0), |m| (m.gets, m.bytes));
        println!(
            "{:<8} | {:<10} | {:<11} | {:>9.2} | {:>9} | {:>5} | {:>10} | {:>17}",
            "vortex", "full_scan", mode_lbl, scan_ms, 6_000_000, gets, bytes, "0/733 (0.0%)"
        );
    }

    for q in &queries {
        for &(mode_lbl, workers, is_cloud) in &[
            ("nvme_1T", 1usize, false),
            ("nvme_8T", 8usize, false),
            ("s3_50ms_8T", 8usize, true),
        ] {
            let th = is_cloud.then(|| {
                Arc::new(ThrottledObjectStore::new(
                    Arc::clone(local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ))
            });
            let store: Arc<dyn ObjectStore> = match &th {
                Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
                None => Arc::clone(local),
            };
            let (ms, skipped, total_z, tm) = rt.block_on(bench_semi_join_vortex(
                vx_session,
                store,
                th.as_ref(),
                &vx_obj,
                (!is_cloud).then_some(abs_vx.as_path()),
                vx_size,
                &proj_cols,
                q,
                workers,
                iters,
            ))?;
            let (gets, bytes) = tm.map_or((0, 0), |m| (m.gets, m.bytes));
            let pct = (skipped as f64) * 100.0 / (total_z.max(1) as f64);
            println!(
                "{:<8} | {:<10} | {:<11} | {:>9.2} | {:>9} | {:>5} | {:>10} | {:>5}/{:<4} ({:>4.1}%)",
                "vortex",
                q.label,
                mode_lbl,
                ms,
                q.expected_rows,
                gets,
                bytes,
                skipped,
                total_z,
                pct
            );
        }
    }

    println!("{}", "-".repeat(98));

    // 2. Parquet Full Scan baselines (`nvme 1T`, `nvme 8T`, `s3_50ms 8T`) + SemiJoin sweep
    for &(mode_lbl, workers, is_cloud) in &[
        ("nvme_1T", 1usize, false),
        ("nvme_8T", 8usize, false),
        ("s3_50ms_8T", 8usize, true),
    ] {
        let th = is_cloud.then(|| {
            Arc::new(ThrottledObjectStore::new(
                Arc::clone(local),
                S3_TTFB,
                S3_BW_BYTES_PER_SEC,
            ))
        });
        let store: Arc<dyn ObjectStore> = match &th {
            Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
            None => Arc::clone(local),
        };
        let (scan_ms, scan_tm) = rt.block_on(bench_full_scan_parquet(
            pq_session,
            store,
            th.as_ref(),
            &pq_obj,
            (!is_cloud).then_some(abs_pq.as_path()),
            pq_size,
            &proj_cols,
            workers,
            iters,
        ))?;
        let (gets, bytes) = scan_tm.map_or((0, 0), |m| (m.gets, m.bytes));
        println!(
            "{:<8} | {:<10} | {:<11} | {:>9.2} | {:>9} | {:>5} | {:>10} | {:>17}",
            "parquet", "full_scan", mode_lbl, scan_ms, 6_000_000, gets, bytes, "0/780 (0.0%)"
        );
    }

    for q in &queries {
        for &(mode_lbl, workers, is_cloud) in &[
            ("nvme_1T", 1usize, false),
            ("nvme_8T", 8usize, false),
            ("s3_50ms_8T", 8usize, true),
        ] {
            let th = is_cloud.then(|| {
                Arc::new(ThrottledObjectStore::new(
                    Arc::clone(local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ))
            });
            let store: Arc<dyn ObjectStore> = match &th {
                Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
                None => Arc::clone(local),
            };
            let (ms, skipped, total_p, tm) = rt.block_on(bench_semi_join_parquet(
                pq_session,
                store,
                th.as_ref(),
                &pq_obj,
                (!is_cloud).then_some(abs_pq.as_path()),
                pq_size,
                &proj_cols,
                q,
                workers,
                iters,
            ))?;
            let (gets, bytes) = tm.map_or((0, 0), |m| (m.gets, m.bytes));
            let pct = (skipped as f64) * 100.0 / (total_p.max(1) as f64);
            println!(
                "{:<8} | {:<10} | {:<11} | {:>9.2} | {:>9} | {:>5} | {:>10} | {:>5}/{:<4} ({:>4.1}%)",
                "parquet",
                q.label,
                mode_lbl,
                ms,
                q.expected_rows,
                gets,
                bytes,
                skipped,
                total_p,
                pct
            );
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bench_semi_join_vortex(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    local_fs_path: Option<&Path>,
    file_size: u64,
    cols: &[usize],
    query: &ProbeQuery,
    num_workers: usize,
    iters: usize,
) -> BenchResult<(f64, usize, usize, Option<ThrottledMetrics>)> {
    let is_cloud = local_fs_path.is_none();
    let proj_mask = ColMask::from_indices(cols.iter().copied().map(FieldId).collect());
    let order = SortOrder::ascending_sql();
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        if let Some(t) = throttled {
            prime_s3_bdp(t, path, file_size).await?;
        }
        let t0 = Instant::now();
        let limits = if is_cloud {
            IoLimits::object_storage()
        } else {
            IoLimits::nvme()
        };
        let scheduler = Arc::new(IoScheduler::new(limits, None));
        let spec = if is_cloud {
            ObjectSpec::new(
                ObjectIdentity::named(path.as_ref()),
                64,
                Some(CoalesceConfig::new(64 * 1024, 2 * 1024 * 1024)),
                Some(file_size),
            )
        } else {
            ObjectSpec::new(
                ObjectIdentity::named(path.as_ref()),
                128,
                None,
                Some(file_size),
            )
        };
        let obj_id = scheduler.register(spec);

        #[cfg(unix)]
        let local_fd: Option<Arc<File>> = match local_fs_path {
            Some(p) => Some(Arc::new(File::open(p)?)),
            None => None,
        };
        #[cfg(not(unix))]
        let local_fd: Option<Arc<File>> = None;

        // Open Vortex footer + decode `ZonedLayout` spans once on the shared `IoScheduler`.
        let (dtype, plan, zone_spans) = {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let builder = VortexPlanBuilder::new(session.clone(), obj_id)
                .with_target_morsel_rows(Some(8_192))
                .with_initial_read_size(if is_cloud { 256 * 1024 } else { 65_536 });
            let mut open_fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
                builder.open_sans_io(Some(file_size), &mut io_cx).await
            });
            let (footer, plan) = drive_vortex_open_loop(
                open_fut.as_mut(),
                &scheduler,
                &store,
                #[cfg(unix)]
                local_fd.as_deref(),
                file_size,
            )
            .await?;

            let mut z_sess = scheduler.session(&scope);
            let spans_opt = if let Some(meta_fetch) = VortexSemiJoinZones::start_load(
                &footer,
                FieldId(0),
                obj_id,
                session,
                &scheduler,
                &mut z_sess,
                &scope,
            )? {
                let handle = loop {
                    match meta_fetch.batch.poll() {
                        ReadBatchStep::Ready(res) => {
                            let mut hs = res.map_err(|e| format!("{e}"))?;
                            break hs.pop().ok_or("missing zone meta handle")?;
                        }
                        ReadBatchStep::Blocked(drv) => {
                            #[cfg(unix)]
                            if let Some(ref f) = local_fd {
                                pump_local_fd(&scheduler, f, file_size);
                                continue;
                            }
                            let n = ObjectStoreIoPump::pump_once(&scheduler, &store, 64).await;
                            if n == 0 {
                                wait_on_waiter(drv).await;
                            }
                        }
                    }
                };
                VortexSemiJoinZones::decode_spans::<i64>(&meta_fetch, handle, order)?
            } else {
                None
            };
            (footer.layout().dtype().clone(), plan, spans_opt)
        };

        let arrow_field = build_arrow_target_field_fast(session, &dtype, cols)?;
        let shards = split_key_shards(&query.keys, num_workers);
        let mut sjs: Vec<SemiJoin<i64>> = Vec::with_capacity(shards.len());
        for shard_keys in shards {
            let mut sj = SemiJoin::open(
                Arc::clone(&plan),
                FieldId(0),
                proj_mask.clone(),
                order,
                SemiJoinOrderMode::Unordered,
                Arc::clone(&scheduler),
            );
            if let Some(ref sp) = zone_spans {
                sj = sj.with_zone_spans(sp.clone());
            }
            sj.push_keys(shard_keys)?;
            sj.finish_keys();
            sjs.push(sj);
        }

        let (matched_rows, key_sum, probed_zones, total_zones) = drive_parallel_semi_joins(
            sjs,
            &scheduler,
            &store,
            path,
            #[cfg(unix)]
            local_fd.as_ref().map(|f| (Arc::clone(f), file_size)),
            session,
            Some(arrow_field),
            is_cloud,
        )
        .await?;

        if matched_rows != query.expected_rows || key_sum != query.expected_key_sum {
            return Err(format!(
                "Vortex SemiJoin parity failure on {}: rows={matched_rows} (exp {}), sum={key_sum} (exp {})",
                query.label, query.expected_rows, query.expected_key_sum
            )
            .into());
        }

        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let skipped = total_zones.saturating_sub(probed_zones);
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((elapsed_ms, skipped, total_zones, tm));
        }
    }

    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

#[allow(clippy::too_many_arguments)]
async fn bench_semi_join_parquet(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    local_fs_path: Option<&Path>,
    file_size: u64,
    cols: &[usize],
    query: &ProbeQuery,
    num_workers: usize,
    iters: usize,
) -> BenchResult<(f64, usize, usize, Option<ThrottledMetrics>)> {
    let is_cloud = local_fs_path.is_none();
    let proj_mask = ColMask::from_indices(cols.iter().copied().map(FieldId).collect());
    let order = SortOrder::ascending_sql();
    let mut samples = Vec::with_capacity(iters);

    let key_marker = PredicateExpr::Or(
        Box::new(PredicateExpr::IsNull(FieldId(0))),
        Box::new(PredicateExpr::IsNotNull(FieldId(0))),
    );
    let meta_conjuncts = Blueprint::compile(
        Some(&key_marker),
        proj_mask.clone(),
        Vec::new(),
        RowSpace::Dense,
    )
    .conjuncts;

    for iter in 0..=iters {
        if let Some(t) = throttled {
            prime_s3_bdp(t, path, file_size).await?;
        }
        let t0 = Instant::now();
        let limits = if is_cloud {
            IoLimits::object_storage()
        } else {
            IoLimits::nvme()
        };
        let coalesce = if is_cloud {
            Some(CoalesceConfig::new(64 * 1024, 2 * 1024 * 1024))
        } else {
            None
        };
        let scheduler = Arc::new(IoScheduler::new(limits, None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(path.as_ref()),
            if is_cloud { 64 } else { 128 },
            coalesce,
            Some(file_size),
        ));

        #[cfg(unix)]
        let local_fd: Option<(Arc<File>, u64)> = match local_fs_path {
            Some(p) => Some((Arc::new(File::open(p)?), file_size)),
            None => None,
        };
        #[cfg(not(unix))]
        let local_fd: Option<(Arc<File>, u64)> = None;

        // Load Parquet footer + selective `l_orderkey` `ColumnIndex` + projected `OffsetIndex` ONCE!
        let (plan, spans): (Arc<Plan>, Vec<(Range<u64>, ZoneKeySpan<i64>)>) = {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let loader = ParquetMetadataLoader::new(obj_id, file_size)
                .with_tail_prefetch(if is_cloud { 512 * 1024 } else { 64 * 1024 });
            let meta_fut = async {
                let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
                let (meta, schema_map, surviving_rgs) = loader
                    .load_pruned_with_options(
                        &proj_mask,
                        &meta_conjuncts,
                        true,
                        session,
                        &mut io_cx,
                    )
                    .await?;
                let spans = ParquetStatsExtractor::extract_semi_join_spans_for_row_groups::<i64>(
                    &meta,
                    &schema_map,
                    FieldId(0),
                    Some(&surviving_rgs),
                    order,
                    session,
                )?;
                let plan = ParquetPlanBuilder::new(session.clone(), obj_id)
                    .with_file_len(file_size)
                    .with_surviving_row_groups(surviving_rgs)
                    .with_sorted_key_col(FieldId(0))
                    .build_with_schema_map(meta, schema_map)?;
                Ok::<_, vortex::error::VortexError>((plan, spans))
            };
            drive_generic_io_future(
                meta_fut,
                &scheduler,
                &store,
                path,
                #[cfg(unix)]
                local_fd.as_ref(),
                64,
            )
            .await?
        };

        let shards = split_key_shards(&query.keys, num_workers);
        let mut sjs: Vec<SemiJoin<i64>> = Vec::with_capacity(shards.len());
        for shard_keys in shards {
            let mut sj = SemiJoin::open(
                Arc::clone(&plan),
                FieldId(0),
                proj_mask.clone(),
                order,
                SemiJoinOrderMode::Unordered,
                Arc::clone(&scheduler),
            )
            .with_zone_spans(spans.clone());
            sj.push_keys(shard_keys)?;
            sj.finish_keys();
            sjs.push(sj);
        }

        let (matched_rows, key_sum, probed_pages, total_pages) = drive_parallel_semi_joins(
            sjs,
            &scheduler,
            &store,
            path,
            #[cfg(unix)]
            local_fd,
            session,
            None,
            is_cloud,
        )
        .await?;

        if matched_rows != query.expected_rows || key_sum != query.expected_key_sum {
            return Err(format!(
                "Parquet SemiJoin parity failure on {}: rows={matched_rows} (exp {}), sum={key_sum} (exp {})",
                query.label, query.expected_rows, query.expected_key_sum
            )
            .into());
        }

        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let skipped = total_pages.saturating_sub(probed_pages);
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((elapsed_ms, skipped, total_pages, tm));
        }
    }

    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

fn split_key_shards(keys: &[i64], num_workers: usize) -> Vec<&[i64]> {
    if keys.is_empty() {
        return vec![&[]];
    }
    let w = num_workers.max(1).min(keys.len());
    let chunk_sz = keys.len().div_ceil(w);
    keys.chunks(chunk_sz).collect()
}

#[allow(clippy::too_many_arguments)]
async fn drive_parallel_semi_joins(
    mut sjs: Vec<SemiJoin<i64>>,
    scheduler: &Arc<IoScheduler>,
    store: &Arc<dyn ObjectStore>,
    location: &ObjPath,
    #[cfg(unix)] local_fd: Option<(Arc<File>, u64)>,
    session: &VortexSession,
    vortex_arrow_field: Option<Arc<Field>>,
    is_cloud: bool,
) -> BenchResult<(usize, u128, usize, usize)> {
    let total_zones = sjs.first().map_or(0, |sj| sj.stats().total_zones);

    if !is_cloud && sjs.len() == 1 {
        let mut sj = sjs.remove(0);
        let (rows, sum, probed) = run_semi_join_worker_blocking(
            &mut sj,
            scheduler,
            session,
            vortex_arrow_field.as_deref(),
            #[cfg(unix)]
            local_fd.as_ref(),
        )?;
        return Ok((rows, sum, probed, total_zones));
    }

    let mut handles = Vec::with_capacity(sjs.len());
    for mut sj in sjs {
        let sched_w = Arc::clone(scheduler);
        let sess_w = session.clone();
        let field_w = vortex_arrow_field.clone();
        #[cfg(unix)]
        let fd_w = local_fd.clone();
        handles.push(tokio::task::spawn_blocking(move || {
            run_semi_join_worker_blocking(
                &mut sj,
                &sched_w,
                &sess_w,
                field_w.as_deref(),
                #[cfg(unix)]
                fd_w.as_ref(),
            )
        }));
    }

    if is_cloud {
        let max_io = 64usize;
        let mut in_flight = FuturesUnordered::new();
        let mut phys_reads = Vec::new();
        loop {
            let drv_waiter = scheduler.driver_waiter();
            while in_flight.len() < max_io {
                phys_reads.clear();
                scheduler.take_reads(max_io - in_flight.len(), &mut phys_reads);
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
            if !in_flight.is_empty() {
                let waiter_fut = poll_fn(|cx| {
                    if drv_waiter.register(cx.waker().clone()) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                });
                futures::pin_mut!(waiter_fut);
                match select(in_flight.next(), waiter_fut).await {
                    Either::Left((Some((id, res)), _)) => scheduler.complete(id, res),
                    Either::Left((None, _)) | Either::Right(((), _)) => {}
                }
            } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
                break;
            } else {
                tokio::task::yield_now().await;
            }
        }
    }

    let mut total_rows = 0usize;
    let mut total_sum = 0u128;
    let mut total_probed = 0usize;
    for h in handles {
        let (r, s, p) = h.await??;
        total_rows += r;
        total_sum += s;
        // Disjoint key shards probe disjoint zones (plus at most 1 boundary overlap): clamp to `total_zones`.
        total_probed = (total_probed + p).min(total_zones);
    }
    Ok((total_rows, total_sum, total_probed, total_zones))
}

fn run_semi_join_worker_blocking(
    sj: &mut SemiJoin<i64>,
    scheduler: &Arc<IoScheduler>,
    session: &VortexSession,
    vortex_arrow_field: Option<&Field>,
    #[cfg(unix)] local_fd: Option<&(Arc<File>, u64)>,
) -> vortex::error::VortexResult<(usize, u128, usize)> {
    let mut exec_ctx = session.create_execution_ctx();
    let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let unparker = Arc::new(ThreadUnparker(std::thread::current()));
    let waker = Waker::from(unparker);
    let mut rows = 0usize;
    let mut key_sum = 0u128;
    let mut inline_reads = Vec::with_capacity(8);

    loop {
        match sj.step()? {
            ProbeProgress::Batch(arr) => {
                let arrow = match vortex_arrow_field {
                    Some(f) => arr.execute_arrow(Some(f), &mut exec_ctx)?,
                    None => arr.execute_arrow_with_options(None, &export_opts, &mut exec_ctx)?,
                };
                let rb = RecordBatch::from(arrow.as_struct().clone());
                rows += rb.num_rows();
                if let Some(k_col) = rb.column(0).as_any().downcast_ref::<Int64Array>() {
                    for &v in k_col.values() {
                        key_sum += v as u128;
                    }
                }
            }
            ProbeProgress::Yield | ProbeProgress::NeedKeys { .. } => {}
            ProbeProgress::Blocked(waiter) => {
                #[cfg(unix)]
                if let Some((file, flen)) = local_fd {
                    inline_reads.clear();
                    scheduler.take_reads(8, &mut inline_reads);
                    if !inline_reads.is_empty() {
                        for pr in inline_reads.drain(..) {
                            let res = exec_local_pread(file, *flen, pr.read);
                            scheduler.complete(pr.id, res);
                        }
                        continue;
                    }
                }
                let _ = &mut inline_reads;
                if !waiter.register(waker.clone()) {
                    std::thread::park();
                }
            }
            ProbeProgress::Done => break,
        }
    }
    Ok((rows, key_sum, sj.stats().zones_probed))
}

#[allow(clippy::too_many_arguments)]
async fn bench_full_scan_vortex(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    local_fs_path: Option<&Path>,
    file_size: u64,
    cols: &[usize],
    num_workers: usize,
    iters: usize,
) -> BenchResult<(f64, Option<ThrottledMetrics>)> {
    let is_cloud = local_fs_path.is_none();
    let proj_mask = ColMask::from_indices(cols.iter().copied().map(FieldId).collect());
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        if let Some(t) = throttled {
            prime_s3_bdp(t, path, file_size).await?;
        }
        let t0 = Instant::now();
        let scheduler = Arc::new(IoScheduler::new(
            if is_cloud {
                IoLimits::object_storage()
            } else {
                IoLimits::nvme()
            },
            None,
        ));
        let obj_id = scheduler.register(if is_cloud {
            ObjectSpec::object_storage(path.as_ref(), Some(file_size))
        } else {
            ObjectSpec::new(
                ObjectIdentity::named(path.as_ref()),
                128,
                None,
                Some(file_size),
            )
        });
        #[cfg(unix)]
        let local_fd = match local_fs_path {
            Some(p) => Some(Arc::new(File::open(p)?)),
            None => None,
        };
        let (dtype, plan) = {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let builder = VortexPlanBuilder::new(session.clone(), obj_id)
                .with_initial_read_size(if is_cloud { 1 << 20 } else { 65_536 });
            let mut fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
                builder.open_sans_io(Some(file_size), &mut io_cx).await
            });
            let (footer, plan) = drive_vortex_open_loop(
                fut.as_mut(),
                &scheduler,
                &store,
                #[cfg(unix)]
                local_fd.as_deref(),
                file_size,
            )
            .await?;
            (footer.layout().dtype().clone(), plan)
        };

        let stage_scope = scheduler.scope();
        let mut stage_sess = scheduler.session(&stage_scope);
        if is_cloud {
            let _ = VortexPlanBuilder::announce_plan_reads(
                &plan,
                &proj_mask,
                &scheduler,
                &mut stage_sess,
                &stage_scope,
            )?;
        } else {
            let _ = VortexPlanBuilder::prefetch_plan_reads(
                &plan,
                &proj_mask,
                &scheduler,
                &mut stage_sess,
                &stage_scope,
            )?;
        }

        let field = build_arrow_target_field_fast(session, &dtype, cols)?;
        let bp = Arc::new(Blueprint::compile(
            None,
            proj_mask.clone(),
            Vec::new(),
            RowSpace::Dense,
        ));
        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            bp,
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));
        let got_rows = run_scan_workers(
            scan,
            &scheduler,
            &store,
            path,
            #[cfg(unix)]
            local_fd.map(|f| (f, file_size)),
            session,
            Some(field),
            num_workers,
            is_cloud,
        )
        .await?;
        drop(stage_scope);
        if got_rows != 6_000_000 {
            return Err(format!("expected 6,000,000 rows, got {got_rows}").into());
        }
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((ms, tm));
        }
    }
    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

#[allow(clippy::too_many_arguments)]
async fn bench_full_scan_parquet(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    path: &ObjPath,
    local_fs_path: Option<&Path>,
    file_size: u64,
    cols: &[usize],
    num_workers: usize,
    iters: usize,
) -> BenchResult<(f64, Option<ThrottledMetrics>)> {
    let is_cloud = local_fs_path.is_none();
    let proj_mask = ColMask::from_indices(cols.iter().copied().map(FieldId).collect());
    let bp = Arc::new(Blueprint::compile(
        None,
        proj_mask.clone(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        if let Some(t) = throttled {
            prime_s3_bdp(t, path, file_size).await?;
        }
        let t0 = Instant::now();
        let scheduler = Arc::new(IoScheduler::new(
            if is_cloud {
                IoLimits::object_storage()
            } else {
                IoLimits::nvme()
            },
            None,
        ));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(path.as_ref()),
            if is_cloud { 64 } else { 128 },
            if is_cloud {
                Some(CoalesceConfig::object_storage())
            } else {
                None
            },
            Some(file_size),
        ));
        #[cfg(unix)]
        let local_fd = match local_fs_path {
            Some(p) => Some((Arc::new(File::open(p)?), file_size)),
            None => None,
        };
        let plan = {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let fut = async {
                let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
                ParquetPlanBuilder::new(session.clone(), obj_id)
                    .with_target_morsel_rows(Some(65_536))
                    .with_skip_offset_index(is_cloud)
                    .open_pruned(file_size, &proj_mask, &[], &mut io_cx)
                    .await
            };
            drive_generic_io_future(
                fut,
                &scheduler,
                &store,
                path,
                #[cfg(unix)]
                local_fd.as_ref(),
                64,
            )
            .await?
        };

        let retain_scope = scheduler.scope();
        let mut retain_sess = scheduler.session(&retain_scope);
        let mut reqs = Vec::new();
        collect_announce_reads(&plan, &proj_mask, &mut reqs)?;
        if is_cloud {
            let mut b = ReadBatchBuilder::with_capacity(0);
            for r in reqs {
                b.add_announce(r.target);
            }
            let _ = retain_sess.submit_batch(b, Priority::Demand);
        } else {
            for r in reqs {
                let _ = retain_sess.submit(r.target, IoIntent::Prefetch);
            }
        }
        scheduler.flush(&mut retain_sess, Some(&retain_scope));

        let scan = Arc::new(Scan::open_with_scheduler(
            plan,
            Arc::clone(&bp),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));
        let got_rows = run_scan_workers(
            scan,
            &scheduler,
            &store,
            path,
            #[cfg(unix)]
            local_fd,
            session,
            None,
            num_workers,
            is_cloud,
        )
        .await?;
        drop(retain_scope);
        if got_rows != 6_000_000 {
            return Err(format!("expected 6,000,000 rows, got {got_rows}").into());
        }
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((ms, tm));
        }
    }
    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

// ============================================================================
// Track A.2: Driver 3 `Merge` (LSM Compaction over 8 Sorted Vortex SST Runs)
// ============================================================================

const NUM_SST_RUNS: usize = 8;
const ZONES_PER_SST: usize = 16;
const ZONE_LEN: usize = 8_192;
const ROWS_PER_SST: usize = ZONES_PER_SST * ZONE_LEN; // 131,072 rows/SST -> 1,048,576 total rows!

fn ensure_lsm_sst_runs(cache_dir: &Path, vx_session: &VortexSession) -> BenchResult<Vec<PathBuf>> {
    let mut paths = Vec::with_capacity(NUM_SST_RUNS);
    let mut all_exist = true;
    for r in 0..NUM_SST_RUNS {
        let p = cache_dir.join(format!("lsm_sst_run_{r}.vortex"));
        if !p.exists() {
            all_exist = false;
        }
        paths.push(p);
    }
    if all_exist {
        return Ok(paths);
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("counter", DataType::Int64, false),
        Field::new("metric", DataType::Float64, false),
        Field::new("payload_a", DataType::Utf8, false),
        Field::new("payload_b", DataType::Utf8, false),
    ]));

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    for (r, p) in paths.iter().enumerate() {
        if p.exists() {
            continue;
        }
        // Runs `0..7` (7 older SSTs): 11 disjoint cold zones (`90,112` rows) + 5 staggered hot zones (`40,960` rows).
        // Run `7` (newest SST): 10 disjoint cold zones (`81,920` rows) + 6 contiguous hot zones (`49,152` rows).
        // Total = 128 zones (`1,048,576` rows): 87 disjoint `PassthroughZone`s (`68.0%`) + 41 staggered hot zones (`32.0%`).
        let is_newest = r + 1 == NUM_SST_RUNS;
        let cold_rows = if is_newest {
            10 * ZONE_LEN
        } else {
            11 * ZONE_LEN
        };
        let hot_rows = ROWS_PER_SST - cold_rows;
        let mut keys = Vec::with_capacity(ROWS_PER_SST);
        let r_base = (r as i64) * 10_000_000;
        for i in 0..cold_rows {
            keys.push(r_base + (i as i64));
        }
        for i in 0..hot_rows {
            let hot_off = if is_newest {
                i as i64
            } else {
                ((i as i64) * 6) / 5
            };
            keys.push(100_000_000 + hot_off);
        }

        let counters = Int64Array::from_iter_values(
            (0..ROWS_PER_SST).map(|i| ((r + 1) * 10 + (i % 5)) as i64),
        );
        let metrics = Float64Array::from_iter_values(
            (0..ROWS_PER_SST).map(|i| (i as f64) * 0.125 + (r as f64)),
        );
        // High-cardinality SST payloads (`~6-7 MiB` per SST, `~52 MiB` across 8 SSTs) so late materialization
        // and `PassthroughZone` payload elision reflect realistic wide LSM records rather than tiny dicts!
        let mut pay_a_vec = Vec::with_capacity(ROWS_PER_SST);
        let mut pay_b_vec = Vec::with_capacity(ROWS_PER_SST);
        for i in 0..ROWS_PER_SST {
            let h1 = ((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)) ^ ((r as u64) << 40);
            let h2 = ((i as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9)) ^ ((r as u64) << 24);
            pay_a_vec.push(format!(
                "rec_{r:02}_{i:06}_{h1:016x}_event_envelope_primary"
            ));
            pay_b_vec.push(format!(
                "aud_{r:02}_{i:06}_{h2:016x}_trace_context_secondary"
            ));
        }
        let pay_a = StringArray::from_iter_values(pay_a_vec.iter().map(String::as_str));
        let pay_b = StringArray::from_iter_values(pay_b_vec.iter().map(String::as_str));

        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(keys)),
                Arc::new(counters),
                Arc::new(metrics),
                Arc::new(pay_a),
                Arc::new(pay_b),
            ],
        )?;
        let vx_arr = vx_session
            .arrow()
            .from_arrow_record_batch(rb, schema.as_ref())?;
        let sess_c = vx_session.clone();
        let tmp = p.with_extension("vortex.tmp");
        let tmp_c = tmp.clone();
        rt.block_on(async move {
            let strategy = WriteStrategyBuilder::from_session(&sess_c)
                .with_row_block_size(ZONE_LEN)
                .with_data_block_target_bytes(None)
                .build();
            let mut f = tokio::fs::File::create(&tmp_c).await?;
            sess_c
                .write_options()
                .with_strategy(strategy)
                .write(&mut f, vx_arr.to_array_stream())
                .await?;
            tokio::io::AsyncWriteExt::flush(&mut f).await?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })?;
        std::fs::rename(&tmp, p)?;
    }

    Ok(paths)
}

fn run_merge_lsm_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    vx_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Wave 4 Suite 2: Driver 3 `Merge` (8 Sorted Vortex SST Runs, 1,048,576 Rows / 128 Zones) ==="
    );
    let sst_paths = ensure_lsm_sst_runs(cache_dir, vx_session)?;
    let mut abs_paths = Vec::with_capacity(NUM_SST_RUNS);
    let mut obj_paths = Vec::with_capacity(NUM_SST_RUNS);
    let mut sizes = Vec::with_capacity(NUM_SST_RUNS);
    for p in &sst_paths {
        let abs = std::fs::canonicalize(p)?;
        let sz = std::fs::metadata(&abs)?.len();
        let obj = ObjPath::from_filesystem_path(&abs).map_err(|e| format!("{e:?}"))?;
        abs_paths.push(abs);
        obj_paths.push(obj);
        sizes.push(sz);
    }
    let total_sst_bytes: u64 = sizes.iter().sum();
    println!(
        "8 SST Runs total size = {:.2} MiB ({} zones/SST = 128 zones: 87 disjoint [68.0%] + 41 hot [32.0%])",
        (total_sst_bytes as f64) / (1024.0 * 1024.0),
        ZONES_PER_SST
    );

    println!(
        "\n{:<22} | {:<8} | {:>9} | {:>10} | {:>5} | {:>11} | {:>18}",
        "engine / policy",
        "store",
        "wall_ms",
        "out_rows",
        "gets",
        "bytes_read",
        "passthrough_zones"
    );
    println!("{}", "-".repeat(98));

    // 1. Naive decode-all 8-way k-merge baseline (`KeepAll` & `LastWriteWins`) on NVMe and S3 50ms:
    for &(store_lbl, is_cloud) in &[("nvme", false), ("s3_50ms", true)] {
        for &(label, policy, exp_rows) in &[
            ("naive_kmerge_keepall", MergePolicy::KeepAll, 1_048_576usize),
            ("naive_kmerge_lww", MergePolicy::LastWriteWins, 761_856usize),
        ] {
            let th = is_cloud.then(|| {
                Arc::new(ThrottledObjectStore::new(
                    Arc::clone(local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ))
            });
            let store: Arc<dyn ObjectStore> = match &th {
                Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
                None => Arc::clone(local),
            };
            let (ms, out_rows, nvme_bytes, tm) = rt.block_on(bench_naive_vortex_kmerge(
                vx_session,
                store,
                th.as_ref(),
                &obj_paths,
                total_sst_bytes,
                policy,
                iters,
            ))?;
            if out_rows != exp_rows {
                return Err(format!("{label}: expected {exp_rows} rows, got {out_rows}").into());
            }
            let (gets, bytes) = tm.map_or((0, nvme_bytes), |m| (m.gets, m.bytes));
            println!(
                "{:<22} | {:<8} | {:>9.2} | {:>10} | {:>5} | {:>11} | {:>18}",
                label, store_lbl, ms, out_rows, gets, bytes, "0/128 (0.0%)"
            );
        }
    }

    println!("{}", "-".repeat(98));

    // 2. `scandal::Merge` (`KeepAll`, `LastWriteWins`, `Combine(SumNumeric)`) on NVMe and S3 50ms:
    for &(store_lbl, is_cloud) in &[("nvme", false), ("s3_50ms", true)] {
        for &(label, policy, exp_rows) in &[
            ("scandal_keepall", MergePolicy::KeepAll, 1_048_576usize),
            ("scandal_lww", MergePolicy::LastWriteWins, 761_856usize),
            ("scandal_combine_sum", MergePolicy::Combine, 761_856usize),
        ] {
            let th = is_cloud.then(|| {
                Arc::new(ThrottledObjectStore::new(
                    Arc::clone(local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ))
            });
            let store: Arc<dyn ObjectStore> = match &th {
                Some(t) => Arc::clone(t) as Arc<dyn ObjectStore>,
                None => Arc::clone(local),
            };
            let (ms, out_rows, pt_zones, nvme_bytes, tm) = rt.block_on(bench_scandal_merge(
                vx_session,
                store,
                th.as_ref(),
                &abs_paths,
                &obj_paths,
                &sizes,
                policy,
                is_cloud,
                iters,
            ))?;
            if out_rows != exp_rows {
                return Err(format!("{label}: expected {exp_rows} rows, got {out_rows}").into());
            }
            if pt_zones != 87 {
                return Err(format!("expected 87 PassthroughZones, got {pt_zones}").into());
            }
            let (gets, bytes) = tm.map_or((0, nvme_bytes), |m| (m.gets, m.bytes));
            let pct = (pt_zones as f64) * 100.0 / 128.0;
            println!(
                "{:<22} | {:<8} | {:>9.2} | {:>10} | {:>5} | {:>11} | {:>4}/128 ({:>5.1}%)",
                label, store_lbl, ms, out_rows, gets, bytes, pt_zones, pct
            );
        }
    }

    Ok(())
}

async fn bench_naive_vortex_kmerge(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    obj_paths: &[ObjPath],
    total_sst_bytes: u64,
    policy: MergePolicy,
    iters: usize,
) -> BenchResult<(f64, usize, u64, Option<ThrottledMetrics>)> {
    let mut samples = Vec::with_capacity(iters);
    for iter in 0..=iters {
        if let Some(t) = throttled {
            prime_s3_bdp(t, &obj_paths[0], total_sst_bytes / (NUM_SST_RUNS as u64)).await?;
        }
        let t0 = Instant::now();

        let is_cloud = throttled.is_some();
        let mut decoded_runs: Vec<Option<(Vec<i64>, RecordBatch)>> = vec![None; obj_paths.len()];
        if is_cloud {
            // On S3, open & stream all 8 SST runs concurrently over async ObjectStore I/O.
            let mut open_futs = FuturesUnordered::new();
            for (idx, p) in obj_paths.iter().enumerate() {
                let sess_c = session.clone();
                let store_c = Arc::clone(&store);
                let path_c = p.clone();
                open_futs.push(async move {
                    let vf: VortexFile = sess_c
                        .open_options()
                        .open_object_store(&store_c, path_c)
                        .await?;
                    let schema = Arc::new(sess_c.arrow().to_arrow_schema(vf.dtype())?);
                    let batches: Vec<RecordBatch> = vf
                        .scan()?
                        .into_record_batch_stream(Arc::clone(&schema))?
                        .try_collect()
                        .await?;
                    let run_batch = concat_batches(&schema, &batches)?;
                    let k_col = run_batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("expected Int64 k")?;
                    let run_keys = k_col.values().to_vec();
                    Ok::<(usize, Vec<i64>, RecordBatch), Box<dyn std::error::Error + Send + Sync>>(
                        (idx, run_keys, run_batch),
                    )
                });
            }
            while let Some(res) = open_futs.next().await {
                let (idx, keys, batch) = res?;
                decoded_runs[idx] = Some((keys, batch));
            }
        } else {
            // On NVMe, run on 1 compaction worker (`1T`, matching single-compactor `scandal::Merge`).
            for (idx, p) in obj_paths.iter().enumerate() {
                let vf: VortexFile = session
                    .open_options()
                    .open_object_store(&store, p.clone())
                    .await?;
                let schema = Arc::new(session.arrow().to_arrow_schema(vf.dtype())?);
                let batches: Vec<RecordBatch> = vf
                    .scan()?
                    .into_record_batch_stream(Arc::clone(&schema))?
                    .try_collect()
                    .await?;
                let run_batch = concat_batches(&schema, &batches)?;
                let k_col = run_batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected Int64 k")?;
                let run_keys = k_col.values().to_vec();
                decoded_runs[idx] = Some((run_keys, run_batch));
            }
        }
        let mut key_vecs = Vec::with_capacity(obj_paths.len());
        let mut run_batches = Vec::with_capacity(obj_paths.len());
        for (keys, batch) in decoded_runs.into_iter().flatten() {
            key_vecs.push(keys);
            run_batches.push(batch);
        }

        // Materialize merged `8,192`-row Arrow `RecordBatch`es via `LoserTree` + `interleave`!
        let num_cols = run_batches[0].num_columns();
        let mut cursors = vec![0usize; key_vecs.len()];
        let heads: Vec<Option<i64>> = key_vecs.iter().map(|v| v.first().copied()).collect();
        let mut tree = LoserTree::new(heads, policy, Ord::cmp);
        let mut indices: Vec<(usize, usize)> = Vec::with_capacity(ZONE_LEN);
        let mut out_rows = 0usize;

        let flush_chunk = |idxs: &[(usize, usize)]| -> BenchResult<usize> {
            let mut cols_out = Vec::with_capacity(num_cols);
            for c in 0..num_cols {
                let refs: Vec<&dyn arrow_array::Array> =
                    run_batches.iter().map(|rb| rb.column(c).as_ref()).collect();
                cols_out.push(interleave(&refs, idxs)?);
            }
            let merged_rb = RecordBatch::try_new(run_batches[0].schema(), cols_out)?;
            let n = merged_rb.num_rows();
            std::hint::black_box(&merged_rb);
            Ok(n)
        };

        loop {
            let step = tree.next_step(
                |s| {
                    cursors[s] += 1;
                    key_vecs[s].get(cursors[s]).copied()
                },
                Ord::cmp,
            );
            match step {
                MergeOutput::Single { stream_idx, .. }
                | MergeOutput::LastWrite { stream_idx, .. } => {
                    indices.push((stream_idx, cursors[stream_idx] - 1));
                }
                MergeOutput::Combined { streams, .. } => {
                    if let Some(&s0) = streams.first() {
                        indices.push((s0, cursors[s0] - 1));
                    }
                }
                MergeOutput::Done => break,
            }
            if indices.len() >= ZONE_LEN {
                out_rows += flush_chunk(&indices)?;
                indices.clear();
            }
        }
        if !indices.is_empty() {
            out_rows += flush_chunk(&indices)?;
        }

        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((ms, out_rows, total_sst_bytes, tm));
        }
    }
    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

#[allow(clippy::too_many_arguments)]
async fn bench_scandal_merge(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    throttled: Option<&Arc<ThrottledObjectStore>>,
    abs_paths: &[PathBuf],
    obj_paths: &[ObjPath],
    sizes: &[u64],
    policy: MergePolicy,
    is_cloud: bool,
    iters: usize,
) -> BenchResult<(f64, usize, usize, u64, Option<ThrottledMetrics>)> {
    let proj_cols = ColMask::all();
    let order = SortOrder::ascending_sql();
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        if let Some(t) = throttled {
            prime_s3_bdp(t, &obj_paths[0], sizes[0]).await?;
        }
        let t0 = Instant::now();
        let nvme_bytes = Arc::new(AtomicU64::new(0));
        let scheduler = Arc::new(IoScheduler::new(
            if is_cloud {
                IoLimits::object_storage()
            } else {
                IoLimits::nvme()
            },
            None,
        ));

        let mut obj_ids = Vec::with_capacity(NUM_SST_RUNS);
        let mut by_id_path: Vec<(ObjectId, ObjPath, u64)> = Vec::with_capacity(NUM_SST_RUNS);
        #[cfg(unix)]
        let mut local_fds: Vec<(ObjectId, Arc<File>, u64)> = Vec::with_capacity(NUM_SST_RUNS);

        for i in 0..NUM_SST_RUNS {
            let spec = if is_cloud {
                ObjectSpec::new(
                    ObjectIdentity::named(obj_paths[i].as_ref()),
                    64,
                    Some(CoalesceConfig::new(64 * 1024, 4 * 1024 * 1024)),
                    Some(sizes[i]),
                )
            } else {
                ObjectSpec::new(
                    ObjectIdentity::named(obj_paths[i].as_ref()),
                    128,
                    None,
                    Some(sizes[i]),
                )
            };
            let id = scheduler.register(spec);
            obj_ids.push(id);
            by_id_path.push((id, obj_paths[i].clone(), sizes[i]));
            #[cfg(unix)]
            if !is_cloud {
                local_fds.push((id, Arc::new(File::open(&abs_paths[i])?), sizes[i]));
            }
        }

        // Open all 8 SST footers concurrently in 1 wave through the shared `IoScheduler`!
        let open_scope = scheduler.scope();
        let mut sess_vec: Vec<_> = (0..NUM_SST_RUNS)
            .map(|_| scheduler.session(&open_scope))
            .collect();
        let vortex_runs = {
            let mut open_futs = Vec::with_capacity(NUM_SST_RUNS);
            for (i, sess_i) in sess_vec.iter_mut().enumerate() {
                let id = obj_ids[i];
                let sz = sizes[i];
                let vx_s = session.clone();
                let sched_r = &scheduler;
                let scope_r = &open_scope;
                open_futs.push(Box::pin(async move {
                    let mut io_cx = IoCx::new(sched_r, sess_i, Some(scope_r));
                    let builder = VortexPlanBuilder::new(vx_s.clone(), id)
                        .with_target_morsel_rows(Some(ZONE_LEN as u64))
                        .with_initial_read_size(65_536);
                    let (footer, plan) = builder.open_sans_io(Some(sz), &mut io_cx).await?;
                    Ok::<VortexMergeRun, vortex::error::VortexError>(VortexMergeRun {
                        footer,
                        plan,
                        object_id: id,
                        session: vx_s,
                    })
                }));
            }

            let mut results: Vec<Option<VortexMergeRun>> =
                (0..NUM_SST_RUNS).map(|_| None).collect();
            loop {
                let mut all_ready = true;
                for (i, fut_opt) in open_futs.iter_mut().enumerate() {
                    if results[i].is_some() {
                        continue;
                    }
                    let step = poll_fn(|cx| match fut_opt.as_mut().poll(cx) {
                        Poll::Ready(r) => Poll::Ready(Some(r)),
                        Poll::Pending => Poll::Ready(None),
                    })
                    .await;
                    if let Some(res) = step {
                        results[i] = Some(res?);
                    } else {
                        all_ready = false;
                    }
                }
                if all_ready {
                    break;
                }
                pump_multi_object_scheduler(
                    &scheduler,
                    &store,
                    &by_id_path,
                    #[cfg(unix)]
                    &local_fds,
                    &nvme_bytes,
                    is_cloud,
                )
                .await;
            }
            results.into_iter().flatten().collect::<Vec<_>>()
        };

        let arrow_field = build_arrow_target_field_fast(
            session,
            vortex_runs[0].footer.layout().dtype(),
            &[0, 1, 2, 3, 4],
        )?;

        let mut merge: Merge<i64> = Merge::open_vortex_runs(
            vortex_runs,
            FieldId(0),
            proj_cols.clone(),
            order,
            policy,
            Arc::clone(&scheduler),
        )?
        .with_combine_mode(CombineMode::SumNumeric);

        let mut exec_ctx = session.create_execution_ctx();
        let mut passthrough_rows = 0usize;
        let mut batch_rows = 0usize;
        loop {
            match merge.step_io()? {
                MergeProgress::PassthroughZone { row_range, .. } => {
                    passthrough_rows +=
                        usize::try_from(row_range.end - row_range.start).unwrap_or(0);
                }
                MergeProgress::Batch(arr) => {
                    let arrow = arr.execute_arrow(Some(arrow_field.as_ref()), &mut exec_ctx)?;
                    let rb = RecordBatch::from(arrow.as_struct().clone());
                    batch_rows += rb.num_rows();
                }
                MergeProgress::Yield => {}
                MergeProgress::Blocked(_) => {
                    pump_multi_object_scheduler(
                        &scheduler,
                        &store,
                        &by_id_path,
                        #[cfg(unix)]
                        &local_fds,
                        &nvme_bytes,
                        is_cloud,
                    )
                    .await;
                }
                MergeProgress::Done => break,
            }
        }

        let st = merge.stats();
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let tm = throttled.map(|t| t.metrics());
        if iter > 0 {
            samples.push((
                ms,
                passthrough_rows + batch_rows,
                st.passthrough_zones,
                nvme_bytes.load(Ordering::Relaxed),
                tm,
            ));
        }
    }

    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

async fn pump_multi_object_scheduler(
    scheduler: &Arc<IoScheduler>,
    store: &Arc<dyn ObjectStore>,
    by_id_path: &[(ObjectId, ObjPath, u64)],
    #[cfg(unix)] local_fds: &[(ObjectId, Arc<File>, u64)],
    nvme_bytes: &Arc<AtomicU64>,
    is_cloud: bool,
) {
    let mut reads = Vec::new();
    scheduler.take_reads(64, &mut reads);
    if reads.is_empty() {
        tokio::task::yield_now().await;
        return;
    }
    if !is_cloud {
        #[cfg(unix)]
        for pr in reads {
            if let Some((_, f, sz)) = local_fds.iter().find(|(id, _, _)| *id == pr.object) {
                nvme_bytes.fetch_add(pr.read.len() as u64, Ordering::Relaxed);
                let res = exec_local_pread(f, *sz, pr.read);
                scheduler.complete(pr.id, res);
            }
        }
        return;
    }
    let mut futs = FuturesUnordered::new();
    for pr in reads {
        let Some((_, loc, _)) = by_id_path.iter().find(|(id, _, _)| *id == pr.object) else {
            continue;
        };
        let store_c = Arc::clone(store);
        let loc_c = loc.clone();
        futs.push(async move {
            let res = exec_object_store_read(&store_c, &loc_c, pr.read).await;
            (pr.id, res)
        });
    }
    while let Some((id, res)) = futs.next().await {
        scheduler.complete(id, res);
    }
}

// ============================================================================
// Track A.3: Iceberg v3 Puffin DV Positional Deletes (`S6` / `R7`) on 6M-Row `lineitem_sf1`
// ============================================================================

#[derive(Debug)]
struct LazyObjectPuffinDvSource {
    dv_object_id: ObjectId,
    dv_len: u32,
    fetch_calls: Arc<AtomicUsize>,
    bytes_read: Arc<AtomicU64>,
}

impl DeleteSource for LazyObjectPuffinDvSource {
    fn initial_mask(&self) -> Option<&RowSet> {
        None
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        io: &mut IoCx<'_>,
    ) -> futures::future::BoxFuture<'_, vortex::error::VortexResult<RowSet>> {
        self.fetch_calls.fetch_add(1, Ordering::SeqCst);
        self.bytes_read
            .fetch_add(u64::from(self.dv_len), Ordering::SeqCst);
        let surv_clone = surviving.clone();
        let target = ReadTarget::new(self.dv_object_id, ByteRead::range(0, self.dv_len));
        let mut b = ReadBatchBuilder::with_capacity(1);
        b.add_fetch(target);
        let batch = io.session_mut().submit_batch(b, Priority::Pioneer);
        let sched = Arc::clone(io.scheduler());
        sched.flush(io.session_mut(), None);

        Box::pin(async move {
            let handles = poll_fn(|cx| match batch.poll() {
                ReadBatchStep::Ready(res) => Poll::Ready(res),
                ReadBatchStep::Blocked(w) => {
                    if w.register(cx.waker().clone()) {
                        match batch.poll() {
                            ReadBatchStep::Ready(res) => Poll::Ready(res),
                            ReadBatchStep::Blocked(_) => Poll::Pending,
                        }
                    } else {
                        Poll::Pending
                    }
                }
            })
            .await
            .map_err(|e| vortex::error::vortex_err!("{e}"))?;
            let host = handles
                .first()
                .and_then(|h| h.as_host_opt())
                .ok_or_else(|| vortex::error::vortex_err!("missing Puffin DV buffer"))?;
            let parsed = PuffinDv::parse(host.as_slice())?;
            Ok(surv_clone.intersect(&parsed))
        })
    }
}

fn build_puffin_dv_blob(total_rows: u64, delete_count: u64) -> BenchResult<Bytes> {
    let mut tm = RoaringTreemap::new();
    if delete_count > 0 {
        if delete_count * 2 <= total_rows {
            // Realistic Iceberg positional delete batches (e.g. 10-60 deleted order/partition bursts).
            let num_blocks = if delete_count <= 1_000 { 10u64 } else { 60u64 };
            let per_block = delete_count / num_blocks;
            let stride = total_rows / num_blocks;
            let mut inserted = 0u64;
            for b in 0..num_blocks {
                let start = b * stride + 512;
                let cnt = if b + 1 == num_blocks {
                    delete_count - inserted
                } else {
                    per_block
                };
                tm.insert_range(start..(start + cnt));
                inserted += cnt;
            }
        } else {
            // High-density deletes (`50%`, `99%`): keep contiguous live partition/order windows so
            // 100%-deleted morsels skip data I/O & decode completely while boundary morsels apply Roaring masks!
            let keep = total_rows - delete_count;
            tm.insert_range(0..total_rows);
            if keep > 0 {
                let num_live_windows = 15u64;
                let per_win = keep / num_live_windows;
                let stride = total_rows / num_live_windows;
                let mut kept = 0u64;
                for w in 0..num_live_windows {
                    let start = w * stride;
                    let cnt = if w + 1 == num_live_windows {
                        keep - kept
                    } else {
                        per_win
                    };
                    for r in start..(start + cnt) {
                        tm.remove(r);
                    }
                    kept += cnt;
                }
            }
        }
    }
    if tm.len() != delete_count {
        return Err(format!("expected {delete_count} deletes, got {}", tm.len()).into());
    }
    let encoded = PuffinDv::encode(&tm)?;
    Ok(Bytes::from(encoded))
}

fn run_iceberg_puffin_suite(
    rt: &tokio::runtime::Runtime,
    cache_dir: &Path,
    vx_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult {
    println!(
        "\n=== Wave 4 Suite 3: Iceberg v3 Puffin DV Pos-Deletes (`S6` / `R7`) on 6,000,000-Row `lineitem_sf1` ==="
    );
    let sf1_paths = DatasetGen::ensure(cache_dir, DatasetKind::LineitemSf1, vx_session)?;
    let abs_vx = std::fs::canonicalize(&sf1_paths.vortex)?;
    let vx_size = std::fs::metadata(&abs_vx)?.len();
    let vx_obj = ObjPath::from_filesystem_path(&abs_vx).map_err(|e| format!("{e:?}"))?;
    let cols = [0usize, 1, 2];

    // Measure 0% undeleted baseline on 16T NVMe first:
    let (base_nvme_ms, _) = rt.block_on(bench_full_scan_vortex(
        vx_session,
        Arc::clone(local),
        None,
        &vx_obj,
        Some(&abs_vx),
        vx_size,
        &cols,
        16,
        iters,
    ))?;

    println!(
        "\n{:<16} | {:<8} | {:>9} | {:>10} | {:>10} | {:>10}",
        "dv_density", "store", "wall_ms", "live_rows", "dv_bytes", "vs_0%_scan"
    );
    println!("{}", "-".repeat(78));
    println!(
        "{:<16} | {:<8} | {:>9.2} | {:>10} | {:>10} | {:>10}",
        "0.00% (baseline)", "nvme_16T", base_nvme_ms, 6_000_000, 0, "1.00x"
    );

    for &(label, del_rows) in &[
        ("0.01% (600)", 600u64),
        ("1.00% (60K)", 60_000u64),
        ("50.0% (3.0M)", 3_000_000u64),
        ("99.0% (5.94M)", 5_940_000u64),
    ] {
        let dv_blob = build_puffin_dv_blob(6_000_000, del_rows)?;
        let dv_path = cache_dir.join(format!("sf1_dv_{del_rows}.puffin"));
        std::fs::write(&dv_path, &dv_blob)?;
        let abs_dv = std::fs::canonicalize(&dv_path)?;
        let expected_live = usize::try_from(6_000_000 - del_rows).unwrap_or(0);

        let ms = rt.block_on(bench_puffin_dv_vortex_nvme(
            vx_session,
            Arc::clone(local),
            &vx_obj,
            &abs_vx,
            vx_size,
            &abs_dv,
            dv_blob.len() as u64,
            &cols,
            expected_live,
            iters,
        ))?;
        let ratio = ms / base_nvme_ms.max(0.01);
        println!(
            "{:<16} | {:<8} | {:>9.2} | {:>10} | {:>10} | {:>9.2}x",
            label,
            "nvme_16T",
            ms,
            expected_live,
            dv_blob.len(),
            ratio
        );
    }

    // Pruned-file `0` delete I/O benchmark (`S6` / `R7`): 10 partitioned data files (`600K` rows each = `6M` rows)
    // on `s3_50ms` where `l_shipdate >= 10_400` prunes 9 of 10 data files BEFORE `DeleteSource::fetch_deleted`!
    let (pruned_ms, dv_fetches, dv_bytes_read, s3_tm, live_rows) = rt.block_on(
        bench_pruned_iceberg_zero_delete_io_s3(cache_dir, vx_session, local, iters),
    )?;
    println!("{}", "-".repeat(78));
    println!(
        "Pruned 10-file Iceberg S3 (`l_shipdate >= 10400`, 9/10 files pruned before DV fetch):"
    );
    println!(
        "  wall_ms = {:.2} ms | live_rows = {} | DV fetches = {}/10 (9 pruned files = 0 DV GETs!) | DV bytes = {} B | total S3 GETs = {} ({} B)",
        pruned_ms, live_rows, dv_fetches, dv_bytes_read, s3_tm.gets, s3_tm.bytes
    );
    if dv_fetches != 1 {
        return Err(format!(
            "Expected strictly 1 Puffin DV fetch across 10 partitioned files, got {dv_fetches}"
        )
        .into());
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bench_puffin_dv_vortex_nvme(
    session: &VortexSession,
    store: Arc<dyn ObjectStore>,
    vx_obj: &ObjPath,
    abs_vx: &Path,
    vx_size: u64,
    abs_dv: &Path,
    dv_size: u64,
    cols: &[usize],
    expected_live: usize,
    iters: usize,
) -> BenchResult<f64> {
    let proj_mask = ColMask::from_indices(cols.iter().copied().map(FieldId).collect());
    let bp = Arc::new(Blueprint::compile(
        None,
        proj_mask.clone(),
        Vec::new(),
        RowSpace::Dense,
    ));
    let mut samples = Vec::with_capacity(iters);

    for iter in 0..=iters {
        let t0 = Instant::now();
        let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
        let vx_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(vx_obj.as_ref()),
            128,
            None,
            Some(vx_size),
        ));
        let dv_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named(abs_dv.to_string_lossy().as_ref()),
            16,
            None,
            Some(dv_size),
        ));

        #[cfg(unix)]
        let vx_fd = Arc::new(File::open(abs_vx)?);
        #[cfg(unix)]
        let dv_fd = Arc::new(File::open(abs_dv)?);

        // Fetch `.puffin` DV blob + Vortex footer in 1 concurrent wave through `IoScheduler`!
        let (dtype, raw_plan, dv_rowset) = {
            let scope = scheduler.scope();
            let mut dv_sess = scheduler.session(&scope);
            let mut dv_b = ReadBatchBuilder::with_capacity(1);
            dv_b.add_fetch(ReadTarget::new(
                dv_id,
                ByteRead::range(0, u32::try_from(dv_size).unwrap_or(u32::MAX)),
            ));
            let dv_batch = dv_sess.submit_batch(dv_b, Priority::Pioneer);
            scheduler.flush(&mut dv_sess, Some(&scope));

            let mut vx_sess = scheduler.session(&scope);
            let builder =
                VortexPlanBuilder::new(session.clone(), vx_id).with_initial_read_size(65_536);
            let mut open_fut = Box::pin(async {
                let mut io_cx = IoCx::new(&scheduler, &mut vx_sess, Some(&scope));
                builder.open_sans_io(Some(vx_size), &mut io_cx).await
            });

            let mut footer_plan = None;
            let mut dv_parsed = None;
            while footer_plan.is_none() || dv_parsed.is_none() {
                if footer_plan.is_none() {
                    let step = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
                        Poll::Ready(r) => Poll::Ready(Some(r)),
                        Poll::Pending => Poll::Ready(None),
                    })
                    .await;
                    if let Some(res) = step {
                        footer_plan = Some(res?);
                    }
                }
                if dv_parsed.is_none()
                    && let ReadBatchStep::Ready(res) = dv_batch.poll()
                {
                    let hs = res.map_err(|e| format!("{e}"))?;
                    let host = hs[0].as_host_opt().ok_or("missing host Puffin DV")?;
                    dv_parsed = Some(PuffinDv::parse(host.as_slice())?);
                }
                if footer_plan.is_some() && dv_parsed.is_some() {
                    break;
                }
                #[cfg(unix)]
                {
                    let mut reads = Vec::new();
                    scheduler.take_reads(usize::MAX, &mut reads);
                    for pr in reads {
                        let res = if pr.object == dv_id {
                            exec_local_pread(&dv_fd, dv_size, pr.read)
                        } else {
                            exec_local_pread(&vx_fd, vx_size, pr.read)
                        };
                        scheduler.complete(pr.id, res);
                    }
                }
            }
            let (f, p) = footer_plan.ok_or("missing footer")?;
            let dv = dv_parsed.ok_or("missing dv")?;
            (f.layout().dtype().clone(), p, dv)
        };

        // Attach sliced `RowSet::Roaring` per morsel so all 16 workers steal morsels in parallel
        // (and 100%-deleted morsels are skipped in 0 data I/O!).
        let deleted_plan = attach_dv_per_morsel(&raw_plan, &dv_rowset, &dtype);

        let stage_scope = scheduler.scope();
        let mut stage_sess = scheduler.session(&stage_scope);
        let _ = VortexPlanBuilder::prefetch_plan_reads(
            &deleted_plan,
            &proj_mask,
            &scheduler,
            &mut stage_sess,
            &stage_scope,
        )?;

        let field = build_arrow_target_field_fast(session, &dtype, cols)?;
        let scan = Arc::new(Scan::open_with_scheduler(
            deleted_plan,
            Arc::clone(&bp),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));
        let got_rows = run_scan_workers(
            scan,
            &scheduler,
            &store,
            vx_obj,
            #[cfg(unix)]
            Some((vx_fd, vx_size)),
            session,
            Some(field),
            16,
            false,
        )
        .await?;
        drop(stage_scope);
        if got_rows != expected_live {
            return Err(format!("expected {expected_live} live rows, got {got_rows}").into());
        }

        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        if iter > 0 {
            samples.push(ms);
        }
    }
    samples.sort_by(f64::total_cmp);
    Ok(samples[samples.len() / 2])
}

fn attach_dv_per_morsel(plan: &Arc<Plan>, dv: &RowSet, dtype: &DType) -> Arc<Plan> {
    let base = match plan.as_ref() {
        Plan::Zoned { data, .. } => data,
        _ => plan,
    };
    if let Plan::Concat {
        children,
        row_space,
        ..
    } = base.as_ref()
    {
        let mut out_children = Vec::with_capacity(children.len());
        let mut offset = 0u64;
        let mut kept_rows = 0u64;
        for child in children {
            let len = child.row_count();
            let win = offset..(offset + len);
            offset += len;
            let local_del = match dv.slice_to_mask(win) {
                None => RowSet::Empty,
                Some(m) if m.all_true() => continue,
                Some(m) => RowSet::from_mask(0, m),
            };
            kept_rows += len;
            if local_del.is_empty() {
                out_children.push(Arc::clone(child));
            } else {
                out_children.push(Arc::new(Plan::Deleted {
                    data: Arc::clone(child),
                    deletes: Arc::new(PosDeleteSource::preloaded(local_del)),
                }));
            }
        }
        return Arc::new(Plan::Concat {
            row_count: kept_rows,
            row_space: *row_space,
            dtype: dtype.clone(),
            children: out_children,
        });
    }
    Arc::new(Plan::Deleted {
        data: Arc::clone(base),
        deletes: Arc::new(PosDeleteSource::preloaded(dv.clone())),
    })
}

async fn bench_pruned_iceberg_zero_delete_io_s3(
    cache_dir: &Path,
    vx_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    iters: usize,
) -> BenchResult<(f64, usize, u64, ThrottledMetrics, usize)> {
    // Ensure 10 partitioned 600K-row Vortex files (`l_shipdate` partitioned across `8000..=10505`) + 10 Puffin DVs!
    let mut part_vx_paths = Vec::with_capacity(10);
    let mut part_dv_paths = Vec::with_capacity(10);
    let dv_part_blob = build_puffin_dv_blob(600_000, 6_000)?; // 1% DV per 600K partition

    let schema = Arc::new(Schema::new(vec![
        Field::new("l_shipdate", DataType::Int32, false),
        Field::new("l_discount", DataType::Float64, false),
        Field::new("l_quantity", DataType::Float64, false),
    ]));
    let discount: ArrowArrayRef = Arc::new(Float64Array::from_iter_values(
        (0..600_000usize).map(|i| f64::from(u32::try_from(i % 11).unwrap_or(0)) * 0.01),
    ));
    let quantity: ArrowArrayRef = Arc::new(Float64Array::from_iter_values(
        (0..600_000usize).map(|i| 1.0 + f64::from(u32::try_from(i % 50).unwrap_or(0))),
    ));

    for p_idx in 0..10usize {
        let vx_p = cache_dir.join(format!("ice_sf1_part_{p_idx}.vortex"));
        let dv_p = cache_dir.join(format!("ice_sf1_part_{p_idx}.puffin"));
        if !dv_p.exists() {
            std::fs::write(&dv_p, &dv_part_blob)?;
        }
        if !vx_p.exists() {
            // Partition `p_idx` covers `[8000 + p_idx*250 .. 8000 + (p_idx+1)*250)` so only partition 9 (`10250..10505`) survives `>= 10400`!
            let base = (p_idx * 600_000) as i64;
            let shipdate = Int32Array::from_iter_values((0..600_000i64).map(|off| {
                let g = base + off;
                8000 + i32::try_from((g * 2500) / 6_000_000).unwrap_or(0)
                    + i32::try_from(g % 5).unwrap_or(0)
            }));
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(shipdate),
                    Arc::clone(&discount),
                    Arc::clone(&quantity),
                ],
            )?;
            let arr = vx_session
                .arrow()
                .from_arrow_record_batch(rb, schema.as_ref())?;
            let tmp = vx_p.with_extension("vortex.tmp");
            let mut f = tokio::fs::File::create(&tmp).await?;
            vx_session
                .write_options()
                .write(&mut f, arr.to_array_stream())
                .await?;
            tokio::io::AsyncWriteExt::flush(&mut f).await?;
            std::fs::rename(&tmp, &vx_p)?;
        }
        part_vx_paths.push(std::fs::canonicalize(&vx_p)?);
        part_dv_paths.push(std::fs::canonicalize(&dv_p)?);
    }

    let dt = vx_session.arrow().from_arrow_schema(schema.as_ref())?;
    let pred = PredicateExpr::Compare {
        op: CompareOp::Gte,
        mode: CompareMode::TotalOrder,
        col: FieldId(0),
        lit: Scalar::from(10_400_i32),
    };
    let bp = Arc::new(Blueprint::compile(
        Some(&pred),
        ColMask::all(),
        Vec::new(),
        RowSpace::Dense,
    ));

    let mut samples = Vec::with_capacity(iters);
    for iter in 0..=iters {
        let th = Arc::new(ThrottledObjectStore::new(
            Arc::clone(local),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        let store: Arc<dyn ObjectStore> = Arc::clone(&th) as Arc<dyn ObjectStore>;
        let t0 = Instant::now();

        let scheduler = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let dv_fetches = Arc::new(AtomicUsize::new(0));
        let dv_bytes = Arc::new(AtomicU64::new(0));
        let mut by_id_path = Vec::with_capacity(20);
        let mut children = Vec::with_capacity(10);

        for i in 0..10 {
            let vx_sz = std::fs::metadata(&part_vx_paths[i])?.len();
            let dv_sz = std::fs::metadata(&part_dv_paths[i])?.len();
            let vx_obj =
                ObjPath::from_filesystem_path(&part_vx_paths[i]).map_err(|e| format!("{e:?}"))?;
            let dv_obj =
                ObjPath::from_filesystem_path(&part_dv_paths[i]).map_err(|e| format!("{e:?}"))?;
            let vx_id =
                scheduler.register(ObjectSpec::object_storage(vx_obj.as_ref(), Some(vx_sz)));
            let dv_id =
                scheduler.register(ObjectSpec::object_storage(dv_obj.as_ref(), Some(dv_sz)));
            by_id_path.push((vx_id, vx_obj, vx_sz));
            by_id_path.push((dv_id, dv_obj, dv_sz));

            let lazy_vx = Arc::new(Plan::Lazy(Arc::new(VortexLazyFileNode::new(
                VortexPlanBuilder::new(vx_session.clone(), vx_id).with_initial_read_size(65_536),
                600_000,
                dt.clone(),
                Some(vx_sz),
            ))));
            children.push(Arc::new(Plan::Deleted {
                data: lazy_vx,
                deletes: Arc::new(LazyObjectPuffinDvSource {
                    dv_object_id: dv_id,
                    dv_len: u32::try_from(dv_sz).unwrap_or(u32::MAX),
                    fetch_calls: Arc::clone(&dv_fetches),
                    bytes_read: Arc::clone(&dv_bytes),
                }),
            }));
        }

        let root_plan = Arc::new(Plan::Concat {
            row_count: 6_000_000,
            row_space: RowSpace::Dense,
            dtype: dt.clone(),
            children,
        });

        // Drive `Splitter` with `Blueprint(l_shipdate >= 10400)`: prunes 9 of 10 data files BEFORE touching DVs!
        let mut splitter = Scan::splitter(root_plan, 4)
            .with_scheduler(Arc::clone(&scheduler))
            .with_blueprint(Arc::clone(&bp));
        let dummy_nvme = Arc::new(AtomicU64::new(0));
        #[cfg(unix)]
        let empty_fds: Vec<(ObjectId, Arc<File>, u64)> = Vec::new();
        let splits = loop {
            match splitter.step()? {
                SplitProgress::Done(s) => break s,
                SplitProgress::Blocked(_) => {
                    pump_multi_object_scheduler(
                        &scheduler,
                        &store,
                        &by_id_path,
                        #[cfg(unix)]
                        &empty_fds,
                        &dummy_nvme,
                        true,
                    )
                    .await;
                }
            }
        };

        // Scan surviving splits!
        let split_plans: Vec<Arc<Plan>> = splits.into_iter().map(|s| s.plan).collect();
        let surv_rows_count: u64 = split_plans.iter().map(|p| p.row_count()).sum();
        let surv_root = Arc::new(Plan::Concat {
            row_count: surv_rows_count,
            row_space: RowSpace::Dense,
            dtype: dt.clone(),
            children: split_plans,
        });
        let stage_scope = scheduler.scope();
        let mut stage_sess = scheduler.session(&stage_scope);
        let _ = VortexPlanBuilder::announce_plan_reads(
            &surv_root,
            &ColMask::all(),
            &scheduler,
            &mut stage_sess,
            &stage_scope,
        )?;
        let field = build_arrow_target_field_fast(vx_session, &dt, &[0, 1, 2])?;
        let scan = Arc::new(Scan::open_with_scheduler(
            surv_root,
            Arc::clone(&bp),
            Arc::clone(&scheduler),
            OrderMode::Unordered,
        ));
        // Execute against multi-object S3 store:
        let live_rows =
            run_multi_obj_cloud_scan(scan, &scheduler, &store, &by_id_path, vx_session, field, 4)
                .await?;
        drop(stage_scope);

        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        if iter > 0 {
            samples.push((
                ms,
                dv_fetches.load(Ordering::SeqCst),
                dv_bytes.load(Ordering::SeqCst),
                th.metrics(),
                live_rows,
            ));
        }
    }
    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

// ============================================================================
// Shared Low-Level Scan & I/O Pump Helpers
// ============================================================================

async fn run_multi_obj_cloud_scan(
    scan: Arc<Scan>,
    scheduler: &Arc<IoScheduler>,
    store: &Arc<dyn ObjectStore>,
    by_id_path: &[(ObjectId, ObjPath, u64)],
    session: &VortexSession,
    target_field: Arc<Field>,
    workers_n: usize,
) -> BenchResult<usize> {
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(workers_n);
    for _ in 0..workers_n {
        let scan_w = Arc::clone(&scan);
        let sess_w = session.clone();
        let field_w = Arc::clone(&target_field);
        handles.push(tokio::task::spawn_blocking(
            move || -> vortex::error::VortexResult<usize> {
                let mut w = scan_w.worker();
                let mut exec_ctx = sess_w.create_execution_ctx();
                let unparker = Arc::new(ThreadUnparker(std::thread::current()));
                let waker = Waker::from(unparker);
                let mut rows = 0usize;
                loop {
                    let now_ns = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    match w.step(now_ns)? {
                        Progress::Batch(arr) => {
                            let arrow = arr.execute_arrow(Some(field_w.as_ref()), &mut exec_ctx)?;
                            let rb = RecordBatch::from(arrow.as_struct().clone());
                            rows += rb.num_rows();
                        }
                        Progress::Yield => {}
                        Progress::Blocked(waiter) => {
                            if !waiter.register(waker.clone()) {
                                std::thread::park();
                            }
                        }
                        Progress::Done => break,
                    }
                }
                Ok(rows)
            },
        ));
    }

    let mut in_flight = FuturesUnordered::new();
    let mut phys_reads = Vec::new();
    loop {
        let drv_waiter = scheduler.driver_waiter();
        while in_flight.len() < 64 {
            phys_reads.clear();
            scheduler.take_reads(64 - in_flight.len(), &mut phys_reads);
            if phys_reads.is_empty() {
                break;
            }
            for pr in phys_reads.drain(..) {
                let Some((_, loc, _)) = by_id_path.iter().find(|(id, _, _)| *id == pr.object)
                else {
                    continue;
                };
                let store_c = Arc::clone(store);
                let loc_c = loc.clone();
                in_flight.push(async move {
                    let res = exec_object_store_read(&store_c, &loc_c, pr.read).await;
                    (pr.id, res)
                });
            }
        }
        if !in_flight.is_empty() {
            let waiter_fut = poll_fn(|cx| {
                if drv_waiter.register(cx.waker().clone()) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            futures::pin_mut!(waiter_fut);
            match select(in_flight.next(), waiter_fut).await {
                Either::Left((Some((id, res)), _)) => scheduler.complete(id, res),
                Either::Left((None, _)) | Either::Right(((), _)) => {}
            }
        } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
            break;
        } else {
            tokio::task::yield_now().await;
        }
    }

    let mut total = 0usize;
    for h in handles {
        total += h.await??;
    }
    Ok(total)
}

#[allow(clippy::too_many_arguments)]
async fn run_scan_workers(
    scan: Arc<Scan>,
    scheduler: &Arc<IoScheduler>,
    store: &Arc<dyn ObjectStore>,
    location: &ObjPath,
    #[cfg(unix)] local_fd: Option<(Arc<File>, u64)>,
    session: &VortexSession,
    vortex_arrow_field: Option<Arc<Field>>,
    num_workers: usize,
    is_cloud: bool,
) -> BenchResult<usize> {
    let t0 = Instant::now();
    let stop_prefetch = Arc::new(AtomicBool::new(false));
    #[cfg(unix)]
    let pump_handles = if !is_cloud && let Some((ref f, flen)) = local_fd {
        let mut pumps = Vec::with_capacity(2);
        for _ in 0..2 {
            let sched_p = Arc::clone(scheduler);
            let file_p = Arc::clone(f);
            let stop_p = Arc::clone(&stop_prefetch);
            pumps.push(tokio::task::spawn_blocking(move || {
                let mut reads = Vec::with_capacity(8);
                while !stop_p.load(Ordering::Relaxed) {
                    reads.clear();
                    sched_p.take_reads(4, &mut reads);
                    if reads.is_empty() {
                        std::thread::yield_now();
                        reads.clear();
                        sched_p.take_reads(4, &mut reads);
                        if reads.is_empty() {
                            break;
                        }
                    }
                    for pr in reads.drain(..) {
                        let res = exec_local_pread(&file_p, flen, pr.read);
                        sched_p.complete(pr.id, res);
                    }
                }
            }));
        }
        pumps
    } else {
        Vec::new()
    };

    let workers_n = num_workers.max(1);
    let mut handles = Vec::with_capacity(workers_n);
    for _ in 0..workers_n {
        let scan_w = Arc::clone(&scan);
        let sess_w = session.clone();
        let field_w = vortex_arrow_field.clone();
        #[cfg(unix)]
        let fd_w = local_fd.clone();
        handles.push(tokio::task::spawn_blocking(
            move || -> vortex::error::VortexResult<usize> {
                let mut w = scan_w.worker();
                let mut exec_ctx = sess_w.create_execution_ctx();
                let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
                let unparker = Arc::new(ThreadUnparker(std::thread::current()));
                let waker = Waker::from(unparker);
                let mut rows = 0usize;
                let mut inline_reads = Vec::with_capacity(4);
                loop {
                    let now_ns = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    match w.step(now_ns)? {
                        Progress::Batch(arr) => {
                            let arrow = match field_w.as_deref() {
                                Some(f) => arr.execute_arrow(Some(f), &mut exec_ctx)?,
                                None => arr.execute_arrow_with_options(
                                    None,
                                    &export_opts,
                                    &mut exec_ctx,
                                )?,
                            };
                            let rb = RecordBatch::from(arrow.as_struct().clone());
                            rows += rb.num_rows();
                        }
                        Progress::Yield => {}
                        Progress::Blocked(waiter) => {
                            #[cfg(unix)]
                            if let Some((ref file, flen)) = fd_w {
                                inline_reads.clear();
                                scan_w.scheduler().take_reads(4, &mut inline_reads);
                                if !inline_reads.is_empty() {
                                    for pr in inline_reads.drain(..) {
                                        let res = exec_local_pread(file, flen, pr.read);
                                        scan_w.scheduler().complete(pr.id, res);
                                    }
                                    continue;
                                }
                            }
                            let _ = &mut inline_reads;
                            if !waiter.register(waker.clone()) {
                                std::thread::park();
                            }
                        }
                        Progress::Done => break,
                    }
                }
                Ok(rows)
            },
        ));
    }

    if is_cloud {
        let mut in_flight = FuturesUnordered::new();
        let mut phys_reads = Vec::new();
        loop {
            let drv_waiter = scheduler.driver_waiter();
            while in_flight.len() < 64 {
                phys_reads.clear();
                scheduler.take_reads(64 - in_flight.len(), &mut phys_reads);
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
            if !in_flight.is_empty() {
                let waiter_fut = poll_fn(|cx| {
                    if drv_waiter.register(cx.waker().clone()) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                });
                futures::pin_mut!(waiter_fut);
                match select(in_flight.next(), waiter_fut).await {
                    Either::Left((Some((id, res)), _)) => scheduler.complete(id, res),
                    Either::Left((None, _)) | Either::Right(((), _)) => {}
                }
            } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
                break;
            } else {
                tokio::task::yield_now().await;
            }
        }
    }

    let mut total_rows = 0usize;
    for h in handles {
        total_rows += h.await??;
    }
    stop_prefetch.store(true, Ordering::Relaxed);
    #[cfg(unix)]
    for ph in pump_handles {
        let _ = ph.await;
    }
    Ok(total_rows)
}

async fn drive_vortex_open_loop<F>(
    mut open_fut: std::pin::Pin<&mut F>,
    scheduler: &Arc<IoScheduler>,
    store: &Arc<dyn ObjectStore>,
    #[cfg(unix)] local_fd: Option<&File>,
    file_size: u64,
) -> vortex::error::VortexResult<(vortex_file::Footer, Arc<Plan>)>
where
    F: std::future::Future<Output = vortex::error::VortexResult<(vortex_file::Footer, Arc<Plan>)>>,
{
    loop {
        let drv = scheduler.driver_waiter();
        let step = poll_fn(|cx| match open_fut.as_mut().poll(cx) {
            Poll::Ready(r) => Poll::Ready(Some(r)),
            Poll::Pending => Poll::Ready(None),
        })
        .await;
        if let Some(res) = step {
            return res;
        }
        #[cfg(unix)]
        if let Some(f) = local_fd {
            pump_local_fd(scheduler, f, file_size);
            continue;
        }
        let n = ObjectStoreIoPump::pump_once(scheduler, store, 64).await;
        if n == 0 {
            wait_on_waiter(drv).await;
        }
    }
}

async fn drive_generic_io_future<F, T>(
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

#[cfg(unix)]
fn pump_local_fd(scheduler: &IoScheduler, file: &File, file_size: u64) {
    let mut reads = Vec::new();
    scheduler.take_reads(usize::MAX, &mut reads);
    for pr in reads {
        let res = exec_local_pread(file, file_size, pr.read);
        scheduler.complete(pr.id, res);
    }
}

async fn wait_on_waiter(waiter: scandal::Waiter) {
    poll_fn(|cx| {
        if waiter.register(cx.waker().clone()) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

fn build_arrow_target_field_fast(
    session: &VortexSession,
    dtype: &DType,
    cols: &[usize],
) -> BenchResult<Arc<Field>> {
    if let Some(sf) = dtype.as_struct_fields_opt() {
        let mut names = Vec::with_capacity(cols.len());
        let mut dtypes = Vec::with_capacity(cols.len());
        for &idx in cols {
            let name = sf.field_name(idx).ok_or("col index out of bounds")?.clone();
            let dt = sf.field_by_index(idx).ok_or("col dtype out of bounds")?;
            names.push(name);
            dtypes.push(dt);
        }
        let proj_dt = DType::Struct(
            StructFields::new(FieldNames::from(names), dtypes),
            Nullability::NonNullable,
        );
        let schema = session.arrow().to_arrow_schema(&proj_dt)?;
        Ok(Arc::new(Field::new_struct(
            "",
            schema.fields().clone(),
            false,
        )))
    } else {
        let schema = session.arrow().to_arrow_schema(dtype)?;
        Ok(Arc::new(Field::new_struct(
            "",
            schema.fields().clone(),
            false,
        )))
    }
}

fn collect_announce_reads(
    plan: &Plan,
    cols: &ColMask,
    out: &mut Vec<IoRequest>,
) -> vortex::error::VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let rows = RowSet::from_range(0..leaf.row_count());
            leaf.reads(&rows, out);
        }
        Plan::Struct { row_count, fields } => {
            let rows = RowSet::from_range(0..*row_count);
            for (_, child) in fields.fields(cols)? {
                collect_leaf_reads(&child, &rows, out);
            }
        }
        Plan::Zoned { data, .. } | Plan::Deleted { data, .. } => {
            collect_announce_reads(data, cols, out)?;
        }
        Plan::Concat { children, .. } => {
            for c in children {
                collect_announce_reads(c, cols, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            let c_rows = RowSet::from_range(0..codes.row_count());
            collect_leaf_reads(codes, &c_rows, out);
            let v_rows = RowSet::from_range(0..values.row_count());
            collect_leaf_reads(values, &v_rows, out);
        }
        _ => {}
    }
    Ok(())
}

fn collect_leaf_reads(plan: &Plan, rows: &RowSet, out: &mut Vec<IoRequest>) {
    match plan {
        Plan::Leaf(leaf) => leaf.reads(rows, out),
        Plan::Dict { codes, values, .. } => {
            collect_leaf_reads(codes, rows, out);
            let v_rows = RowSet::from_range(0..values.row_count());
            collect_leaf_reads(values, &v_rows, out);
        }
        _ => {}
    }
}

#[cfg(unix)]
fn exec_local_pread(
    file: &File,
    file_len: u64,
    read: ByteRead,
) -> Result<ReadResult, Arc<vortex::error::VortexError>> {
    let (offset, length, align, obj_len) = match read {
        ByteRead::Range {
            offset,
            len,
            alignment,
        } => (offset, usize::try_from(len).unwrap_or(0), alignment, None),
        ByteRead::Suffix { len } => {
            let l = u64::from(len).min(file_len);
            (
                file_len.saturating_sub(l),
                usize::try_from(l).unwrap_or(0),
                read.alignment(),
                Some(file_len),
            )
        }
    };
    let mut buf = vortex::buffer::ByteBufferMut::zeroed_aligned(length, align);
    file.read_exact_at(buf.as_mut_slice(), offset)
        .map_err(|e| Arc::new(vortex::error::vortex_err!("pread error: {e}")))?;
    Ok(ReadResult::new(
        BufferHandle::new_host(buf.freeze()),
        obj_len,
    ))
}

async fn prime_s3_bdp(
    throttled: &Arc<ThrottledObjectStore>,
    sample_path: &ObjPath,
    sample_size: u64,
) -> BenchResult {
    // Drain `ThrottledObjectStore`'s initial 100 MiB pre-filled burst down to 1 physical BDP
    // (`50 ms × 100 MiB/s = 5 MiB`) so every measured transfer obeys real steady-state NIC bandwidth!
    let chunk = sample_size.clamp(1, 5 * 1024 * 1024);
    let target_drain = S3_BW_BYTES_PER_SEC;
    let count = target_drain.div_ceil(chunk);
    let mut futs = FuturesUnordered::new();
    for _ in 0..count {
        let th_c = Arc::clone(throttled);
        let p_c = sample_path.clone();
        futs.push(async move { th_c.get_range(&p_c, 0..chunk).await });
    }
    while let Some(res) = futs.next().await {
        let _ = res?;
    }
    throttled.reset_metrics();
    Ok(())
}

async fn exec_object_store_read(
    store: &Arc<dyn ObjectStore>,
    loc: &ObjPath,
    read: ByteRead,
) -> Result<ReadResult, Arc<vortex::error::VortexError>> {
    match read {
        ByteRead::Range {
            offset,
            len,
            alignment,
        } => {
            let end = offset.saturating_add(u64::from(len));
            let bytes = store
                .get_range(loc, offset..end)
                .await
                .map_err(|e| Arc::new(vortex::error::vortex_err!("{e}")))?;
            let bb = vortex::buffer::ByteBuffer::from(bytes).aligned(alignment);
            Ok(ReadResult::new(BufferHandle::new_host(bb), None))
        }
        ByteRead::Suffix { len } => {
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
            Ok(ReadResult::new(BufferHandle::new_host(bb), Some(meta.size)))
        }
    }
}
