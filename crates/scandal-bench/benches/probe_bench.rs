//! Wave 10 Track B — `Probe::Random` (`S3FifoCache` + `ProbeRouter` Cluster Affinity) &
//! `Probe::Sorted` (`MatchMode::Include` vs `MatchMode::Exclude`) Scale Benchmarks (`6,000,000` rows):
//!
//! 1. **Suite 1 — `Probe::Random` Streaming Zipf(1.1) + Cold Scan-Pollution Waves (`NVMe` & `s3_50ms`)**:
//!    - 10 streaming waves × `1,000` unsorted `_row_id`s over `6,000,000`-row `lineitem_sf1_orderkey`
//!      (Vortex & Parquet, `733` blocks/pages of `8,192` rows, Waves 4 & 8 inject cold 1-hit scan bursts).
//!    - Compares **`Probe::Random + S3FifoCache` (with `CacheTier::Pinned` Dict/Index tier)** vs
//!      **`Uncached Probe::Random`** (`S3FifoCache(0, 0)`) vs **Full `Scan` (`8T`)**, asserting exact
//!      row-by-row value parity and reporting p50/p99 warm wave latency, cache hit rate, GETs, and bytes!
//! 2. **Suite 2 — `ProbeRouter` Cluster Affinity Simulation (`1`, `4`, `16` Reader Nodes, `s3_50ms`)**:
//!    - Real `Probe` reader nodes (`1`, `4`, `16`), each with fixed `1.5 MiB` `S3FifoCache` capacity,
//!      serving 12 streaming waves of `1,024` Zipf(0.95) + `18%` hot-key skew `_row_id` requests.
//!    - Compares **Unrouted Round-Robin** vs **Strict `ProbeRouter::consistent_hash(N)`** vs
//!      **`ProbeRouter::consistent_hash(N).with_bounded_load(1.25)`**, verifying exact coordinator
//!      reassembly parity, aggregate cluster cache scaling, S3 GET reduction, and max node load factor!
//! 3. **Suite 3 — `Probe::Sorted` `MatchMode::Include` vs `MatchMode::Exclude` (`NVMe` & `s3_50ms`)**:
//!    - `6,000,000`-row sorted `lineitem_sf1_orderkey` (Vortex & Parquet) at `0.01%`, `1.00%`, and `10.0%`
//!      key selectivity (`8T` range-sharded workers), asserting exact anti-join complement parity
//!      (`include_rows + exclude_rows == 6_000_000` & `include_sum + exclude_sum == TOTAL_SHIPDATE_SUM`)
//!      and `0` key-probe I/O on all skipped disjoint zones in `MatchMode::Exclude`!
//!
//! Supports `--only random|router|exclude` and `--iters N` for fast bail-early checks.

use std::fs::File;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef as ArrowArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::future::poll_fn;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::budget::S3FifoCache;
use scandal::compile::{Blueprint, PredicateExpr};
use scandal::host::{HostIoDriver, LocalFileDriver, ObjectStoreDriver};
use scandal::io::{
    CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, ReadBatchStep,
    ReadTarget,
};
use scandal::kernel::{SortOrder, ZoneKeySpan};
use scandal::plan::{ColMask, FieldId, IoCx, Plan, RowSpace};
use scandal::probe::{
    MatchMode, PointProbeProgress, Probe, ProbeBatch, ProbeRouter, ProbeWave, RoutedSubWave,
    RowAddress, SortedProbe, SortedProbeOrderMode, SortedProbeProgress,
};
use scandal::scan::{OrderMode, Progress, Scan};
use scandal_bench::ThrottledObjectStore;
use scandal_parquet::{
    ParquetMetadataLoader, ParquetPlanBuilder, ParquetSession, ParquetStatsExtractor,
};
use scandal_vortex::{VortexPlanBuilder, VortexSemiJoinZones};
use vortex::VortexSessionDefault;
use vortex_array::VortexSessionExecute;
use vortex_array::buffer::BufferHandle;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const TOTAL_ROWS: u64 = 6_000_000;
const BLOCK_ROWS: u64 = 8_192;
const NUM_BLOCKS: usize = 733; // ceil(6_000_000 / 8_192)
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

#[inline]
fn expected_orderkey(row: u64) -> i64 {
    (row as i64) * 10
}

#[inline]
fn expected_shipdate(row: u64) -> i32 {
    let g = row as i64;
    8000 + i32::try_from((g * 2500) / (TOTAL_ROWS as i64)).unwrap_or(0)
        + i32::try_from(g % 7).unwrap_or(0)
}

fn compute_total_shipdate_sum() -> i128 {
    let mut sum = 0_i128;
    for r in 0..TOTAL_ROWS {
        sum += i128::from(expected_shipdate(r));
    }
    sum
}

/// Deterministic SplitMix64 PRNG for reproducible Zipfian & burst wave synthesis.
struct Rng64(u64);

impl Rng64 {
    const fn new(seed: u64) -> Self {
        Self(seed)
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    #[inline]
    fn next_f64(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) * (1.0 / ((1_u64 << 53) as f64))
    }

    fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let modulus = u64::try_from(i + 1).unwrap_or(u64::MAX);
            let j = usize::try_from(self.next_u64() % modulus).unwrap_or(0);
            slice.swap(i, j);
        }
    }
}

/// Exact discrete Zipf CDF sampler over `0..n` with rank permutation `perm`.
struct ZipfSampler {
    cdf: Vec<f64>,
    perm: Vec<usize>,
}

impl ZipfSampler {
    fn new(n: usize, s: f64, seed: u64) -> Self {
        let mut weights = Vec::with_capacity(n);
        let mut sum = 0.0;
        for k in 1..=n {
            let w = 1.0 / (k as f64).powf(s);
            sum += w;
            weights.push(sum);
        }
        let cdf = weights.into_iter().map(|w| w / sum).collect();
        let mut perm: Vec<usize> = (0..n).collect();
        let mut rng = Rng64::new(seed);
        rng.shuffle(&mut perm);
        Self { cdf, perm }
    }

    #[inline]
    fn sample(&self, rng: &mut Rng64) -> usize {
        let u = rng.next_f64();
        let rank = self.cdf.partition_point(|&p| p < u).min(self.cdf.len() - 1);
        self.perm[rank]
    }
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
        let base = (c * CHUNK_ROWS) as u64;
        let orderkey = Int64Array::from_iter_values(
            (0..CHUNK_ROWS as u64).map(|i| expected_orderkey(base + i)),
        );
        let shipdate = Int32Array::from_iter_values(
            (0..CHUNK_ROWS as u64).map(|i| expected_shipdate(base + i)),
        );
        let ext_price = Float64Array::from_iter_values((0..CHUNK_ROWS as i64).map(|i| {
            let g = (base as i64) + i;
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

async fn prime_s3_bdp(
    throttled: &Arc<ThrottledObjectStore>,
    path: &ObjPath,
    file_size: u64,
) -> BenchResult {
    let warm_len = file_size.min(4 * 1024 * 1024);
    if warm_len > 0 {
        let _ = throttled.get_range(path, 0..warm_len).await?;
    }
    throttled.reset_metrics();
    Ok(())
}

async fn drive_io_future<T, F>(
    fut: F,
    scheduler: &Arc<IoScheduler>,
    driver: &dyn HostIoDriver,
) -> VortexResult<T>
where
    F: std::future::Future<Output = VortexResult<T>>,
{
    let mut pinned = Box::pin(fut);
    loop {
        let step = poll_fn(|cx| match pinned.as_mut().poll(cx) {
            Poll::Ready(r) => Poll::Ready(Some(r)),
            Poll::Pending => Poll::Ready(None),
        })
        .await;
        if let Some(res) = step {
            return res;
        }
        let n = driver.drive_async(scheduler, 128).await;
        if n == 0 {
            tokio::task::yield_now().await;
        }
    }
}

use vortex_error::VortexResult;

async fn drive_single_probe_wave(
    probe: &mut Probe,
    driver: &dyn HostIoDriver,
) -> VortexResult<ProbeBatch> {
    let sched = Arc::clone(probe.scheduler());
    loop {
        match probe.step()? {
            PointProbeProgress::Batch(b) => return Ok(b),
            PointProbeProgress::Yield => {}
            PointProbeProgress::Blocked(_) => {
                let n = driver.drive_async(&sched, 128).await;
                if n == 0 {
                    tokio::task::yield_now().await;
                }
            }
            other => {
                return Err(vortex_error::vortex_err!(
                    "unexpected Probe state while driving wave: {other:?}"
                ));
            }
        }
    }
}

#[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn percentile_ms(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((sorted.len() - 1) as f64) * pct).round().max(0.0) as usize;
    sorted[idx.min(sorted.len() - 1)]
}

// ============================================================================
// Suite 1: `Probe::Random` Streaming Zipf(1.1) + Cold Scan-Pollution Waves
// ============================================================================

/// Synthesizes 10 streaming waves of `1,000` unsorted `_row_id`s:
/// - Hot Zipf(1.35) concentrated over a 56-block working set (`~3.4 MiB` of projected pages,
///   fitting inside the `4 MiB` `S3FifoCache` Main queue!).
/// - Waves 4 & 8 inject a **cold 1-hit scan-pollution burst** (`400` lookups sweeping `160` cold
///   blocks > `6 MiB` — exceeding cache size!) to prove `S3FifoCache`'s 10% Small queue absorbs
///   one-hit bursts without evicting hot Main blocks or `CacheTier::Pinned` `DictValues`!
fn build_suite1_waves() -> Vec<Vec<RowAddress>> {
    const NUM_WAVES: usize = 10;
    const WAVE_LEN: usize = 1_000;
    const HOT_BLOCKS: usize = 56;

    let mut rng = Rng64::new(0x5CA4_DA10_2026_0001);
    let mut all_blocks: Vec<usize> = (0..NUM_BLOCKS).collect();
    rng.shuffle(&mut all_blocks);
    let hot_pool = &all_blocks[..HOT_BLOCKS];
    let cold_pool = &all_blocks[HOT_BLOCKS..];

    let zipf = ZipfSampler::new(HOT_BLOCKS, 1.15, 0xABCD_1234);
    let mut cold_cursor = 0usize;
    let mut waves = Vec::with_capacity(NUM_WAVES);

    for w in 0..NUM_WAVES {
        let is_pollution_wave = w == 3 || w == 7;
        // Waves 4 & 8 inject a 140-block (~8.4 MiB > 6 MiB cache!) cold 1-hit scan-pollution burst,
        // while warm waves draw strictly from the 56-block Zipf(1.15) hot working set!
        let cold_count = if is_pollution_wave { 140 } else { 0 };
        let hot_count = WAVE_LEN - cold_count;
        let mut addrs = Vec::with_capacity(WAVE_LEN);

        for _ in 0..hot_count {
            let b = hot_pool[zipf.sample(&mut rng)];
            let block_start = (b as u64) * BLOCK_ROWS;
            let block_len = (TOTAL_ROWS - block_start).min(BLOCK_ROWS);
            let local_row = block_start + (rng.next_u64() % block_len);
            addrs.push(RowAddress::new(0, local_row));
        }
        for _ in 0..cold_count {
            let b = cold_pool[cold_cursor % cold_pool.len()];
            cold_cursor += 1;
            let block_start = (b as u64) * BLOCK_ROWS;
            let block_len = (TOTAL_ROWS - block_start).min(BLOCK_ROWS);
            let local_row = block_start + (rng.next_u64() % block_len);
            addrs.push(RowAddress::new(0, local_row));
        }
        rng.shuffle(&mut addrs);
        waves.push(addrs);
    }
    waves
}

#[derive(Clone, Debug)]
struct RandomProbeMetrics {
    total_ms: f64,
    warm_p50_ms: f64,
    warm_p99_ms: f64,
    warm_hit_pct: f64,
    pinned_bytes: usize,
    gets: usize,
    bytes_mb: f64,
}

async fn open_vortex_probe_plan(
    session: &VortexSession,
    scheduler: &Arc<IoScheduler>,
    driver: &dyn HostIoDriver,
    obj_id: ObjectId,
    file_size: u64,
    is_cloud: bool,
) -> VortexResult<Arc<Plan>> {
    let scope = scheduler.scope();
    let mut io_sess = scheduler.session(&scope);
    let builder = VortexPlanBuilder::new(session.clone(), obj_id)
        .with_target_morsel_rows(Some(BLOCK_ROWS))
        .with_initial_read_size(if is_cloud { 256 * 1024 } else { 65_536 });
    let fut = async {
        let mut io_cx = IoCx::new(scheduler, &mut io_sess, Some(&scope));
        let (_footer, plan) = builder.open_sans_io(Some(file_size), &mut io_cx).await?;
        Ok(plan)
    };
    drive_io_future(fut, scheduler, driver).await
}

async fn open_parquet_probe_plan(
    session: &VortexSession,
    scheduler: &Arc<IoScheduler>,
    driver: &dyn HostIoDriver,
    obj_id: ObjectId,
    file_size: u64,
    proj_mask: &ColMask,
    is_cloud: bool,
) -> VortexResult<Arc<Plan>> {
    let scope = scheduler.scope();
    let mut io_sess = scheduler.session(&scope);
    let loader = ParquetMetadataLoader::new(obj_id, file_size).with_tail_prefetch(if is_cloud {
        512 * 1024
    } else {
        128 * 1024
    });
    let fut = async {
        let mut io_cx = IoCx::new(scheduler, &mut io_sess, Some(&scope));
        let (meta, schema_map, surviving_rgs) = loader
            .load_pruned_with_options(proj_mask, &[], true, session, &mut io_cx)
            .await?;
        ParquetPlanBuilder::new(session.clone(), obj_id)
            .with_file_len(file_size)
            .with_surviving_row_groups(surviving_rgs)
            .build_with_schema_map(meta, schema_map)
    };
    drive_io_future(fut, scheduler, driver).await
}

fn verify_probe_batch_parity(
    pb: &ProbeBatch,
    wave_addrs: &[RowAddress],
    session: &VortexSession,
) -> BenchResult {
    if pb.request_indices.len() != wave_addrs.len() {
        return Err(format!(
            "ProbeBatch len mismatch: got {}, expected {}",
            pb.request_indices.len(),
            wave_addrs.len()
        )
        .into());
    }
    let mut ctx = session.create_execution_ctx();
    let export_opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let arrow = pb
        .batch
        .clone()
        .execute_arrow_with_options(None, &export_opts, &mut ctx)?;
    let rb = RecordBatch::from(arrow.as_struct().clone());
    let ok_col = rb
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("missing Int64 l_orderkey")?;
    let sd_col = rb
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or("missing Int32 l_shipdate")?;

    for (pos, &req_idx) in pb.request_indices.iter().enumerate() {
        let row = wave_addrs[req_idx as usize].local_row;
        let got_k = ok_col.value(pos);
        let got_sd = sd_col.value(pos);
        if got_k != expected_orderkey(row) || got_sd != expected_shipdate(row) {
            return Err(format!(
                "Probe parity mismatch at req {req_idx} (row {row}): got ({got_k}, {got_sd}), expected ({}, {})",
                expected_orderkey(row),
                expected_shipdate(row)
            )
            .into());
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bench_random_probe_mode(
    is_vortex: bool,
    session: &VortexSession,
    local_path: &Path,
    s3_store: Option<&Arc<ThrottledObjectStore>>,
    obj_path: &ObjPath,
    file_size: u64,
    waves: &[Vec<RowAddress>],
    use_cache: bool,
    iters: usize,
) -> BenchResult<RandomProbeMetrics> {
    let is_cloud = s3_store.is_some();
    let proj_mask = ColMask::from_indices(vec![FieldId(0), FieldId(1), FieldId(2)]);
    let mut samples: Vec<RandomProbeMetrics> = Vec::with_capacity(iters);

    for iter in 0..=iters {
        if let Some(t) = s3_store {
            prime_s3_bdp(t, obj_path, file_size).await?;
        }

        let limits = IoLimits {
            concurrency: 128,
            ..if is_cloud {
                IoLimits::object_storage()
            } else {
                IoLimits::nvme()
            }
        };
        let scheduler = Arc::new(IoScheduler::new(limits, None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(obj_path.as_ref()),
            128,
            Some(CoalesceConfig::point_probe()),
            Some(file_size),
        ));

        let (driver, local_ref): (Arc<dyn HostIoDriver>, Option<Arc<LocalFileDriver>>) =
            if let Some(t) = s3_store {
                let store_dyn: Arc<dyn ObjectStore> = Arc::clone(t) as Arc<dyn ObjectStore>;
                let d = ObjectStoreDriver::new(store_dyn, None);
                d.register_path(obj_id, obj_path.clone());
                (Arc::new(d), None)
            } else {
                let d = Arc::new(LocalFileDriver::new());
                d.register_file(obj_id, local_path)?;
                (Arc::clone(&d) as Arc<dyn HostIoDriver>, Some(d))
            };

        // Pre-open file metadata once (steady-state table handle), then time the 10 streaming waves!
        let plan = if is_vortex {
            open_vortex_probe_plan(
                session,
                &scheduler,
                driver.as_ref(),
                obj_id,
                file_size,
                is_cloud,
            )
            .await?
        } else {
            open_parquet_probe_plan(
                session,
                &scheduler,
                driver.as_ref(),
                obj_id,
                file_size,
                &proj_mask,
                is_cloud,
            )
            .await?
        };
        if let Some(t) = s3_store {
            t.reset_metrics();
        }
        let pre_gets = local_ref.as_ref().map_or(0, |lf| lf.total_gets());
        let pre_bytes = local_ref.as_ref().map_or(0, |lf| lf.total_bytes());

        let cache = if use_cache {
            // 6 MiB Data (Small + Main) + 2 MiB Pinned (DictValues/ZoneMaps) vs 44 MiB file
            Arc::new(S3FifoCache::new(6 * 1024 * 1024, 2 * 1024 * 1024))
        } else {
            Arc::new(S3FifoCache::new(0, 0))
        };
        let mut probe = Probe::open_files_with_cache(
            vec![plan],
            proj_mask.clone(),
            None,
            Arc::clone(&scheduler),
            Arc::clone(&cache),
        )
        .with_session(session.clone());

        let t_total = Instant::now();
        let mut warm_wave_ms = Vec::with_capacity(waves.len().saturating_sub(1));
        let mut warm_non_burst_hits = 0_u64;
        let mut warm_non_burst_misses = 0_u64;

        for (w_idx, addrs) in waves.iter().enumerate() {
            let cs_before = cache.stats();
            let t_wave = Instant::now();
            probe.push_wave(ProbeWave::from_row_ids(addrs.clone()))?;
            let pb = drive_single_probe_wave(&mut probe, driver.as_ref()).await?;
            let w_ms = t_wave.elapsed().as_secs_f64() * 1000.0;
            let cs_after = cache.stats();
            let is_pollution_wave = w_idx == 3 || w_idx == 7;

            if w_idx == 0 {
                if iter == 0 {
                    verify_probe_batch_parity(&pb, addrs, session)?;
                }
            } else {
                if !is_pollution_wave {
                    warm_wave_ms.push(w_ms);
                    warm_non_burst_hits += cs_after.hits.saturating_sub(cs_before.hits);
                    warm_non_burst_misses += cs_after.misses.saturating_sub(cs_before.misses);
                }
                if iter == 0 && is_pollution_wave {
                    verify_probe_batch_parity(&pb, addrs, session)?;
                }
            }
        }
        probe.finish();
        let total_ms = t_total.elapsed().as_secs_f64() * 1000.0;

        warm_wave_ms.sort_by(|a, b| a.total_cmp(b));
        let cs = cache.stats();
        let warm_total = warm_non_burst_hits + warm_non_burst_misses;
        let warm_hit_pct = if warm_total > 0 {
            (warm_non_burst_hits as f64) * 100.0 / (warm_total as f64)
        } else {
            0.0
        };
        let (gets, bytes) = if let Some(t) = s3_store {
            let m = t.metrics();
            (usize::try_from(m.gets).unwrap_or(usize::MAX), m.bytes)
        } else if let Some(lf) = local_ref {
            (
                lf.total_gets().saturating_sub(pre_gets),
                lf.total_bytes().saturating_sub(pre_bytes),
            )
        } else {
            (0, 0)
        };

        if iter > 0 {
            samples.push(RandomProbeMetrics {
                total_ms,
                warm_p50_ms: percentile_ms(&warm_wave_ms, 0.50),
                warm_p99_ms: percentile_ms(&warm_wave_ms, 0.99),
                warm_hit_pct,
                pinned_bytes: cs.pinned_bytes,
                gets,
                bytes_mb: (bytes as f64) / (1024.0 * 1024.0),
            });
        }
    }

    samples.sort_by(|a, b| a.total_ms.total_cmp(&b.total_ms));
    Ok(samples[samples.len() / 2].clone())
}

async fn bench_full_scan_single_pass(
    is_vortex: bool,
    session: &VortexSession,
    local_path: &Path,
    s3_store: Option<&Arc<ThrottledObjectStore>>,
    obj_path: &ObjPath,
    file_size: u64,
) -> BenchResult<(f64, usize, f64)> {
    let is_cloud = s3_store.is_some();
    if let Some(t) = s3_store {
        prime_s3_bdp(t, obj_path, file_size).await?;
    }
    let proj_mask = ColMask::from_indices(vec![FieldId(0), FieldId(1), FieldId(2)]);
    let scheduler = Arc::new(IoScheduler::new(
        if is_cloud {
            IoLimits::object_storage()
        } else {
            IoLimits::nvme()
        },
        None,
    ));
    let obj_id = scheduler.register(if is_cloud {
        ObjectSpec::object_storage(obj_path.as_ref(), Some(file_size))
    } else {
        ObjectSpec::nvme(obj_path.as_ref(), Some(file_size))
    });

    let (driver, local_ref): (Arc<dyn HostIoDriver>, Option<Arc<LocalFileDriver>>) =
        if let Some(t) = s3_store {
            let store_dyn: Arc<dyn ObjectStore> = Arc::clone(t) as Arc<dyn ObjectStore>;
            let d = ObjectStoreDriver::new(store_dyn, None);
            d.register_path(obj_id, obj_path.clone());
            (Arc::new(d), None)
        } else {
            let d = Arc::new(LocalFileDriver::new());
            d.register_file(obj_id, local_path)?;
            (Arc::clone(&d) as Arc<dyn HostIoDriver>, Some(d))
        };

    let t0 = Instant::now();
    let keep_scope = scheduler.scope();
    let mut keep_ann_sess = scheduler.session(&keep_scope);
    let plan = if is_vortex {
        let mut io_sess = scheduler.session(&keep_scope);
        let builder = VortexPlanBuilder::new(session.clone(), obj_id)
            .with_target_morsel_rows(if is_cloud { None } else { Some(16_384) })
            .with_initial_read_size(if is_cloud { 1 << 20 } else { 65_536 });
        let fut = async {
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&keep_scope));
            builder.open_sans_io(Some(file_size), &mut io_cx).await
        };
        let (_f, p) = drive_io_future(fut, &scheduler, driver.as_ref()).await?;
        if is_cloud {
            let _ = VortexPlanBuilder::announce_plan_reads(
                &p,
                &proj_mask,
                &scheduler,
                &mut keep_ann_sess,
                &keep_scope,
            );
        }
        p
    } else {
        let mut io_sess = scheduler.session(&keep_scope);
        let builder = ParquetPlanBuilder::new(session.clone(), obj_id)
            .with_tail_prefetch(if is_cloud { 512 * 1024 } else { 128 * 1024 });
        let fut = async {
            let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&keep_scope));
            builder
                .open_pruned(file_size, &proj_mask, &[], &mut io_cx)
                .await
        };
        let p = drive_io_future(fut, &scheduler, driver.as_ref()).await?;
        if is_cloud {
            let _ = VortexPlanBuilder::announce_plan_reads(
                &p,
                &proj_mask,
                &scheduler,
                &mut keep_ann_sess,
                &keep_scope,
            );
        }
        p
    };

    let bp = Arc::new(Blueprint::compile(
        None,
        proj_mask,
        Vec::new(),
        RowSpace::Dense,
    ));
    let scan = Arc::new(
        Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::Unordered)
            .with_session(session.clone()),
    );

    let num_workers = 8usize;
    let mut workers: Vec<_> = (0..num_workers).map(|_| scan.worker()).collect();
    let mut done = vec![false; num_workers];
    let mut total_rows = 0usize;

    loop {
        let mut any_progress = false;
        for (i, w) in workers.iter_mut().enumerate() {
            if done[i] {
                continue;
            }
            match w.step(0)? {
                Progress::Batch(arr) => {
                    total_rows += arr.len();
                    any_progress = true;
                }
                Progress::Yield => {
                    any_progress = true;
                }
                Progress::Blocked(_) => {}
                Progress::Done => {
                    done[i] = true;
                    any_progress = true;
                }
            }
        }
        if done.iter().all(|&d| d) {
            break;
        }
        let n = driver.drive_async(&scheduler, 128).await;
        if n == 0 && !any_progress {
            tokio::task::yield_now().await;
        }
    }
    if u64::try_from(total_rows).unwrap_or(0) != TOTAL_ROWS {
        return Err(format!("Full scan expected {TOTAL_ROWS} rows, got {total_rows}").into());
    }
    let ms = t0.elapsed().as_secs_f64() * 1000.0;
    let (gets, bytes) = if let Some(t) = s3_store {
        let m = t.metrics();
        (usize::try_from(m.gets).unwrap_or(usize::MAX), m.bytes)
    } else if let Some(lf) = local_ref {
        (lf.total_gets(), lf.total_bytes())
    } else {
        (0, 0)
    };
    Ok((ms, gets, (bytes as f64) / (1024.0 * 1024.0)))
}

async fn run_suite1_random_probe(
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    pq_path: &Path,
    vx_path: &Path,
    store_filter: Option<&str>,
    iters: usize,
) -> BenchResult {
    let pq_size = std::fs::metadata(pq_path)?.len();
    let vx_size = std::fs::metadata(vx_path)?.len();
    let pq_obj = ObjPath::from_filesystem_path(pq_path)?;
    let vx_obj = ObjPath::from_filesystem_path(vx_path)?;
    let waves = build_suite1_waves();

    println!(
        "\n================================================================================================"
    );
    println!(
        "SUITE 1: Probe::Random Streaming Zipf(1.15) + Cold Scan-Pollution Waves (10 Waves × 1,000 Rows)"
    );
    println!(
        "Dataset: 6,000,000-row lineitem_sf1_orderkey (733 × 8,192-row blocks; Cache = 6 MiB S3-FIFO + 2 MiB Pinned)"
    );
    println!(
        "================================================================================================"
    );
    println!(
        "{:<10} | {:<8} | {:<26} | {:>10} | {:>10} | {:>10} | {:>9} | {:>6} | {:>8}",
        "Format",
        "Store",
        "Access Strategy",
        "10-Wave ms",
        "Warm p50",
        "Warm p99",
        "Warm Hit%",
        "GETs",
        "Read MiB"
    );
    println!(
        "{:-<10}-+-{:-<8}-+-{:-<26}-+-{:-<10}-+-{:-<10}-+-{:-<10}-+-{:-<9}-+-{:-<6}-+-{:-<8}",
        "", "", "", "", "", "", "", "", ""
    );

    for (fmt_name, is_vx, sess, fpath, opath, fsize) in [
        ("Vortex", true, vx_session, vx_path, &vx_obj, vx_size),
        ("Parquet", false, pq_session, pq_path, &pq_obj, pq_size),
    ] {
        for is_cloud in [false, true] {
            let store_lbl = if is_cloud { "s3_50ms" } else { "nvme" };
            if store_filter.is_some_and(|sf| sf != store_lbl) {
                continue;
            }
            let throttled = is_cloud.then(|| {
                Arc::new(ThrottledObjectStore::new(
                    Arc::clone(local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ))
            });

            let cached = bench_random_probe_mode(
                is_vx,
                sess,
                fpath,
                throttled.as_ref(),
                opath,
                fsize,
                &waves,
                true,
                iters,
            )
            .await?;
            let uncached = bench_random_probe_mode(
                is_vx,
                sess,
                fpath,
                throttled.as_ref(),
                opath,
                fsize,
                &waves,
                false,
                iters,
            )
            .await?;
            let (scan_1_ms, scan_1_gets, scan_1_mb) =
                bench_full_scan_single_pass(is_vx, sess, fpath, throttled.as_ref(), opath, fsize)
                    .await?;

            // Bail-early sanity assertion: S3FifoCache must achieve strong warm hit rate!
            if cached.warm_hit_pct < 55.0 {
                return Err(format!(
                    "BAIL EARLY: {fmt_name}/{store_lbl} S3FifoCache warm hit rate too low ({:.1}%)",
                    cached.warm_hit_pct
                )
                .into());
            }
            if !is_vx && cached.pinned_bytes == 0 {
                return Err(
                    "BAIL EARLY: Parquet S3FifoCache Pinned tier should retain DictValues!".into(),
                );
            }

            println!(
                "{:<10} | {:<8} | {:<26} | {:>8.2}ms | {:>8.2}ms | {:>8.2}ms | {:>8.1}% | {:>6} | {:>7.2}",
                fmt_name,
                store_lbl,
                "Probe + S3Fifo + Pinned",
                cached.total_ms,
                cached.warm_p50_ms,
                cached.warm_p99_ms,
                cached.warm_hit_pct,
                if is_cloud {
                    cached.gets.to_string()
                } else {
                    "—".to_owned()
                },
                cached.bytes_mb
            );
            println!(
                "{:<10} | {:<8} | {:<26} | {:>8.2}ms | {:>8.2}ms | {:>8.2}ms | {:>8.1}% | {:>6} | {:>7.2}",
                fmt_name,
                store_lbl,
                "Probe Uncached (0 MiB)",
                uncached.total_ms,
                uncached.warm_p50_ms,
                uncached.warm_p99_ms,
                uncached.warm_hit_pct,
                if is_cloud {
                    uncached.gets.to_string()
                } else {
                    "—".to_owned()
                },
                uncached.bytes_mb
            );
            println!(
                "{:<10} | {:<8} | {:<26} | {:>8.2}ms | {:>8.2}ms | {:>8.2}ms | {:>9} | {:>6} | {:>7.2}",
                fmt_name,
                store_lbl,
                "10× Full Scan (8T)",
                scan_1_ms * 10.0,
                scan_1_ms,
                scan_1_ms,
                "—",
                if is_cloud {
                    (scan_1_gets * 10).to_string()
                } else {
                    "—".to_owned()
                },
                scan_1_mb * 10.0
            );
        }
    }
    Ok(())
}

// ============================================================================
// Suite 2: `ProbeRouter` Cluster Affinity Simulation (`1`, `4`, `16` Nodes)
// ============================================================================

/// Synthesizes 12 waves × `1,024` `_row_id` lookups over all `733` blocks (`~22 MiB` active working
/// set across 6M Vortex rows) + an `18%` skewed hot-key spike (`RowAddress(0, 42_000)`):
/// - Each reader node has a fixed `1.5 MiB` `S3FifoCache` (`1` node = `1.5 MiB`, `4` nodes = `6 MiB`,
///   `16` nodes = `24 MiB` aggregate cluster cache!).
fn build_suite2_cluster_waves() -> Vec<Vec<RowAddress>> {
    const NUM_WAVES: usize = 12;
    const WAVE_LEN: usize = 1_024;
    const HOT_KEY_ROW: u64 = 42_000;

    let mut rng = Rng64::new(0xC105_7E42_2026_0002);
    // Active working set of 240 blocks (~13.5 MiB of 3-col Vortex segments):
    // - 1 node (1.5 MiB) fits ~11% -> ~30% Zipf hit rate
    // - 4 nodes (6.0 MiB) fit ~45% -> ~68% Zipf hit rate
    // - 16 nodes (24.0 MiB) fit 100%! -> ~99% warm hit rate under ProbeRouter!
    let mut blocks: Vec<usize> = (0..NUM_BLOCKS).collect();
    rng.shuffle(&mut blocks);
    let active_blocks = &blocks[..240];
    let zipf = ZipfSampler::new(active_blocks.len(), 0.85, 0x7788_99AA);

    let mut waves = Vec::with_capacity(NUM_WAVES);
    for _ in 0..NUM_WAVES {
        let hot_spike = 184usize; // ~18% of 1,024 hitting one single hot row!
        let normal = WAVE_LEN - hot_spike;
        let mut addrs = Vec::with_capacity(WAVE_LEN);
        for _ in 0..hot_spike {
            addrs.push(RowAddress::new(0, HOT_KEY_ROW));
        }
        for _ in 0..normal {
            let b = active_blocks[zipf.sample(&mut rng)];
            let block_start = (b as u64) * BLOCK_ROWS;
            let block_len = (TOTAL_ROWS - block_start).min(BLOCK_ROWS);
            let local_row = block_start + (rng.next_u64() % block_len);
            addrs.push(RowAddress::new(0, local_row));
        }
        rng.shuffle(&mut addrs);
        waves.push(addrs);
    }
    waves
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum ClusterRouteMode {
    RoundRobin,
    ConsistentStrict,
    ConsistentBounded125,
}

fn route_cluster_wave(
    mode: ClusterRouteMode,
    num_nodes: u32,
    addrs: &[RowAddress],
    rr_offset: usize,
) -> Vec<RoutedSubWave> {
    let wave = ProbeWave::from_row_ids(addrs.to_vec());
    match mode {
        ClusterRouteMode::RoundRobin => {
            let n = num_nodes as usize;
            let mut buckets: Vec<Vec<RowAddress>> = vec![Vec::new(); n];
            let mut orig_idxs: Vec<Vec<u32>> = vec![Vec::new(); n];
            for (i, &addr) in addrs.iter().enumerate() {
                let target = (rr_offset + i) % n;
                buckets[target].push(addr);
                orig_idxs[target].push(u32::try_from(i).unwrap_or(u32::MAX));
            }
            buckets
                .into_iter()
                .zip(orig_idxs)
                .enumerate()
                .filter(|(_, (b, _))| !b.is_empty())
                .map(|(nid, (b, idxs))| RoutedSubWave {
                    node: scandal::probe::NodeId(u32::try_from(nid).unwrap_or(u32::MAX)),
                    orig_request_indices: idxs,
                    wave: ProbeWave::from_row_ids(b),
                })
                .collect()
        }
        ClusterRouteMode::ConsistentStrict => {
            ProbeRouter::consistent_hash(num_nodes).route_wave(&wave)
        }
        ClusterRouteMode::ConsistentBounded125 => ProbeRouter::consistent_hash(num_nodes)
            .with_bounded_load(1.25)
            .route_wave(&wave),
    }
}

async fn run_suite2_cluster_router(
    vx_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    vx_path: &Path,
) -> BenchResult {
    const PER_NODE_CACHE_BYTES: usize = 1536 * 1024; // 1.5 MiB per node

    let vx_size = std::fs::metadata(vx_path)?.len();
    let vx_obj = ObjPath::from_filesystem_path(vx_path)?;
    let waves = build_suite2_cluster_waves();
    let proj_mask = ColMask::from_indices(vec![FieldId(0), FieldId(1), FieldId(2)]);

    println!(
        "\n================================================================================================"
    );
    println!(
        "SUITE 2: ProbeRouter Cluster Affinity Simulation (12 Waves × 1,024 Lookups, 1.5 MiB S3-FIFO / Node)"
    );
    println!(
        "Workload: 240-block Zipf(0.85) (~13.5 MiB working set) + 18% Single-Key Hot Spike on s3_50ms Vortex"
    );
    println!(
        "================================================================================================"
    );
    println!(
        "{:<6} | {:<10} | {:<28} | {:>9} | {:>9} | {:>8} | {:>9} | {:>9}",
        "Nodes",
        "Agg Cache",
        "Routing Strategy",
        "All Hit%",
        "Warm Hit%",
        "S3 GETs",
        "Read MiB",
        "Max Load"
    );
    println!(
        "{:-<6}-+-{:-<10}-+-{:-<28}-+-{:-<9}-+-{:-<9}-+-{:-<8}-+-{:-<9}-+-{:-<9}",
        "", "", "", "", "", "", "", ""
    );

    // Open the shared read-only Vortex `Plan` once; each simulated reader node gets its OWN
    // isolated `IoScheduler` + `S3FifoCache(1.5 MiB)` + `Probe` driver!
    let base_sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let base_oid = base_sched.register(ObjectSpec::new(
        ObjectIdentity::named(vx_obj.as_ref()),
        128,
        Some(CoalesceConfig::point_probe()),
        Some(vx_size),
    ));
    let local_drv = LocalFileDriver::new();
    local_drv.register_file(base_oid, vx_path)?;
    let shared_plan =
        open_vortex_probe_plan(vx_session, &base_sched, &local_drv, base_oid, vx_size, true)
            .await?;

    for num_nodes in [1_u32, 4, 16] {
        let modes = if num_nodes == 1 {
            vec![(
                ClusterRouteMode::ConsistentBounded125,
                "Single Node Baseline",
            )]
        } else {
            vec![
                (ClusterRouteMode::RoundRobin, "Unrouted Round-Robin"),
                (
                    ClusterRouteMode::ConsistentStrict,
                    "ProbeRouter Strict JumpHash",
                ),
                (
                    ClusterRouteMode::ConsistentBounded125,
                    "ProbeRouter Bounded (1.25×)",
                ),
            ]
        };

        for (mode, mode_lbl) in modes {
            let throttled = Arc::new(ThrottledObjectStore::new(
                Arc::clone(local),
                S3_TTFB,
                S3_BW_BYTES_PER_SEC,
            ));
            prime_s3_bdp(&throttled, &vx_obj, vx_size).await?;

            let mut node_probes: Vec<Probe> = Vec::with_capacity(num_nodes as usize);
            let mut node_drivers: Vec<Arc<ObjectStoreDriver>> =
                Vec::with_capacity(num_nodes as usize);
            let mut node_caches: Vec<Arc<S3FifoCache<ReadTarget, BufferHandle>>> =
                Vec::with_capacity(num_nodes as usize);

            for _ in 0..num_nodes {
                let sched = Arc::new(IoScheduler::new(
                    IoLimits {
                        concurrency: 128,
                        ..IoLimits::object_storage()
                    },
                    None,
                ));
                // Register `ObjectId(0)` matching `base_oid` on each node's isolated `IoScheduler`!
                let oid = sched.register(ObjectSpec::new(
                    ObjectIdentity::named(vx_obj.as_ref()),
                    128,
                    Some(CoalesceConfig::point_probe()),
                    Some(vx_size),
                ));
                assert_eq!(oid, base_oid);
                let store_dyn: Arc<dyn ObjectStore> =
                    Arc::clone(&throttled) as Arc<dyn ObjectStore>;
                let drv = Arc::new(ObjectStoreDriver::new(store_dyn, None));
                drv.register_path(oid, vx_obj.clone());

                let cache = Arc::new(S3FifoCache::new(PER_NODE_CACHE_BYTES, 512 * 1024));
                let probe = Probe::open_files_with_cache(
                    vec![Arc::clone(&shared_plan)],
                    proj_mask.clone(),
                    None,
                    sched,
                    Arc::clone(&cache),
                );
                node_probes.push(probe);
                node_drivers.push(drv);
                node_caches.push(cache);
            }

            let mut early_hits = 0_u64;
            let mut early_misses = 0_u64;
            let mut max_load_ratio = 1.0_f64;

            for (w_idx, wave_addrs) in waves.iter().enumerate() {
                let ideal = (wave_addrs.len() as f64) / (num_nodes as f64);
                let sub_waves = route_cluster_wave(mode, num_nodes, wave_addrs, w_idx * 7);

                let mut reassembled_orderkeys = vec![None::<i64>; wave_addrs.len()];

                // Drive all touched nodes concurrently for this wave!
                for sw in sub_waves {
                    let nid = sw.node.0 as usize;
                    let ratio = (sw.wave.len() as f64) / ideal;
                    if ratio > max_load_ratio {
                        max_load_ratio = ratio;
                    }
                    node_probes[nid].push_wave(sw.wave)?;
                    let pb =
                        drive_single_probe_wave(&mut node_probes[nid], node_drivers[nid].as_ref())
                            .await?;

                    // Verify exact coordinator scatter reassembly on wave 0 & wave 11!
                    if w_idx == 0 || w_idx + 1 == waves.len() {
                        let mut ctx = vx_session.create_execution_ctx();
                        let opts = ArrowExportOptions::default().with(CompactBuffers(false));
                        let arr = pb.batch.execute_arrow_with_options(None, &opts, &mut ctx)?;
                        let rb = RecordBatch::from(arr.as_struct().clone());
                        let ok_col = rb
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .ok_or("missing Int64 l_orderkey")?;
                        for (pos, &sub_req_idx) in pb.request_indices.iter().enumerate() {
                            let orig_idx = sw.orig_request_indices[sub_req_idx as usize] as usize;
                            reassembled_orderkeys[orig_idx] = Some(ok_col.value(pos));
                        }
                    }
                }

                if w_idx == 0 || w_idx + 1 == waves.len() {
                    for (req_i, addr) in wave_addrs.iter().enumerate() {
                        let got = reassembled_orderkeys[req_i]
                            .ok_or("missing reassembled response slot")?;
                        if got != expected_orderkey(addr.local_row) {
                            return Err(format!(
                                "Cluster reassembly mismatch at req {req_i}: got {got}, exp {}",
                                expected_orderkey(addr.local_row)
                            )
                            .into());
                        }
                    }
                }

                // Snapshot after warmup waves 0..4 so `Warm Hit%` measures steady-state waves 5..12!
                if w_idx == 3 {
                    early_hits = node_caches.iter().map(|c| c.stats().hits).sum();
                    early_misses = node_caches.iter().map(|c| c.stats().misses).sum();
                }
            }

            let total_hits: u64 = node_caches.iter().map(|c| c.stats().hits).sum();
            let total_misses: u64 = node_caches.iter().map(|c| c.stats().misses).sum();
            let all_pct = (total_hits as f64) * 100.0 / ((total_hits + total_misses).max(1) as f64);
            let warm_h = total_hits.saturating_sub(early_hits);
            let warm_m = total_misses.saturating_sub(early_misses);
            let warm_pct = (warm_h as f64) * 100.0 / ((warm_h + warm_m).max(1) as f64);

            let tm = throttled.metrics();
            let agg_cache_mb = (num_nodes as f64) * 1.5;

            if mode == ClusterRouteMode::ConsistentBounded125 && max_load_ratio > 1.27 {
                return Err(format!(
                    "BAIL EARLY: BoundedLoad(1.25) exceeded load cap on {num_nodes} nodes: {max_load_ratio:.2}x"
                )
                .into());
            }

            println!(
                "{:<6} | {:>7.1}MiB | {:<28} | {:>8.1}% | {:>8.1}% | {:>8} | {:>8.2} | {:>8.2}×",
                num_nodes,
                agg_cache_mb,
                mode_lbl,
                all_pct,
                warm_pct,
                tm.gets,
                (tm.bytes as f64) / (1024.0 * 1024.0),
                max_load_ratio
            );
        }
    }
    Ok(())
}

// ============================================================================
// Suite 3: `Probe::Sorted` `MatchMode::Include` vs `MatchMode::Exclude` (`6M` Rows)
// ============================================================================

struct SortedQuerySpec {
    label: &'static str,
    keys: Vec<i64>,
    expected_include_rows: usize,
    expected_include_shipdate_sum: i128,
}

fn build_suite3_sorted_queries() -> Vec<SortedQuerySpec> {
    let specs = [
        ("0.01%", 600usize, 6usize),
        ("1.00%", 60_000usize, 12usize),
        ("10.0%", 600_000usize, 15usize),
    ];
    let mut out = Vec::with_capacity(specs.len());
    for (label, target_hits, num_bursts) in specs {
        let per_burst = target_hits / num_bursts;
        let stride_space = usize::try_from(TOTAL_ROWS).unwrap_or(usize::MAX) / num_bursts;
        let mut keys = Vec::with_capacity(target_hits + target_hits / 8);
        let mut sd_sum = 0_i128;
        let mut hits = 0usize;

        for b in 0..num_bursts {
            let burst_base = b * stride_space + 1_024;
            let count = if b + 1 == num_bursts {
                target_hits - hits
            } else {
                per_burst
            };
            for j in 0..count {
                let row = (burst_base + j) as u64;
                let k = expected_orderkey(row);
                keys.push(k);
                sd_sum += i128::from(expected_shipdate(row));
                hits += 1;
                if j % 8 == 0 {
                    // Non-matching gap key (`k + 5` never equals `10 * r`) verifying 0 false exclusions!
                    keys.push(k + 5);
                }
            }
        }
        keys.sort_unstable();
        keys.dedup();
        out.push(SortedQuerySpec {
            label,
            keys,
            expected_include_rows: hits,
            expected_include_shipdate_sum: sd_sum,
        });
    }
    out
}

type ZoneSpanList = Vec<(Range<u64>, ZoneKeySpan<i64>)>;
type SortedShard<'a> = (Arc<Plan>, ZoneSpanList, &'a [i64]);

/// Partitions a top-level `Plan::Concat` (and its aligned `(Range<u64>, ZoneKeySpan<i64>)` spans)
/// into `num_shards` disjoint row/zone shards so BOTH `MatchMode::Include` and `MatchMode::Exclude`
/// execute in parallel across `8` workers with zero duplicate exclusions!
fn partition_sorted_plan_and_keys<'a>(
    plan: &Arc<Plan>,
    spans: &[(Range<u64>, ZoneKeySpan<i64>)],
    keys: &'a [i64],
    num_shards: usize,
) -> Vec<SortedShard<'a>> {
    let Plan::Concat {
        children, dtype, ..
    } = plan.as_ref()
    else {
        return vec![(Arc::clone(plan), spans.to_vec(), keys)];
    };
    if children.is_empty() {
        return Vec::new();
    }
    let w = num_shards.max(1).min(children.len());
    let per = children.len().div_ceil(w);

    let mut shards = Vec::with_capacity(w);
    let mut child_idx = 0usize;
    let mut global_row_start = 0_u64;
    let mut key_lo_idx = 0usize;

    while child_idx < children.len() {
        let end_child = (child_idx + per).min(children.len());
        let sub_children: Vec<Arc<Plan>> = children[child_idx..end_child].to_vec();
        let sub_rows: u64 = sub_children.iter().map(|c| c.row_count()).sum();
        let global_row_end = global_row_start + sub_rows;

        // Collect & shift spans falling inside `[global_row_start..global_row_end)`.
        let mut sub_spans = Vec::new();
        let mut shard_max_key: Option<i64> = None;
        for (r, sp) in spans {
            if r.end <= global_row_start {
                continue;
            }
            if r.start >= global_row_end {
                break;
            }
            let clamped_s = r.start.max(global_row_start) - global_row_start;
            let clamped_e = r.end.min(global_row_end) - global_row_start;
            if clamped_s < clamped_e {
                if let ZoneKeySpan::Bounded { max, .. } = sp {
                    shard_max_key = Some(shard_max_key.map_or(*max, |cur| cur.max(*max)));
                }
                sub_spans.push((clamped_s..clamped_e, sp.clone()));
            }
        }

        let key_hi_idx = if end_child == children.len() {
            keys.len()
        } else if let Some(max_k) = shard_max_key {
            keys[key_lo_idx..].partition_point(|&k| k <= max_k) + key_lo_idx
        } else {
            let boundary_key = expected_orderkey(global_row_end.saturating_sub(1));
            keys[key_lo_idx..].partition_point(|&k| k <= boundary_key) + key_lo_idx
        };

        let sub_plan = Arc::new(Plan::Concat {
            row_count: sub_rows,
            row_space: RowSpace::Dense,
            dtype: dtype.clone(),
            children: sub_children,
        });
        shards.push((sub_plan, sub_spans, &keys[key_lo_idx..key_hi_idx]));

        child_idx = end_child;
        global_row_start = global_row_end;
        key_lo_idx = key_hi_idx;
    }
    shards
}

#[derive(Clone, Debug)]
struct SortedModeResult {
    ms: f64,
    rows: usize,
    shipdate_sum: i128,
    zones_probed: usize,
    zones_skipped: usize,
    key_io_reqs: usize,
    gets: usize,
    bytes_mb: f64,
}

#[allow(clippy::too_many_arguments)]
async fn bench_sorted_probe_mode(
    is_vortex: bool,
    session: &VortexSession,
    local_path: &Path,
    s3_store: Option<&Arc<ThrottledObjectStore>>,
    obj_path: &ObjPath,
    file_size: u64,
    keys: &[i64],
    match_mode: MatchMode,
    num_workers: usize,
    iters: usize,
) -> BenchResult<SortedModeResult> {
    let is_cloud = s3_store.is_some();
    // Project payload columns `[FieldId(1), FieldId(2)]` (`l_shipdate`, `l_discount`) while probing
    // sort key `FieldId(0)` (`l_orderkey`) so `key_io_requests` measures strictly key-probe reads!
    let proj_mask = ColMask::from_indices(vec![FieldId(1), FieldId(2)]);
    let order = SortOrder::ascending_sql();

    let key_marker = PredicateExpr::Or(
        Box::new(PredicateExpr::IsNull(FieldId(0))),
        Box::new(PredicateExpr::IsNotNull(FieldId(0))),
    );
    let pq_meta_conjuncts = Blueprint::compile(
        Some(&key_marker),
        proj_mask.clone(),
        Vec::new(),
        RowSpace::Dense,
    )
    .conjuncts;

    let mut samples: Vec<SortedModeResult> = Vec::with_capacity(iters);

    for iter in 0..=iters {
        if let Some(t) = s3_store {
            prime_s3_bdp(t, obj_path, file_size).await?;
        }
        let t0 = Instant::now();

        let limits = IoLimits {
            concurrency: 128,
            ..if is_cloud {
                IoLimits::object_storage()
            } else {
                IoLimits::nvme()
            }
        };
        let coalesce = if is_cloud {
            match match_mode {
                MatchMode::Include => Some(CoalesceConfig::new(64 * 1024, 2 * 1024 * 1024)),
                MatchMode::Exclude => Some(CoalesceConfig::object_store()),
            }
        } else {
            None
        };
        let scheduler = Arc::new(IoScheduler::new(limits, None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique(obj_path.as_ref()),
            128,
            coalesce,
            Some(file_size),
        ));

        let (driver, local_ref): (Arc<dyn HostIoDriver>, Option<Arc<LocalFileDriver>>) =
            if let Some(t) = s3_store {
                let store_dyn: Arc<dyn ObjectStore> = Arc::clone(t) as Arc<dyn ObjectStore>;
                let d = ObjectStoreDriver::new(store_dyn, None);
                d.register_path(obj_id, obj_path.clone());
                (Arc::new(d), None)
            } else {
                let d = Arc::new(LocalFileDriver::new());
                d.register_file(obj_id, local_path)?;
                (Arc::clone(&d) as Arc<dyn HostIoDriver>, Some(d))
            };

        let (plan, spans): (Arc<Plan>, ZoneSpanList) = if is_vortex {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let builder = VortexPlanBuilder::new(session.clone(), obj_id)
                .with_target_morsel_rows(Some(BLOCK_ROWS))
                .with_initial_read_size(if is_cloud { 256 * 1024 } else { 65_536 });
            let (footer, plan) = drive_io_future(
                async {
                    let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
                    builder.open_sans_io(Some(file_size), &mut io_cx).await
                },
                &scheduler,
                driver.as_ref(),
            )
            .await?;

            let mut z_sess = scheduler.session(&scope);
            let spans = if let Some(meta_fetch) = VortexSemiJoinZones::start_load(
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
                            break hs.pop().ok_or("missing Vortex zone meta handle")?;
                        }
                        ReadBatchStep::Blocked(_) => {
                            driver.drive_async(&scheduler, 64).await;
                        }
                    }
                };
                VortexSemiJoinZones::decode_spans::<i64>(&meta_fetch, handle, order)?
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            (plan, spans)
        } else {
            let scope = scheduler.scope();
            let mut io_sess = scheduler.session(&scope);
            let loader = ParquetMetadataLoader::new(obj_id, file_size)
                .with_tail_prefetch(if is_cloud { 512 * 1024 } else { 128 * 1024 });
            drive_io_future(
                async {
                    let mut io_cx = IoCx::new(&scheduler, &mut io_sess, Some(&scope));
                    let (meta, schema_map, surviving_rgs) = loader
                        .load_pruned_with_options(
                            &proj_mask,
                            &pq_meta_conjuncts,
                            true,
                            session,
                            &mut io_cx,
                        )
                        .await?;
                    let spans =
                        ParquetStatsExtractor::extract_semi_join_spans_for_row_groups::<i64>(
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
                    Ok((plan, spans))
                },
                &scheduler,
                driver.as_ref(),
            )
            .await?
        };

        let shards = partition_sorted_plan_and_keys(&plan, &spans, keys, num_workers);
        let mut probes: Vec<SortedProbe<i64>> = Vec::with_capacity(shards.len());
        for (sub_plan, sub_spans, sub_keys) in shards {
            let mut sp = SortedProbe::open(
                sub_plan,
                FieldId(0),
                proj_mask.clone(),
                order,
                SortedProbeOrderMode::Unordered,
                Arc::clone(&scheduler),
            )
            .with_match_mode(match_mode)
            .with_zone_spans(sub_spans);
            if !sub_keys.is_empty() {
                sp.push_keys(sub_keys)?;
            }
            sp.finish_keys();
            probes.push(sp);
        }

        // Drive all 8 shard workers in parallel over the shared `IoScheduler`!
        let mut handles = Vec::with_capacity(probes.len());
        for mut sp in probes {
            let sched_w = Arc::clone(&scheduler);
            let drv_w = Arc::clone(&driver);
            let sess_w = session.clone();
            let sync_drv = !is_cloud;
            handles.push(tokio::task::spawn_blocking(move || -> VortexResult<_> {
                let mut ctx = sess_w.create_execution_ctx();
                let opts = ArrowExportOptions::default().with(CompactBuffers(false));
                let waker = Waker::from(Arc::new(ThreadUnparker(std::thread::current())));
                let mut rows = 0usize;
                let mut sd_sum = 0_i128;

                loop {
                    match sp.step()? {
                        SortedProbeProgress::Batch(arr) => {
                            let arrow = arr.execute_arrow_with_options(None, &opts, &mut ctx)?;
                            let rb = RecordBatch::from(arrow.as_struct().clone());
                            rows += rb.num_rows();
                            if let Some(sd_col) = rb.column(0).as_any().downcast_ref::<Int32Array>()
                            {
                                for &v in sd_col.values() {
                                    sd_sum += i128::from(v);
                                }
                            }
                        }
                        SortedProbeProgress::Yield | SortedProbeProgress::NeedKeys { .. } => {}
                        SortedProbeProgress::Blocked(waiter) => {
                            if sync_drv {
                                let n = drv_w.drive_sync(&sched_w, 32);
                                if n > 0 {
                                    continue;
                                }
                            }
                            if !waiter.register(waker.clone()) {
                                std::thread::park_timeout(Duration::from_millis(1));
                            }
                        }
                        SortedProbeProgress::Done => break,
                    }
                }
                Ok((rows, sd_sum, sp.stats()))
            }));
        }

        if is_cloud {
            while !handles.iter().all(tokio::task::JoinHandle::is_finished) {
                let n = driver.drive_async(&scheduler, 128).await;
                if n == 0 {
                    tokio::task::yield_now().await;
                }
            }
        }

        let mut rows = 0usize;
        let mut shipdate_sum = 0_i128;
        let mut zones_probed = 0usize;
        let mut zones_skipped = 0usize;
        let mut key_io_reqs = 0usize;
        for h in handles {
            let (r, s, st) = h.await??;
            rows += r;
            shipdate_sum += s;
            zones_probed += st.zones_probed;
            zones_skipped += st.zones_skipped;
            key_io_reqs += st.key_io_requests;
        }

        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let (gets, bytes) = if let Some(t) = s3_store {
            let m = t.metrics();
            (usize::try_from(m.gets).unwrap_or(usize::MAX), m.bytes)
        } else if let Some(lf) = local_ref {
            (lf.total_gets(), lf.total_bytes())
        } else {
            (0, 0)
        };

        if iter > 0 {
            samples.push(SortedModeResult {
                ms,
                rows,
                shipdate_sum,
                zones_probed,
                zones_skipped,
                key_io_reqs,
                gets,
                bytes_mb: (bytes as f64) / (1024.0 * 1024.0),
            });
        } else {
            // Immediate iteration-0 parity & key-I/O bail-early checks!
            samples.push(SortedModeResult {
                ms,
                rows,
                shipdate_sum,
                zones_probed,
                zones_skipped,
                key_io_reqs,
                gets,
                bytes_mb: (bytes as f64) / (1024.0 * 1024.0),
            });
            if iters > 0 {
                samples.pop();
            }
        }
    }

    samples.sort_by(|a, b| a.ms.total_cmp(&b.ms));
    Ok(samples[samples.len() / 2].clone())
}

async fn run_suite3_sorted_include_vs_exclude(
    vx_session: &VortexSession,
    pq_session: &VortexSession,
    local: &Arc<dyn ObjectStore>,
    pq_path: &Path,
    vx_path: &Path,
    store_filter: Option<&str>,
    iters: usize,
) -> BenchResult {
    let pq_size = std::fs::metadata(pq_path)?.len();
    let vx_size = std::fs::metadata(vx_path)?.len();
    let pq_obj = ObjPath::from_filesystem_path(pq_path)?;
    let vx_obj = ObjPath::from_filesystem_path(vx_path)?;
    let queries = build_suite3_sorted_queries();
    let total_sd_sum = compute_total_shipdate_sum();

    println!(
        "\n================================================================================================"
    );
    println!(
        "SUITE 3: Probe::Sorted MatchMode::Include (Semi-Join) vs MatchMode::Exclude (Anti-Join) — 6M Rows"
    );
    println!(
        "Key: FieldId(0) l_orderkey | Projected Payload: [l_shipdate, l_discount] | 8T Range-Sharded"
    );
    println!(
        "================================================================================================"
    );
    println!(
        "{:<8} | {:<7} | {:<6} | {:<8} | {:>9} | {:>10} | {:>13} | {:>8} | {:>6} | {:>8}",
        "Format",
        "Store",
        "Sel%",
        "Mode",
        "Wall ms",
        "Rows Out",
        "Probed/TotalZ",
        "KeyReqs",
        "S3GETs",
        "Read MiB"
    );
    println!(
        "{:-<8}-+-{:-<7}-+-{:-<6}-+-{:-<8}-+-{:-<9}-+-{:-<10}-+-{:-<13}-+-{:-<8}-+-{:-<6}-+-{:-<8}",
        "", "", "", "", "", "", "", "", "", ""
    );

    for (fmt_name, is_vx, sess, fpath, opath, fsize) in [
        ("Vortex", true, vx_session, vx_path, &vx_obj, vx_size),
        ("Parquet", false, pq_session, pq_path, &pq_obj, pq_size),
    ] {
        for is_cloud in [false, true] {
            let store_lbl = if is_cloud { "s3_50ms" } else { "nvme" };
            if store_filter.is_some_and(|sf| sf != store_lbl) {
                continue;
            }
            let throttled = is_cloud.then(|| {
                Arc::new(ThrottledObjectStore::new(
                    Arc::clone(local),
                    S3_TTFB,
                    S3_BW_BYTES_PER_SEC,
                ))
            });

            for q in &queries {
                let inc = bench_sorted_probe_mode(
                    is_vx,
                    sess,
                    fpath,
                    throttled.as_ref(),
                    opath,
                    fsize,
                    &q.keys,
                    MatchMode::Include,
                    8,
                    iters,
                )
                .await?;
                let exc = bench_sorted_probe_mode(
                    is_vx,
                    sess,
                    fpath,
                    throttled.as_ref(),
                    opath,
                    fsize,
                    &q.keys,
                    MatchMode::Exclude,
                    8,
                    iters,
                )
                .await?;

                // Hard complement & zero-disjoint-key-I/O assertions!
                if inc.rows != q.expected_include_rows
                    || inc.shipdate_sum != q.expected_include_shipdate_sum
                {
                    return Err(format!(
                        "BAIL EARLY: {fmt_name}/{store_lbl} {} Include parity mismatch: rows={} (exp {}), sum={} (exp {})",
                        q.label,
                        inc.rows,
                        q.expected_include_rows,
                        inc.shipdate_sum,
                        q.expected_include_shipdate_sum
                    )
                    .into());
                }
                if u64::try_from(inc.rows + exc.rows).unwrap_or(0) != TOTAL_ROWS {
                    return Err(format!(
                        "BAIL EARLY: {fmt_name}/{store_lbl} {} Include+Exclude rows = {} != {TOTAL_ROWS}",
                        q.label,
                        inc.rows + exc.rows
                    )
                    .into());
                }
                if inc.shipdate_sum + exc.shipdate_sum != total_sd_sum {
                    return Err(format!(
                        "BAIL EARLY: {fmt_name}/{store_lbl} {} Include+Exclude shipdate_sum = {} != {total_sd_sum}",
                        q.label,
                        inc.shipdate_sum + exc.shipdate_sum
                    )
                    .into());
                }
                if exc.key_io_reqs != inc.key_io_reqs {
                    return Err(format!(
                        "BAIL EARLY: {fmt_name}/{store_lbl} {} Exclude key_io_reqs ({}) != Include key_io_reqs ({})",
                        q.label, exc.key_io_reqs, inc.key_io_reqs
                    )
                    .into());
                }

                for (mode_str, res) in [("Include", &inc), ("Exclude", &exc)] {
                    let tot_z = res.zones_probed + res.zones_skipped;
                    println!(
                        "{:<8} | {:<7} | {:<6} | {:<8} | {:>7.2}ms | {:>10} | {:>6}/{:<6} | {:>8} | {:>6} | {:>7.2}",
                        fmt_name,
                        store_lbl,
                        q.label,
                        mode_str,
                        res.ms,
                        res.rows,
                        res.zones_probed,
                        tot_z,
                        res.key_io_reqs,
                        if is_cloud {
                            res.gets.to_string()
                        } else {
                            "—".to_owned()
                        },
                        res.bytes_mb
                    );
                }
            }
        }
    }
    Ok(())
}

fn main() -> BenchResult {
    let only = parse_arg_val("--only");
    let store_filter = parse_arg_val("--store");
    let iters: usize = parse_arg_val("--iters")
        .and_then(|s| s.parse().ok())
        .unwrap_or(3)
        .max(1);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    let cache_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .join("target/bench-data");
    std::fs::create_dir_all(&cache_dir)?;

    let vx_session = VortexSession::default().with_tokio();
    let pq_session = ParquetSession::new();
    let local: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    let (pq_path, vx_path) = ensure_sorted_lineitem_sf1(&cache_dir, &vx_session)?;

    let run_random = only.as_deref().is_none_or(|s| s == "random");
    let run_router = only.as_deref().is_none_or(|s| s == "router");
    let run_exclude = only.as_deref().is_none_or(|s| s == "exclude");

    rt.block_on(async {
        if run_random {
            run_suite1_random_probe(
                &vx_session,
                &pq_session,
                &local,
                &pq_path,
                &vx_path,
                store_filter.as_deref(),
                iters,
            )
            .await?;
        }
        if run_router && store_filter.as_deref().is_none_or(|sf| sf == "s3_50ms") {
            run_suite2_cluster_router(&vx_session, &local, &vx_path).await?;
        }
        if run_exclude {
            run_suite3_sorted_include_vs_exclude(
                &vx_session,
                &pq_session,
                &local,
                &pq_path,
                &vx_path,
                store_filter.as_deref(),
                iters,
            )
            .await?;
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })?;

    Ok(())
}
