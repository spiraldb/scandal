//! Random point probes with and without the S3-FIFO cache and
//! `SortedProbe` (`MatchMode::Include` vs `MatchMode::Exclude`) Scale Benchmarks (`6,000,000` rows):
//!
//! 1. **Suite 1 — `RandomProbe` Streaming Zipf(1.15) + Cold Scan-Pollution Waves (`NVMe` & `s3_30ms`)**:
//!    - 10 streaming waves × `1,000` unsorted `_row_id`s over `6,000,000`-row `lineitem_sf1_orderkey`
//!      (Vortex & Parquet, `733` logical blocks of `8,192` rows, Waves 4 & 8 inject cold 1-hit scan bursts).
//!    - Compares **`RandomProbe + S3FifoCache` (with `CacheTier::Pinned` Dict/Index tier)** vs
//!      **`Uncached RandomProbe`** (`S3FifoCache(0, 0)`) vs **Full `Scan` (one pass extrapolated)**, asserting exact
//!      row-by-row value parity and reporting p50 and maximum warm wave latency, cache hit rate, GETs, and bytes!
//! 2. **Suite 3 — `SortedProbe` `MatchMode::Include` vs `MatchMode::Exclude` (`NVMe` & `s3_30ms`)**:
//!    - `6,000,000`-row sorted `lineitem_sf1_orderkey` (Vortex & Parquet) at `0.01%`, `1.00%`, and `10.0%`
//!      key selectivity (up to 8 range-sharded workers), asserting exact anti-join complement parity
//!      (`include_rows + exclude_rows == 6_000_000` & `include_sum + exclude_sum == TOTAL_SHIPDATE_SUM`)
//!      and `0` key-probe I/O on all skipped disjoint zones in `MatchMode::Exclude`!
//!
//! Supports `--only random|exclude`, `--format vortex|parquet`, `--store nvme|s3_30ms` and `--iters N`.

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
use futures::TryStreamExt;
use futures::future::poll_fn;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, RowSelection};
#[allow(deprecated)]
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::format::{FileFormat, OrderedScanRequirement, ScanHints, ScanRequirements};
use scandal::host::{HostIoDriver, LocalFileDriver};
use scandal::io::{
    CoalesceConfig, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, ReadBatchStep,
};
use scandal::kernel::ObjectLatencyProfile;
use scandal::kernel::{SortDirection, SortOrder, ZoneKeySpan};
use scandal::operator::probe::ProbeCache;
use scandal::operator::probe::{
    MatchMode, RandomProbe, RandomProbeBatch, RandomProbeProgress, RandomProbeWave, RowAddress,
    SortedProbe, SortedProbeOrderMode, SortedProbeProgress,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, LazyNode, PartitionSequence, Plan};
use scandal_bench::ThrottledObjectStore;
use scandal_bench::open::{full_request, open_full, open_planned};
use scandal_parquet::{ParquetFile, ParquetFormat, ParquetSession, ParquetStatsExtractor};
use scandal_tokio::ObjectStoreDriver;
use scandal_vortex::{VortexFileNode, VortexFormat, VortexKeySpans};
use vortex::VortexSessionDefault;
use vortex_array::VortexSessionExecute;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers, ExecuteArrowExt};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const CHUNK_ROWS: usize = 600_000;
const TOTAL_ROWS: u64 = 6_000_000;
const BLOCK_ROWS: u64 = 8_192;
const NUM_BLOCKS: usize = 733; // ceil(6_000_000 / 8_192)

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

fn expected_discount(row: u64) -> f64 {
    f64::from(u32::try_from((row % CHUNK_ROWS as u64) % 11).unwrap_or(0)) * 0.01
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
        let n = driver.drive_async(scheduler, 128).await?;
        if n == 0 {
            tokio::task::yield_now().await;
        }
    }
}

use vortex_error::{VortexResult, vortex_err};

async fn drive_single_probe_wave(
    probe: &mut RandomProbe,
    driver: &dyn HostIoDriver,
) -> VortexResult<RandomProbeBatch> {
    let sched = Arc::clone(probe.scheduler());
    loop {
        match probe.step()? {
            RandomProbeProgress::Compute(work) => {
                probe.complete(work.execute())?;
                continue;
            }
            RandomProbeProgress::Batch(b) => return Ok(b),
            RandomProbeProgress::Yield => {}
            RandomProbeProgress::Blocked(_) => {
                let n = driver.drive_async(&sched, 128).await?;
                if n == 0 {
                    tokio::task::yield_now().await;
                }
            }
            other => {
                return Err(vortex_error::vortex_err!(
                    "unexpected RandomProbe state while driving wave: {other:?}"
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
// Suite 1: `RandomProbe` Streaming Zipf(1.15) + Cold Scan-Pollution Waves
// ============================================================================

/// Draw from 56 hot logical blocks with Zipf(1.15). Waves 4 and 8 replace
/// 140 requests with one lookup per cold block. Physical page boundaries,
/// compressed working sets and dictionary reuse depend on the format.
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
        let cold_count = if is_pollution_wave { 140 } else { 0 };
        let hot_count = WAVE_LEN - cold_count;
        let mut addrs = Vec::with_capacity(WAVE_LEN);

        for _ in 0..hot_count {
            let b = hot_pool[zipf.sample(&mut rng)];
            let block_start = (b as u64) * BLOCK_ROWS;
            let block_len = (TOTAL_ROWS - block_start).min(BLOCK_ROWS);
            let local_row = block_start + (rng.next_u64() % block_len);
            addrs.push(RowAddress::file(0, local_row));
        }
        for _ in 0..cold_count {
            let b = cold_pool[cold_cursor % cold_pool.len()];
            cold_cursor += 1;
            let block_start = (b as u64) * BLOCK_ROWS;
            let block_len = (TOTAL_ROWS - block_start).min(BLOCK_ROWS);
            let local_row = block_start + (rng.next_u64() % block_len);
            addrs.push(RowAddress::file(0, local_row));
        }
        rng.shuffle(&mut addrs);
        waves.push(addrs);
    }
    waves
}

#[derive(Clone, Debug)]
struct RandomProbeMetrics {
    open_ms: f64,
    open_gets: u64,
    open_bytes: u64,
    warm_reads: u64,
    warm_bytes: u64,
    total_ms: f64,
    warm_p50_ms: f64,
    warm_max_ms: f64,
    warm_hit_pct: f64,
    pinned_bytes: usize,
    gets: usize,
    bytes_mb: f64,
}

/// The spec `obj_id` was registered with on `scheduler`.
fn registered_spec(scheduler: &IoScheduler, obj_id: ObjectId) -> VortexResult<ObjectSpec> {
    scheduler
        .object_spec(obj_id)
        .ok_or_else(|| vortex_err!("object {obj_id:?} is not registered"))
}

async fn open_probe_plan(
    format: &dyn FileFormat,
    session: &VortexSession,
    scheduler: &Arc<IoScheduler>,
    driver: &dyn HostIoDriver,
    obj_id: ObjectId,
    proj_mask: &ColumnSelection,
) -> VortexResult<Arc<Plan>> {
    let scope = scheduler.scope();
    let mut io_sess = scope.session();
    let spec = registered_spec(scheduler, obj_id)?;
    let fut = async {
        let mut node_io = IoContext::new(&scope, &mut io_sess);
        let (_, plan, _) = open_planned(
            session,
            format,
            &spec,
            |dtype| {
                let hints = ScanHints {
                    random_access: true,
                    // Exercise dictionary reads on low-cardinality fields.
                    dict_cols: vec![FieldOrdinal(1), FieldOrdinal(2)],
                    ..ScanHints::default()
                };
                Ok(ScanRequest::project_columns(dtype, None, proj_mask.clone())?.with_hints(hints))
            },
            &mut node_io,
        )
        .await?;
        Ok(plan)
    };
    drive_io_future(fut, scheduler, driver).await
}

fn verify_probe_batch_parity(
    pb: &RandomProbeBatch,
    wave_addrs: &[RowAddress],
    session: &VortexSession,
) -> BenchResult {
    if pb.request_indices.len() != wave_addrs.len() {
        return Err(format!(
            "RandomProbeBatch len mismatch: got {}, expected {}",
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

    let discount = rb
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or("missing Float64 l_discount")?;
    for (pos, &req_idx) in pb.request_indices.iter().enumerate() {
        if req_idx as usize != pos || !pb.found.value(pos) {
            return Err(format!("missing or shuffled request {pos}").into());
        }
        let RowAddress::File {
            row_in_file: row, ..
        } = wave_addrs[req_idx as usize]
        else {
            return Err("expected file-relative benchmark address".into());
        };
        let got_k = ok_col.value(pos);
        let got_sd = sd_col.value(pos);
        if discount.value(pos).to_bits() != expected_discount(row).to_bits() {
            return Err(format!("discount mismatch at row {row}").into());
        }
        if got_k != expected_orderkey(row) || got_sd != expected_shipdate(row) {
            return Err(format!(
                "RandomProbe parity mismatch at req {req_idx} (row {row}): got ({got_k}, {got_sd}), expected ({}, {})",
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
    let proj_mask =
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1), FieldOrdinal(2)]);
    let mut samples: Vec<RandomProbeMetrics> = Vec::with_capacity(iters);

    for iter in 0..=iters {
        if let Some(t) = s3_store {
            t.reset_metrics();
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
        let obj_id = scheduler.register(
            ObjectSpec::new(
                ObjectIdentity::unique(obj_path.as_ref()),
                128,
                Some(CoalesceConfig::point_probe()),
                Some(file_size),
            )
            .with_latency_profile(if is_cloud {
                ObjectLatencyProfile::object_store()
            } else {
                ObjectLatencyProfile::nvme()
            }),
        );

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
        let start = Instant::now();
        let format: &dyn FileFormat = if is_vortex {
            &VortexFormat::new(session.clone())
        } else {
            &ParquetFormat::new(session.clone())
        };
        let plan = open_probe_plan(
            format,
            session,
            &scheduler,
            driver.as_ref(),
            obj_id,
            &proj_mask,
        )
        .await?;
        let open_ms = start.elapsed().as_secs_f64() * 1_000.0;
        let physical_reads = || {
            if let Some(store) = s3_store {
                let m = store.metrics();
                (m.gets, m.bytes)
            } else {
                local_ref
                    .as_ref()
                    .map_or((0, 0), |lf| (lf.total_gets() as u64, lf.total_bytes()))
            }
        };
        let (open_gets, open_bytes) = physical_reads();

        let cache = if use_cache {
            // 6 MiB Data (Small + Main) + 2 MiB Pinned (DictValues/ZoneMaps) vs 44 MiB file
            ProbeCache::new(&scheduler, 6 * 1024 * 1024, 2 * 1024 * 1024)
        } else {
            ProbeCache::new(&scheduler, 0, 0)
        };
        let mut probe = RandomProbe::builder_files_with_cache(
            vec![plan],
            proj_mask.clone(),
            None,
            Arc::clone(&scheduler),
            cache.clone(),
        )
        .with_session(session.clone())
        .start()?;

        let t_total = Instant::now();
        let mut warm_wave_ms = Vec::with_capacity(waves.len().saturating_sub(1));
        let (mut warm_reads, mut warm_bytes) = (0, 0);
        let mut warm_non_burst_hits = 0_u64;
        let mut warm_non_burst_misses = 0_u64;

        for (w_idx, addrs) in waves.iter().enumerate() {
            let (reads_before, bytes_before) = physical_reads();
            let cs_before = cache.stats();
            let t_wave = Instant::now();
            probe.push_input(RandomProbeWave::from_row_ids(addrs.clone()))?;
            let pb = drive_single_probe_wave(&mut probe, driver.as_ref()).await?;
            let w_ms = t_wave.elapsed().as_secs_f64() * 1000.0;
            let cs_after = cache.stats();
            let is_pollution_wave = w_idx == 3 || w_idx == 7;

            if iter == 0 {
                verify_probe_batch_parity(&pb, addrs, session)?;
            }
            if w_idx != 0 && !is_pollution_wave {
                let (reads, bytes) = physical_reads();
                warm_reads += reads - reads_before;
                warm_bytes += bytes - bytes_before;
                warm_wave_ms.push(w_ms);
                warm_non_burst_hits += cs_after.hits.saturating_sub(cs_before.hits);
                warm_non_burst_misses += cs_after.misses.saturating_sub(cs_before.misses);
            }
        }
        probe.finish_input();
        let total_ms = t_total.elapsed().as_secs_f64() * 1000.0;

        warm_wave_ms.sort_by(|a, b| a.total_cmp(b));
        let cs = cache.stats();
        let warm_total = warm_non_burst_hits + warm_non_burst_misses;
        let warm_hit_pct = if warm_total > 0 {
            (warm_non_burst_hits as f64) * 100.0 / (warm_total as f64)
        } else {
            0.0
        };
        let (reads, bytes) = physical_reads();
        let gets = usize::try_from(reads - open_gets).unwrap_or(usize::MAX);
        let bytes = bytes - open_bytes;
        if iter > 0 {
            samples.push(RandomProbeMetrics {
                open_ms,
                open_gets,
                open_bytes,
                warm_reads,
                warm_bytes,
                total_ms,
                warm_p50_ms: percentile_ms(&warm_wave_ms, 0.50),
                warm_max_ms: warm_wave_ms.last().copied().unwrap_or_default(),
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
        t.reset_metrics();
    }
    let proj_mask =
        ColumnSelection::from_indices(vec![FieldOrdinal(0), FieldOrdinal(1), FieldOrdinal(2)]);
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
    let (plan, request) = if is_vortex {
        let mut io_sess = keep_scope.session();
        let spec = registered_spec(&scheduler, obj_id)?;
        let format = VortexFormat::new(session.clone());
        let fut = async {
            let mut node_io = IoContext::new(&keep_scope, &mut io_sess);
            let hints = ScanHints {
                target_morsel_rows: if is_cloud { None } else { Some(16_384) },
                ..ScanHints::default()
            };
            let (_, plan) = open_full(session, &format, &spec, hints, &mut node_io).await?;
            let request = ScanRequest::project_columns(plan.dtype(), None, proj_mask)?;
            Ok((plan, request))
        };
        drive_io_future(fut, &scheduler, driver.as_ref()).await?
    } else {
        let mut io_sess = keep_scope.session();
        let spec = registered_spec(&scheduler, obj_id)?;
        let format = ParquetFormat::new(session.clone());
        let fut = async {
            let mut node_io = IoContext::new(&keep_scope, &mut io_sess);
            let (_, plan, request) = open_planned(
                session,
                &format,
                &spec,
                |dtype| ScanRequest::project_columns(dtype, None, proj_mask),
                &mut node_io,
            )
            .await?;
            Ok((plan, request))
        };
        drive_io_future(fut, &scheduler, driver.as_ref()).await?
    };

    let scan = Arc::new(
        Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_session(session.clone())
            .start(),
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
            match w.step()? {
                ScanWorkerProgress::Compute(work) => {
                    w.complete(work.execute())?;
                    any_progress = true;
                }
                ScanWorkerProgress::Batch(arr) => {
                    total_rows += arr.len();
                    any_progress = true;
                }
                ScanWorkerProgress::Yield => {
                    any_progress = true;
                }
                ScanWorkerProgress::Blocked(_) => {}
                ScanWorkerProgress::Done => {
                    done[i] = true;
                    any_progress = true;
                }
            }
        }
        if done.iter().all(|&d| d) {
            break;
        }
        let n = driver.drive_async(&scheduler, 128).await?;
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
        "SUITE 1: RandomProbe Streaming Zipf(1.15) + Cold Scan-Pollution Waves (10 Waves × 1,000 Rows)"
    );
    println!(
        "Warm latency and logical hit rate exclude waves 1, 4 and 8. Probe reads cover all ten waves after open. Full scan includes open."
    );
    println!(
        "Dataset: 6,000,000-row lineitem_sf1_orderkey (733 logical blocks of up to 8,192 rows; Cache = 6 MiB S3-FIFO + 2 MiB Pinned)"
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
        "Warm max",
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
        if parse_arg_val("--format").is_some_and(|fmt| !fmt.eq_ignore_ascii_case(fmt_name)) {
            continue;
        }
        for is_cloud in [false, true] {
            let store_lbl = if is_cloud { "s3_30ms" } else { "nvme" };
            if store_filter.is_some_and(|sf| sf != store_lbl) {
                continue;
            }
            let throttled = is_cloud.then(|| Arc::new(ThrottledObjectStore::s3(Arc::clone(local))));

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

            for (mode, metrics) in [("cached", &cached), ("uncached", &uncached)] {
                eprintln!(
                    "{fmt_name}/{store_lbl} {mode} plan open {:.2} ms, {} reads, {} bytes. Warm waves {} reads, {} bytes.",
                    metrics.open_ms,
                    metrics.open_gets,
                    metrics.open_bytes,
                    metrics.warm_reads,
                    metrics.warm_bytes
                );
            }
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
                cached.warm_max_ms,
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
                uncached.warm_max_ms,
                uncached.warm_hit_pct,
                if is_cloud {
                    uncached.gets.to_string()
                } else {
                    "—".to_owned()
                },
                uncached.bytes_mb
            );
            println!(
                "{:<10} | {:<8} | {:<26} | {:>8.2}ms | {:>10} | {:>10} | {:>9} | {:>6} | {:>7.2}",
                fmt_name,
                store_lbl,
                "Full scan ×10 (estimate)",
                scan_1_ms * 10.0,
                "—",
                "—",
                "—",
                if is_cloud {
                    (scan_1_gets * 10).to_string()
                } else {
                    "—".to_owned()
                },
                scan_1_mb * 10.0
            );
            if !is_vx && let Some(ref s3) = throttled {
                let (p50_conc, p99_conc, gets_conc, bytes_conc) =
                    bench_parquet_rs_row_selection_baseline(s3, opath, fsize, &waves, iters, true)
                        .await?;
                println!(
                    "probe_baseline format=Parquet store=s3_30ms reader=parquet-rs-concurrent p50_ms={p50_conc:.3} p99_ms={p99_conc:.3} gets={gets_conc} bytes={bytes_conc}"
                );
                let (p50_seq, p99_seq, gets_seq, bytes_seq) =
                    bench_parquet_rs_row_selection_baseline(s3, opath, fsize, &waves, iters, false)
                        .await?;
                println!(
                    "probe_baseline format=Parquet store=s3_30ms reader=parquet-rs-stream p50_ms={p50_seq:.3} p99_ms={p99_seq:.3} gets={gets_seq} bytes={bytes_seq}"
                );
            }
        }
    }
    Ok(())
}

/// Steel-manned `parquet-rs` native `RowSelection` + `PageIndexPolicy::Required` baseline over
/// the exact same `s3_30ms` `ThrottledObjectStore` and identical 10 waves × 1,000 row IDs.
///
/// When `concurrent_rgs` is `true`, fans out one concurrent `ParquetRecordBatchStream` per touched
/// row group (each with `.with_row_groups(vec![rg])` and a local `RowSelection`) so all touched
/// row groups issue their byte-range GETs in parallel in 1 RTT. When `false`, runs a single
/// `ParquetRecordBatchStream` (which fetches touched row groups sequentially).
#[allow(deprecated)]
async fn bench_parquet_rs_row_selection_baseline(
    s3_store: &Arc<ThrottledObjectStore>,
    obj_path: &ObjPath,
    file_size: u64,
    waves: &[Vec<RowAddress>],
    iters: usize,
    concurrent_rgs: bool,
) -> BenchResult<(f64, f64, u64, u64)> {
    let os: Arc<dyn ObjectStore> = Arc::clone(s3_store) as Arc<dyn ObjectStore>;
    // Warm up metadata + page indexes once to match steady-state metadata-cached open.
    let warmup_reader =
        ParquetObjectReader::new(Arc::clone(&os), obj_path.clone()).with_file_size(file_size);
    let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
    let warmup_builder =
        ParquetRecordBatchStreamBuilder::new_with_options(warmup_reader, opts).await?;
    let meta = Arc::clone(warmup_builder.metadata());
    let total_rows = usize::try_from(TOTAL_ROWS).unwrap_or(usize::MAX);

    // Precompute row-group start offsets for per-RG fan-out.
    let mut rg_offsets: Vec<(usize, usize)> = Vec::with_capacity(meta.num_row_groups());
    let mut off = 0usize;
    for rg in meta.row_groups() {
        let len = usize::try_from(rg.num_rows()).unwrap_or(0);
        rg_offsets.push((off, off + len));
        off += len;
    }

    let mut samples: Vec<(f64, f64, u64, u64)> = Vec::with_capacity(iters);
    for iter in 0..=iters {
        s3_store.reset_metrics();
        let mut wave_ms = Vec::with_capacity(waves.len());

        for wave in waves {
            let mut sorted_rows: Vec<usize> = wave
                .iter()
                .map(|addr| match *addr {
                    RowAddress::File { row_in_file, .. } => {
                        usize::try_from(row_in_file).unwrap_or(0)
                    }
                    _ => 0,
                })
                .collect();
            sorted_rows.sort_unstable();
            sorted_rows.dedup();
            let unique_count = sorted_rows.len();

            let t_wave = Instant::now();
            let got_rows: usize = if concurrent_rgs {
                // Partition sorted rows by touched row group and execute all touched RGs concurrently.
                let mut futs = Vec::new();
                let mut cursor = 0usize;
                for (rg_idx, &(rg_start, rg_end)) in rg_offsets.iter().enumerate() {
                    while cursor < sorted_rows.len() && sorted_rows[cursor] < rg_start {
                        cursor += 1;
                    }
                    let slice_start = cursor;
                    while cursor < sorted_rows.len() && sorted_rows[cursor] < rg_end {
                        cursor += 1;
                    }
                    if slice_start == cursor {
                        continue;
                    }
                    let rg_len = rg_end - rg_start;
                    let mut ranges: Vec<Range<usize>> = Vec::with_capacity(cursor - slice_start);
                    for &r in &sorted_rows[slice_start..cursor] {
                        let local = r - rg_start;
                        if let Some(last) = ranges.last_mut()
                            && last.end == local
                        {
                            last.end = local + 1;
                        } else {
                            ranges.push(local..local + 1);
                        }
                    }
                    let selection =
                        RowSelection::from_consecutive_ranges(ranges.into_iter(), rg_len);
                    let os_c = Arc::clone(&os);
                    let path_c = obj_path.clone();
                    let meta_c = Arc::clone(&meta);
                    futs.push(async move {
                        let reader =
                            ParquetObjectReader::new(os_c, path_c).with_file_size(file_size);
                        let arrow_meta = ArrowReaderMetadata::try_new(
                            meta_c,
                            ArrowReaderOptions::new()
                                .with_page_index_policy(PageIndexPolicy::Required),
                        )?;
                        let builder =
                            ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta);
                        let proj = ProjectionMask::roots(builder.parquet_schema(), [0, 1, 2]);
                        let mut stream = builder
                            .with_row_groups(vec![rg_idx])
                            .with_projection(proj)
                            .with_row_selection(selection)
                            .build()?;
                        let mut rows = 0usize;
                        while let Some(rb) = stream.try_next().await? {
                            rows += rb.num_rows();
                        }
                        Ok::<usize, Box<dyn std::error::Error + Send + Sync>>(rows)
                    });
                }
                futures::future::try_join_all(futs).await?.into_iter().sum()
            } else {
                let mut ranges: Vec<Range<usize>> = Vec::with_capacity(unique_count);
                for r in sorted_rows {
                    if let Some(last) = ranges.last_mut()
                        && last.end == r
                    {
                        last.end = r + 1;
                    } else {
                        ranges.push(r..r + 1);
                    }
                }
                let selection =
                    RowSelection::from_consecutive_ranges(ranges.into_iter(), total_rows);
                let reader = ParquetObjectReader::new(Arc::clone(&os), obj_path.clone())
                    .with_file_size(file_size);
                let arrow_meta = ArrowReaderMetadata::try_new(
                    Arc::clone(&meta),
                    ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
                )?;
                let builder =
                    ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta);
                let proj = ProjectionMask::roots(builder.parquet_schema(), [0, 1, 2]);
                let mut stream = builder
                    .with_projection(proj)
                    .with_row_selection(selection)
                    .build()?;
                let mut rows = 0usize;
                while let Some(rb) = stream.try_next().await? {
                    rows += rb.num_rows();
                }
                rows
            };
            wave_ms.push(t_wave.elapsed().as_secs_f64() * 1_000.0);
            if iter == 0 && got_rows != unique_count {
                return Err(format!(
                    "parquet-rs RowSelection row mismatch: got {got_rows}, expected {unique_count}"
                )
                .into());
            }
        }

        if iter > 0 {
            wave_ms.sort_by(f64::total_cmp);
            let p50 = percentile_ms(&wave_ms, 0.50);
            let p99 = percentile_ms(&wave_ms, 0.99);
            let m = s3_store.metrics();
            samples.push((p50, p99, m.gets, m.bytes));
        }
    }

    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    Ok(samples[samples.len() / 2])
}

// ============================================================================
// Suite 3: `SortedProbe` `MatchMode::Include` vs `MatchMode::Exclude` (`6M` Rows)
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
    let Plan::Concat(PartitionSequence::Stored(children)) = plan.as_ref() else {
        return vec![(Arc::clone(plan), spans.to_vec(), keys)];
    };
    let Some(ends) = children.physical_row_ends() else {
        return vec![(Arc::clone(plan), spans.to_vec(), keys)];
    };
    let w = num_shards.max(1).min(children.len());
    let per = children.len().div_ceil(w);

    let mut shards = Vec::with_capacity(w);
    let mut child_idx = 0usize;
    let mut global_row_start = 0_u64;
    let mut key_lo_idx = 0usize;

    while child_idx < children.len() {
        let end_child = (child_idx + per).min(children.len());
        let sub_children: Vec<Arc<Plan>> = children[child_idx..end_child].to_vec();
        let global_row_end = ends[end_child - 1];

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

        let sub_plan = Plan::from_partitions(children.dtype().clone(), sub_children);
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
    // Project payload columns `[FieldOrdinal(1), FieldOrdinal(2)]` (`l_shipdate`, `l_discount`) while probing
    // sort key `FieldOrdinal(0)` (`l_orderkey`) so `key_io_requests` measures strictly key-probe reads!
    let proj_mask = ColumnSelection::from_indices(vec![FieldOrdinal(1), FieldOrdinal(2)]);
    let order = SortOrder::ascending_sql();

    let mut samples: Vec<SortedModeResult> = Vec::with_capacity(iters);

    for iter in 0..=iters {
        if let Some(t) = s3_store {
            t.reset_metrics();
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
        let obj_id = scheduler.register(
            ObjectSpec::new(
                ObjectIdentity::unique(obj_path.as_ref()),
                128,
                coalesce,
                Some(file_size),
            )
            .with_latency_profile(if is_cloud {
                ObjectLatencyProfile::object_store()
            } else {
                ObjectLatencyProfile::nvme()
            }),
        );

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
            let mut io_sess = scope.session();
            let spec = registered_spec(&scheduler, obj_id)?;
            let (footer, plan) = drive_io_future(
                async {
                    let mut node_io = IoContext::new(&scope, &mut io_sess);
                    let node = VortexFileNode::open(&spec, session.clone(), &mut node_io).await?;
                    let request = full_request(node.dtype())?
                        .with_hints(ScanHints {
                            target_morsel_rows: Some(BLOCK_ROWS),
                            ..ScanHints::default()
                        })
                        .for_expansion(session);
                    let plan = node.expand(&request, &mut node_io).await?;
                    Ok((node.footer().clone(), plan))
                },
                &scheduler,
                driver.as_ref(),
            )
            .await?;

            let mut z_sess = scope.session();
            let spans = if let Some(pending_zone_read) = VortexKeySpans::start_load(
                &footer,
                FieldOrdinal(0),
                obj_id,
                session,
                &mut IoContext::new(&scope, &mut z_sess),
            )? {
                let handle = loop {
                    match pending_zone_read.batch.poll() {
                        ReadBatchStep::Ready(res) => {
                            let mut hs = res.map_err(|e| format!("{e}"))?;
                            break hs.pop().ok_or("missing Vortex zone meta handle")?;
                        }
                        ReadBatchStep::Blocked(_) => {
                            driver.drive_async(&scheduler, 64).await?;
                        }
                    }
                };
                VortexKeySpans::decode_spans::<i64>(&pending_zone_read, handle, order)?
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            (plan, spans)
        } else {
            let scope = scheduler.scope();
            let mut io_sess = scope.session();
            let spec = registered_spec(&scheduler, obj_id)?;
            drive_io_future(
                async {
                    let mut node_io = IoContext::new(&scope, &mut io_sess);
                    let file = ParquetFile::open(&spec, session.clone(), &mut node_io).await?;
                    let spans =
                        ParquetStatsExtractor::extract_sorted_probe_spans_for_row_groups::<i64>(
                            file.metadata(),
                            file.schema_map(),
                            FieldOrdinal(0),
                            None,
                            order,
                            session,
                        )?;
                    let expansion =
                        ScanRequest::project_columns(file.dtype(), None, proj_mask.clone())?
                            .with_requirements(ScanRequirements {
                                ordered: Some(OrderedScanRequirement {
                                    column: FieldOrdinal(0),
                                    descending: order.direction == SortDirection::Descending,
                                    verify_within_zones: false,
                                    fine_zones: true,
                                }),
                                ..ScanRequirements::default()
                            })
                            .for_expansion(session);
                    let plan = file.expand(&expansion, &mut node_io).await?;
                    Ok((plan, spans))
                },
                &scheduler,
                driver.as_ref(),
            )
            .await?
        };

        let shards = partition_sorted_plan_and_keys(&plan, &spans, keys, num_workers);
        if iter == 0 {
            eprintln!(
                "{} {match_mode:?} actual shards = {}",
                if is_vortex { "Vortex" } else { "Parquet" },
                shards.len()
            );
        }
        let mut probes: Vec<SortedProbe<i64>> = Vec::with_capacity(shards.len());
        for (sub_plan, sub_spans, sub_keys) in shards {
            let mut sp = SortedProbe::builder(
                sub_plan,
                FieldOrdinal(0),
                proj_mask.clone(),
                order,
                SortedProbeOrderMode::Unordered,
                Arc::clone(&scheduler),
            )
            .with_match_mode(match_mode)
            .with_zone_spans(sub_spans)
            .start()?;
            if !sub_keys.is_empty() {
                sp.push_input(sub_keys)?;
            }
            sp.finish_input();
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
                        SortedProbeProgress::Compute(work) => {
                            sp.complete(work.execute())?;
                            continue;
                        }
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
                        SortedProbeProgress::Yield => {}
                        SortedProbeProgress::NeedInput => {
                            return Err(vortex_err!("requested more keys after finish_input"));
                        }
                        SortedProbeProgress::Blocked(waiter) => {
                            if sync_drv {
                                let n = drv_w.drive_sync(&sched_w, 32)?;
                                if n > 0 {
                                    continue;
                                }
                            }
                            if let Some(_registration) = waiter.register_scoped(waker.clone()) {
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
                let n = driver.drive_async(&scheduler, 128).await?;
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
        "SUITE 3: SortedProbe MatchMode::Include (Semi-Join) vs MatchMode::Exclude (Anti-Join) — 6M Rows"
    );
    println!(
        "Key: FieldOrdinal(0) l_orderkey | Projected Payload: [l_shipdate, l_discount] | up to 8 shards"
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
        if parse_arg_val("--format").is_some_and(|fmt| !fmt.eq_ignore_ascii_case(fmt_name)) {
            continue;
        }
        for is_cloud in [false, true] {
            let store_lbl = if is_cloud { "s3_30ms" } else { "nvme" };
            if store_filter.is_some_and(|sf| sf != store_lbl) {
                continue;
            }
            let throttled = is_cloud.then(|| Arc::new(ThrottledObjectStore::s3(Arc::clone(local))));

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
    let store_filter = match parse_arg_val("--store").as_deref() {
        None | Some("all") => None,
        Some("nvme") => Some("nvme"),
        Some("s3" | "s3_30ms") => Some("s3_30ms"),
        Some(other) => return Err(format!("unknown storage model {other}").into()),
    };
    let iters: usize = parse_arg_val("--iters")
        .and_then(|s| s.parse().ok())
        .unwrap_or(3)
        .max(1);

    if only
        .as_deref()
        .is_some_and(|s| !matches!(s, "random" | "exclude"))
    {
        return Err("expected --only random|exclude".into());
    }
    if parse_arg_val("--format")
        .is_some_and(|s| !s.eq_ignore_ascii_case("vortex") && !s.eq_ignore_ascii_case("parquet"))
    {
        return Err("expected --format vortex|parquet".into());
    }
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
    let run_exclude = only.as_deref().is_none_or(|s| s == "exclude");

    rt.block_on(async {
        if run_random {
            run_suite1_random_probe(
                &vx_session,
                &pq_session,
                &local,
                &pq_path,
                &vx_path,
                store_filter,
                iters,
            )
            .await?;
        }
        if run_exclude {
            run_suite3_sorted_include_vs_exclude(
                &vx_session,
                &pq_session,
                &local,
                &pq_path,
                &vx_path,
                store_filter,
                iters,
            )
            .await?;
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })?;

    Ok(())
}
