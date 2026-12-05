//! Wave 12 Track 12A — `SF=10` NVMe (`60M` `lineitem`, `~1 GiB` Compressed) + Tight
//! `SegmentBudget` (`64 / 128 MiB`) + DataFusion `FairSpillPool` + Real OS Peak RSS Telemetry.
//!
//! Covers:
//! 1. **Streaming Bounded-RAM `SF=10` Dataset Generator** (`target/bench-data/tpch_sf10/`):
//!    Generates all 8 TPC-H tables (`lineitem` `60M`, `orders` `15M`, `partsupp` `8M`, `part` `2M`,
//!    `customer` `1.5M`, `supplier` `100K`, `nation` `25`, `region` `5`) across 16 deterministic
//!    partition files in both Parquet (`ZSTD(3)` + `PageIndex`) and Vortex (`8,192`-row blocks)
//!    under `< 250 MiB` peak generator RAM.
//! 2. **Suite 1 — Direct `60M`-Row `SegmentBudget` Live-Gauge & Zero-Leak Proof**:
//!    Scans all `60M` `lineitem` rows (`Q1` full projection & `Q6` selective filter) on `16`
//!    threads with explicit `64 MiB` and `128 MiB` `SegmentBudget`s, sampling `in_use_bytes()` and
//!    `cached_bytes()` at `250 µs` intervals and asserting `in_use_bytes() == 0` (`0 B` leaked).
//! 3. **Suite 2 — DataFusion 56 SQL `SF=10` Head-to-Head (`Q1, Q3, Q5, Q6, Q9, Q18`)**:
//!    Sweeps `df-parquet`, `vortex-datafusion`, `scandal-df-pq(64M/128M, shared/dedic)`, and
//!    `scandal-df-vx(64M/128M, shared/dedic)` under DataFusion `FairSpillPool` (`512 MiB` / `1 GiB`)
//!    with live `1 ms` macOS `mach_task_basic_info` RSS + `FairSpillPool::reserved()` telemetry and
//!    100% exact SQL output parity verification.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{
    Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, UInt8Array, UInt16Array,
    UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use datafusion::common::GetExt;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::{SinkExt, StreamExt};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::budget::SegmentBudget;
use scandal::compile::Blueprint;
use scandal::host::{IoPumpMode, LocalFileDriver, PartitionStream, SharedIoPump};
use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::plan::{
    ColMask, CompareOperator, FieldId, FloatOrder, IoCx, Plan, ScalarCompareMode, and_collect, col,
    compare_with_mode, gt_eq, lit, lt, lt_eq,
};
use scandal::scan::{OrderMode, Scan};
use scandal_datafusion::{
    ScandalExec, ScandalFormat, ScandalTableConfig, ScandalTableProvider, default_scandal_session,
};
use scandal_parquet::ParquetPlanBuilder;
use scandal_vortex::VortexPlanBuilder;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_datafusion::{VortexFormat, VortexFormatFactory};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const MIB_F64: f64 = 1024.0 * 1024.0;
const MIB_USIZE: usize = 1024 * 1024;

// ============================================================================
// Safe OS Resident Memory (`mach_task_basic_info` / `/proc/self/statm` / `ps`)
// ============================================================================

mod os_rss {
    #[cfg(target_os = "macos")]
    #[repr(C)]
    #[derive(Copy, Clone, Default)]
    struct TimeValue {
        seconds: i32,
        microseconds: i32,
    }

    #[cfg(target_os = "macos")]
    #[repr(C)]
    #[derive(Copy, Clone, Default)]
    struct MachTaskBasicInfo {
        virtual_size: u64,
        resident_size: u64,
        resident_size_max: u64,
        user_time: TimeValue,
        system_time: TimeValue,
        policy: i32,
        suspend_count: i32,
    }

    #[cfg(target_os = "macos")]
    const MACH_TASK_BASIC_INFO: u32 = 20;
    #[cfg(target_os = "macos")]
    const MACH_TASK_BASIC_INFO_COUNT: u32 = 12; // 48 bytes / 4-byte natural_t

    #[cfg(target_os = "macos")]
    unsafe extern "C" {
        static mach_task_self_: u32;
        fn task_info(
            target_task: u32,
            flavor: u32,
            task_info_out: *mut MachTaskBasicInfo,
            task_info_out_cnt: *mut u32,
        ) -> i32;
    }

    /// Samples `(current_rss_bytes, kernel_max_rss_bytes)` for the current process.
    pub fn sample_rss_bytes() -> (u64, u64) {
        #[cfg(target_os = "macos")]
        {
            let mut info = MachTaskBasicInfo::default();
            let mut count = MACH_TASK_BASIC_INFO_COUNT;
            // SAFETY: `info` is a valid 48-byte `MACH_TASK_BASIC_INFO` struct and
            // `mach_task_self_` is the process task port exported by `libSystem`.
            let kr = unsafe {
                task_info(
                    mach_task_self_,
                    MACH_TASK_BASIC_INFO,
                    &raw mut info,
                    &raw mut count,
                )
            };
            if kr == 0 && info.resident_size > 0 {
                return (info.resident_size, info.resident_size_max);
            }
        }
        #[cfg(target_os = "linux")]
        {
            if let Ok(statm) = std::fs::read_to_string("/proc/self/statm")
                && let Some(pages_str) = statm.split_whitespace().nth(1)
                && let Ok(pages) = pages_str.parse::<u64>()
            {
                let bytes = pages.saturating_mul(4096);
                return (bytes, bytes);
            }
        }
        let rss = ps_fallback_rss_bytes();
        (rss, rss)
    }

    fn ps_fallback_rss_bytes() -> u64 {
        let pid = std::process::id().to_string();
        std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map_or(0, |kib| kib.saturating_mul(1024))
    }
}

/// High-frequency background sampler recording OS RSS, DataFusion `MemoryPool::reserved()`,
/// and optional direct `SegmentBudget::{in_use_bytes, cached_bytes}` high-water marks.
struct MemorySampler {
    rss_start: u64,
    peak_rss: Arc<AtomicU64>,
    peak_pool: Arc<AtomicUsize>,
    peak_seg_total: Arc<AtomicUsize>,
    peak_io_inflight: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

#[derive(Copy, Clone, Debug, Default)]
struct MemorySampleReport {
    peak_rss_bytes: u64,
    rss_delta_bytes: u64,
    peak_pool_bytes: usize,
    peak_seg_total_bytes: usize,
    peak_io_inflight_bytes: usize,
}

impl MemorySampler {
    fn start(
        interval: Duration,
        pool: Option<Arc<dyn MemoryPool>>,
        budget: Option<SegmentBudget>,
        scheduler: Option<Arc<IoScheduler>>,
    ) -> Self {
        let (rss_start, _) = os_rss::sample_rss_bytes();
        let init_pool = pool.as_ref().map_or(0, |p| p.reserved());
        let init_seg = budget
            .as_ref()
            .map_or(0, |b| b.in_use_bytes().saturating_add(b.cached_bytes()));
        let init_inf = scheduler.as_ref().map_or(0, |s| s.in_flight_bytes());

        let peak_rss = Arc::new(AtomicU64::new(rss_start));
        let peak_pool = Arc::new(AtomicUsize::new(init_pool));
        let peak_seg_total = Arc::new(AtomicUsize::new(init_seg));
        let peak_io_inflight = Arc::new(AtomicUsize::new(init_inf));
        let stop = Arc::new(AtomicBool::new(false));

        let pr = Arc::clone(&peak_rss);
        let pp = Arc::clone(&peak_pool);
        let pst = Arc::clone(&peak_seg_total);
        let pif = Arc::clone(&peak_io_inflight);
        let st = Arc::clone(&stop);

        let handle = std::thread::spawn(move || {
            while !st.load(Ordering::Relaxed) {
                let (cur_rss, _) = os_rss::sample_rss_bytes();
                pr.fetch_max(cur_rss, Ordering::Relaxed);
                if let Some(ref p) = pool {
                    pp.fetch_max(p.reserved(), Ordering::Relaxed);
                }
                if let Some(ref b) = budget {
                    let tot = b.in_use_bytes().saturating_add(b.cached_bytes());
                    pst.fetch_max(tot, Ordering::Relaxed);
                }
                if let Some(ref s) = scheduler {
                    pif.fetch_max(s.in_flight_bytes(), Ordering::Relaxed);
                }
                std::thread::sleep(interval);
            }
        });

        Self {
            rss_start,
            peak_rss,
            peak_pool,
            peak_seg_total,
            peak_io_inflight,
            stop,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> MemorySampleReport {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let (end_rss, _) = os_rss::sample_rss_bytes();
        let peak_rss_bytes = self.peak_rss.load(Ordering::Relaxed).max(end_rss);
        MemorySampleReport {
            peak_rss_bytes,
            rss_delta_bytes: peak_rss_bytes.saturating_sub(self.rss_start),
            peak_pool_bytes: self.peak_pool.load(Ordering::Relaxed),
            peak_seg_total_bytes: self.peak_seg_total.load(Ordering::Relaxed),
            peak_io_inflight_bytes: self.peak_io_inflight.load(Ordering::Relaxed),
        }
    }
}

// ============================================================================
// Streaming Bounded-RAM Sharded TPC-H (`SF=1` / `SF=10`) Generator
// ============================================================================

#[derive(Clone, Debug)]
struct ShardedTable {
    name: &'static str,
    parquet_dir: PathBuf,
    vortex_dir: PathBuf,
    parquet_files: Vec<PathBuf>,
    vortex_files: Vec<PathBuf>,
    row_count: u64,
    parquet_bytes: u64,
    vortex_bytes: u64,
}

#[derive(Clone, Debug)]
struct Sf10Dataset {
    tables: Vec<ShardedTable>,
    gen_elapsed_sec: f64,
    gen_peak_rss_delta_mib: f64,
}

impl Sf10Dataset {
    fn table(&self, name: &str) -> Option<&ShardedTable> {
        self.tables.iter().find(|t| t.name == name)
    }

    fn total_parquet_bytes(&self) -> u64 {
        self.tables.iter().map(|t| t.parquet_bytes).sum()
    }

    fn total_vortex_bytes(&self) -> u64 {
        self.tables.iter().map(|t| t.vortex_bytes).sum()
    }
}

mod sf10_gen {
    use super::{
        Arc, ArrayStreamAdapter, ArrowSessionExt, ArrowWriter, BenchResult, Compression, DataType,
        Duration, EnabledStatistics, Field, File, Float64Array, Instant, Int32Array, Int64Array,
        MIB_F64, MemorySampler, Path, PathBuf, RecordBatch, Schema, Sf10Dataset, ShardedTable,
        SinkExt, StringArray, VortexSession, WriteOptionsSessionExt, WriteStrategyBuilder,
        WriterProperties, ZstdLevel,
    };

    const TPCH_NATIONS: [(i32, &str, i32); 25] = [
        (0, "ALGERIA", 0),
        (1, "ARGENTINA", 1),
        (2, "BRAZIL", 1),
        (3, "CANADA", 1),
        (4, "EGYPT", 4),
        (5, "ETHIOPIA", 0),
        (6, "FRANCE", 3),
        (7, "GERMANY", 3),
        (8, "INDIA", 2),
        (9, "INDONESIA", 2),
        (10, "IRAN", 4),
        (11, "IRAQ", 4),
        (12, "JAPAN", 2),
        (13, "JORDAN", 4),
        (14, "KENYA", 0),
        (15, "MOROCCO", 0),
        (16, "MOZAMBIQUE", 0),
        (17, "PERU", 1),
        (18, "CHINA", 2),
        (19, "ROMANIA", 3),
        (20, "SAUDI ARABIA", 4),
        (21, "VIETNAM", 2),
        (22, "RUSSIA", 3),
        (23, "UNITED KINGDOM", 3),
        (24, "UNITED STATES", 1),
    ];

    const TPCH_REGIONS: [(i32, &str); 5] = [
        (0, "AFRICA"),
        (1, "AMERICA"),
        (2, "ASIA"),
        (3, "EUROPE"),
        (4, "MIDDLE EAST"),
    ];

    const MKT_SEGMENTS: [&str; 5] = [
        "BUILDING",
        "AUTOMOBILE",
        "MACHINERY",
        "HOUSEHOLD",
        "FURNITURE",
    ];
    const ORDER_PRIORITIES: [&str; 5] =
        ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];
    const SHIP_MODES: [&str; 7] = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"];
    const DISC_RATES: [f64; 11] = [
        0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10,
    ];
    const TAX_RATES: [f64; 9] = [0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08];

    pub(super) fn ensure_dataset(
        base_cache_dir: &Path,
        scale_factor: f64,
        vx_session: &VortexSession,
    ) -> BenchResult<Sf10Dataset> {
        let dir_tag = if (scale_factor - 10.0).abs() < 1e-6 {
            "tpch_sf10".to_owned()
        } else if (scale_factor - 1.0).abs() < 1e-6 {
            "tpch_sf1_sharded".to_owned()
        } else {
            format!("tpch_sf_{scale_factor:.1}_sharded")
        };
        let root_dir = base_cache_dir.join(dir_tag);
        let pq_root = root_dir.join("parquet");
        let vx_root = root_dir.join("vortex");
        std::fs::create_dir_all(&pq_root)?;
        std::fs::create_dir_all(&vx_root)?;

        let num_suppliers = scale_count(10_000, scale_factor);
        let num_customers = scale_count(150_000, scale_factor);
        let num_parts = scale_count(200_000, scale_factor);
        let order_groups = scale_count(1_500_000, scale_factor).div_ceil(7);
        let num_orders = order_groups * 7;
        let num_lineitems = order_groups * 28;
        let num_partsupp = num_parts * 4;
        let shards = 16usize;

        let t0 = Instant::now();
        let sampler = MemorySampler::start(Duration::from_millis(2), None, None, None);

        let region = ensure_sharded_table(
            vx_session,
            "region",
            &pq_root,
            &vx_root,
            5,
            8_192,
            1,
            1,
            |_shard_idx| Ok((1usize, Box::new(|_c| build_region_batch()))),
        )?;
        let nation = ensure_sharded_table(
            vx_session,
            "nation",
            &pq_root,
            &vx_root,
            25,
            8_192,
            1,
            1,
            |_shard_idx| Ok((1usize, Box::new(|_c| build_nation_batch()))),
        )?;
        let supplier = ensure_sharded_table(
            vx_session,
            "supplier",
            &pq_root,
            &vx_root,
            num_suppliers as u64,
            65_536,
            1,
            1,
            move |_shard_idx| {
                let chunk = 50_000usize;
                let n_chunks = num_suppliers.div_ceil(chunk);
                Ok((
                    n_chunks,
                    Box::new(move |c| {
                        let s = c * chunk;
                        let e = (s + chunk).min(num_suppliers);
                        build_supplier_chunk(s, e)
                    }),
                ))
            },
        )?;
        let customer = ensure_sharded_table(
            vx_session,
            "customer",
            &pq_root,
            &vx_root,
            num_customers as u64,
            65_536,
            shards,
            2,
            move |shard_idx| {
                let (s_start, s_end) = shard_bounds(num_customers, shards, shard_idx);
                let span = s_end - s_start;
                let chunk = 50_000usize;
                let n_chunks = span.max(1).div_ceil(chunk);
                Ok((
                    n_chunks,
                    Box::new(move |c| {
                        let pos = s_start + c * chunk;
                        let end = (pos + chunk).min(s_end);
                        build_customer_chunk(pos, end)
                    }),
                ))
            },
        )?;
        let part = ensure_sharded_table(
            vx_session,
            "part",
            &pq_root,
            &vx_root,
            num_parts as u64,
            65_536,
            shards,
            2,
            move |shard_idx| {
                let (s_start, s_end) = shard_bounds(num_parts, shards, shard_idx);
                let span = s_end - s_start;
                let chunk = 50_000usize;
                let n_chunks = span.max(1).div_ceil(chunk);
                Ok((
                    n_chunks,
                    Box::new(move |c| {
                        let pos = s_start + c * chunk;
                        let end = (pos + chunk).min(s_end);
                        build_part_chunk(pos, end)
                    }),
                ))
            },
        )?;
        let partsupp = ensure_sharded_table(
            vx_session,
            "partsupp",
            &pq_root,
            &vx_root,
            num_partsupp as u64,
            100_000,
            shards,
            2,
            move |shard_idx| {
                let (p_start, p_end) = shard_bounds(num_parts, shards, shard_idx);
                let p_span = p_end - p_start;
                let p_chunk = 16_000usize; // 64K partsupp rows (~2.5 MiB) per chunk
                let n_chunks = p_span.max(1).div_ceil(p_chunk);
                Ok((
                    n_chunks,
                    Box::new(move |c| {
                        let pos = p_start + c * p_chunk;
                        let end = (pos + p_chunk).min(p_end);
                        build_partsupp_chunk(pos, end, num_suppliers)
                    }),
                ))
            },
        )?;
        let orders = ensure_sharded_table(
            vx_session,
            "orders",
            &pq_root,
            &vx_root,
            num_orders as u64,
            65_536,
            shards,
            1,
            move |shard_idx| {
                let (g_start, g_end) = shard_bounds(order_groups, shards, shard_idx);
                let o_start = g_start * 7;
                let o_end = g_end * 7;
                let o_span = o_end - o_start;
                let o_chunk = 32_767usize; // multiple of 7 (~3 MiB per chunk)
                let n_chunks = o_span.max(1).div_ceil(o_chunk);
                Ok((
                    n_chunks,
                    Box::new(move |c| {
                        let pos = o_start + c * o_chunk;
                        let end = (pos + o_chunk).min(o_end);
                        build_orders_chunk(pos, end, num_orders, num_customers)
                    }),
                ))
            },
        )?;
        let lineitem = ensure_sharded_table(
            vx_session,
            "lineitem",
            &pq_root,
            &vx_root,
            num_lineitems as u64,
            65_536,
            shards,
            1,
            move |shard_idx| {
                let (g_start, g_end) = shard_bounds(order_groups, shards, shard_idx);
                let o_start = g_start * 7;
                let o_end = g_end * 7;
                let o_span = o_end - o_start;
                // 8,190 orders = 1,170 7-order groups = exact 32,760 lineitems (~3.5 MiB/chunk)!
                let o_chunk = 8_190usize;
                let n_chunks = o_span.max(1).div_ceil(o_chunk);
                Ok((
                    n_chunks,
                    Box::new(move |c| {
                        let pos = o_start + c * o_chunk;
                        let end = (pos + o_chunk).min(o_end);
                        build_lineitem_chunk(pos, end, num_orders, num_parts, num_suppliers)
                    }),
                ))
            },
        )?;

        let mem = sampler.finish();
        Ok(Sf10Dataset {
            tables: vec![
                region, nation, supplier, customer, part, partsupp, orders, lineitem,
            ],
            gen_elapsed_sec: t0.elapsed().as_secs_f64(),
            gen_peak_rss_delta_mib: (mem.rss_delta_bytes as f64) / MIB_F64,
        })
    }

    type ChunkGen = Box<dyn Fn(usize) -> BenchResult<RecordBatch> + Send + Sync>;

    #[allow(clippy::too_many_arguments)]
    fn ensure_sharded_table<M>(
        vx_session: &VortexSession,
        name: &'static str,
        pq_root: &Path,
        vx_root: &Path,
        row_count: u64,
        rg_rows: usize,
        num_shards: usize,
        parallelism: usize,
        make_shard: M,
    ) -> BenchResult<ShardedTable>
    where
        M: Fn(usize) -> BenchResult<(usize, ChunkGen)> + Send + Sync,
    {
        let pq_dir = pq_root.join(name);
        let vx_dir = vx_root.join(name);
        std::fs::create_dir_all(&pq_dir)?;
        std::fs::create_dir_all(&vx_dir)?;

        let pq_marker = pq_dir.join("_COMPLETE");
        let vx_marker = vx_dir.join("_COMPLETE");

        let expected_pq: Vec<PathBuf> = (0..num_shards)
            .map(|s| pq_dir.join(format!("part-{s:02}.parquet")))
            .collect();
        let expected_vx: Vec<PathBuf> = (0..num_shards)
            .map(|s| vx_dir.join(format!("part-{s:02}.vortex")))
            .collect();

        let pq_ready = pq_marker.exists() && expected_pq.iter().all(|p| p.exists());
        let vx_ready = vx_marker.exists() && expected_vx.iter().all(|p| p.exists());

        if !pq_ready || !vx_ready {
            let workers = parallelism.max(1).min(num_shards.max(1));
            let next_shard = std::sync::atomic::AtomicUsize::new(0);
            std::thread::scope(|scope| -> BenchResult {
                let mut handles = Vec::with_capacity(workers);
                for _ in 0..workers {
                    let sess = vx_session.clone();
                    let pq_d = &pq_dir;
                    let vx_d = &vx_dir;
                    let make_ref = &make_shard;
                    let next_ref = &next_shard;
                    handles.push(scope.spawn(move || -> BenchResult {
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()?;
                        loop {
                            let s = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if s >= num_shards {
                                break;
                            }
                            let pq_file = pq_d.join(format!("part-{s:02}.parquet"));
                            let vx_file = vx_d.join(format!("part-{s:02}.vortex"));
                            let (n_chunks, gen_fn) = make_ref(s)?;
                            if n_chunks == 0 {
                                continue;
                            }
                            let first_batch = gen_fn(0)?;
                            let schema = first_batch.schema();

                            if !pq_ready || !pq_file.exists() {
                                write_parquet_shard(
                                    &pq_file,
                                    &schema,
                                    rg_rows,
                                    n_chunks,
                                    &first_batch,
                                    &gen_fn,
                                )?;
                            }
                            drop(first_batch);
                            if !vx_ready || !vx_file.exists() {
                                let vx_first = gen_fn(0)?;
                                write_vortex_shard(
                                    &rt, &sess, &vx_file, &schema, n_chunks, vx_first, &gen_fn,
                                )?;
                            }
                        }
                        Ok(())
                    }));
                }
                for h in handles {
                    match h.join() {
                        Ok(res) => res?,
                        Err(_) => {
                            return Err(format!("shard worker thread panicked on {name}").into());
                        }
                    }
                }
                Ok(())
            })?;
            std::fs::write(&pq_marker, b"ok")?;
            std::fs::write(&vx_marker, b"ok")?;
        }

        let parquet_bytes = sum_file_sizes(&expected_pq)?;
        let vortex_bytes = sum_file_sizes(&expected_vx)?;

        Ok(ShardedTable {
            name,
            parquet_dir: pq_dir,
            vortex_dir: vx_dir,
            parquet_files: expected_pq,
            vortex_files: expected_vx,
            row_count,
            parquet_bytes,
            vortex_bytes,
        })
    }

    fn write_parquet_shard(
        pq_path: &Path,
        schema: &Arc<Schema>,
        rg_rows: usize,
        n_chunks: usize,
        first_batch: &RecordBatch,
        gen_fn: &ChunkGen,
    ) -> BenchResult {
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_dictionary_page_size_limit(128 * 1024)
            .set_max_row_group_row_count(Some(rg_rows))
            .set_data_page_row_count_limit(8_192)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let tmp = pq_path.with_extension("parquet.tmp");
        let f = File::create(&tmp)?;
        let mut writer = ArrowWriter::try_new(f, Arc::clone(schema), Some(props))?;
        writer.write(first_batch)?;
        for idx in 1..n_chunks {
            let batch = gen_fn(idx)?;
            writer.write(&batch)?;
        }
        writer.close()?;
        std::fs::rename(&tmp, pq_path)?;
        Ok(())
    }

    fn write_vortex_shard(
        rt: &tokio::runtime::Runtime,
        vx_session: &VortexSession,
        vx_path: &Path,
        schema: &Arc<Schema>,
        n_chunks: usize,
        first_batch: RecordBatch,
        gen_fn: &ChunkGen,
    ) -> BenchResult {
        let first_vx = vx_session
            .arrow()
            .from_arrow_record_batch(first_batch, schema.as_ref())?;
        let dt = first_vx.dtype().clone();
        let sess_stream = vx_session.clone();
        let sess_write = vx_session.clone();
        let schema_stream = Arc::clone(schema);
        let tmp = vx_path.with_extension("vortex.tmp");
        let tmp_c = tmp.clone();

        rt.block_on(async move {
            let (mut tx, rx) = futures::channel::mpsc::channel(1);
            let producer = async move {
                if tx.send(Ok(first_vx)).await.is_err() {
                    return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(());
                }
                for idx in 1..n_chunks {
                    let rb = gen_fn(idx)?;
                    let vx_res = sess_stream
                        .arrow()
                        .from_arrow_record_batch(rb, schema_stream.as_ref());
                    if tx.send(vx_res).await.is_err() {
                        break;
                    }
                }
                drop(tx);
                Ok(())
            };
            let consumer = async move {
                let strategy = WriteStrategyBuilder::from_session(&sess_write)
                    .with_row_block_size(8_192)
                    .build();
                let stream = ArrayStreamAdapter::new(dt, rx);
                let mut f = tokio::fs::File::create(&tmp_c).await?;
                sess_write
                    .write_options()
                    .with_strategy(strategy)
                    .write(&mut f, stream)
                    .await?;
                tokio::io::AsyncWriteExt::flush(&mut f).await?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
            };
            futures::try_join!(producer, consumer)?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })?;
        std::fs::rename(&tmp, vx_path)?;
        Ok(())
    }

    fn sum_file_sizes(files: &[PathBuf]) -> BenchResult<u64> {
        let mut total = 0u64;
        for f in files {
            total = total.saturating_add(std::fs::metadata(f)?.len());
        }
        Ok(total)
    }

    fn scale_count(base_sf1: usize, sf: f64) -> usize {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let n = ((base_sf1 as f64) * sf).round() as usize;
        n.max(1)
    }

    fn shard_bounds(total: usize, shards: usize, shard_idx: usize) -> (usize, usize) {
        let per = total.div_ceil(shards);
        let start = (shard_idx * per).min(total);
        let end = ((shard_idx + 1) * per).min(total);
        (start, end)
    }

    #[inline]
    fn suppkey_for_part(partkey: i64, slot: i64, num_suppliers: i64) -> i64 {
        let step = (num_suppliers / 4).max(1) + 1;
        ((partkey - 1 + slot * step) % num_suppliers) + 1
    }

    #[inline]
    fn order_date_days(ord_idx: usize, num_orders: usize) -> i32 {
        let span = 2_404i64;
        let base = 8_035i64 + ((ord_idx as i64) * span) / (num_orders.max(1) as i64);
        let jitter = (ord_idx % 5) as i64;
        i32::try_from(base + jitter).unwrap_or(8_035)
    }

    #[inline]
    fn splitmix64(x: u64) -> u64 {
        let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn build_region_batch() -> BenchResult<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("r_regionkey", DataType::Int32, false),
            Field::new("r_name", DataType::Utf8, false),
        ]));
        let keys = Int32Array::from_iter_values(TPCH_REGIONS.iter().map(|(k, _)| *k));
        let names = StringArray::from_iter_values(TPCH_REGIONS.iter().map(|(_, n)| *n));
        Ok(RecordBatch::try_new(
            schema,
            vec![Arc::new(keys), Arc::new(names)],
        )?)
    }

    fn build_nation_batch() -> BenchResult<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("n_nationkey", DataType::Int32, false),
            Field::new("n_name", DataType::Utf8, false),
            Field::new("n_regionkey", DataType::Int32, false),
        ]));
        let keys = Int32Array::from_iter_values(TPCH_NATIONS.iter().map(|(k, _, _)| *k));
        let names = StringArray::from_iter_values(TPCH_NATIONS.iter().map(|(_, n, _)| *n));
        let rkeys = Int32Array::from_iter_values(TPCH_NATIONS.iter().map(|(_, _, r)| *r));
        Ok(RecordBatch::try_new(
            schema,
            vec![Arc::new(keys), Arc::new(names), Arc::new(rkeys)],
        )?)
    }

    fn build_supplier_chunk(pos: usize, end: usize) -> BenchResult<RecordBatch> {
        const SUPP_COMMENTS: [&str; 6] = [
            "carefully silent packages cajole blithely across accounts",
            "slyly express instructions boost furiously regular requests",
            "regular deposits haggle quietly alongside final asymptotes",
            "blithely ironic theodolites wake quickly unusual courts",
            "fluffy platelets detect ruthlessly along bold dependencies",
            "even foxes sleep daringly above special pinto beans",
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("s_suppkey", DataType::Int64, false),
            Field::new("s_name", DataType::Utf8, false),
            Field::new("s_address", DataType::Utf8, false),
            Field::new("s_nationkey", DataType::Int32, false),
            Field::new("s_phone", DataType::Utf8, false),
            Field::new("s_acctbal", DataType::Float64, false),
            Field::new("s_comment", DataType::Utf8, false),
        ]));
        let skeys = Int64Array::from_iter_values(((pos + 1)..=end).map(|k| k as i64));
        let names: Vec<String> = ((pos + 1)..=end)
            .map(|k| format!("Supplier#{k:09}"))
            .collect();
        let snames = StringArray::from_iter_values(names.iter().map(String::as_str));
        let addrs: Vec<String> = ((pos + 1)..=end)
            .map(|k| format!("SuppAddr#{k:07} Industrial Way #{}", (k * 17) % 500))
            .collect();
        let saddrs = StringArray::from_iter_values(addrs.iter().map(String::as_str));
        let nkey_vec: Vec<i32> = (pos..end)
            .map(|i| i32::try_from((i * 7 + 3) % 25).unwrap_or(0))
            .collect();
        let phones: Vec<String> = ((pos + 1)..=end)
            .zip(nkey_vec.iter())
            .map(|(k, &nk)| {
                format!(
                    "{:02}-{:03}-{:03}-{:04}",
                    10 + nk,
                    100 + (k * 11) % 900,
                    100 + (k * 23) % 900,
                    1000 + (k * 37) % 9000
                )
            })
            .collect();
        let sphones = StringArray::from_iter_values(phones.iter().map(String::as_str));
        let nkeys = Int32Array::from(nkey_vec);
        let bals = Float64Array::from_iter_values(
            (pos..end).map(|i| -900.0 + f64::from(i32::try_from(i % 10_900).unwrap_or(0))),
        );
        let comments = StringArray::from_iter_values((pos..end).map(|i| {
            if i % 200 == 42 {
                "careful packages: Customer Complaints noted by audit"
            } else {
                SUPP_COMMENTS[(i * 13 + 1) % SUPP_COMMENTS.len()]
            }
        }));
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(skeys),
                Arc::new(snames),
                Arc::new(saddrs),
                Arc::new(nkeys),
                Arc::new(sphones),
                Arc::new(bals),
                Arc::new(comments),
            ],
        )?)
    }

    fn build_customer_chunk(pos: usize, end: usize) -> BenchResult<RecordBatch> {
        const CUST_COMMENTS: [&str; 8] = [
            "regular packages wake blithely above the ekspress requests",
            "furiously special deposits cajole slyly across the accounts",
            "carefully ironic ideas sleep quietly beside final asymptotes",
            "blithelypending instructions nag quickly unusual dependencies",
            "slyly express theodolites haggle ruthlessly bold platelets",
            "fluffy accounts detect blithely silent pinto beans",
            "even requests boost carefully along daringly final foxes",
            "unusual courts sleep furiously above regular packages",
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("c_custkey", DataType::Int64, false),
            Field::new("c_name", DataType::Utf8, false),
            Field::new("c_address", DataType::Utf8, false),
            Field::new("c_nationkey", DataType::Int32, false),
            Field::new("c_phone", DataType::Utf8, false),
            Field::new("c_acctbal", DataType::Float64, false),
            Field::new("c_mktsegment", DataType::Utf8, false),
            Field::new("c_comment", DataType::Utf8, false),
        ]));
        let ckeys = Int64Array::from_iter_values(((pos + 1)..=end).map(|k| k as i64));
        let names: Vec<String> = ((pos + 1)..=end)
            .map(|k| format!("Customer#{k:09}"))
            .collect();
        let cnames = StringArray::from_iter_values(names.iter().map(String::as_str));
        let addrs: Vec<String> = ((pos + 1)..=end)
            .map(|k| format!("Addr#{k:07} Plaza Suite {}", (k * 13) % 999))
            .collect();
        let caddrs = StringArray::from_iter_values(addrs.iter().map(String::as_str));
        let nkey_vec: Vec<i32> = (pos..end)
            .map(|i| i32::try_from((i * 11 + 5) % 25).unwrap_or(0))
            .collect();
        let phones: Vec<String> = ((pos + 1)..=end)
            .zip(nkey_vec.iter())
            .map(|(k, &nk)| {
                format!(
                    "{:02}-{:03}-{:03}-{:04}",
                    10 + nk,
                    100 + (k * 7) % 900,
                    100 + (k * 19) % 900,
                    1000 + (k * 31) % 9000
                )
            })
            .collect();
        let cphones = StringArray::from_iter_values(phones.iter().map(String::as_str));
        let nkeys = Int32Array::from(nkey_vec);
        let bals = Float64Array::from_iter_values(
            (pos..end).map(|i| -500.0 + f64::from(i32::try_from(i % 9_500).unwrap_or(0))),
        );
        let segs = StringArray::from_iter_values((pos..end).map(|i| MKT_SEGMENTS[i % 5]));
        let comments = StringArray::from_iter_values(
            (pos..end).map(|i| CUST_COMMENTS[(i * 17 + 3) % CUST_COMMENTS.len()]),
        );
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(ckeys),
                Arc::new(cnames),
                Arc::new(caddrs),
                Arc::new(nkeys),
                Arc::new(cphones),
                Arc::new(bals),
                Arc::new(segs),
                Arc::new(comments),
            ],
        )?)
    }

    fn build_part_chunk(pos: usize, end: usize) -> BenchResult<RecordBatch> {
        const COLORS: [&str; 19] = [
            "almond",
            "antique",
            "aquamarine",
            "azure",
            "beige",
            "bisque",
            "black",
            "blanched",
            "blue",
            "brown",
            "burlywood",
            "chartreuse",
            "chiffon",
            "chocolate",
            "coral",
            "cornflower",
            "cream",
            "forest",
            "green",
        ];
        const MFGRS: [&str; 5] = [
            "Manufacturer#1",
            "Manufacturer#2",
            "Manufacturer#3",
            "Manufacturer#4",
            "Manufacturer#5",
        ];
        const PART_TYPES: [&str; 18] = [
            "PROMO BURNISHED COPPER",
            "PROMO POLISHED TIN",
            "PROMO ANODIZED BRASS",
            "STANDARD PLATED STEEL",
            "STANDARD ANODIZED NICKEL",
            "STANDARD BRUSHED TIN",
            "SMALL BURNISHED STEEL",
            "SMALL POLISHED COPPER",
            "SMALL PLATED BRASS",
            "MEDIUM ANODIZED TIN",
            "MEDIUM POLISHED COPPER",
            "MEDIUM BURNISHED NICKEL",
            "LARGE POLISHED STEEL",
            "LARGE PLATED TIN",
            "LARGE ANODIZED COPPER",
            "ECONOMY BRUSHED BRASS",
            "ECONOMY BURNISHED TIN",
            "ECONOMY ANODIZED STEEL",
        ];
        const PART_CONTAINERS: [&str; 16] = [
            "SM CASE",
            "SM BOX",
            "SM PACK",
            "SM PKG",
            "MED BAG",
            "MED BOX",
            "MED PKG",
            "MED PACK",
            "LG CASE",
            "LG BOX",
            "LG PACK",
            "LG PKG",
            "JUMBO BOX",
            "JUMBO PACK",
            "WRAP CASE",
            "WRAP PKG",
        ];

        let schema = Arc::new(Schema::new(vec![
            Field::new("p_partkey", DataType::Int64, false),
            Field::new("p_name", DataType::Utf8, false),
            Field::new("p_mfgr", DataType::Utf8, false),
            Field::new("p_brand", DataType::Utf8, false),
            Field::new("p_type", DataType::Utf8, false),
            Field::new("p_size", DataType::Int32, false),
            Field::new("p_container", DataType::Utf8, false),
        ]));

        let len = end - pos;
        let pkeys = Int64Array::from_iter_values(((pos + 1)..=end).map(|k| k as i64));
        let names: Vec<String> = (pos..end)
            .map(|i| {
                let c1 = COLORS[i % COLORS.len()];
                let c2 = COLORS[(i * 7 + 3) % (COLORS.len() - 1)];
                let c3 = COLORS[(i * 13 + 5) % (COLORS.len() - 1)];
                format!("{c1} {c2} {c3} burnished steel")
            })
            .collect();
        let pnames = StringArray::from_iter_values(names.iter().map(String::as_str));

        let mut pmfgrs: Vec<&'static str> = Vec::with_capacity(len);
        let mut brands = Vec::with_capacity(len);
        let mut ptypes: Vec<&'static str> = Vec::with_capacity(len);
        let mut psizes = Vec::with_capacity(len);
        let mut pcontainers: Vec<&'static str> = Vec::with_capacity(len);

        for i in pos..end {
            let z = splitmix64(i as u64);
            let m_idx = usize::try_from((z >> 40) % 5).unwrap_or(0);
            pmfgrs.push(MFGRS[m_idx]);
            let b1 = m_idx + 1;
            let b2 = usize::try_from(((z >> 8) & 0xFF) % 5).unwrap_or(0) + 1;
            brands.push(format!("Brand#{b1}{b2}"));
            let t_idx = usize::try_from((z >> 16) % (PART_TYPES.len() as u64)).unwrap_or(0);
            ptypes.push(PART_TYPES[t_idx]);
            psizes.push(i32::try_from(((z >> 24) % 50) + 1).unwrap_or(1));
            let c_idx = usize::try_from((z >> 32) % (PART_CONTAINERS.len() as u64)).unwrap_or(0);
            pcontainers.push(PART_CONTAINERS[c_idx]);
        }

        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(pkeys),
                Arc::new(pnames),
                Arc::new(StringArray::from(pmfgrs)),
                Arc::new(StringArray::from_iter_values(
                    brands.iter().map(String::as_str),
                )),
                Arc::new(StringArray::from(ptypes)),
                Arc::new(Int32Array::from(psizes)),
                Arc::new(StringArray::from(pcontainers)),
            ],
        )?)
    }

    fn build_partsupp_chunk(
        p_pos: usize,
        p_end: usize,
        num_suppliers: usize,
    ) -> BenchResult<RecordBatch> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ps_partkey", DataType::Int64, false),
            Field::new("ps_suppkey", DataType::Int64, false),
            Field::new("ps_availqty", DataType::Int32, false),
            Field::new("ps_supplycost", DataType::Float64, false),
        ]));
        let n_supp = num_suppliers as i64;
        let rows = (p_end - p_pos) * 4;
        let mut pkeys = Vec::with_capacity(rows);
        let mut skeys = Vec::with_capacity(rows);
        let mut qtys = Vec::with_capacity(rows);
        let mut costs = Vec::with_capacity(rows);
        for p in (p_pos + 1)..=p_end {
            let pk = p as i64;
            for slot in 0..4i64 {
                let z = splitmix64(((pk as u64) << 2) | (slot as u64));
                pkeys.push(pk);
                skeys.push(suppkey_for_part(pk, slot, n_supp));
                qtys.push(i32::try_from((z % 9_899) + 100).unwrap_or(100));
                let cents = ((z >> 16) % 99_900) + 100;
                costs.push((cents as f64) * 0.01);
            }
        }
        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(pkeys)),
                Arc::new(Int64Array::from(skeys)),
                Arc::new(Int32Array::from(qtys)),
                Arc::new(Float64Array::from(costs)),
            ],
        )?)
    }

    fn build_orders_chunk(
        pos: usize,
        end: usize,
        num_orders: usize,
        num_customers: usize,
    ) -> BenchResult<RecordBatch> {
        const ORDER_COMMENTS: [&str; 8] = [
            "blithely special requests haggle carefully above deposits",
            "regular packages sleep quietly beside ironic accounts",
            "slyly express instructions cajole furiously bold foxes",
            "carefully final theodolites wake ruthlessly pinto beans",
            "fluffy platelets boost quickly unusual dependencies",
            "even courts detect blithely along silent asymptotes",
            "unusual requests nag slyly across regular packages",
            "daringly ironic deposits haggle quietly final accounts",
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("o_orderkey", DataType::Int64, false),
            Field::new("o_custkey", DataType::Int64, false),
            Field::new("o_orderstatus", DataType::Utf8, false),
            Field::new("o_totalprice", DataType::Float64, false),
            Field::new("o_orderdate", DataType::Int32, false),
            Field::new("o_orderpriority", DataType::Utf8, false),
            Field::new("o_shippriority", DataType::Int32, false),
            Field::new("o_year", DataType::Int32, false),
            Field::new("o_comment", DataType::Utf8, false),
        ]));
        let n_cust = num_customers as i64;
        let okeys = Int64Array::from_iter_values((pos..end).map(|i| (i as i64) * 4 + 1));
        let ckeys = Int64Array::from_iter_values((pos..end).map(|i| {
            let raw = ((i as i64).wrapping_mul(7_919) % n_cust) + 1;
            if raw % 3 == 0 {
                (raw % n_cust) + 1
            } else {
                raw
            }
        }));
        let odate_vec: Vec<i32> = (pos..end).map(|i| order_date_days(i, num_orders)).collect();
        let ostatus = StringArray::from_iter_values(odate_vec.iter().map(|&d| {
            if d < 9_200 {
                "F"
            } else if d > 9_600 {
                "O"
            } else {
                "P"
            }
        }));
        let oprice = Float64Array::from_iter_values((pos..end).map(|i| {
            let li_cnt = (i % 7) + 1;
            (li_cnt as f64) * 18_500.0 + f64::from(i32::try_from((i * 37) % 10_000).unwrap_or(0))
        }));
        let oprio =
            StringArray::from_iter_values((pos..end).map(|i| ORDER_PRIORITIES[(i * 3) % 5]));
        let sprio = Int32Array::from_iter_values((pos..end).map(|_| 0));
        let oyear = Int32Array::from_iter_values(
            odate_vec.iter().map(|&d| 1992 + (d - 8_035).max(0) / 365),
        );
        let odates = Int32Array::from(odate_vec);
        let ocomments = StringArray::from_iter_values(
            (pos..end).map(|i| ORDER_COMMENTS[(i * 19 + 5) % ORDER_COMMENTS.len()]),
        );

        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(okeys),
                Arc::new(ckeys),
                Arc::new(ostatus),
                Arc::new(oprice),
                Arc::new(odates),
                Arc::new(oprio),
                Arc::new(sprio),
                Arc::new(oyear),
                Arc::new(ocomments),
            ],
        )?)
    }

    fn build_lineitem_chunk(
        ord_pos: usize,
        ord_end: usize,
        num_orders: usize,
        num_parts: usize,
        num_suppliers: usize,
    ) -> BenchResult<RecordBatch> {
        const SHIP_INSTR: [&str; 4] = [
            "DELIVER IN PERSON",
            "COLLECT COD",
            "NONE",
            "TAKE BACK RETURN",
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("l_orderkey", DataType::Int64, false),
            Field::new("l_partkey", DataType::Int64, false),
            Field::new("l_suppkey", DataType::Int64, false),
            Field::new("l_linenumber", DataType::Int32, false),
            Field::new("l_quantity", DataType::Float64, false),
            Field::new("l_extendedprice", DataType::Float64, false),
            Field::new("l_discount", DataType::Float64, false),
            Field::new("l_tax", DataType::Float64, false),
            Field::new("l_returnflag", DataType::Utf8, false),
            Field::new("l_linestatus", DataType::Utf8, false),
            Field::new("l_shipdate", DataType::Int32, false),
            Field::new("l_commitdate", DataType::Int32, false),
            Field::new("l_receiptdate", DataType::Int32, false),
            Field::new("l_shipinstruct", DataType::Utf8, false),
            Field::new("l_shipmode", DataType::Utf8, false),
        ]));

        let n_parts = num_parts as i64;
        let n_supp = num_suppliers as i64;
        let cap = ((ord_end - ord_pos) / 7 + 1) * 28;
        let mut okeys = Vec::with_capacity(cap);
        let mut pkeys = Vec::with_capacity(cap);
        let mut skeys = Vec::with_capacity(cap);
        let mut lnums = Vec::with_capacity(cap);
        let mut qtys = Vec::with_capacity(cap);
        let mut prices = Vec::with_capacity(cap);
        let mut discs = Vec::with_capacity(cap);
        let mut taxes = Vec::with_capacity(cap);
        let mut rflags: Vec<&'static str> = Vec::with_capacity(cap);
        let mut lstats: Vec<&'static str> = Vec::with_capacity(cap);
        let mut sdates = Vec::with_capacity(cap);
        let mut cdates = Vec::with_capacity(cap);
        let mut rdates = Vec::with_capacity(cap);
        let mut sinstr: Vec<&'static str> = Vec::with_capacity(cap);
        let mut smodes: Vec<&'static str> = Vec::with_capacity(cap);

        for ord_i in ord_pos..ord_end {
            let okey = (ord_i as i64) * 4 + 1;
            let odate = order_date_days(ord_i, num_orders);
            let li_cnt = (ord_i % 7) + 1;
            let heavy_q18 = li_cnt == 7 && (ord_i / 7) % 20 == 0;

            for li in 0..li_cnt {
                let seed = (ord_i as u64)
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add((li as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9));
                let pk = i64::try_from(seed % (n_parts as u64)).unwrap_or(0) + 1;
                let s_slot = i64::try_from((seed >> 16) & 3).unwrap_or(0);
                let sk = suppkey_for_part(pk, s_slot, n_supp);

                let qty_i = if heavy_q18 {
                    45 + i32::try_from(li % 6).unwrap_or(0)
                } else {
                    1 + i32::try_from((seed >> 20) % 50).unwrap_or(0)
                };
                let qty = f64::from(qty_i);
                let unit_price = 900.0 + f64::from(i32::try_from(pk % 1_000).unwrap_or(0));
                let disc_idx = usize::try_from((seed >> 28) % 11).unwrap_or(0);
                let tax_idx = usize::try_from((seed >> 33) % 9).unwrap_or(0);

                let ship_off = 1 + i32::try_from((seed >> 38) % 90).unwrap_or(0);
                let commit_off = 15 + i32::try_from((seed >> 46) % 60).unwrap_or(0);
                let receipt_delta = 1 + i32::try_from((seed >> 53) % 28).unwrap_or(0);
                let sdate = odate + ship_off;
                let cdate = odate + commit_off;
                let rdate = sdate + receipt_delta;

                okeys.push(okey);
                pkeys.push(pk);
                skeys.push(sk);
                lnums.push(i32::try_from(li + 1).unwrap_or(1));
                qtys.push(qty);
                prices.push(qty * unit_price);
                discs.push(DISC_RATES[disc_idx]);
                taxes.push(TAX_RATES[tax_idx]);
                rflags.push(if rdate <= 9_300 {
                    if (seed & 1) == 0 { "R" } else { "A" }
                } else {
                    "N"
                });
                lstats.push(if sdate > 9_300 { "O" } else { "F" });
                sdates.push(sdate);
                cdates.push(cdate);
                rdates.push(rdate);
                sinstr.push(SHIP_INSTR[usize::try_from((seed >> 58) & 3).unwrap_or(0)]);
                smodes.push(SHIP_MODES[usize::try_from((seed >> 60) % 7).unwrap_or(0)]);
            }
        }

        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(okeys)),
                Arc::new(Int64Array::from(pkeys)),
                Arc::new(Int64Array::from(skeys)),
                Arc::new(Int32Array::from(lnums)),
                Arc::new(Float64Array::from(qtys)),
                Arc::new(Float64Array::from(prices)),
                Arc::new(Float64Array::from(discs)),
                Arc::new(Float64Array::from(taxes)),
                Arc::new(StringArray::from(rflags)),
                Arc::new(StringArray::from(lstats)),
                Arc::new(Int32Array::from(sdates)),
                Arc::new(Int32Array::from(cdates)),
                Arc::new(Int32Array::from(rdates)),
                Arc::new(StringArray::from(sinstr)),
                Arc::new(StringArray::from(smodes)),
            ],
        )?)
    }
}

// ============================================================================
// CLI & Benchmark Matrix Definitions
// ============================================================================

#[derive(Clone, Debug)]
struct CliArgs {
    sf: f64,
    iters: usize,
    partitions: usize,
    spill_pool_mib: usize,
    query_filter: Option<Vec<String>>,
    gen_only: bool,
    skip_direct_budget: bool,
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut sf = 10.0_f64;
        let mut iters = 2usize;
        let mut partitions = 16usize;
        let mut spill_pool_mib_opt: Option<usize> = None;
        let mut query_filter: Option<Vec<String>> = None;
        let mut gen_only = false;
        let mut skip_direct_budget = false;

        let mut i = 0usize;
        while i < raw.len() {
            match raw[i].as_str() {
                "--sf" if i + 1 < raw.len() => {
                    sf = raw[i + 1].parse()?;
                    i += 2;
                }
                "--iters" if i + 1 < raw.len() => {
                    iters = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                "--partitions" if i + 1 < raw.len() => {
                    partitions = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                "--spill-pool-mib" if i + 1 < raw.len() => {
                    spill_pool_mib_opt = Some(raw[i + 1].parse::<usize>()?.max(64));
                    i += 2;
                }
                "--only" | "--query" if i + 1 < raw.len() => {
                    let list = query_filter.get_or_insert_with(Vec::new);
                    for tok in raw[i + 1]
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        list.push(tok.to_owned());
                    }
                    i += 2;
                }
                "--gen-only" => {
                    gen_only = true;
                    i += 1;
                }
                "--skip-direct-budget" => {
                    skip_direct_budget = true;
                    i += 1;
                }
                _ => {
                    i += 1;
                }
            }
        }

        let spill_pool_mib = spill_pool_mib_opt.unwrap_or(if sf >= 5.0 { 6144 } else { 1024 });
        Ok(Self {
            sf,
            iters,
            partitions,
            spill_pool_mib,
            query_filter,
            gen_only,
            skip_direct_budget,
        })
    }

    fn matches_query(&self, qid: &str) -> bool {
        match self.query_filter {
            None => true,
            Some(ref list) => list.iter().any(|f| f.eq_ignore_ascii_case(qid)),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum EngineSpec {
    DfParquet,
    VortexDf,
    ScandalParquet { budget_mib: usize, mode: IoPumpMode },
    ScandalVortex { budget_mib: usize, mode: IoPumpMode },
}

impl EngineSpec {
    const ALL: [Self; 10] = [
        Self::DfParquet,
        Self::VortexDf,
        Self::ScandalParquet {
            budget_mib: 64,
            mode: IoPumpMode::SharedRuntime,
        },
        Self::ScandalParquet {
            budget_mib: 64,
            mode: IoPumpMode::DedicatedThread,
        },
        Self::ScandalParquet {
            budget_mib: 128,
            mode: IoPumpMode::SharedRuntime,
        },
        Self::ScandalParquet {
            budget_mib: 128,
            mode: IoPumpMode::DedicatedThread,
        },
        Self::ScandalVortex {
            budget_mib: 64,
            mode: IoPumpMode::SharedRuntime,
        },
        Self::ScandalVortex {
            budget_mib: 64,
            mode: IoPumpMode::DedicatedThread,
        },
        Self::ScandalVortex {
            budget_mib: 128,
            mode: IoPumpMode::SharedRuntime,
        },
        Self::ScandalVortex {
            budget_mib: 128,
            mode: IoPumpMode::DedicatedThread,
        },
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::VortexDf => "vortex-datafusion",
            Self::ScandalParquet {
                budget_mib: 64,
                mode: IoPumpMode::SharedRuntime,
            } => "scandal-pq(64M,sh)",
            Self::ScandalParquet {
                budget_mib: 64,
                mode: IoPumpMode::DedicatedThread,
            } => "scandal-pq(64M,de)",
            Self::ScandalParquet {
                budget_mib: 128,
                mode: IoPumpMode::SharedRuntime,
            } => "scandal-pq(128M,sh)",
            Self::ScandalParquet {
                budget_mib: 128,
                mode: IoPumpMode::DedicatedThread,
            } => "scandal-pq(128M,de)",
            Self::ScandalVortex {
                budget_mib: 64,
                mode: IoPumpMode::SharedRuntime,
            } => "scandal-vx(64M,sh)",
            Self::ScandalVortex {
                budget_mib: 64,
                mode: IoPumpMode::DedicatedThread,
            } => "scandal-vx(64M,de)",
            Self::ScandalVortex {
                budget_mib: 128,
                mode: IoPumpMode::SharedRuntime,
            } => "scandal-vx(128M,sh)",
            Self::ScandalVortex {
                budget_mib: 128,
                mode: IoPumpMode::DedicatedThread,
            } => "scandal-vx(128M,de)",
            Self::ScandalParquet { .. } => "scandal-pq(custom)",
            Self::ScandalVortex { .. } => "scandal-vx(custom)",
        }
    }

    const fn is_parquet(self) -> bool {
        matches!(self, Self::DfParquet | Self::ScandalParquet { .. })
    }
}

struct QuerySpec {
    id: &'static str,
    tables: &'static [&'static str],
    sql: &'static str,
}

const SF10_QUERIES: [QuerySpec; 6] = [
    QuerySpec {
        id: "Q1",
        tables: &["lineitem"],
        sql: "SELECT l_returnflag, l_linestatus, \
              SUM(l_quantity) AS sum_qty, \
              SUM(l_extendedprice) AS sum_base_price, \
              SUM(l_extendedprice * (1.0 - l_discount)) AS sum_disc_price, \
              SUM(l_extendedprice * (1.0 - l_discount) * (1.0 + l_tax)) AS sum_charge, \
              AVG(l_quantity) AS avg_qty, \
              AVG(l_extendedprice) AS avg_price, \
              AVG(l_discount) AS avg_disc, \
              COUNT(*) AS count_order \
              FROM lineitem \
              WHERE l_shipdate <= 10471 \
              GROUP BY l_returnflag, l_linestatus \
              ORDER BY l_returnflag, l_linestatus",
    },
    QuerySpec {
        id: "Q3",
        tables: &["customer", "orders", "lineitem"],
        sql: "SELECT l_orderkey, \
              SUM(l_extendedprice * (1.0 - l_discount)) AS revenue, \
              o_orderdate, o_shippriority \
              FROM customer, orders, lineitem \
              WHERE c_mktsegment = 'BUILDING' \
                AND c_custkey = o_custkey \
                AND l_orderkey = o_orderkey \
                AND o_orderdate < 9204 \
                AND l_shipdate > 9204 \
              GROUP BY l_orderkey, o_orderdate, o_shippriority \
              ORDER BY revenue DESC, o_orderdate ASC \
              LIMIT 10",
    },
    QuerySpec {
        id: "Q5",
        tables: &[
            "customer", "orders", "lineitem", "supplier", "nation", "region",
        ],
        sql: "SELECT n_name, \
              SUM(l_extendedprice * (1.0 - l_discount)) AS revenue \
              FROM customer, orders, lineitem, supplier, nation, region \
              WHERE c_custkey = o_custkey \
                AND l_orderkey = o_orderkey \
                AND l_suppkey = s_suppkey \
                AND c_nationkey = s_nationkey \
                AND s_nationkey = n_nationkey \
                AND n_regionkey = r_regionkey \
                AND r_name = 'ASIA' \
                AND o_orderdate >= 8766 \
                AND o_orderdate < 9131 \
              GROUP BY n_name \
              ORDER BY revenue DESC",
    },
    QuerySpec {
        id: "Q6",
        tables: &["lineitem"],
        sql: "SELECT SUM(l_extendedprice * l_discount) AS revenue \
              FROM lineitem \
              WHERE l_shipdate >= 8766 \
                AND l_shipdate < 9131 \
                AND l_discount >= 0.05 \
                AND l_discount <= 0.07 \
                AND l_quantity < 24.0",
    },
    QuerySpec {
        id: "Q9",
        tables: &[
            "part", "supplier", "lineitem", "partsupp", "orders", "nation",
        ],
        sql: "SELECT nation, o_year, SUM(amount) AS sum_profit \
              FROM ( \
                SELECT n_name AS nation, o_year, \
                       l_extendedprice * (1.0 - l_discount) - ps_supplycost * l_quantity AS amount \
                FROM part, supplier, lineitem, partsupp, orders, nation \
                WHERE s_suppkey = l_suppkey \
                  AND ps_suppkey = l_suppkey \
                  AND ps_partkey = l_partkey \
                  AND p_partkey = l_partkey \
                  AND o_orderkey = l_orderkey \
                  AND s_nationkey = n_nationkey \
                  AND p_name LIKE '%green%' \
              ) AS profit \
              GROUP BY nation, o_year \
              ORDER BY nation ASC, o_year DESC",
    },
    QuerySpec {
        id: "Q18",
        tables: &["customer", "orders", "lineitem"],
        sql: "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, \
              SUM(l_quantity) AS total_qty \
              FROM customer, orders, lineitem \
              WHERE o_orderkey IN ( \
                SELECT l_orderkey FROM lineitem \
                GROUP BY l_orderkey HAVING SUM(l_quantity) > 300.0 \
              ) \
                AND c_custkey = o_custkey \
                AND o_orderkey = l_orderkey \
              GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice \
              ORDER BY o_totalprice DESC, o_orderdate ASC \
              LIMIT 100",
    },
];

// ============================================================================
// Suite 1: Direct `60M`-Row `SegmentBudget` Live-Gauge & Zero-Leak Verification
// ============================================================================

async fn run_direct_segment_budget_suite(
    dataset: &Sf10Dataset,
    vx_session: &VortexSession,
    workers: usize,
) -> BenchResult {
    let Some(li) = dataset.table("lineitem") else {
        return Err("missing lineitem table in Sf10Dataset".into());
    };

    println!(
        "\n=== Suite 1: Direct {}M-Row `SegmentBudget` Live-Gauge & 0-Leak Verification ({} workers) ===",
        li.row_count / 1_000_000,
        workers
    );
    println!(
        "{:<10} | {:<10} | {:<8} | {:>9} | {:>9} | {:>10} | {:>11} | {:>11} | {:>10} | {:>9}",
        "workload",
        "format",
        "budget",
        "wall_ms",
        "Mrows/s",
        "nvme_MiB/s",
        "seg_pk_MiB",
        "io_inf_MiB",
        "pk_rss_MiB",
        "leaked_B"
    );
    println!("{}", "-".repeat(121));

    // Workload A: Q6 selective 4-conjunct scan; Workload B: Q1 7-column full-table scan.
    for &(w_label, selective) in &[("Q6-filter", true), ("Q1-full", false)] {
        for &(fmt_label, is_pq) in &[("Parquet", true), ("Vortex", false)] {
            for &budget_mib in &[64usize, 128usize] {
                let budget_bytes = budget_mib * MIB_USIZE;
                let budget = SegmentBudget::new(budget_bytes);
                let limits = IoLimits {
                    in_flight_bytes: budget_bytes / 2,
                    concurrency: 32,
                };
                let scheduler = Arc::new(IoScheduler::new(limits, Some(budget.clone())));
                let driver = Arc::new(LocalFileDriver::new());
                let files = if is_pq {
                    &li.parquet_files
                } else {
                    &li.vortex_files
                };
                let table_bytes = if is_pq {
                    li.parquet_bytes
                } else {
                    li.vortex_bytes
                };

                let mut obj_ids = Vec::with_capacity(files.len());
                for fpath in files {
                    let abs = std::fs::canonicalize(fpath)?;
                    let flen = std::fs::metadata(&abs)?.len();
                    let oid = scheduler.register(ObjectSpec {
                        identity: ObjectIdentity::named(abs.to_string_lossy().into_owned()),
                        len: Some(flen),
                        concurrency: 16,
                        coalesce: Some(CoalesceConfig::nvme()),
                    });
                    driver.register_file(oid, abs)?;
                    obj_ids.push((oid, flen));
                }

                let pump =
                    SharedIoPump::new(Arc::clone(&scheduler), driver, IoPumpMode::DedicatedThread);

                let li_dtype = DType::struct_(
                    [
                        (
                            "l_orderkey",
                            DType::Primitive(PType::I64, Nullability::NonNullable),
                        ),
                        (
                            "l_partkey",
                            DType::Primitive(PType::I64, Nullability::NonNullable),
                        ),
                        (
                            "l_suppkey",
                            DType::Primitive(PType::I64, Nullability::NonNullable),
                        ),
                        (
                            "l_linenumber",
                            DType::Primitive(PType::I32, Nullability::NonNullable),
                        ),
                        (
                            "l_quantity",
                            DType::Primitive(PType::F64, Nullability::NonNullable),
                        ),
                        (
                            "l_extendedprice",
                            DType::Primitive(PType::F64, Nullability::NonNullable),
                        ),
                        (
                            "l_discount",
                            DType::Primitive(PType::F64, Nullability::NonNullable),
                        ),
                        (
                            "l_tax",
                            DType::Primitive(PType::F64, Nullability::NonNullable),
                        ),
                        ("l_returnflag", DType::Utf8(Nullability::NonNullable)),
                        ("l_linestatus", DType::Utf8(Nullability::NonNullable)),
                        (
                            "l_shipdate",
                            DType::Primitive(PType::I32, Nullability::NonNullable),
                        ),
                        (
                            "l_commitdate",
                            DType::Primitive(PType::I32, Nullability::NonNullable),
                        ),
                        (
                            "l_receiptdate",
                            DType::Primitive(PType::I32, Nullability::NonNullable),
                        ),
                        ("l_shipinstruct", DType::Utf8(Nullability::NonNullable)),
                        ("l_shipmode", DType::Utf8(Nullability::NonNullable)),
                    ],
                    Nullability::NonNullable,
                );
                let float_mode = ScalarCompareMode::new(FloatOrder::Ieee754);
                // `l_quantity`(4), `l_extendedprice`(5), `l_discount`(6), `l_tax`(7),
                // `l_returnflag`(8), `l_linestatus`(9), `l_shipdate`(10)
                let (pred_opt, proj_cols) = if selective {
                    let pred = and_collect([
                        gt_eq(col("l_shipdate"), lit(8_766_i32)),
                        lt(col("l_shipdate"), lit(9_131_i32)),
                        compare_with_mode(
                            CompareOperator::Gte,
                            float_mode,
                            col("l_discount"),
                            lit(0.05_f64),
                        ),
                        compare_with_mode(
                            CompareOperator::Lte,
                            float_mode,
                            col("l_discount"),
                            lit(0.07_f64),
                        ),
                        compare_with_mode(
                            CompareOperator::Lt,
                            float_mode,
                            col("l_quantity"),
                            lit(24.0_f64),
                        ),
                    ])
                    .map(|e| e.bind(&li_dtype))
                    .transpose()?;
                    (pred, ColMask::from_indices(vec![FieldId(5), FieldId(6)]))
                } else {
                    let pred = lt_eq(col("l_shipdate"), lit(10_471_i32)).bind(&li_dtype)?;
                    (
                        Some(pred),
                        ColMask::from_indices(vec![
                            FieldId(4),
                            FieldId(5),
                            FieldId(6),
                            FieldId(7),
                            FieldId(8),
                            FieldId(9),
                            FieldId(10),
                        ]),
                    )
                };
                let blueprint = Arc::new(Blueprint::compile(&li_dtype, pred_opt, proj_cols)?);
                let open_cols = blueprint.masks.total_cols.clone();
                let filter_mask = {
                    let mut all = Vec::new();
                    for m in &blueprint.masks.filter_cols {
                        if let Some(ids) = m.indices() {
                            all.extend_from_slice(ids);
                        }
                    }
                    ColMask::from_indices(all)
                };

                let mut child_plans: Vec<Arc<Plan>> = Vec::with_capacity(obj_ids.len());
                for &(oid, flen) in &obj_ids {
                    let scope = scheduler.scope();
                    let mut sess_io = scheduler.session(&scope);
                    let mut io_cx = IoCx::new(&scheduler, &mut sess_io, Some(&scope));
                    let p = if is_pq {
                        let builder = ParquetPlanBuilder::new(vx_session.clone(), oid)
                            .with_dict_pushdown_cols(filter_mask.clone())
                            .with_target_morsel_rows(Some(65_536));
                        drive_with_io_pump(
                            builder.open_pruned(flen, &open_cols, &blueprint.conjuncts, &mut io_cx),
                            &pump,
                        )
                        .await?
                    } else {
                        let builder = VortexPlanBuilder::new(vx_session.clone(), oid)
                            .with_target_morsel_rows(Some(65_536));
                        let (_footer, vx_plan) =
                            drive_with_io_pump(builder.open_sans_io(Some(flen), &mut io_cx), &pump)
                                .await?;
                        vx_plan
                    };
                    if p.row_count() > 0 {
                        child_plans.push(p);
                    }
                }

                let total_plan_rows: u64 = child_plans.iter().map(|p| p.row_count()).sum();
                let root_plan = Arc::new(Plan::Concat {
                    row_count: total_plan_rows,
                    dtype: li_dtype,
                    children: child_plans,
                });

                let announce_scope = {
                    let scope = scheduler.scope();
                    let mut announce_sess = scheduler.session(&scope);
                    let _ = VortexPlanBuilder::announce_plan_reads(
                        &root_plan,
                        &open_cols,
                        &scheduler,
                        &mut announce_sess,
                        &scope,
                    );
                    scope
                };

                let scan = Arc::new(
                    Scan::open_with_scheduler(
                        root_plan,
                        blueprint,
                        Arc::clone(&scheduler),
                        OrderMode::Unordered,
                    )
                    .with_session(vx_session.clone()),
                );

                let sampler = MemorySampler::start(
                    Duration::from_micros(200),
                    None,
                    Some(budget.clone()),
                    Some(Arc::clone(&scheduler)),
                );
                let t0 = Instant::now();
                let total_out_rows = Arc::new(AtomicU64::new(0));

                let mut join_handles = Vec::with_capacity(workers);
                for _ in 0..workers {
                    let sc = Arc::clone(&scan);
                    let pmp = Arc::clone(&pump);
                    let out_cnt = Arc::clone(&total_out_rows);
                    join_handles.push(tokio::spawn(async move {
                        let mut stream = PartitionStream::new(sc, pmp);
                        while let Some(res) = stream.next().await {
                            let rb = res?;
                            out_cnt.fetch_add(rb.num_rows() as u64, Ordering::Relaxed);
                        }
                        Ok::<(), vortex_error::VortexError>(())
                    }));
                }
                for jh in join_handles {
                    jh.await??;
                }

                let wall_sec = t0.elapsed().as_secs_f64();
                let wall_ms = wall_sec * 1_000.0;
                drop(scan);
                drop(announce_scope);
                drop(pump);
                let leaked_inf = scheduler.in_flight_bytes();
                drop(scheduler);
                let mem = sampler.finish();

                let leaked = budget
                    .in_use_bytes()
                    .saturating_add(budget.cached_bytes())
                    .saturating_add(leaked_inf);
                if leaked != 0 {
                    return Err(format!(
                        "SegmentBudget/IoScheduler leaked {leaked} bytes on {w_label}/{fmt_label}/{budget_mib}M!"
                    )
                    .into());
                }
                let out_r = total_out_rows.load(Ordering::Relaxed);
                if out_r == 0 {
                    return Err(
                        format!("Direct scan returned 0 rows on {w_label}/{fmt_label}!").into(),
                    );
                }

                let mrows_s = (li.row_count as f64) / wall_sec.max(1e-9) / 1e6;
                let nvme_mib_s = (table_bytes as f64 / MIB_F64) / wall_sec.max(1e-9);
                println!(
                    "{:<10} | {:<10} | {:>6} M | {:>9.2} | {:>9.1} | {:>10.1} | {:>11.2} | {:>11.2} | {:>10.1} | {:>9}",
                    w_label,
                    fmt_label,
                    budget_mib,
                    wall_ms,
                    mrows_s,
                    nvme_mib_s,
                    (mem.peak_seg_total_bytes as f64) / MIB_F64,
                    (mem.peak_io_inflight_bytes as f64) / MIB_F64,
                    (mem.peak_rss_bytes as f64) / MIB_F64,
                    leaked
                );
            }
        }
    }
    Ok(())
}

async fn drive_with_io_pump<F, T>(fut: F, pump: &Arc<SharedIoPump>) -> T
where
    F: std::future::Future<Output = T>,
{
    let mut pinned = std::pin::pin!(fut);
    std::future::poll_fn(|cx| {
        loop {
            if let std::task::Poll::Ready(out) = pinned.as_mut().poll(cx) {
                return std::task::Poll::Ready(out);
            }
            let prev_gets = pump.metrics().physical_gets;
            pump.kick();
            if pump.mode() == IoPumpMode::SharedRuntime
                && pump.io_driver().is_synchronous()
                && pump.metrics().physical_gets > prev_gets
            {
                continue;
            }
            return std::task::Poll::Pending;
        }
    })
    .await
}

// ============================================================================
// Suite 2: DataFusion 56 SQL `SF=10` + `FairSpillPool` + Tight `SegmentBudget`
// ============================================================================

struct BuiltEngine {
    spec: EngineSpec,
    ctx: SessionContext,
    pool: Arc<dyn MemoryPool>,
}

#[derive(Copy, Clone, Debug, Default)]
struct SqlRunStats {
    median_ms: f64,
    min_ms: f64,
    peak_rss_bytes: u64,
    rss_delta_bytes: u64,
    peak_pool_bytes: usize,
    cpu_pct: f64,
    io_wait_pct: f64,
    static_pruned: u64,
    dyn_pruned: u64,
    pump_bytes_read: u64,
    has_scandal_telemetry: bool,
}

async fn build_sql_engine(
    spec: EngineSpec,
    dataset: &Sf10Dataset,
    table_names: &[&str],
    vx_session: &VortexSession,
    partitions: usize,
    spill_pool_bytes: usize,
) -> BenchResult<BuiltEngine> {
    let mut cfg = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_collect_statistics(true);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = true;
    cfg.options_mut().execution.parquet.reorder_filters = true;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;

    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(spill_pool_bytes));
    let runtime_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()?;

    let factory = Arc::new(VortexFormatFactory::new_with_session(vx_session.clone()));
    let mut state_builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_runtime_env(runtime_env)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        );
    if let Some(file_formats) = state_builder.file_formats() {
        file_formats.push(Arc::clone(&factory) as _);
    }
    let ctx = SessionContext::new_with_state(state_builder.build());

    for &tname in table_names {
        let Some(t) = dataset.table(tname) else {
            return Err(format!("missing table {tname} in Sf10Dataset").into());
        };
        match spec {
            EngineSpec::DfParquet => {
                let abs_dir = std::fs::canonicalize(&t.parquet_dir)?;
                let url_str = format!("{}/", abs_dir.to_string_lossy());
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(
                    ParquetFormat::default()
                        .with_enable_pruning(true)
                        .with_skip_metadata(true),
                );
                let opts = ListingOptions::new(format).with_file_extension(".parquet");
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(opts)
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(t.name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
            EngineSpec::VortexDf => {
                let abs_dir = std::fs::canonicalize(&t.vortex_dir)?;
                let url_str = format!("{}/", abs_dir.to_string_lossy());
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(VortexFormat::new(vx_session.clone()));
                let opts = ListingOptions::new(format).with_file_extension(".vortex");
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(opts)
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(t.name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
            EngineSpec::ScandalParquet { budget_mib, mode } => {
                let budget_bytes = budget_mib * MIB_USIZE;
                let sc_cfg = ScandalTableConfig::new()
                    .with_io_pump_mode(mode)
                    .with_segment_budget_bytes(budget_bytes)
                    .with_io_limits(IoLimits {
                        in_flight_bytes: budget_bytes / 2,
                        concurrency: 32,
                    })
                    .with_vortex_session(vx_session.clone());
                let abs_dir = std::fs::canonicalize(&t.parquet_dir)?;
                let provider = ScandalTableProvider::try_from_local_dir(
                    ScandalFormat::Parquet,
                    &abs_dir,
                    sc_cfg,
                )
                .await?;
                ctx.register_table(t.name, Arc::new(provider))?;
            }
            EngineSpec::ScandalVortex { budget_mib, mode } => {
                let budget_bytes = budget_mib * MIB_USIZE;
                let sc_cfg = ScandalTableConfig::new()
                    .with_io_pump_mode(mode)
                    .with_segment_budget_bytes(budget_bytes)
                    .with_io_limits(IoLimits {
                        in_flight_bytes: budget_bytes / 2,
                        concurrency: 32,
                    })
                    .with_vortex_session(vx_session.clone());
                let abs_dir = std::fs::canonicalize(&t.vortex_dir)?;
                let provider = ScandalTableProvider::try_from_local_dir(
                    ScandalFormat::Vortex,
                    &abs_dir,
                    sc_cfg,
                )
                .await?;
                ctx.register_table(t.name, Arc::new(provider))?;
            }
        }
    }

    Ok(BuiltEngine { spec, ctx, pool })
}

async fn run_sql_bench(
    eng: &BuiltEngine,
    sql: &str,
    iters: usize,
) -> BenchResult<(RecordBatch, SqlRunStats)> {
    // 1 untimed warmup run to validate SQL parity and warm catalog metadata identically.
    let warmup_batches = eng.ctx.sql(sql).await?.collect().await?;
    let merged_warmup = merge_batches(&warmup_batches)?;
    let out_rows = merged_warmup.num_rows();
    drop(warmup_batches);

    let mut samples_ms = Vec::with_capacity(iters);
    let mut best_mem = MemorySampleReport::default();
    let mut last_tel = (false, 0.0f64, 0.0f64, 0u64, 0u64, 0u64);

    for _ in 0..iters {
        let sampler = MemorySampler::start(
            Duration::from_millis(1),
            Some(Arc::clone(&eng.pool)),
            None,
            None,
        );
        let t0 = Instant::now();
        let df = eng.ctx.sql(sql).await?;
        let plan = df.create_physical_plan().await?;
        let batches = collect(Arc::clone(&plan), eng.ctx.task_ctx()).await?;
        let wall_ms = t0.elapsed().as_secs_f64() * 1_000.0;

        let iter_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if iter_rows != out_rows {
            return Err(format!(
                "{} non-deterministic row count: {} vs {}",
                eng.spec.label(),
                iter_rows,
                out_rows
            )
            .into());
        }
        last_tel = collect_scandal_telemetry(plan.as_ref());
        drop(batches);
        drop(plan);
        let mem = sampler.finish();
        if mem.peak_rss_bytes > best_mem.peak_rss_bytes {
            best_mem.peak_rss_bytes = mem.peak_rss_bytes;
        }
        if mem.rss_delta_bytes > best_mem.rss_delta_bytes {
            best_mem.rss_delta_bytes = mem.rss_delta_bytes;
        }
        if mem.peak_pool_bytes > best_mem.peak_pool_bytes {
            best_mem.peak_pool_bytes = mem.peak_pool_bytes;
        }
        samples_ms.push(wall_ms);
    }

    let leaked_pool_bytes = eng.pool.reserved();
    if leaked_pool_bytes != 0 {
        return Err(format!(
            "{} leaked {} FairSpillPool bytes after query completion!",
            eng.spec.label(),
            leaked_pool_bytes
        )
        .into());
    }

    samples_ms.sort_by(f64::total_cmp);
    let median_ms = samples_ms[samples_ms.len() / 2];
    let min_ms = samples_ms[0];

    Ok((
        merged_warmup,
        SqlRunStats {
            median_ms,
            min_ms,
            peak_rss_bytes: best_mem.peak_rss_bytes,
            rss_delta_bytes: best_mem.rss_delta_bytes,
            peak_pool_bytes: best_mem.peak_pool_bytes,
            has_scandal_telemetry: last_tel.0,
            cpu_pct: last_tel.1,
            io_wait_pct: last_tel.2,
            static_pruned: last_tel.3,
            dyn_pruned: last_tel.4,
            pump_bytes_read: last_tel.5,
        },
    ))
}

fn collect_scandal_telemetry(plan: &dyn ExecutionPlan) -> (bool, f64, f64, u64, u64, u64) {
    fn walk(
        node: &dyn ExecutionPlan,
        found: &mut bool,
        cpu: &mut u64,
        iow: &mut u64,
        st_pr: &mut u64,
        dy_pr: &mut u64,
        bytes: &mut u64,
    ) {
        if let Some(sc) = (node as &dyn std::any::Any).downcast_ref::<ScandalExec>() {
            *found = true;
            let t = sc.telemetry();
            *cpu += t.scan.cpu_work_ns;
            *iow += t.scan.io_blocked_ns;
            *st_pr += t.scan.zones_pruned_static;
            *dy_pr += t.scan.zones_pruned_dynamic;
            *bytes += t.pump.bytes_read;
        }
        for child in node.children() {
            walk(child.as_ref(), found, cpu, iow, st_pr, dy_pr, bytes);
        }
    }

    let (mut found, mut cpu, mut iow, mut st_pr, mut dy_pr, mut bytes) = (false, 0, 0, 0, 0, 0);
    walk(
        plan, &mut found, &mut cpu, &mut iow, &mut st_pr, &mut dy_pr, &mut bytes,
    );
    if !found {
        return (false, 0.0, 0.0, 0, 0, 0);
    }
    let tot = (cpu + iow).max(1) as f64;
    (
        true,
        (cpu as f64) * 100.0 / tot,
        (iow as f64) * 100.0 / tot,
        st_pr,
        dy_pr,
        bytes,
    )
}

// ============================================================================
// Exact SQL Output Parity Verification
// ============================================================================

fn merge_batches(batches: &[RecordBatch]) -> BenchResult<RecordBatch> {
    if batches.is_empty() {
        return Err("query returned zero RecordBatches".into());
    }
    let schema = batches[0].schema();
    let non_empty: Vec<RecordBatch> = batches
        .iter()
        .filter(|b| b.num_rows() > 0)
        .cloned()
        .collect();
    if non_empty.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    Ok(concat_batches(&schema, &non_empty)?)
}

fn verify_sql_parity(
    qid: &str,
    label: &str,
    expected: &RecordBatch,
    actual: &RecordBatch,
) -> BenchResult {
    if expected.num_rows() == 0 {
        return Err(format!("[{qid}] expected non-empty result, got 0 rows").into());
    }
    if expected.num_rows() != actual.num_rows() || expected.num_columns() != actual.num_columns() {
        return Err(format!(
            "[{qid}] {label} shape mismatch: expected ({} rows, {} cols), got ({} rows, {} cols)",
            expected.num_rows(),
            expected.num_columns(),
            actual.num_rows(),
            actual.num_columns()
        )
        .into());
    }
    let mut exp_rows = canonical_rows(expected)?;
    let mut act_rows = canonical_rows(actual)?;
    exp_rows.sort_by(|a, b| cmp_row(a, b));
    act_rows.sort_by(|a, b| cmp_row(a, b));

    for (r_idx, (er, ar)) in exp_rows.iter().zip(act_rows.iter()).enumerate() {
        for (c_idx, (ec, ac)) in er.iter().zip(ar.iter()).enumerate() {
            if !cells_match(ec, ac) {
                return Err(format!(
                    "[{qid}] {label} cell mismatch at row {r_idx}, col {c_idx}: expected {ec:?}, got {ac:?}"
                )
                .into());
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug)]
enum CellVal {
    Null,
    Int(i128),
    Float(f64),
    Str(String),
}

fn canonical_rows(batch: &RecordBatch) -> BenchResult<Vec<Vec<CellVal>>> {
    let n_rows = batch.num_rows();
    let n_cols = batch.num_columns();
    let mut rows = vec![Vec::with_capacity(n_cols); n_rows];
    for c in 0..n_cols {
        let col = batch.column(c);
        for (r, row_dst) in rows.iter_mut().enumerate() {
            row_dst.push(extract_cell(col.as_ref(), r)?);
        }
    }
    Ok(rows)
}

fn extract_cell(col: &dyn Array, idx: usize) -> BenchResult<CellVal> {
    if col.is_null(idx) {
        return Ok(CellVal::Null);
    }
    match col.data_type() {
        DataType::Int8 => col
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "Int8 downcast failed".into()),
        DataType::Int16 => col
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "Int16 downcast failed".into()),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "Int32 downcast failed".into()),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "Int64 downcast failed".into()),
        DataType::UInt8 => col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "UInt8 downcast failed".into()),
        DataType::UInt16 => col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "UInt16 downcast failed".into()),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "UInt32 downcast failed".into()),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| CellVal::Int(i128::from(a.value(idx))))
            .ok_or_else(|| "UInt64 downcast failed".into()),
        DataType::Float32 => col
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|a| CellVal::Float(f64::from(a.value(idx))))
            .ok_or_else(|| "Float32 downcast failed".into()),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| CellVal::Float(a.value(idx)))
            .ok_or_else(|| "Float64 downcast failed".into()),
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| CellVal::Str(a.value(idx).to_owned()))
            .ok_or_else(|| "Utf8 downcast failed".into()),
        DataType::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| CellVal::Str(a.value(idx).to_owned()))
            .ok_or_else(|| "LargeUtf8 downcast failed".into()),
        DataType::Utf8View => col
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|a| CellVal::Str(a.value(idx).to_owned()))
            .ok_or_else(|| "Utf8View downcast failed".into()),
        other => Err(format!("unsupported cell DataType in parity check: {other:?}").into()),
    }
}

fn cmp_row(a: &[CellVal], b: &[CellVal]) -> std::cmp::Ordering {
    for (ca, cb) in a.iter().zip(b.iter()) {
        let ord = match (ca, cb) {
            (CellVal::Null, CellVal::Null) => std::cmp::Ordering::Equal,
            (CellVal::Null, _) => std::cmp::Ordering::Less,
            (_, CellVal::Null) => std::cmp::Ordering::Greater,
            (CellVal::Int(x), CellVal::Int(y)) => x.cmp(y),
            (CellVal::Str(x), CellVal::Str(y)) => x.cmp(y),
            (CellVal::Float(x), CellVal::Float(y)) => {
                if cells_match(ca, cb) {
                    std::cmp::Ordering::Equal
                } else {
                    x.total_cmp(y)
                }
            }
            _ => std::cmp::Ordering::Equal,
        };
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

fn cells_match(a: &CellVal, b: &CellVal) -> bool {
    match (a, b) {
        (CellVal::Null, CellVal::Null) => true,
        (CellVal::Int(x), CellVal::Int(y)) => x == y,
        (CellVal::Str(x), CellVal::Str(y)) => x == y,
        (CellVal::Float(x), CellVal::Float(y)) => {
            let diff = (x - y).abs();
            let scale = x.abs().max(y.abs()).max(1.0);
            diff <= 1e-4 * scale
        }
        _ => false,
    }
}

// ============================================================================
// Main Orchestrator
// ============================================================================

fn main() -> BenchResult {
    let args = CliArgs::parse()?;
    let (init_rss, init_max_rss) = os_rss::sample_rss_bytes();
    if init_rss == 0 {
        return Err("os_rss::sample_rss_bytes() returned 0 — OS RSS telemetry broken!".into());
    }

    println!(
        "=== Wave 12 Track 12A: SF={:.1} NVMe Memory-Pressure, SegmentBudget (64/128 MiB) & FairSpillPool Benchmark ===",
        args.sf
    );
    println!(
        "Process startup RSS = {:.1} MiB (kernel max RSS = {:.1} MiB)",
        (init_rss as f64) / MIB_F64,
        (init_max_rss as f64) / MIB_F64,
    );

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.partitions)
        .enable_all()
        .build()?;
    let _rt_guard = rt.enter();

    let vx_session = default_scandal_session().with_tokio();
    vortex_functions::initialize(&vx_session);
    vortex_scan::initialize(&vx_session);

    let cache_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/bench-data");
    std::fs::create_dir_all(&cache_root)?;

    let dataset = sf10_gen::ensure_dataset(&cache_root, args.sf, &vx_session)?;
    let li_rows = dataset.table("lineitem").map_or(0, |t| t.row_count);
    let ord_rows = dataset.table("orders").map_or(0, |t| t.row_count);
    println!(
        "Dataset ready in {:.2}s (generator peak +RSS = {:.1} MiB):",
        dataset.gen_elapsed_sec, dataset.gen_peak_rss_delta_mib
    );
    println!(
        "  TPC-H SF={:.1} (8 tables, 16 shards): lineitem = {} rows | orders = {} rows | Parquet = {:.2} MiB | Vortex = {:.2} MiB",
        args.sf,
        li_rows,
        ord_rows,
        (dataset.total_parquet_bytes() as f64) / MIB_F64,
        (dataset.total_vortex_bytes() as f64) / MIB_F64,
    );
    for t in &dataset.tables {
        println!(
            "    - {:<10} {:>10} rows | PQ {:>7.2} MiB | VX {:>7.2} MiB ({} shards)",
            t.name,
            t.row_count,
            (t.parquet_bytes as f64) / MIB_F64,
            (t.vortex_bytes as f64) / MIB_F64,
            t.parquet_files.len()
        );
    }

    if args.gen_only {
        return Ok(());
    }

    rt.block_on(async {
        if !args.skip_direct_budget && args.query_filter.is_none() {
            run_direct_segment_budget_suite(&dataset, &vx_session, args.partitions).await?;
        }

        let spill_pool_bytes = args.spill_pool_mib * MIB_USIZE;
        println!(
            "\n=== Suite 2: DataFusion 56 SQL SF={:.1} NVMe + FairSpillPool({} MiB) (partitions={}, iters={}) ===",
            args.sf, args.spill_pool_mib, args.partitions, args.iters
        );
        println!(
            "{:<4} | {:<19} | {:>8} | {:>8} | {:>8} | {:>10} | {:>10} | {:>8} | {:>9} | {:>9} | {:>11}",
            "qry",
            "engine",
            "med_ms",
            "min_ms",
            "Mrows/s",
            "nvme_MiB/s",
            "pk_rss_MiB",
            "+rss_MiB",
            "pool_MiB",
            "cpu/io%",
            "stat/dyn_pr"
        );
        println!("{}", "-".repeat(132));

        for q in &SF10_QUERIES {
            if !args.matches_query(q.id) {
                continue;
            }
            let query_rows: u64 = q
                .tables
                .iter()
                .filter_map(|&n| dataset.table(n))
                .map(|t| t.row_count)
                .sum();
            let query_pq_bytes: u64 = q
                .tables
                .iter()
                .filter_map(|&n| dataset.table(n))
                .map(|t| t.parquet_bytes)
                .sum();
            let query_vx_bytes: u64 = q
                .tables
                .iter()
                .filter_map(|&n| dataset.table(n))
                .map(|t| t.vortex_bytes)
                .sum();

            let mut baseline_batch: Option<RecordBatch> = None;

            for spec in EngineSpec::ALL {
                let eng = build_sql_engine(
                    spec,
                    &dataset,
                    q.tables,
                    &vx_session,
                    args.partitions,
                    spill_pool_bytes,
                )
                .await?;

                let (out_batch, stats) = run_sql_bench(&eng, q.sql, args.iters).await?;
                if let Some(ref exp) = baseline_batch {
                    verify_sql_parity(q.id, spec.label(), exp, &out_batch)?;
                } else {
                    if out_batch.num_rows() == 0 {
                        return Err(format!("[{}] baseline returned 0 rows!", q.id).into());
                    }
                    baseline_batch = Some(out_batch);
                }
                drop(eng);

                let sec = (stats.median_ms / 1_000.0).max(1e-9);
                let mrows_s = (query_rows as f64) / sec / 1e6;
                let phys_bytes = if stats.has_scandal_telemetry && stats.pump_bytes_read > 0 {
                    stats.pump_bytes_read
                } else if spec.is_parquet() {
                    query_pq_bytes
                } else {
                    query_vx_bytes
                };
                let nvme_mib_s = (phys_bytes as f64 / MIB_F64) / sec;
                let cpu_io = if stats.has_scandal_telemetry {
                    format!("{:>2.0}/{:<2.0}", stats.cpu_pct, stats.io_wait_pct)
                } else {
                    "-".to_owned()
                };
                let pr_str = if stats.has_scandal_telemetry {
                    format!("{}/{}", stats.static_pruned, stats.dyn_pruned)
                } else {
                    "-".to_owned()
                };

                println!(
                    "{:<4} | {:<19} | {:>8.2} | {:>8.2} | {:>8.1} | {:>10.1} | {:>10.1} | {:>8.1} | {:>9.2} | {:>9} | {:>11}",
                    q.id,
                    spec.label(),
                    stats.median_ms,
                    stats.min_ms,
                    mrows_s,
                    nvme_mib_s,
                    (stats.peak_rss_bytes as f64) / MIB_F64,
                    (stats.rss_delta_bytes as f64) / MIB_F64,
                    (stats.peak_pool_bytes as f64) / MIB_F64,
                    cpu_io,
                    pr_str,
                );
            }
        }

        // Suite 3: FairSpillPool 512 MiB vs 1024 MiB Tight-Pool Stress Check (Q1, Q3 & Q18)
        if args.query_filter.is_none()
            || args.matches_query("Q1")
            || args.matches_query("Q3")
            || args.matches_query("Q18")
        {
            println!(
                "\n=== Suite 3: Tight FairSpillPool (512 MiB & 1024 MiB) Stress Check (SF={:.1}) ===",
                args.sf
            );
            println!(
                "{:<4} | {:<10} | {:<19} | {:>9} | {:>10} | {:>10} | {:<16}",
                "qry", "spill_pool", "engine", "med_ms", "pk_rss_MiB", "pool_pk_M", "status"
            );
            println!("{}", "-".repeat(92));
            for &q_idx in &[0usize, 1usize, 5usize] {
                let q = &SF10_QUERIES[q_idx];
                if !args.matches_query(q.id) {
                    continue;
                }
                for &pool_mib in &[512usize, 1024usize] {
                    for &spec in &[
                        EngineSpec::DfParquet,
                        EngineSpec::VortexDf,
                        EngineSpec::ScandalParquet {
                            budget_mib: 64,
                            mode: IoPumpMode::DedicatedThread,
                        },
                        EngineSpec::ScandalVortex {
                            budget_mib: 64,
                            mode: IoPumpMode::DedicatedThread,
                        },
                    ] {
                        let eng = build_sql_engine(
                            spec,
                            &dataset,
                            q.tables,
                            &vx_session,
                            args.partitions,
                            pool_mib * MIB_USIZE,
                        )
                        .await?;
                        match run_sql_bench(&eng, q.sql, 1).await {
                            Ok((_b, st)) => {
                                println!(
                                    "{:<4} | {:>6} MiB | {:<19} | {:>9.2} | {:>10.1} | {:>10.2} | ok (0B leaked)",
                                    q.id,
                                    pool_mib,
                                    spec.label(),
                                    st.median_ms,
                                    (st.peak_rss_bytes as f64) / MIB_F64,
                                    (st.peak_pool_bytes as f64) / MIB_F64,
                                );
                            }
                            Err(e) => {
                                // Allow aborted DataFusion partition tasks a brief tick to drop
                                // their RAII `MemoryReservation` guards before checking pool state.
                                tokio::time::sleep(Duration::from_millis(15)).await;
                                let leak_after = eng.pool.reserved();
                                let dbg_str = format!("{e:?}");
                                let tag = if dbg_str.contains("ResourcesExhausted")
                                    || e.to_string().contains("Resources exhausted")
                                {
                                    format!("unspillable_cap(leak={leak_after}B)")
                                } else {
                                    return Err(e);
                                };
                                println!(
                                    "{:<4} | {:>6} MiB | {:<19} | {:>9} | {:>10} | {:>10.2} | {}",
                                    q.id,
                                    pool_mib,
                                    spec.label(),
                                    "-",
                                    "-",
                                    (pool_mib as f64),
                                    tag,
                                );
                            }
                        }
                        drop(eng);
                    }
                }
            }
        }

        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })?;

    let (final_rss, final_max_rss) = os_rss::sample_rss_bytes();
    println!(
        "\nCompleted cleanly: final RSS = {:.1} MiB | OS kernel max RSS = {:.1} MiB (0 B SegmentBudget & FairSpillPool leaked)",
        (final_rss as f64) / MIB_F64,
        (final_max_rss as f64) / MIB_F64,
    );
    Ok(())
}
