//! Wave 15C — Multi-Query Shared `ScandalRuntime` Concurrent Benchmark (`NVMe` & Fair Coalesced `s3_50ms`).
//!
//! Benchmarks 7 concurrent DataFusion 56 TPC-H SQL queries (`Q1`, `Q3`, `Q5`, `Q6`, `Q12`, `Q14`, `Q18`)
//! executing simultaneously against `SF=1.0` (`6M` `lineitem`, `8.66M` total rows across 8 tables) under
//! an identical shared `FairSpillPool`:
//! 1. `df-parquet`: DataFusion 56 native `ListingTable(ParquetFormat)` sharing `FairSpillPool`.
//! 2. `vortex-datafusion`: Upstream `vortex-datafusion` (`ListingTable(VortexFormat)`) sharing `FairSpillPool`.
//! 3. `scandal-pq(isolated)` / `scandal-vx(isolated)`: Isolated per-scan `ScandalExec` (`runtime = None`).
//! 4. `scandal-pq(rt-cold)` / `scandal-vx(rt-cold)`: Shared process-wide `ScandalRuntime`
//!    (`IoScheduler` + `SharedIoPump` + `DataFusionMemoryAccountant` wired into `FairSpillPool`, uncached).
//! 5. `scandal-pq(rt-warm)` / `scandal-vx(rt-warm)` (`s3_50ms`): Shared `ScandalRuntime` + `S3FifoCache`
//!    demonstrating cross-query & multi-wave block reuse alongside `IoScheduler` deduplication.
//!
//! Verifies 100% exact SQL parity across all concurrent queries and asserts `pool.reserved() == 0`
//! (`0 B` leaked in `FairSpillPool`, `DataFusionMemoryAccountant`, and `SegmentBudget`) on completion.

#[allow(dead_code)]
#[path = "../src/tpch_gen.rs"]
mod tpch_gen;

use std::fmt;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{
    Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, UInt8Array, UInt16Array,
    UInt32Array, UInt64Array,
};
use arrow_schema::DataType;
use arrow_select::concat::concat_batches;
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::common::GetExt;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::future::try_join_all;
use futures::stream::{BoxStream, FuturesUnordered, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parking_lot::RwLock;
use scandal::budget::S3FifoStats;
use scandal::host::IoPumpMode;
use scandal::io::IoLimits;
use scandal::{HostMemoryAccountant, ScandalRuntime, ScandalRuntimeBuilder};
use scandal_bench::{ThrottledMetrics, ThrottledObjectStore};
use scandal_datafusion::{
    DataFusionMemoryAccountant, ScandalFormat, ScandalObjectEntry, ScandalTableConfig,
    ScandalTableProvider, register_scandal_rules,
};
use tpch_gen::{SqlDatasetGen, TableFiles};
use vortex::VortexSessionDefault;
use vortex_datafusion::{VortexFormat, VortexFormatFactory};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const MIB_F64: f64 = 1024.0 * 1024.0;
const MIB_USIZE: usize = 1024 * 1024;
const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;
const S3_BDP_BYTES: u64 = 5 * 1024 * 1024;
const S3_CACHE_BLOCK_BYTES: usize = 256 * 1024;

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
    const MACH_TASK_BASIC_INFO_COUNT: u32 = 12;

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

    pub fn current_rss_bytes() -> u64 {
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
                return info.resident_size;
            }
        }
        #[cfg(target_os = "linux")]
        {
            if let Ok(statm) = std::fs::read_to_string("/proc/self/statm")
                && let Some(pages_str) = statm.split_whitespace().nth(1)
                && let Ok(pages) = pages_str.parse::<u64>()
            {
                return pages.saturating_mul(4096);
            }
        }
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

struct RssSampler {
    rss_start: u64,
    peak_rss: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl RssSampler {
    fn start(interval: Duration) -> Self {
        let rss_start = os_rss::current_rss_bytes();
        let peak_rss = Arc::new(AtomicU64::new(rss_start));
        let stop = Arc::new(AtomicBool::new(false));
        let pr = Arc::clone(&peak_rss);
        let st = Arc::clone(&stop);
        let handle = std::thread::spawn(move || {
            while !st.load(Ordering::Relaxed) {
                let cur = os_rss::current_rss_bytes();
                let _ = pr.fetch_max(cur, Ordering::Relaxed);
                std::thread::sleep(interval);
            }
        });
        Self {
            rss_start,
            peak_rss,
            stop,
            handle: Some(handle),
        }
    }

    fn finish(mut self) -> (u64, u64) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let end_rss = os_rss::current_rss_bytes();
        let peak = self.peak_rss.load(Ordering::Relaxed).max(end_rss);
        (peak, peak.saturating_sub(self.rss_start))
    }
}

// ============================================================================
// Exact Byte-Granularity `PeakTrackingMemoryPool` over DataFusion `FairSpillPool`
// ============================================================================

#[derive(Debug)]
struct PeakTrackingMemoryPool {
    inner: Arc<FairSpillPool>,
    peak_reserved: AtomicUsize,
}

impl PeakTrackingMemoryPool {
    fn new(cap_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(FairSpillPool::new(cap_bytes)),
            peak_reserved: AtomicUsize::new(0),
        })
    }

    fn reset_peak(&self) {
        self.peak_reserved
            .store(self.inner.reserved(), Ordering::Release);
    }

    fn peak_reserved(&self) -> usize {
        self.peak_reserved.load(Ordering::Acquire)
    }

    fn record_sample(&self) {
        let cur = self.inner.reserved();
        let _ = self.peak_reserved.fetch_max(cur, Ordering::Relaxed);
    }
}

impl fmt::Display for PeakTrackingMemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.inner.as_ref(), f)
    }
}

impl MemoryPool for PeakTrackingMemoryPool {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
        self.record_sample();
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::common::Result<()> {
        self.inner.try_grow(reservation, additional)?;
        self.record_sample();
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

// ============================================================================
// Fair Coalescing `BenchS3Store`
// ============================================================================

struct BenchS3Store {
    backing: Arc<dyn ObjectStore>,
    active: RwLock<Arc<ThrottledObjectStore>>,
}

impl fmt::Debug for BenchS3Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BenchS3Store")
            .field("metrics", &self.metrics())
            .finish()
    }
}

impl fmt::Display for BenchS3Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BenchS3Store({})", self.backing)
    }
}

impl BenchS3Store {
    fn new_unthrottled_for_setup(backing: Arc<dyn ObjectStore>) -> Self {
        let fast = Arc::new(ThrottledObjectStore::new(
            Arc::clone(&backing),
            Duration::ZERO,
            u64::MAX / 4,
        ));
        Self {
            backing,
            active: RwLock::new(fast),
        }
    }

    fn current(&self) -> Arc<ThrottledObjectStore> {
        Arc::clone(&self.active.read())
    }

    fn metrics(&self) -> ThrottledMetrics {
        self.active.read().metrics()
    }

    fn disable_throttling_for_warmup(&self) {
        let fast = Arc::new(ThrottledObjectStore::new(
            Arc::clone(&self.backing),
            Duration::ZERO,
            u64::MAX / 4,
        ));
        *self.active.write() = fast;
    }

    async fn reset_steady_state(&self, sample_path: &ObjPath, sample_size: u64) -> BenchResult {
        let fresh = Arc::new(ThrottledObjectStore::new(
            Arc::clone(&self.backing),
            S3_TTFB,
            S3_BW_BYTES_PER_SEC,
        ));
        let drain_bytes = S3_BW_BYTES_PER_SEC.saturating_sub(S3_BDP_BYTES);
        let chunk = sample_size.clamp(1, S3_BDP_BYTES);
        let full_chunks = drain_bytes / chunk;
        let rem = drain_bytes % chunk;

        let mut futs = FuturesUnordered::new();
        for len in (0..full_chunks)
            .map(|_| chunk)
            .chain((rem > 0).then_some(rem))
        {
            let th_c = Arc::clone(&fresh);
            let p_c = sample_path.clone();
            futs.push(async move { th_c.get_range(&p_c, 0..len).await });
        }
        while let Some(res) = futs.next().await {
            let _ = res?;
        }
        fresh.reset_metrics();
        *self.active.write() = fresh;
        Ok(())
    }
}

#[async_trait]
impl ObjectStore for BenchS3Store {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.current().put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.current().put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.current().get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &ObjPath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        // Delegates to `ThrottledObjectStore::get_ranges` (`object_store::coalesce_ranges` 1 MiB)!
        self.current().get_ranges(location, ranges).await
    }

    fn list(
        &self,
        prefix: Option<&ObjPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.current().list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjPath>,
    ) -> object_store::Result<ListResult> {
        self.current().list_with_delimiter(prefix).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjPath>> {
        self.current().delete_stream(locations)
    }

    async fn copy_opts(
        &self,
        from: &ObjPath,
        to: &ObjPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.current().copy_opts(from, to, options).await
    }
}

// ============================================================================
// Concurrent TPC-H Query Definitions (`Q1, Q3, Q5, Q6, Q12, Q14, Q18`)
// ============================================================================

struct SqlQuerySpec {
    id: &'static str,
    sql: &'static str,
}

const CONCURRENT_TPCH_QUERIES: &[SqlQuerySpec] = &[
    SqlQuerySpec {
        id: "Q1",
        sql: "
            SELECT
                l_returnflag,
                l_linestatus,
                SUM(l_quantity) AS sum_qty,
                SUM(l_extendedprice) AS sum_base_price,
                SUM(l_extendedprice * (1.0 - l_discount)) AS sum_disc_price,
                SUM(l_extendedprice * (1.0 - l_discount) * (1.0 + l_tax)) AS sum_charge,
                AVG(l_quantity) AS avg_qty,
                AVG(l_extendedprice) AS avg_price,
                AVG(l_discount) AS avg_disc,
                COUNT(*) AS count_order
            FROM lineitem
            WHERE l_shipdate <= 10471
            GROUP BY l_returnflag, l_linestatus
            ORDER BY l_returnflag ASC, l_linestatus ASC
        ",
    },
    SqlQuerySpec {
        id: "Q3",
        sql: "
            SELECT
                l_orderkey,
                SUM(l_extendedprice * (1.0 - l_discount)) AS revenue,
                o_orderdate,
                o_shippriority
            FROM customer, orders, lineitem
            WHERE c_mktsegment = 'BUILDING'
              AND c_custkey = o_custkey
              AND l_orderkey = o_orderkey
              AND o_orderdate < 9204
              AND l_shipdate > 9204
            GROUP BY l_orderkey, o_orderdate, o_shippriority
            ORDER BY revenue DESC, o_orderdate ASC, l_orderkey ASC
            LIMIT 10
        ",
    },
    SqlQuerySpec {
        id: "Q5",
        sql: "
            SELECT
                n_name,
                SUM(l_extendedprice * (1.0 - l_discount)) AS revenue
            FROM customer, orders, lineitem, supplier, nation, region
            WHERE c_custkey = o_custkey
              AND l_orderkey = o_orderkey
              AND l_suppkey = s_suppkey
              AND c_nationkey = s_nationkey
              AND s_nationkey = n_nationkey
              AND n_regionkey = r_regionkey
              AND r_name = 'ASIA'
              AND o_orderdate >= 8766
              AND o_orderdate < 9131
            GROUP BY n_name
            ORDER BY revenue DESC, n_name ASC
        ",
    },
    SqlQuerySpec {
        id: "Q6",
        sql: "
            SELECT
                SUM(l_extendedprice * l_discount) AS revenue
            FROM lineitem
            WHERE l_shipdate >= 8766
              AND l_shipdate < 9131
              AND l_discount >= 0.05
              AND l_discount <= 0.07
              AND l_quantity < 24.0
        ",
    },
    SqlQuerySpec {
        id: "Q12",
        sql: "
            SELECT
                l_shipmode,
                SUM(CASE
                    WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH'
                    THEN 1 ELSE 0
                END) AS high_line_count,
                SUM(CASE
                    WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH'
                    THEN 1 ELSE 0
                END) AS low_line_count
            FROM orders, lineitem
            WHERE o_orderkey = l_orderkey
              AND l_shipmode IN ('MAIL', 'SHIP')
              AND l_commitdate < l_receiptdate
              AND l_shipdate < l_commitdate
              AND l_receiptdate >= 8766
              AND l_receiptdate < 9131
            GROUP BY l_shipmode
            ORDER BY l_shipmode ASC
        ",
    },
    SqlQuerySpec {
        id: "Q14",
        sql: "
            SELECT
                100.00 * SUM(CASE
                    WHEN p_type LIKE 'PROMO%'
                    THEN l_extendedprice * (1.0 - l_discount)
                    ELSE 0.0
                END) / SUM(l_extendedprice * (1.0 - l_discount)) AS promo_revenue
            FROM lineitem, part
            WHERE l_partkey = p_partkey
              AND l_shipdate >= 9374
              AND l_shipdate < 9404
        ",
    },
    SqlQuerySpec {
        id: "Q18",
        sql: "
            SELECT
                c_name,
                c_custkey,
                o_orderkey,
                o_orderdate,
                o_totalprice,
                SUM(l_quantity) AS sum_qty
            FROM customer, orders, lineitem
            WHERE o_orderkey IN (
                SELECT l_orderkey
                FROM lineitem
                GROUP BY l_orderkey
                HAVING SUM(l_quantity) > 300.0
            )
              AND c_custkey = o_custkey
              AND o_orderkey = l_orderkey
            GROUP BY
                c_name,
                c_custkey,
                o_orderkey,
                o_orderdate,
                o_totalprice
            ORDER BY o_totalprice DESC, o_orderdate ASC, o_orderkey ASC
            LIMIT 100
        ",
    },
];

// ============================================================================
// Benchmark Modes, CLI Args, and Engine Contexts
// ============================================================================

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StorageBackend {
    Nvme,
    S350ms,
}

impl StorageBackend {
    const fn label(self) -> &'static str {
        match self {
            Self::Nvme => "NVMe",
            Self::S350ms => "s3_50ms",
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StoreFilter {
    Nvme,
    S3,
    All,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum RuntimeBenchMode {
    DfParquet,
    VortexDf,
    ScandalPqIsolated,
    ScandalPqRuntimeCold,
    ScandalPqRuntimeWarm,
    ScandalVxIsolated,
    ScandalVxRuntimeCold,
    ScandalVxRuntimeWarm,
}

impl RuntimeBenchMode {
    const fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::VortexDf => "vortex-datafusion",
            Self::ScandalPqIsolated => "scandal-pq(isolated)",
            Self::ScandalPqRuntimeCold => "scandal-pq(rt-shared)",
            Self::ScandalPqRuntimeWarm => "scandal-pq(rt+s3fifo)",
            Self::ScandalVxIsolated => "scandal-vx(isolated)",
            Self::ScandalVxRuntimeCold => "scandal-vx(rt-shared)",
            Self::ScandalVxRuntimeWarm => "scandal-vx(rt+s3fifo)",
        }
    }

    const fn is_parquet(self) -> bool {
        matches!(
            self,
            Self::DfParquet
                | Self::ScandalPqIsolated
                | Self::ScandalPqRuntimeCold
                | Self::ScandalPqRuntimeWarm
        )
    }

    const fn uses_warm_s3fifo(self) -> bool {
        matches!(
            self,
            Self::ScandalPqRuntimeWarm | Self::ScandalVxRuntimeWarm
        )
    }

    const fn uses_scandal_runtime(self) -> bool {
        matches!(
            self,
            Self::ScandalPqRuntimeCold
                | Self::ScandalPqRuntimeWarm
                | Self::ScandalVxRuntimeCold
                | Self::ScandalVxRuntimeWarm
        )
    }
}

#[derive(Clone, Debug)]
struct CliArgs {
    sf: f64,
    iters: usize,
    partitions: usize,
    pool_mib: usize,
    runtime_budget_mib: usize,
    cache_data_mib: usize,
    cache_pinned_mib: usize,
    store_mode: StoreFilter,
    query_filter: Option<Vec<String>>,
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut sf = 1.0_f64;
        let mut iters = 3usize;
        let mut partitions = 8usize;
        let mut pool_mib = 2048usize;
        let mut runtime_budget_mib = 256usize;
        let mut cache_data_mib = 64usize;
        let cache_pinned_mib = 8usize;
        let mut store_mode = StoreFilter::All;
        let mut query_filter: Option<Vec<String>> = None;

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
                "--pool-mib" if i + 1 < raw.len() => {
                    pool_mib = raw[i + 1].parse::<usize>()?.max(64);
                    i += 2;
                }
                "--runtime-budget-mib" if i + 1 < raw.len() => {
                    runtime_budget_mib = raw[i + 1].parse::<usize>()?.max(32);
                    i += 2;
                }
                "--cache-mib" if i + 1 < raw.len() => {
                    cache_data_mib = raw[i + 1].parse::<usize>()?.max(16);
                    i += 2;
                }
                "--store" if i + 1 < raw.len() => {
                    store_mode = match raw[i + 1].as_str() {
                        "nvme" => StoreFilter::Nvme,
                        "s3" | "s3_50ms" => StoreFilter::S3,
                        _ => StoreFilter::All,
                    };
                    i += 2;
                }
                "--queries" if i + 1 < raw.len() => {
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
                _ => {
                    i += 1;
                }
            }
        }
        Ok(Self {
            sf,
            iters,
            partitions,
            pool_mib,
            runtime_budget_mib,
            cache_data_mib,
            cache_pinned_mib,
            store_mode,
            query_filter,
        })
    }

    fn matches_query(&self, qid: &str) -> bool {
        match self.query_filter {
            None => true,
            Some(ref list) => list.iter().any(|f| f.eq_ignore_ascii_case(qid)),
        }
    }
}

struct ModeEngine {
    mode: RuntimeBenchMode,
    ctx: SessionContext,
    pool_tracker: Arc<PeakTrackingMemoryPool>,
    runtime: Option<Arc<ScandalRuntime>>,
    accountant: Option<Arc<DataFusionMemoryAccountant>>,
    throttled_s3: Option<Arc<BenchS3Store>>,
    s3_prime_target: Option<(ObjPath, u64)>,
}

#[derive(Clone, Debug)]
struct ConcurrentWaveStats {
    mode: RuntimeBenchMode,
    median_ms: f64,
    min_ms: f64,
    s3_gets: u64,
    s3_bytes: u64,
    s3_max_in_flight: u64,
    cache_hit_pct: Option<f64>,
    cache_resident_mib: Option<f64>,
    peak_pool_bytes: usize,
    peak_scandal_seg_bytes: usize,
    peak_rss_bytes: u64,
    rss_delta_bytes: u64,
    final_pool_reserved: usize,
}

fn main() -> BenchResult {
    let args = CliArgs::parse()?;
    let vx_session = VortexSession::default().with_tokio();

    let cache_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .join("target/bench-data");
    std::fs::create_dir_all(&cache_dir)?;
    let abs_cache_dir = std::fs::canonicalize(&cache_dir)?;

    let queries: Vec<&SqlQuerySpec> = CONCURRENT_TPCH_QUERIES
        .iter()
        .filter(|q| args.matches_query(q.id))
        .collect();
    if queries.is_empty() {
        return Err("No matching TPC-H queries selected".into());
    }
    let query_ids: Vec<&str> = queries.iter().map(|q| q.id).collect();

    println!(
        "=== Wave 15C: Multi-Query Shared ScandalRuntime Concurrent Benchmark (TPC-H SF={:.1}) ===",
        args.sf
    );
    println!(
        "  Concurrent queries ({}): [{}]",
        queries.len(),
        query_ids.join(", ")
    );
    println!(
        "  Shared FairSpillPool = {} MiB | ScandalRuntime SegmentBudget = {} MiB | S3FifoCache = {}+{} MiB | partitions/query = {}",
        args.pool_mib,
        args.runtime_budget_mib,
        args.cache_data_mib,
        args.cache_pinned_mib,
        args.partitions,
    );

    let t_gen = Instant::now();
    let datasets = SqlDatasetGen::ensure_all(&abs_cache_dir, args.sf, 1_000_000, &vx_session)?;
    println!(
        "  Dataset manifest ready in {:.2}s under {}",
        t_gen.elapsed().as_secs_f64(),
        abs_cache_dir.display()
    );

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(16)
        .enable_all()
        .build()?;

    let backends: Vec<StorageBackend> = match args.store_mode {
        StoreFilter::Nvme => vec![StorageBackend::Nvme],
        StoreFilter::S3 => vec![StorageBackend::S350ms],
        StoreFilter::All => vec![StorageBackend::Nvme, StorageBackend::S350ms],
    };

    for &backend in &backends {
        rt.block_on(run_backend_suite(
            backend,
            &datasets.tpch_tables,
            &queries,
            &abs_cache_dir,
            &vx_session,
            &args,
        ))?;
    }

    Ok(())
}

async fn run_backend_suite(
    backend: StorageBackend,
    tables: &[TableFiles],
    queries: &[&SqlQuerySpec],
    abs_cache_dir: &Path,
    vx_session: &VortexSession,
    args: &CliArgs,
) -> BenchResult {
    let modes: &[RuntimeBenchMode] = match backend {
        StorageBackend::Nvme => &[
            RuntimeBenchMode::DfParquet,
            RuntimeBenchMode::VortexDf,
            RuntimeBenchMode::ScandalPqIsolated,
            RuntimeBenchMode::ScandalPqRuntimeCold,
            RuntimeBenchMode::ScandalVxIsolated,
            RuntimeBenchMode::ScandalVxRuntimeCold,
        ],
        StorageBackend::S350ms => &[
            RuntimeBenchMode::DfParquet,
            RuntimeBenchMode::VortexDf,
            RuntimeBenchMode::ScandalPqIsolated,
            RuntimeBenchMode::ScandalPqRuntimeCold,
            RuntimeBenchMode::ScandalPqRuntimeWarm,
            RuntimeBenchMode::ScandalVxIsolated,
            RuntimeBenchMode::ScandalVxRuntimeCold,
            RuntimeBenchMode::ScandalVxRuntimeWarm,
        ],
    };

    println!(
        "\n--- Concurrent {} Batch ({} queries simultaneously, iters={}) ---",
        backend.label(),
        queries.len(),
        args.iters
    );
    if backend == StorageBackend::Nvme {
        println!(
            "{:<22} | {:>9} | {:>9} | {:>11} | {:>11} | {:>10} | {:>9} | {:>9}",
            "mode",
            "med_ms",
            "min_ms",
            "pool_pk_mib",
            "seg_pk_mib",
            "rss_pk_mib",
            "rss_d_mib",
            "pool_end"
        );
        println!("{}", "-".repeat(109));
    } else {
        println!(
            "{:<22} | {:>9} | {:>7} | {:>8} | {:>9} | {:>11} | {:>11} | {:>10} | {:>8}",
            "mode",
            "med_ms",
            "s3_gets",
            "s3_mib",
            "s3fifo%",
            "pool_pk_mib",
            "seg_pk_mib",
            "rss_d_mib",
            "pool_end"
        );
        println!("{}", "-".repeat(118));
    }

    let mut oracle_batches: Option<Vec<RecordBatch>> = None;
    let mut results: Vec<ConcurrentWaveStats> = Vec::with_capacity(modes.len());

    for &mode in modes {
        let eng = build_mode_engine(mode, backend, tables, abs_cache_dir, vx_session, args).await?;

        // Verify registration left 0 B of active scan memory in `FairSpillPool`
        // (for `rt-warm` S3 modes, footer/stats blocks inspected during table setup are already
        // accounted directly inside `FairSpillPool` via `ScandalRuntime`'s native `S3FifoCache`!).
        let reg_cached = eng
            .runtime
            .as_ref()
            .map_or(0, |rt| rt.block_cache_resident_bytes());
        if eng.pool_tracker.reserved() != reg_cached {
            return Err(format!(
                "[{}] FairSpillPool mismatch after registration: reserved={} B vs block_cache={} B",
                mode.label(),
                eng.pool_tracker.reserved(),
                reg_cached,
            )
            .into());
        }
        if let Some(ref acc) = eng.accountant
            && acc.reserved_bytes() != reg_cached
        {
            return Err(format!(
                "[{}] DataFusionMemoryAccountant mismatch after registration: reserved={} B vs block_cache={} B",
                mode.label(),
                acc.reserved_bytes(),
                reg_cached,
            )
            .into());
        }

        let (warmup_outputs, mut stats) =
            execute_concurrent_wave(&eng, queries, args.iters).await?;

        if let Some(ref expected) = oracle_batches {
            for (q_idx, q) in queries.iter().enumerate() {
                verify_batches_parity(
                    q.id,
                    mode.label(),
                    &expected[q_idx],
                    &warmup_outputs[q_idx],
                )?;
            }
        } else {
            oracle_batches = Some(warmup_outputs);
        }

        // Explicitly tear down warm caches at end of mode and verify 0 B across all trackers!
        if let Some(ref rt) = eng.runtime {
            let _ = rt.clear_caches();
            if rt.budget().in_use_bytes() != 0
                || rt.budget().cached_bytes() != 0
                || rt.block_cache_resident_bytes() != 0
            {
                return Err(format!(
                    "[{}] ScandalRuntime leaked bytes after clear_caches(): {:?}, block_cache={} B",
                    mode.label(),
                    rt.budget(),
                    rt.block_cache_resident_bytes(),
                )
                .into());
            }
        }
        let teardown_pool_reserved = eng.pool_tracker.reserved();
        if teardown_pool_reserved != 0 {
            return Err(format!(
                "[{}] FairSpillPool leaked {} B after wave teardown!",
                mode.label(),
                teardown_pool_reserved
            )
            .into());
        }
        if let Some(ref acc) = eng.accountant
            && acc.reserved_bytes() != 0
        {
            return Err(format!(
                "[{}] DataFusionMemoryAccountant leaked {} B after wave teardown!",
                mode.label(),
                acc.reserved_bytes(),
            )
            .into());
        }
        stats.final_pool_reserved = teardown_pool_reserved;

        print_wave_row(backend, &stats);
        results.push(stats);
    }

    print_backend_summary(backend, &results);
    Ok(())
}

async fn build_mode_engine(
    mode: RuntimeBenchMode,
    backend: StorageBackend,
    tables: &[TableFiles],
    abs_cache_dir: &Path,
    vx_session: &VortexSession,
    args: &CliArgs,
) -> BenchResult<ModeEngine> {
    let pool_cap_bytes = args.pool_mib * MIB_USIZE;
    let runtime_budget_bytes = args.runtime_budget_mib * MIB_USIZE;
    let pool_tracker = PeakTrackingMemoryPool::new(pool_cap_bytes);
    let pool: Arc<dyn MemoryPool> = Arc::clone(&pool_tracker) as Arc<dyn MemoryPool>;

    let pump_mode = match backend {
        StorageBackend::Nvme => IoPumpMode::SharedRuntime,
        StorageBackend::S350ms => IoPumpMode::DedicatedThread,
    };

    let (runtime, accountant) = if mode.uses_scandal_runtime() {
        let acc = DataFusionMemoryAccountant::new(&pool, "ScandalSharedRuntime");
        let io_limits = match backend {
            StorageBackend::Nvme => IoLimits::unlimited(),
            StorageBackend::S350ms => IoLimits::new(128 * MIB_USIZE, 128),
        };
        let mut builder = ScandalRuntimeBuilder::new()
            .with_memory_budget_bytes(runtime_budget_bytes)
            .with_accountant(Arc::clone(&acc) as Arc<dyn HostMemoryAccountant>)
            .with_io_limits(io_limits)
            .with_pump_mode(pump_mode)
            .without_page_cache();
        if mode.uses_warm_s3fifo() {
            builder = builder
                .with_block_cache(args.cache_data_mib * MIB_USIZE, S3_CACHE_BLOCK_BYTES)
                .with_block_cache_pinned_bytes(args.cache_pinned_mib * MIB_USIZE);
        }
        let rt = builder.build();
        (Some(rt), Some(acc))
    } else {
        (None, None)
    };

    let rt_env = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()?;

    let mut cfg = SessionConfig::new()
        .with_target_partitions(args.partitions)
        .with_collect_statistics(true);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = true;
    cfg.options_mut().execution.parquet.reorder_filters = true;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;

    let factory = Arc::new(VortexFormatFactory::new_with_session(vx_session.clone()));
    let mut state_builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_runtime_env(rt_env)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        );
    if let Some(file_formats) = state_builder.file_formats() {
        file_formats.push(Arc::clone(&factory) as _);
    }
    if !matches!(
        mode,
        RuntimeBenchMode::DfParquet | RuntimeBenchMode::VortexDf
    ) {
        state_builder = register_scandal_rules(state_builder);
    }

    let ctx = SessionContext::new_with_state(state_builder.build());

    let mut s3_prime_target: Option<(ObjPath, u64)> = None;
    for t in tables {
        let (dir_or_file, ext) = if mode.is_parquet() {
            (&t.parquet_path, "parquet")
        } else {
            (&t.vortex_path, "vortex")
        };
        for (fpath, flen) in collect_data_files(dir_or_file, ext)? {
            let obj_p = rel_object_path(&fpath, abs_cache_dir)?;
            if s3_prime_target.as_ref().is_none_or(|(_, cur)| flen > *cur) {
                s3_prime_target = Some((obj_p, flen));
            }
        }
    }

    let throttled_s3 = if backend == StorageBackend::S350ms {
        let prefix_fs: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(abs_cache_dir)?);
        let bench_s3 = Arc::new(BenchS3Store::new_unthrottled_for_setup(prefix_fs));
        let s3_url = ObjectStoreUrl::parse("s3://bench")?;
        ctx.runtime_env().register_object_store(
            s3_url.as_ref(),
            Arc::clone(&bench_s3) as Arc<dyn ObjectStore>,
        );
        Some(bench_s3)
    } else {
        None
    };

    for t in tables {
        match mode {
            RuntimeBenchMode::DfParquet => {
                let url_str = table_url_string(&t.parquet_path, abs_cache_dir, backend)?;
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(
                    ParquetFormat::default()
                        .with_enable_pruning(true)
                        .with_skip_metadata(true),
                );
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(ListingOptions::new(format))
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(t.name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
            RuntimeBenchMode::VortexDf => {
                let url_str = table_url_string(&t.vortex_path, abs_cache_dir, backend)?;
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(VortexFormat::new(vx_session.clone()));
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(ListingOptions::new(format))
                    .infer_schema(&ctx.state())
                    .await?;
                ctx.register_table(t.name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
            RuntimeBenchMode::ScandalPqIsolated
            | RuntimeBenchMode::ScandalPqRuntimeCold
            | RuntimeBenchMode::ScandalPqRuntimeWarm
            | RuntimeBenchMode::ScandalVxIsolated
            | RuntimeBenchMode::ScandalVxRuntimeCold
            | RuntimeBenchMode::ScandalVxRuntimeWarm => {
                let (format, ext, path) = if mode.is_parquet() {
                    (ScandalFormat::Parquet, "parquet", &t.parquet_path)
                } else {
                    (ScandalFormat::Vortex, "vortex", &t.vortex_path)
                };
                let mut tcfg = ScandalTableConfig::new().with_io_pump_mode(pump_mode);
                if let Some(ref rt) = runtime {
                    tcfg = tcfg.with_runtime(Arc::clone(rt));
                }
                let shards = collect_data_files(path, ext)?;
                let provider = match backend {
                    StorageBackend::Nvme => {
                        let abs_files: Vec<PathBuf> = shards
                            .into_iter()
                            .map(|(p, _)| std::fs::canonicalize(p))
                            .collect::<Result<_, _>>()?;
                        ScandalTableProvider::try_from_local_paths(format, abs_files, tcfg).await?
                    }
                    StorageBackend::S350ms => {
                        let entries: Vec<ScandalObjectEntry> = shards
                            .into_iter()
                            .map(|(p, len)| {
                                Ok(ScandalObjectEntry::with_size(
                                    rel_object_path(&p, abs_cache_dir)?,
                                    len,
                                ))
                            })
                            .collect::<BenchResult<_>>()?;
                        let s3 = throttled_s3
                            .as_ref()
                            .ok_or("missing BenchS3Store for S350ms")?;
                        let store: Arc<dyn ObjectStore> = Arc::clone(s3) as Arc<dyn ObjectStore>;
                        ScandalTableProvider::try_from_object_store(format, store, entries, tcfg)
                            .await?
                    }
                };
                ctx.register_table(t.name, Arc::new(provider))?;
            }
        }
    }

    Ok(ModeEngine {
        mode,
        ctx,
        pool_tracker,
        runtime,
        accountant,
        throttled_s3,
        s3_prime_target,
    })
}

async fn run_concurrent_queries_once(
    ctx: &SessionContext,
    queries: &[&SqlQuerySpec],
) -> BenchResult<Vec<Vec<RecordBatch>>> {
    let futs = queries.iter().map(|q| {
        let session = ctx.clone();
        let sql = q.sql;
        async move {
            let df = session.sql(sql).await?;
            let plan = df.create_physical_plan().await?;
            let batches = collect(plan, session.task_ctx()).await?;
            Ok::<Vec<RecordBatch>, DataFusionErrorBox>(batches)
        }
    });
    let all = try_join_all(futs).await.map_err(|e| e.0)?;
    Ok(all)
}

struct DataFusionErrorBox(Box<dyn std::error::Error + Send + Sync>);

impl<E: std::error::Error + Send + Sync + 'static> From<E> for DataFusionErrorBox {
    fn from(err: E) -> Self {
        Self(Box::new(err))
    }
}

async fn execute_concurrent_wave(
    eng: &ModeEngine,
    queries: &[&SqlQuerySpec],
    iters: usize,
) -> BenchResult<(Vec<RecordBatch>, ConcurrentWaveStats)> {
    if let Some(ref s3) = eng.throttled_s3 {
        s3.disable_throttling_for_warmup();
    }

    // Untimed warmup wave: populates metadata caches (and for `rt+s3fifo`, warms `S3FifoCache`
    // Small -> Ghost -> Main queues across two fast waves so steady-state hit rates reflect
    // genuine S3-FIFO multi-wave promotion!).
    let warmup_raw = run_concurrent_queries_once(&eng.ctx, queries).await?;
    if eng.mode.uses_warm_s3fifo() {
        let _ = run_concurrent_queries_once(&eng.ctx, queries).await?;
    }

    let mut merged_warmup = Vec::with_capacity(queries.len());
    let mut expected_row_counts = Vec::with_capacity(queries.len());
    for (idx, batches) in warmup_raw.iter().enumerate() {
        let merged = merge_non_empty_batches(batches)?;
        if merged.num_rows() == 0 {
            return Err(format!(
                "[{}] {} returned 0 rows on warmup!",
                queries[idx].id,
                eng.mode.label()
            )
            .into());
        }
        expected_row_counts.push(merged.num_rows());
        merged_warmup.push(merged);
    }

    // Verify 0 B of active scan memory remains after warmup wave completes (`FairSpillPool`
    // equals exact resident `block_cache` bytes in `rt-warm` modes and `0 B` in all other modes!).
    let warmup_cached = eng
        .runtime
        .as_ref()
        .map_or(0, |rt| rt.block_cache_resident_bytes());
    if eng.pool_tracker.reserved() != warmup_cached {
        return Err(format!(
            "[{}] FairSpillPool leaked active bytes after warmup wave: reserved={} B vs block_cache={} B!",
            eng.mode.label(),
            eng.pool_tracker.reserved(),
            warmup_cached,
        )
        .into());
    }

    eng.pool_tracker.reset_peak();
    let rss_sampler = RssSampler::start(Duration::from_millis(1));

    let mut samples_ms = Vec::with_capacity(iters);
    let mut last_s3 = ThrottledMetrics::default();
    let mut last_cache_stats: Option<S3FifoStats> = None;

    for _ in 0..iters {
        if !eng.mode.uses_warm_s3fifo()
            && let Some(ref rt) = eng.runtime
        {
            let _ = rt.clear_caches();
        }
        if let (Some(s3), Some((prime_path, prime_len))) =
            (eng.throttled_s3.as_ref(), eng.s3_prime_target.as_ref())
        {
            s3.reset_steady_state(prime_path, *prime_len).await?;
        }
        let cache_before = eng.runtime.as_ref().and_then(|rt| rt.block_cache_stats());

        let t0 = Instant::now();
        let wave_batches = run_concurrent_queries_once(&eng.ctx, queries).await?;
        let wall_ms = t0.elapsed().as_secs_f64() * 1_000.0;

        for (idx, batches) in wave_batches.iter().enumerate() {
            let nrows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            if nrows != expected_row_counts[idx] {
                return Err(format!(
                    "[{}] {} non-deterministic row count: {} vs {}",
                    queries[idx].id,
                    eng.mode.label(),
                    nrows,
                    expected_row_counts[idx]
                )
                .into());
            }
        }
        drop(wave_batches);

        // Strict zero-active-leak check after every concurrent wave: `FairSpillPool` and
        // `DataFusionMemoryAccountant` must equal exact resident `block_cache` bytes (`0 B` when uncached)!
        let expected_resident = eng
            .runtime
            .as_ref()
            .map_or(0, |rt| rt.block_cache_resident_bytes());
        let rem_pool = eng.pool_tracker.reserved();
        if rem_pool != expected_resident {
            return Err(format!(
                "[{}] FairSpillPool leaked active bytes after concurrent wave: reserved={rem_pool} B vs block_cache={expected_resident} B!",
                eng.mode.label()
            )
            .into());
        }
        if let Some(ref acc) = eng.accountant
            && acc.reserved_bytes() != expected_resident
        {
            return Err(format!(
                "[{}] DataFusionMemoryAccountant mismatch after concurrent wave: reserved={} B vs block_cache={expected_resident} B!",
                eng.mode.label(),
                acc.reserved_bytes()
            )
            .into());
        }
        if let Some(ref rt) = eng.runtime
            && rt.budget().in_use_bytes() != 0
        {
            return Err(format!(
                "[{}] ScandalRuntime SegmentBudget in_use leaked {} B!",
                eng.mode.label(),
                rt.budget().in_use_bytes()
            )
            .into());
        }

        if let Some(ref s3) = eng.throttled_s3 {
            last_s3 = s3.metrics();
        }
        if let (Some(before), Some(after)) = (
            cache_before,
            eng.runtime.as_ref().and_then(|rt| rt.block_cache_stats()),
        ) {
            last_cache_stats = Some(S3FifoStats {
                hits: after.hits.saturating_sub(before.hits),
                misses: after.misses.saturating_sub(before.misses),
                ghost_hits: after.ghost_hits.saturating_sub(before.ghost_hits),
                promotions_to_main: after
                    .promotions_to_main
                    .saturating_sub(before.promotions_to_main),
                small_evictions: after.small_evictions.saturating_sub(before.small_evictions),
                main_evictions: after.main_evictions.saturating_sub(before.main_evictions),
                pinned_bytes: after.pinned_bytes,
                small_bytes: after.small_bytes,
                main_bytes: after.main_bytes,
                ghost_len: after.ghost_len,
            });
        }
        samples_ms.push(wall_ms);
    }

    let (peak_rss_bytes, rss_delta_bytes) = rss_sampler.finish();
    samples_ms.sort_by(f64::total_cmp);
    let median_ms = samples_ms[samples_ms.len() / 2];
    let min_ms = samples_ms[0];

    let peak_pool_bytes = eng.pool_tracker.peak_reserved();
    let peak_scandal_seg_bytes = eng.accountant.as_ref().map_or(0, |a| a.peak_bytes());
    let final_pool_reserved = eng.pool_tracker.reserved();

    let (cache_hit_pct, cache_resident_mib) = if eng.mode.uses_warm_s3fifo() {
        if let Some(st) = last_cache_stats {
            let res_bytes = st
                .pinned_bytes
                .saturating_add(st.small_bytes)
                .saturating_add(st.main_bytes);
            (
                Some(st.hit_rate() * 100.0),
                Some((res_bytes as f64) / MIB_F64),
            )
        } else {
            (None, None)
        }
    } else {
        (None, None)
    };

    Ok((
        merged_warmup,
        ConcurrentWaveStats {
            mode: eng.mode,
            median_ms,
            min_ms,
            s3_gets: last_s3.gets,
            s3_bytes: last_s3.bytes,
            s3_max_in_flight: last_s3.max_in_flight,
            cache_hit_pct,
            cache_resident_mib,
            peak_pool_bytes,
            peak_scandal_seg_bytes,
            peak_rss_bytes,
            rss_delta_bytes,
            final_pool_reserved,
        },
    ))
}

fn print_wave_row(backend: StorageBackend, st: &ConcurrentWaveStats) {
    let pool_pk_mib = (st.peak_pool_bytes as f64) / MIB_F64;
    let seg_pk_str = if st.mode.uses_scandal_runtime() {
        format!("{:>9.2} M", (st.peak_scandal_seg_bytes as f64) / MIB_F64)
    } else {
        "-".to_owned()
    };
    let rss_pk_mib = (st.peak_rss_bytes as f64) / MIB_F64;
    let rss_d_mib = (st.rss_delta_bytes as f64) / MIB_F64;

    if backend == StorageBackend::Nvme {
        println!(
            "{:<22} | {:>9.2} | {:>9.2} | {:>9.2} M | {:>11} | {:>8.1} M | {:>7.1} M | {:>7} B",
            st.mode.label(),
            st.median_ms,
            st.min_ms,
            pool_pk_mib,
            seg_pk_str,
            rss_pk_mib,
            rss_d_mib,
            st.final_pool_reserved,
        );
    } else {
        let s3_mib = (st.s3_bytes as f64) / MIB_F64;
        let hit_str = match (st.cache_hit_pct, st.cache_resident_mib) {
            (Some(pct), Some(_res)) => format!("{pct:>7.1}%"),
            _ => "-".to_owned(),
        };
        println!(
            "{:<22} | {:>9.2} | {:>7} | {:>8.1} | {:>9} | {:>9.2} M | {:>11} | {:>8.1} M | {:>6} B",
            st.mode.label(),
            st.median_ms,
            st.s3_gets,
            s3_mib,
            hit_str,
            pool_pk_mib,
            seg_pk_str,
            rss_d_mib,
            st.final_pool_reserved,
        );
    }
}

fn print_backend_summary(backend: StorageBackend, results: &[ConcurrentWaveStats]) {
    let find = |m: RuntimeBenchMode| results.iter().find(|r| r.mode == m);
    let Some(df_pq) = find(RuntimeBenchMode::DfParquet) else {
        return;
    };
    let Some(vx_df) = find(RuntimeBenchMode::VortexDf) else {
        return;
    };

    println!(
        "\n  [{} Summary — All Concurrent Queries Verified Exact Parity, 0 B Leaked]",
        backend.label()
    );
    if let (Some(pq_iso), Some(pq_rt)) = (
        find(RuntimeBenchMode::ScandalPqIsolated),
        find(RuntimeBenchMode::ScandalPqRuntimeCold),
    ) {
        println!(
            "    Parquet: df-parquet = {:.2} ms | isolated = {:.2} ms ({:.2}x vs df-pq) | rt-shared = {:.2} ms ({:.2}x vs df-pq, {:.2}x vs isolated)",
            df_pq.median_ms,
            pq_iso.median_ms,
            df_pq.median_ms / pq_iso.median_ms,
            pq_rt.median_ms,
            df_pq.median_ms / pq_rt.median_ms,
            pq_iso.median_ms / pq_rt.median_ms,
        );
        if backend == StorageBackend::S350ms {
            println!(
                "             S3 I/O: df-parquet = {} GETs ({:.1} MiB, max_if={}) -> isolated = {} GETs ({:.1} MiB, max_if={}) -> rt-shared = {} GETs ({:.1} MiB, max_if={}, {:.2}x fewer GETs vs df-pq)",
                df_pq.s3_gets,
                (df_pq.s3_bytes as f64) / MIB_F64,
                df_pq.s3_max_in_flight,
                pq_iso.s3_gets,
                (pq_iso.s3_bytes as f64) / MIB_F64,
                pq_iso.s3_max_in_flight,
                pq_rt.s3_gets,
                (pq_rt.s3_bytes as f64) / MIB_F64,
                pq_rt.s3_max_in_flight,
                (df_pq.s3_gets as f64) / (pq_rt.s3_gets.max(1) as f64),
            );
            if let Some(pq_warm) = find(RuntimeBenchMode::ScandalPqRuntimeWarm) {
                println!(
                    "             rt+S3FifoCache: {:.2} ms ({:.2}x vs df-pq) | {} GETs ({:.1} MiB) | hit_rate = {:.1}% (resident {:.1} MiB)",
                    pq_warm.median_ms,
                    df_pq.median_ms / pq_warm.median_ms,
                    pq_warm.s3_gets,
                    (pq_warm.s3_bytes as f64) / MIB_F64,
                    pq_warm.cache_hit_pct.unwrap_or(0.0),
                    pq_warm.cache_resident_mib.unwrap_or(0.0),
                );
            }
        }
    }

    if let (Some(vx_iso), Some(vx_rt)) = (
        find(RuntimeBenchMode::ScandalVxIsolated),
        find(RuntimeBenchMode::ScandalVxRuntimeCold),
    ) {
        println!(
            "    Vortex:  vortex-df  = {:.2} ms | isolated = {:.2} ms ({:.2}x vs vx-df) | rt-shared = {:.2} ms ({:.2}x vs vx-df, {:.2}x vs df-pq)",
            vx_df.median_ms,
            vx_iso.median_ms,
            vx_df.median_ms / vx_iso.median_ms,
            vx_rt.median_ms,
            vx_df.median_ms / vx_rt.median_ms,
            df_pq.median_ms / vx_rt.median_ms,
        );
        if backend == StorageBackend::S350ms {
            println!(
                "             S3 I/O: vortex-df  = {} GETs ({:.1} MiB, max_if={}) -> isolated = {} GETs ({:.1} MiB, max_if={}) -> rt-shared = {} GETs ({:.1} MiB, max_if={}, {:.2}x fewer GETs vs df-pq)",
                vx_df.s3_gets,
                (vx_df.s3_bytes as f64) / MIB_F64,
                vx_df.s3_max_in_flight,
                vx_iso.s3_gets,
                (vx_iso.s3_bytes as f64) / MIB_F64,
                vx_iso.s3_max_in_flight,
                vx_rt.s3_gets,
                (vx_rt.s3_bytes as f64) / MIB_F64,
                vx_rt.s3_max_in_flight,
                (df_pq.s3_gets as f64) / (vx_rt.s3_gets.max(1) as f64),
            );
            if let Some(vx_warm) = find(RuntimeBenchMode::ScandalVxRuntimeWarm) {
                println!(
                    "             rt+S3FifoCache: {:.2} ms ({:.2}x vs vx-df, {:.2}x vs df-pq) | {} GETs ({:.1} MiB) | hit_rate = {:.1}% (resident {:.1} MiB)",
                    vx_warm.median_ms,
                    vx_df.median_ms / vx_warm.median_ms,
                    df_pq.median_ms / vx_warm.median_ms,
                    vx_warm.s3_gets,
                    (vx_warm.s3_bytes as f64) / MIB_F64,
                    vx_warm.cache_hit_pct.unwrap_or(0.0),
                    vx_warm.cache_resident_mib.unwrap_or(0.0),
                );
            }
        }
    }
}

// ============================================================================
// File Discovery & Exact SQL Output Parity Helpers
// ============================================================================

fn collect_data_files(path: &Path, ext: &str) -> BenchResult<Vec<(PathBuf, u64)>> {
    if path.is_dir() {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            let p = entry.path();
            if p.is_file() && p.extension().and_then(|e| e.to_str()) == Some(ext) {
                let len = entry.metadata()?.len();
                out.push((p, len));
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    } else {
        Ok(vec![(path.to_path_buf(), std::fs::metadata(path)?.len())])
    }
}

fn rel_object_path(file_path: &Path, abs_cache_dir: &Path) -> BenchResult<ObjPath> {
    let abs_file = std::fs::canonicalize(file_path)?;
    let rel = abs_file.strip_prefix(abs_cache_dir)?;
    let slash = rel.to_string_lossy().replace('\\', "/");
    Ok(ObjPath::from(slash.as_str()))
}

fn table_url_string(
    file_path: &Path,
    abs_cache_dir: &Path,
    backend: StorageBackend,
) -> BenchResult<String> {
    let abs_file = std::fs::canonicalize(file_path)?;
    let is_dir = abs_file.is_dir();
    match backend {
        StorageBackend::Nvme => {
            let mut s = abs_file.to_string_lossy().into_owned();
            if is_dir && !s.ends_with('/') {
                s.push('/');
            }
            Ok(s)
        }
        StorageBackend::S350ms => {
            let obj_path = rel_object_path(&abs_file, abs_cache_dir)?;
            if is_dir {
                Ok(format!("s3://bench/{}/", obj_path.as_ref()))
            } else {
                Ok(format!("s3://bench/{}", obj_path.as_ref()))
            }
        }
    }
}

fn merge_non_empty_batches(batches: &[RecordBatch]) -> BenchResult<RecordBatch> {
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

fn verify_batches_parity(
    qid: &str,
    engine_label: &str,
    expected: &RecordBatch,
    actual: &RecordBatch,
) -> BenchResult {
    if expected.num_rows() != actual.num_rows() {
        return Err(format!(
            "[{qid}] {engine_label} row count mismatch vs df-parquet: expected {}, got {}",
            expected.num_rows(),
            actual.num_rows()
        )
        .into());
    }
    if expected.num_columns() != actual.num_columns() {
        return Err(format!(
            "[{qid}] {engine_label} column count mismatch vs df-parquet: expected {}, got {}",
            expected.num_columns(),
            actual.num_columns()
        )
        .into());
    }

    let nrows = expected.num_rows();
    for col_idx in 0..expected.num_columns() {
        let exp_col = expected.column(col_idx);
        let act_col = actual.column(col_idx);
        let col_name = expected.schema().field(col_idx).name().clone();

        for row in 0..nrows {
            if exp_col.is_null(row) != act_col.is_null(row) {
                return Err(format!(
                    "[{qid}] {engine_label} nullability mismatch at col '{col_name}' row {row}"
                )
                .into());
            }
            if exp_col.is_null(row) {
                continue;
            }

            if let (Some(ei), Some(ai)) = (
                as_i128(exp_col.as_ref(), row),
                as_i128(act_col.as_ref(), row),
            ) {
                if ei != ai {
                    return Err(format!(
                        "[{qid}] {engine_label} int mismatch at col '{col_name}' row {row}: expected {ei}, got {ai}"
                    )
                    .into());
                }
            } else if let (Some(ef), Some(af)) =
                (as_f64(exp_col.as_ref(), row), as_f64(act_col.as_ref(), row))
            {
                let diff = (ef - af).abs();
                let scale = ef.abs().max(af.abs()).max(1.0);
                if diff > 1e-4 && (diff / scale) > 1e-6 {
                    return Err(format!(
                        "[{qid}] {engine_label} float mismatch at col '{col_name}' row {row}: expected {ef:.6}, got {af:.6} (rel={:.2e})",
                        diff / scale
                    )
                    .into());
                }
            } else if let (Some(es), Some(as_str)) = (
                as_utf8(exp_col.as_ref(), row),
                as_utf8(act_col.as_ref(), row),
            ) {
                if es != as_str {
                    return Err(format!(
                        "[{qid}] {engine_label} string mismatch at col '{col_name}' row {row}: expected '{es}', got '{as_str}'"
                    )
                    .into());
                }
            } else {
                return Err(format!(
                    "[{qid}] {engine_label} unsupported column comparison types at '{col_name}': {:?} vs {:?}",
                    exp_col.data_type(),
                    act_col.data_type()
                )
                .into());
            }
        }
    }
    Ok(())
}

fn as_i128(col: &dyn Array, row: usize) -> Option<i128> {
    match col.data_type() {
        DataType::Int8 => col
            .as_any()
            .downcast_ref::<Int8Array>()
            .map(|a| i128::from(a.value(row))),
        DataType::Int16 => col
            .as_any()
            .downcast_ref::<Int16Array>()
            .map(|a| i128::from(a.value(row))),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| i128::from(a.value(row))),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| i128::from(a.value(row))),
        DataType::UInt8 => col
            .as_any()
            .downcast_ref::<UInt8Array>()
            .map(|a| i128::from(a.value(row))),
        DataType::UInt16 => col
            .as_any()
            .downcast_ref::<UInt16Array>()
            .map(|a| i128::from(a.value(row))),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| i128::from(a.value(row))),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| i128::from(a.value(row))),
        _ => None,
    }
}

fn as_f64(col: &dyn Array, row: usize) -> Option<f64> {
    match col.data_type() {
        DataType::Float32 => col
            .as_any()
            .downcast_ref::<Float32Array>()
            .map(|a| f64::from(a.value(row))),
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<Float64Array>()
            .map(|a| a.value(row)),
        _ => None,
    }
}

fn as_utf8(col: &dyn Array, row: usize) -> Option<&str> {
    match col.data_type() {
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(row)),
        DataType::LargeUtf8 => col
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .map(|a| a.value(row)),
        DataType::Utf8View => col
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|a| a.value(row)),
        _ => None,
    }
}
