//! DataFusion 56 SQL TPC-H (`SF=0.1` / `SF=1.0`) & ClickBench (`hits`)
//! Native and Scandal readers, with and without Scandal optimizer rules.
//! The `+opt` variants include the opt-in aggregate sharing rules. Q15 shares
//! grouped results, Q17 shares rows selected by a dimension join and Q21
//! combines existence checks over the same table.
//!
//! Compares on identical Parquet (Zstd-3 + PageIndex) and Vortex (`8,192`-row blocks) files:
//! 1. `df-parquet`: DataFusion 56 native `ParquetExec` (`enable_page_index`, `pruning`,
//!    `pushdown_filters`, `reorder_filters`, `schema_force_view_types`).
//! 2. `vortex-datafusion`: Upstream `vortex-datafusion` with the v1 scan.
//! 3. `scandal-df-parquet`: `crates/scandal-datafusion` over Parquet.
//! 4. `scandal-df-vortex`: `crates/scandal-datafusion` over Vortex.
//!
//! CLI flags:
//! - `--sf <0.1|1.0>` (default `1.0`)
//! - `--cb-rows <N>` (default `1000000` when `sf >= 0.5`, else `100000`; supports `10000000` `10M`-row scale)
//! - `--iters <N>` (default `3`)
//! - `--partitions <P>` sets both Tokio workers and target partitions (default `16`)
//! - `--only <tpch|clickbench|Q1,Q2,...>`
//! - `--only hosts --first-batch` runs the SQL in scripts/evidence_hosts.tsv in
//!   the supplied `--engine` order. All readers must match the first one.
//! - `--query Q1,Q6,CB-Q2` selects SQL labels. CB-SUM and CB-AVG isolate the two measures in CB-Q2.
//! - `--query CB-FP` exercises parallel reduction with a fractional Float64 sum.
//! - `--store <nvme|s3|all>` (default `all`). The s3 model uses 30 ms, 100 MiB/s and a 3 MiB burst.
//! - On Linux with `--first-batch --store nvme`, `--track-disk` reports `disk_read_bytes`
//!   from /proc/self/io for the full query, including process-wide readahead and background I/O.
//!   `--evict-files` implies tracking and requests best-effort page cache eviction before
//!   each fresh and warm sample, outside the timer, for the suite's current format only.
//!   Use isolated copies. Eviction affects other processes sharing those files and does
//!   not clear engine caches or guarantee cold reads.
//! - With `--first-batch --store s3`, vary the shared link with `--s3-ttfb-ms N` and
//!   `--s3-mib-s N`. The engines retain their normal planning hints. `--track-ranges`
//!   measures distinct bytes per sample. `--scandal-max-gap-bytes N` caps Scandal's
//!   coalescing gap, with zero allowing only contiguous and overlapping ranges.
//! - `--time-registration` separately measures path-only table binding before SQL.
//!   With `--only hosts --first-batch --store s3 --query H-COUNT`, the registration line
//!   reports cold discovery. Add its elapsed time and I/O to the fresh-session SQL sample
//!   for first-use totals. Warm iterations use the same provider. Native ListingTable
//!   infers schemas from the URL. Scandal receives paths with unknown sizes and revisions.
//! - `--cached-head` removes modeled HEAD latency in the first-batch simulator
//! - `--first-batch` runs a separate latency benchmark. Each query starts with a fresh engine
//!   after table registration. Its first run doubles as warmup for `--iters` warm runs. File
//!   system caches are retained by default. Plan completion, first nonempty SQL output batch (`NA` for
//!   empty results), and end of stream are all timed from SQL submission. Blocking operators
//!   can defer the first batch until the entire scan finishes.
//!   For the four base engines use
//!   `--engine df-parquet,vortex-datafusion,scandal-df-pq,scandal-df-vx`.
//! - `--scandal-cache-mib N` enables a block cache shared across Scandal tables in one SQL
//!   execution with `--first-batch --store s3`. The runtime clears it before every sample.
//!   `--scandal-block-kib N` overrides the runtime's default block size.
//! - `--baseline-only` (runs `df-parquet` + `vortex-datafusion` only)
//! - `--engine <label,...>` (keeps only these engine labels, e.g. `scandal-df-vx`; for profiling)
//!
//! Set `SCANDAL_BENCH_PHASES=1` to print each timed iteration's plan and execute time, and the
//! last iteration's rows per partition and physical plan with operator metrics.

#[path = "datafusion_tpch_clickbench/disk.rs"]
mod disk;

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, Date32Array, Date64Array, Decimal64Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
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
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr_common::physical_expr::snapshot_physical_expr;
use datafusion::physical_plan::{ExecutionPlan, collect, execute_stream};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::{BoxStream, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parking_lot::RwLock;
use scandal::kernel::ObjectLatencyProfile;
use scandal_bench::plan_metrics::{ScandalPlanMetrics, extract_scandal_plan_metrics};
use scandal_bench::tpch_gen::{SqlBenchDatasets, SqlDatasetGen, TableFiles, tpch_queries};
use scandal_bench::{ThrottledMetrics, ThrottledObjectStore};
use scandal_datafusion::{
    ReuseGroupedSums, ScandalExec, ScandalFormat, ScandalObjectEntry, ScandalTableConfig,
    ScandalTableProvider, SessionStateBuilderExt, ShareExistenceChecks, ShareFilteredAggregates,
    ShareGroupedAggregates,
};
use scandal_tokio::runtime::{
    DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES, DEFAULT_RUNTIME_BUDGET_BYTES,
};
use scandal_tokio::{ScanRuntime, ScanRuntimeBuilder};
use vortex::VortexSessionDefault;
use vortex_datafusion::{VortexFormat, VortexFormatFactory, VortexTableOptions};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[derive(Clone, Debug)]
struct CliArgs {
    sf: f64,
    cb_rows: usize,
    iters: usize,
    partitions: usize,
    only_suite: Option<String>,
    query_filter: Option<Vec<String>>,
    store_mode: StoreFilter,
    first_batch: bool,
    link: ObjectLatencyProfile,
    track_ranges: bool,
    track_disk: bool,
    evict_files: bool,
    scandal_max_gap_bytes: Option<u64>,
    cached_head: bool,
    time_registration: bool,
    baseline_only: bool,
    vx_only: bool,
    engine_filter: Option<Vec<String>>,
    df_pushdown_filters: bool,
    parquet_rg_rows: usize,
    cache_bytes: Option<usize>,
    block_bytes: usize,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StoreFilter {
    Nvme,
    S3,
    All,
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut sf = 1.0_f64;
        let mut cb_rows_opt: Option<usize> = None;
        let mut iters = 3usize;
        let mut partitions = 16usize;
        let mut only_suite = None;
        let mut query_filter: Option<Vec<String>> = None;
        let mut store_mode = StoreFilter::All;
        let mut first_batch = false;
        let mut link = ObjectLatencyProfile::object_store();
        let mut track_ranges = false;
        let mut track_disk = false;
        let mut evict_files = false;
        let mut scandal_max_gap_bytes = None;
        let mut custom_link = false;
        let mut cached_head = false;
        let mut time_registration = false;
        let mut baseline_only = false;
        let mut vx_only = false;
        let mut engine_filter: Option<Vec<String>> = None;
        let mut df_pushdown_filters = false;
        let mut cache_bytes = None;
        let mut block_bytes = None;
        let mut parquet_rg_rows = 122_880usize;

        let push_queries = |dst: &mut Option<Vec<String>>, csv: &str| {
            let list = dst.get_or_insert_with(Vec::new);
            for tok in csv.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                list.push(tok.to_owned());
            }
        };

        let mut i = 0usize;
        while i < raw.len() {
            match raw[i].as_str() {
                "--sf" if i + 1 < raw.len() => {
                    sf = raw[i + 1].parse()?;
                    i += 2;
                }
                "--cb-rows" if i + 1 < raw.len() => {
                    cb_rows_opt = Some(raw[i + 1].parse()?);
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
                "--only" if i + 1 < raw.len() => {
                    let val = raw[i + 1].as_str();
                    if matches!(
                        val.to_ascii_lowercase().as_str(),
                        "tpch" | "clickbench" | "hosts"
                    ) {
                        only_suite = Some(val.to_ascii_lowercase());
                    } else {
                        push_queries(&mut query_filter, val);
                    }
                    i += 2;
                }
                "--query" if i + 1 < raw.len() => {
                    push_queries(&mut query_filter, &raw[i + 1]);
                    i += 2;
                }
                "--store" if i + 1 < raw.len() => {
                    store_mode = match raw[i + 1].as_str() {
                        "nvme" => StoreFilter::Nvme,
                        "s3" | "s3_30ms" => StoreFilter::S3,
                        "all" => StoreFilter::All,
                        other => return Err(format!("unknown storage model {other}").into()),
                    };
                    i += 2;
                }
                "--s3-ttfb-ms" | "--s3-mib-s" | "--scandal-max-gap-bytes" => {
                    let option = &raw[i];
                    let value = raw
                        .get(i + 1)
                        .ok_or_else(|| format!("missing value for {option}"))?
                        .parse::<u64>()?;
                    match option.as_str() {
                        "--s3-ttfb-ms" => {
                            link.rtt_ns = value.checked_mul(1_000_000).ok_or("TTFB overflow")?;
                            custom_link = true;
                        }
                        "--s3-mib-s" => {
                            link.bandwidth_bytes_per_sec = value
                                .checked_mul(1 << 20)
                                .filter(|rate| *rate > 0)
                                .ok_or("invalid bandwidth")?;
                            custom_link = true;
                        }
                        _ => scandal_max_gap_bytes = Some(value),
                    }
                    i += 2;
                }
                "--track-disk" | "--evict-files" => {
                    track_disk = true;
                    evict_files |= raw[i] == "--evict-files";
                    i += 1;
                }
                "--track-ranges" => {
                    track_ranges = true;
                    i += 1;
                }
                "--time-registration" => {
                    time_registration = true;
                    i += 1;
                }
                "--cached-head" => {
                    cached_head = true;
                    i += 1;
                }
                "--first-batch" => {
                    first_batch = true;
                    i += 1;
                }
                "--baseline-only" => {
                    baseline_only = true;
                    i += 1;
                }
                "--vx-only" => {
                    vx_only = true;
                    i += 1;
                }
                "--engine" if i + 1 < raw.len() => {
                    push_queries(&mut engine_filter, &raw[i + 1]);
                    i += 2;
                }
                "--df-pushdown-filters" if i + 1 < raw.len() => {
                    df_pushdown_filters = raw[i + 1].parse()?;
                    i += 2;
                }
                "--scandal-cache-mib" | "--scandal-block-kib" => {
                    let option = &raw[i];
                    let value = raw
                        .get(i + 1)
                        .ok_or_else(|| format!("missing value for {option}"))?
                        .parse::<usize>()?;
                    let cache = option == "--scandal-cache-mib";
                    let bytes = value
                        .checked_mul(if cache { 1 << 20 } else { 1 << 10 })
                        .filter(|&n| n > 0)
                        .ok_or_else(|| format!("invalid size for {option}"))?;
                    if cache {
                        cache_bytes = Some(bytes);
                    } else {
                        block_bytes = Some(bytes);
                    }
                    i += 2;
                }
                "--parquet-rg-rows" if i + 1 < raw.len() => {
                    parquet_rg_rows = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                _ => {
                    i += 1;
                }
            }
        }

        if track_disk
            && (!cfg!(target_os = "linux")
                || !first_batch
                || store_mode != StoreFilter::Nvme
                || cached_head)
        {
            return Err("--track-disk and --evict-files require Linux --first-batch --store nvme without --cached-head".into());
        }
        if (custom_link || track_ranges || scandal_max_gap_bytes.is_some())
            && (!first_batch || store_mode != StoreFilter::S3)
        {
            return Err("storage experiments require --first-batch --store s3".into());
        }
        if time_registration && (!first_batch || store_mode != StoreFilter::S3 || cached_head) {
            return Err(
                "--time-registration requires --first-batch --store s3 without --cached-head"
                    .into(),
            );
        }
        if cached_head && !first_batch {
            return Err("--cached-head requires --first-batch".into());
        }
        if block_bytes.is_some() && cache_bytes.is_none() {
            return Err("--scandal-block-kib requires --scandal-cache-mib".into());
        }
        let block_bytes = block_bytes.unwrap_or(DEFAULT_RUNTIME_BLOCK_CACHE_BLOCK_BYTES);
        if let Some(capacity) = cache_bytes {
            if !first_batch || store_mode != StoreFilter::S3 {
                return Err("--scandal-cache-mib requires --first-batch --store s3".into());
            }
            if block_bytes > capacity || u32::try_from(block_bytes).is_err() {
                return Err("cache block must fit in the cache and a physical read".into());
            }
        }
        let cb_rows = cb_rows_opt.unwrap_or(if sf < 0.5 { 100_000 } else { 1_000_000 });
        Ok(Self {
            sf,
            cb_rows,
            iters,
            partitions,
            only_suite,
            query_filter,
            store_mode,
            first_batch,
            link,
            track_ranges,
            track_disk,
            evict_files,
            scandal_max_gap_bytes,
            cached_head,
            time_registration,
            baseline_only,
            vx_only,
            engine_filter,
            df_pushdown_filters,
            parquet_rg_rows,
            cache_bytes,
            block_bytes,
        })
    }

    fn matches_query(&self, qid: &str) -> bool {
        match self.query_filter {
            None => !matches!(qid, "CB-SUM" | "CB-AVG" | "CB-FP"),
            Some(ref list) => list.iter().any(|f| f.eq_ignore_ascii_case(qid)),
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum StorageBackend {
    Nvme,
    S3,
}

impl StorageBackend {
    fn label(self, args: &CliArgs) -> String {
        let mut label = match self {
            Self::Nvme if args.evict_files => "NVMe_evict".to_owned(),
            Self::Nvme => "NVMe".to_owned(),
            Self::S3 if args.link == ObjectLatencyProfile::object_store() => "s3_30ms".to_owned(),
            Self::S3 => format!(
                "s3_{}ms_{}MiBps",
                args.link.rtt_ns / 1_000_000,
                args.link.bandwidth_bytes_per_sec >> 20
            ),
        };
        if let Some(limit) = args.scandal_max_gap_bytes {
            label.push_str(&format!("_gap{limit}"));
        }
        label
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum EngineVariant {
    DfParquet,
    VortexDf,
    ScandalParquet,
    ScandalParquetOpt,
    ScandalVortex,
    ScandalVortexOpt,
}

impl EngineVariant {
    const fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::VortexDf => "vortex-datafusion",
            Self::ScandalParquet => "scandal-df-pq",
            Self::ScandalParquetOpt => "scandal-df-pq+opt",
            Self::ScandalVortex => "scandal-df-vx",
            Self::ScandalVortexOpt => "scandal-df-vx+opt",
        }
    }

    const fn uses_opt_rules(self) -> bool {
        matches!(self, Self::ScandalParquetOpt | Self::ScandalVortexOpt)
    }
}

struct SqlQuerySpec {
    id: &'static str,
    sql: &'static str,
}

fn build_tpch_query_specs(sf: f64) -> Vec<SqlQuerySpec> {
    let q11_frac = 0.0001 / sf.max(0.01);
    let q11_sql: &'static str = Box::leak(
        format!(
            "SELECT ps_partkey, SUM(ps_supplycost * ps_availqty) AS value
             FROM partsupp, supplier, nation
             WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY'
             GROUP BY ps_partkey
             HAVING SUM(ps_supplycost * ps_availqty) > (
               SELECT SUM(ps_supplycost * ps_availqty) * {q11_frac:.8}
               FROM partsupp, supplier, nation
               WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY'
             )
             ORDER BY value DESC, ps_partkey ASC"
        )
        .into_boxed_str(),
    );
    tpch_queries()
        .into_iter()
        .map(|(id, sql)| {
            let deterministic_sql = match id {
                "Q3" => {
                    "SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
                            o_orderdate, o_shippriority
                     FROM customer, orders, lineitem
                     WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey
                       AND l_orderkey = o_orderkey
                       AND o_orderdate < DATE '1995-03-15'
                       AND l_shipdate > DATE '1995-03-15'
                     GROUP BY l_orderkey, o_orderdate, o_shippriority
                     ORDER BY revenue DESC, o_orderdate ASC, l_orderkey ASC
                     LIMIT 10"
                }
                "Q5" => {
                    "SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue
                     FROM customer, orders, lineitem, supplier, nation, region
                     WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
                       AND l_suppkey = s_suppkey AND c_nationkey = s_nationkey
                       AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
                       AND r_name = 'ASIA'
                       AND o_orderdate >= DATE '1994-01-01'
                       AND o_orderdate < DATE '1995-01-01'
                     GROUP BY n_name
                     ORDER BY revenue DESC, n_name ASC"
                }
                "Q10" => {
                    "SELECT c_custkey, c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
                            c_acctbal, n_name, c_address, c_phone, c_comment
                     FROM customer, orders, lineitem, nation
                     WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
                       AND o_orderdate >= DATE '1993-10-01' AND o_orderdate < DATE '1994-01-01'
                       AND l_returnflag = 'R' AND c_nationkey = n_nationkey
                     GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
                     ORDER BY revenue DESC, c_custkey ASC
                     LIMIT 20"
                }
                "Q11" => q11_sql,
                "Q18" => {
                    "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, SUM(l_quantity)
                     FROM customer, orders, lineitem
                     WHERE o_orderkey IN (
                       SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 300
                     )
                       AND c_custkey = o_custkey AND o_orderkey = l_orderkey
                     GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
                     ORDER BY o_totalprice DESC, o_orderdate ASC, o_orderkey ASC
                     LIMIT 100"
                }
                _ => sql,
            };
            SqlQuerySpec {
                id,
                sql: deterministic_sql,
            }
        })
        .collect()
}

const CLICKBENCH_QUERIES: &[SqlQuerySpec] = &[
    SqlQuerySpec {
        id: "CB-Q0",
        sql: "SELECT COUNT(*) AS c FROM hits",
    },
    SqlQuerySpec {
        id: "CB-Q1",
        sql: "SELECT COUNT(*) AS c FROM hits WHERE adv_engine_id <> 0",
    },
    SqlQuerySpec {
        id: "CB-Q2",
        sql: "SELECT SUM(adv_engine_id) AS s, COUNT(*) AS c, AVG(region_id) AS a FROM hits",
    },
    SqlQuerySpec {
        id: "CB-SUM",
        sql: "SELECT SUM(adv_engine_id) AS s FROM hits",
    },
    SqlQuerySpec {
        id: "CB-AVG",
        sql: "SELECT AVG(region_id) AS a FROM hits",
    },
    SqlQuerySpec {
        id: "CB-FP",
        sql: "SELECT SUM(CAST(region_id AS DOUBLE) * 0.1) AS s FROM hits",
    },
    SqlQuerySpec {
        id: "CB-Q6",
        sql: "SELECT MIN(event_date) AS lo, MAX(event_date) AS hi FROM hits",
    },
    SqlQuerySpec {
        id: "CB-Q20",
        sql: "SELECT COUNT(*) AS c FROM hits WHERE url LIKE '%google%'",
    },
    SqlQuerySpec {
        id: "CB-Q23",
        sql: "
            SELECT
                search_phrase,
                MIN(url) AS min_url,
                COUNT(*) AS c
            FROM hits
            WHERE url LIKE '%google%'
              AND search_phrase <> ''
            GROUP BY search_phrase
            ORDER BY c DESC, search_phrase ASC
            LIMIT 10
        ",
    },
    SqlQuerySpec {
        id: "CB-Q24",
        sql: "
            SELECT watch_id, event_time, url
            FROM hits
            WHERE search_phrase <> ''
            ORDER BY event_time ASC, watch_id ASC
            LIMIT 10
        ",
    },
    SqlQuerySpec {
        id: "CB-Q29",
        sql: "
            SELECT
                user_id,
                COUNT(*) AS c
            FROM hits
            GROUP BY user_id
            ORDER BY c DESC, user_id ASC
            LIMIT 10
        ",
    },
    SqlQuerySpec {
        id: "CB-Q33",
        sql: "
            SELECT
                url,
                COUNT(*) AS c
            FROM hits
            GROUP BY url
            ORDER BY c DESC, url ASC
            LIMIT 10
        ",
    },
];

#[derive(Clone, Debug)]
struct QueryRunStats {
    median_ms: f64,
    min_ms: f64,
    out_rows: usize,
    s3_metrics: ThrottledMetrics,
    scandal_metrics: ScandalPlanMetrics,
}

struct BenchS3Store {
    link: ObjectLatencyProfile,
    track_ranges: bool,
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
    fn new_unthrottled_for_setup(backing: Arc<dyn ObjectStore>, args: &CliArgs) -> Self {
        let fast = Arc::new(ThrottledObjectStore::new(
            Arc::clone(&backing),
            Duration::ZERO,
            u64::MAX / 4,
        ));
        Self {
            link: args.link,
            track_ranges: args.track_ranges,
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

    fn reset_steady_state(&self, cached_head: bool) {
        // No priming reads. Use exactly one bandwidth-delay product of
        // burst credit and a separate bandwidth budget for each sample.
        let mut store = ThrottledObjectStore::with_profile(Arc::clone(&self.backing), self.link);
        if cached_head {
            store = store.with_head_latency(Duration::ZERO);
        }
        if self.track_ranges {
            store = store.with_range_tracking();
        }
        *self.active.write() = Arc::new(store);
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

struct EngineContext {
    cache_runtime: Option<Arc<ScanRuntime>>,
    variant: EngineVariant,
    ctx: SessionContext,
    throttled_s3: Option<Arc<BenchS3Store>>,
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

    println!(
        "=== DataFusion 56 / Vortex v1 SQL TPC-H (SF={:.1}) & ClickBench ({} rows) Benchmark ===",
        args.sf, args.cb_rows
    );
    let t_gen = Instant::now();
    let datasets = SqlDatasetGen::ensure_all_with_rg(
        &abs_cache_dir,
        args.sf,
        args.cb_rows,
        args.parquet_rg_rows,
        &vx_session,
    )?;
    println!(
        "Dataset manifest ready in {:.2}s under {}",
        t_gen.elapsed().as_secs_f64(),
        abs_cache_dir.display()
    );
    print_dataset_sizes(&datasets)?;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.partitions)
        .enable_all()
        .build()?;

    let variants: Vec<EngineVariant> = if args.baseline_only {
        vec![EngineVariant::DfParquet, EngineVariant::VortexDf]
    } else if args.vx_only {
        vec![
            EngineVariant::DfParquet,
            EngineVariant::VortexDf,
            EngineVariant::ScandalVortex,
            EngineVariant::ScandalVortexOpt,
        ]
    } else {
        vec![
            EngineVariant::DfParquet,
            EngineVariant::VortexDf,
            EngineVariant::ScandalParquet,
            EngineVariant::ScandalParquetOpt,
            EngineVariant::ScandalVortex,
            EngineVariant::ScandalVortexOpt,
        ]
    };
    let mut variants: Vec<EngineVariant> = match &args.engine_filter {
        Some(keep) => variants
            .into_iter()
            .filter(|v| keep.iter().any(|k| k.eq_ignore_ascii_case(v.label())))
            .collect(),
        None => variants,
    };

    if let Some(keep) = &args.engine_filter {
        for label in keep {
            if !variants
                .iter()
                .any(|v| label.eq_ignore_ascii_case(v.label()))
            {
                return Err(format!("unknown or excluded engine {label}").into());
            }
        }
    }
    let backends: Vec<StorageBackend> = match args.store_mode {
        StoreFilter::Nvme => vec![StorageBackend::Nvme],
        StoreFilter::S3 => vec![StorageBackend::S3],
        StoreFilter::All => vec![StorageBackend::Nvme, StorageBackend::S3],
    };

    let hosts = args.only_suite.as_deref() == Some("hosts");
    let host_queries;
    let hits_queries = if hosts {
        if !args.first_batch {
            return Err("--only hosts requires --first-batch".into());
        }
        if let Some(order) = &args.engine_filter {
            variants.sort_by_key(|v| order.iter().position(|k| k.eq_ignore_ascii_case(v.label())));
        }
        host_queries = include_str!("../../../scripts/evidence_hosts.tsv")
            .lines()
            .chain(
                include_str!("../../../scripts/evidence_startup.tsv")
                    .lines()
                    .filter(|_| args.query_filter.is_some()),
            )
            .map(|line| {
                let (id, sql) = line.split_once('\t').ok_or("missing host query label")?;
                Ok(SqlQuerySpec { id, sql })
            })
            .collect::<BenchResult<Vec<_>>>()?;
        host_queries.as_slice()
    } else {
        CLICKBENCH_QUERIES
    };
    let tpch_query_specs = build_tpch_query_specs(args.sf);
    let run_tpch = args.only_suite.as_deref().is_none_or(|s| s == "tpch")
        && tpch_query_specs.iter().any(|q| args.matches_query(q.id));
    let run_cb = (hosts || args.only_suite.as_deref().is_none_or(|s| s == "clickbench"))
        && hits_queries.iter().any(|q| args.matches_query(q.id));

    for &backend in &backends {
        if run_tpch {
            rt.block_on(run_suite(
                "TPC-H",
                args.sf,
                &datasets.tpch_tables,
                &tpch_query_specs,
                &variants,
                backend,
                &abs_cache_dir,
                &vx_session,
                &args,
            ))?;
        }
        if run_cb {
            let cb_slice = std::slice::from_ref(&datasets.clickbench_hits);
            rt.block_on(run_suite(
                if hosts { "Hosts" } else { "ClickBench" },
                args.sf,
                cb_slice,
                hits_queries,
                &variants,
                backend,
                &abs_cache_dir,
                &vx_session,
                &args,
            ))?;
        }
    }

    Ok(())
}

fn collect_data_files(path: &Path, ext: &str) -> BenchResult<Vec<(std::path::PathBuf, u64)>> {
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

fn print_dataset_sizes(ds: &SqlBenchDatasets) -> BenchResult {
    let mut pq_total = 0u64;
    let mut vx_total = 0u64;
    for t in &ds.tpch_tables {
        pq_total += collect_data_files(&t.parquet_path, "parquet")?
            .into_iter()
            .map(|(_, l)| l)
            .sum::<u64>();
        vx_total += collect_data_files(&t.vortex_path, "vortex")?
            .into_iter()
            .map(|(_, l)| l)
            .sum::<u64>();
    }
    let cb_pq: u64 = collect_data_files(&ds.clickbench_hits.parquet_path, "parquet")?
        .into_iter()
        .map(|(_, l)| l)
        .sum();
    let cb_vx: u64 = collect_data_files(&ds.clickbench_hits.vortex_path, "vortex")?
        .into_iter()
        .map(|(_, l)| l)
        .sum();
    println!(
        "  TPC-H (8 tables): Parquet = {:.2} MiB | Vortex = {:.2} MiB | ClickBench hits ({} rows): Parquet = {:.2} MiB | Vortex = {:.2} MiB",
        (pq_total as f64) / (1024.0 * 1024.0),
        (vx_total as f64) / (1024.0 * 1024.0),
        ds.clickbench_hits.row_count,
        (cb_pq as f64) / (1024.0 * 1024.0),
        (cb_vx as f64) / (1024.0 * 1024.0),
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_suite(
    suite_name: &str,
    sf: f64,
    tables: &[TableFiles],
    queries: &[SqlQuerySpec],
    variants: &[EngineVariant],
    backend: StorageBackend,
    abs_cache_dir: &Path,
    vx_session: &VortexSession,
    args: &CliArgs,
) -> BenchResult {
    println!(
        "\n=== {suite_name} Suite (SF={sf:.1}, cb_rows={}, backend={}, partitions={}, iters={}) ===",
        args.cb_rows,
        backend.label(args),
        args.partitions,
        args.iters
    );

    if args.first_batch {
        if !variants.contains(&EngineVariant::DfParquet) || variants.len() < 2 {
            return Err("--first-batch requires df-parquet and at least one comparison".into());
        }
        for q in queries.iter().filter(|q| args.matches_query(q.id)) {
            let mut baseline = None;
            for &variant in variants {
                let session = VortexSession::default().with_tokio();
                let eng =
                    build_engine_context(variant, backend, tables, abs_cache_dir, &session, args)
                        .await?;
                eng.measure_first_batch(q, backend, args, tables, &mut baseline)
                    .await?;
            }
        }
        return Ok(());
    }

    let mut engines = Vec::with_capacity(variants.len());
    for &v in variants {
        engines
            .push(build_engine_context(v, backend, tables, abs_cache_dir, vx_session, args).await?);
    }

    if backend == StorageBackend::Nvme {
        println!(
            "\n{:<7} | {:<22} | {:>9} | {:>9} | {:>6} | {:>11} | {:>12} | {:>9}",
            "query",
            "engine",
            "med_ms",
            "min_ms",
            "rows",
            "stat/dyn_pr",
            "wake_us(m/x)",
            "gets/peak"
        );
        println!("{}", "-".repeat(99));
    } else {
        println!(
            "\n{:<7} | {:<22} | {:>9} | {:>7} | {:>8} | {:>6} | {:>11} | {:>12}",
            "query",
            "engine",
            "med_ms",
            "s3_gets",
            "s3_mib",
            "max_if",
            "stat/dyn_pr",
            "wake_us(m/x)"
        );
        println!("{}", "-".repeat(100));
    }

    for q in queries {
        if !args.matches_query(q.id) {
            continue;
        }

        let mut baseline_batch: Option<RecordBatch> = None;

        for eng in &engines {
            let (warmup_batches, stats) = execute_query_bench(eng, q.sql, args.iters).await?;
            let merged = merge_non_empty_batches(&warmup_batches)?;
            if merged.num_rows() == 0 && !(sf < 0.5 && q.id == "Q18") {
                return Err(format!(
                    "[{}] {} returned 0 rows — expected non-empty!",
                    q.id,
                    eng.variant.label()
                )
                .into());
            }

            if let Some(ref expected) = baseline_batch {
                verify_batches_parity(q.id, eng.variant.label(), expected, &merged)?;
            } else {
                baseline_batch = Some(merged);
            }

            print_query_row(q.id, eng.variant, backend, &stats);
        }
    }

    Ok(())
}

fn print_query_row(
    qid: &str,
    variant: EngineVariant,
    backend: StorageBackend,
    stats: &QueryRunStats,
) {
    let m = &stats.scandal_metrics;
    let (pr_s, wake_s, peak) = if let Some(scan) = m.scan {
        (
            format!("{}/{}", scan.static_zones_pruned, scan.dynamic_zones_pruned),
            scan.mean_wake_lag_us().map_or_else(
                || "-".to_owned(),
                |mean| format!("{mean}/{}", scan.wake_to_dispatch_ns_max / 1_000),
            ),
            scan.max_in_flight.to_string(),
        )
    } else {
        ("-".to_owned(), "-".to_owned(), "-".to_owned())
    };
    let gets_and_peak = m
        .physical_gets
        .map_or_else(|| "-".to_owned(), |gets| format!("{gets}/{peak}"));

    if backend == StorageBackend::Nvme {
        println!(
            "{:<7} | {:<22} | {:>9.2} | {:>9.2} | {:>6} | {:>11} | {:>12} | {:>9}",
            qid,
            variant.label(),
            stats.median_ms,
            stats.min_ms,
            stats.out_rows,
            pr_s,
            wake_s,
            gets_and_peak,
        );
    } else {
        let s3_mib = (stats.s3_metrics.bytes as f64) / (1024.0 * 1024.0);
        println!(
            "{:<7} | {:<22} | {:>9.2} | {:>7} | {:>8.2} | {:>6} | {:>11} | {:>12}",
            qid,
            variant.label(),
            stats.median_ms,
            stats.s3_metrics.gets,
            s3_mib,
            stats.s3_metrics.max_in_flight,
            pr_s,
            wake_s,
        );
    }
}

async fn build_engine_context(
    variant: EngineVariant,
    backend: StorageBackend,
    tables: &[TableFiles],
    abs_cache_dir: &Path,
    vx_session: &VortexSession,
    args: &CliArgs,
) -> BenchResult<EngineContext> {
    let mut cfg = SessionConfig::new()
        .with_target_partitions(args.partitions)
        .with_collect_statistics(true);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = args.df_pushdown_filters;
    cfg.options_mut().execution.parquet.reorder_filters = true;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;

    let factory = Arc::new(VortexFormatFactory::new_with_session(vx_session.clone()));
    let mut state_builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        );
    if variant.uses_opt_rules() {
        state_builder = state_builder
            .with_optimizer_rule(Arc::new(scandal_datafusion::PushDownFilteredDimensions))
            .with_optimizer_rule(Arc::new(scandal_datafusion::PreaggregateJoinCounts));
    }
    if let Some(file_formats) = state_builder.file_formats() {
        file_formats.push(Arc::clone(&factory) as _);
    }
    if variant.uses_opt_rules() {
        state_builder = state_builder
            .with_analyzer_rule(Arc::new(ShareGroupedAggregates))
            .with_optimizer_rule(Arc::new(ShareFilteredAggregates))
            .with_optimizer_rule(Arc::new(ShareExistenceChecks))
            .with_optimizer_rule(Arc::new(ReuseGroupedSums))
            .with_scandal_optimizer_rules();
    }

    let ctx = SessionContext::new_with_state(state_builder.build());

    let throttled_s3 = if backend == StorageBackend::S3 {
        let prefix_fs: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(abs_cache_dir)?);
        let bench_s3 = Arc::new(BenchS3Store::new_unthrottled_for_setup(prefix_fs, args));
        let s3_url = ObjectStoreUrl::parse("s3://bench")?;
        ctx.runtime_env().register_object_store(
            s3_url.as_ref(),
            Arc::clone(&bench_s3) as Arc<dyn ObjectStore>,
        );
        Some(bench_s3)
    } else {
        None
    };

    let cache_runtime = match (variant, args.cache_bytes) {
        (EngineVariant::DfParquet | EngineVariant::VortexDf, _) | (_, None) => None,
        (_, Some(capacity)) => {
            let budget = DEFAULT_RUNTIME_BUDGET_BYTES
                .checked_add(capacity)
                .ok_or("cache budget overflow")?;
            Some(
                ScanRuntimeBuilder::new()
                    .with_memory_budget_bytes(budget)
                    .with_block_cache(capacity, args.block_bytes)
                    .build(),
            )
        }
    };
    let measured_store = throttled_s3.as_ref().filter(|_| args.time_registration);
    if let Some(s3) = measured_store {
        s3.reset_steady_state(false);
    }
    let start = Instant::now();
    for t in tables {
        match variant {
            EngineVariant::DfParquet => {
                let url_str = table_url_string(&t.parquet_path, abs_cache_dir, backend)?;
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(
                    ParquetFormat::default()
                        .with_options(ctx.state().default_table_options().parquet)
                        .with_enable_pruning(true)
                        .with_skip_metadata(true),
                );
                let opts = ListingOptions::new(format);
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(opts)
                    .infer_schema(&ctx.state())
                    .await?;
                let provider = Arc::new(ListingTable::try_new(lcfg)?);
                ctx.register_table(t.name, provider)?;
            }
            EngineVariant::VortexDf => {
                let url_str = table_url_string(&t.vortex_path, abs_cache_dir, backend)?;
                let table_url = ListingTableUrl::parse(&url_str)?;
                let mut options = VortexTableOptions::default();
                options.scan_v2 = false;
                let format = Arc::new(VortexFormat::new_with_options(vx_session.clone(), options));
                let opts = ListingOptions::new(format);
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(opts)
                    .infer_schema(&ctx.state())
                    .await?;
                let provider = Arc::new(ListingTable::try_new(lcfg)?);
                ctx.register_table(t.name, provider)?;
            }
            EngineVariant::ScandalParquet
            | EngineVariant::ScandalParquetOpt
            | EngineVariant::ScandalVortex
            | EngineVariant::ScandalVortexOpt => {
                register_scandal_table(
                    &ctx,
                    variant,
                    backend,
                    t,
                    cache_runtime.as_ref(),
                    abs_cache_dir,
                    throttled_s3.as_ref(),
                    args,
                )
                .await?;
            }
        }
    }

    if let Some(s3) = measured_store {
        let elapsed_ms = start.elapsed().as_secs_f64() * 1_000.0;
        let io = s3.metrics();
        let range_metrics = io
            .unique_bytes
            .map_or_else(String::new, |n| format!(" unique_bytes={n}"));
        println!(
            "registration store={} engine={} tables={} elapsed_ms={elapsed_ms:.3} heads={} gets={} bytes={} peak={}{range_metrics}",
            backend.label(args),
            variant.label(),
            tables.len(),
            io.heads,
            io.gets,
            io.bytes,
            io.max_in_flight,
        );
    }
    Ok(EngineContext {
        cache_runtime,
        variant,
        ctx,
        throttled_s3,
    })
}

#[allow(clippy::too_many_arguments)]
async fn register_scandal_table(
    ctx: &SessionContext,
    variant: EngineVariant,
    backend: StorageBackend,
    t: &TableFiles,
    cache_runtime: Option<&Arc<ScanRuntime>>,
    abs_cache_dir: &Path,
    throttled_s3: Option<&Arc<BenchS3Store>>,
    args: &CliArgs,
) -> BenchResult {
    let (format, ext, file_path) = match variant {
        EngineVariant::ScandalParquet | EngineVariant::ScandalParquetOpt => {
            (ScandalFormat::Parquet, "parquet", &t.parquet_path)
        }
        EngineVariant::ScandalVortex | EngineVariant::ScandalVortexOpt => {
            (ScandalFormat::Vortex, "vortex", &t.vortex_path)
        }
        EngineVariant::DfParquet | EngineVariant::VortexDf => {
            return Err("unexpected non-scandal variant in register_scandal_table".into());
        }
    };
    let mut cfg = ScandalTableConfig::new();
    if let Some(runtime) = cache_runtime {
        cfg = cfg.with_runtime(Arc::clone(runtime));
    }
    let shards = collect_data_files(file_path, ext)?;

    let provider = match backend {
        StorageBackend::Nvme => {
            let abs_files: Vec<std::path::PathBuf> = shards
                .into_iter()
                .map(|(p, _)| std::fs::canonicalize(p))
                .collect::<Result<_, _>>()?;
            ScandalTableProvider::try_from_local_paths(format, abs_files, cfg).await?
        }
        StorageBackend::S3 => {
            let s3 = throttled_s3.ok_or("missing BenchS3Store for S3 backend")?;
            let entries: Vec<ScandalObjectEntry> = shards
                .into_iter()
                .map(|(p, len)| {
                    let path = rel_object_path(&p, abs_cache_dir)?;
                    Ok(if args.time_registration {
                        ScandalObjectEntry::new(path)
                    } else {
                        ScandalObjectEntry::with_size(path, len)
                    })
                })
                .collect::<BenchResult<_>>()?;
            let cfg = if let Some(limit) = args.scandal_max_gap_bytes {
                let mut policy = cfg.remote_coalesce();
                policy.max_gap_bytes = policy.max_gap_bytes.min(limit);
                policy.unconditional_gap_bytes = policy.unconditional_gap_bytes.min(limit);
                cfg.with_coalesce(policy)
            } else {
                cfg
            };
            ScandalTableProvider::try_from_object_store(
                format,
                Arc::clone(s3) as Arc<dyn ObjectStore>,
                entries,
                cfg,
            )
            .await?
        }
    };

    ctx.register_table(t.name, Arc::new(provider))?;
    Ok(())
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
        StorageBackend::S3 => {
            let obj_path = rel_object_path(&abs_file, abs_cache_dir)?;
            if is_dir {
                Ok(format!("s3://bench/{}/", obj_path.as_ref()))
            } else {
                Ok(format!("s3://bench/{}", obj_path.as_ref()))
            }
        }
    }
}

/// Prints each operator's `output_rows` per partition, to show how evenly work was spread.
fn print_partition_rows(plan: &dyn ExecutionPlan, depth: usize) {
    if let Some(metrics) = plan.metrics() {
        let mut per_part: Vec<usize> = Vec::new();
        for m in metrics.iter() {
            if let (datafusion::physical_plan::metrics::MetricValue::OutputRows(c), Some(p)) =
                (m.value(), m.partition())
            {
                if per_part.len() <= p {
                    per_part.resize(p + 1, 0);
                }
                per_part[p] += c.value();
            }
        }
        if per_part.len() > 1 {
            let total: usize = per_part.iter().sum();
            let max = per_part.iter().copied().max().unwrap_or(0);
            let mean = total as f64 / per_part.len() as f64;
            eprintln!(
                "rows {:indent$}{}: parts={} max/mean={:.2} {:?}",
                "",
                plan.name(),
                per_part.len(),
                if mean > 0.0 { max as f64 / mean } else { 0.0 },
                per_part,
                indent = depth * 2
            );
        }
    }
    for child in plan.children() {
        print_partition_rows(child.as_ref(), depth + 1);
    }
}

// These queries have one source each. Verify the intended operator ran
// even if a fallback would have produced the same values.
fn host_metrics(plan: &dyn ExecutionPlan, query: &str) -> BenchResult<String> {
    // Exact cardinality can let the optimizer eliminate the scan entirely.
    if query == "H-COUNT" {
        return Ok(String::new());
    }
    let mut source = plan;
    while let Some(child) = source.children().into_iter().next() {
        source = child.as_ref();
    }
    let scan = (source as &dyn std::any::Any)
        .downcast_ref::<ScandalExec>()
        .ok_or_else(|| format!("{query} expected ScandalExec, got {}", source.name()))?;
    if query == "H-MIXED" && !scan.is_aggregate() {
        return Err(format!(
            "{query} expected ScanEmit::Aggregate, got {:?}",
            scan.emit()
        )
        .into());
    }
    if query != "H-TOPK" {
        return Ok(String::new());
    }
    let [filter] = scan.dynamic_filters() else {
        return Err("expected a single Top-K dynamic filter".into());
    };
    // The initial TRUE placeholder already has a generation. Only a
    // snapshot referring to the ordering column demonstrates publication.
    let bound = snapshot_physical_expr(Arc::clone(filter))?;
    let published = collect_columns(&bound)
        .iter()
        .any(|col| col.name() == "event_time");
    let rows = scan
        .metrics()
        .and_then(|m| m.output_rows())
        .ok_or("missing scan rows")?;
    let zones = extract_scandal_plan_metrics(scan)
        .scan
        .ok_or("missing zone metrics")?
        .dynamic_zones_pruned;
    Ok(format!(
        " published={published} scan_rows={rows} dynamic_zones={zones}"
    ))
}

impl EngineContext {
    async fn measure_first_batch(
        &self,
        query: &SqlQuerySpec,
        backend: StorageBackend,
        args: &CliArgs,
        tables: &[TableFiles],
        baseline: &mut Option<RecordBatch>,
    ) -> BenchResult {
        let engine = self.variant.label();
        let disk = disk::DiskTracker::new(args, self.variant, tables)?;
        for iteration in 0..=args.iters {
            if let Some(runtime) = &self.cache_runtime {
                runtime.pump().wait_for_idle().await;
                runtime.clear_caches();
            }
            if let Some(s3) = &self.throttled_s3 {
                s3.reset_steady_state(args.cached_head);
            }

            let before = disk.before_query()?;
            let start = Instant::now();
            let df = self.ctx.sql(query.sql).await?;
            let plan = df.create_physical_plan().await?;
            let plan_ms = start.elapsed().as_secs_f64() * 1_000.0;
            let mut stream = execute_stream(Arc::clone(&plan), self.ctx.task_ctx())?;
            let mut first = None;
            let mut batches = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                if first.is_none() && batch.num_rows() > 0 {
                    first = Some(start.elapsed());
                }
                batches.push(batch);
            }
            let final_ms = start.elapsed().as_secs_f64() * 1_000.0;
            let disk_metrics = disk.after_query(before)?;

            let io = self.throttled_s3.as_ref().map(|s3| s3.metrics());
            if iteration == args.iters && std::env::var_os("SCANDAL_BENCH_PHASES").is_some() {
                eprintln!(
                    "{} {engine}\n{}",
                    query.id,
                    datafusion::physical_plan::displayable(plan.as_ref()).indent(false)
                );
                print_partition_rows(plan.as_ref(), 0);
            }
            // Compare the measured output itself, outside the timed region.
            let merged = if batches.is_empty() {
                RecordBatch::new_empty(stream.schema())
            } else {
                merge_non_empty_batches(&batches)?
            };
            let rows = merged.num_rows();
            if rows == 0 && !(args.sf < 0.5 && query.id == "Q18") {
                return Err(format!("[{}] {engine} returned 0 rows", query.id).into());
            }
            if let Some(expected) = baseline.as_ref() {
                verify_batches_parity(query.id, engine, expected, &merged)?;
            } else {
                *baseline = Some(merged);
            }
            let first_ms = first.map_or_else(
                || "NA".to_owned(),
                |time| format!("{:.3}", time.as_secs_f64() * 1_000.0),
            );
            let state = if iteration == 0 {
                "fresh-session"
            } else {
                "warm"
            };
            let mut physical = io.map_or_else(String::new, |m| {
                format!(
                    " gets={} heads={} bytes={} peak={} cached_head={}",
                    m.gets, m.heads, m.bytes, m.max_in_flight, args.cached_head
                )
            });
            if let Some(bytes) = io.and_then(|m| m.unique_bytes) {
                physical.push_str(&format!(" unique_bytes={bytes}"));
            }
            let metrics =
                if args.only_suite.as_deref() == Some("hosts") && self.variant.uses_opt_rules() {
                    host_metrics(plan.as_ref(), query.id)?
                } else {
                    String::new()
                };
            let mut metrics = metrics;
            if let Some(capacity) = args.cache_bytes {
                metrics.push_str(&format!(
                    " scandal_cache_bytes={capacity} scandal_block_bytes={}",
                    args.block_bytes
                ));
                if let Some(runtime) = &self.cache_runtime {
                    metrics.push_str(&format!(
                        " cache_resident_bytes={}",
                        runtime.block_cache_resident_bytes()
                    ));
                }
            }
            println!(
                "latency store={} query={} engine={engine} state={state} iter={iteration} \
                 plan_ms={plan_ms:.3} first_ms={first_ms} final_ms={final_ms:.3} rows={rows}{physical}{disk_metrics}{metrics}",
                backend.label(args),
                query.id,
            );
        }
        Ok(())
    }
}

async fn execute_query_bench(
    eng: &EngineContext,
    sql: &str,
    iters: usize,
) -> BenchResult<(Vec<RecordBatch>, QueryRunStats)> {
    // Untimed warmup run: validates SQL execution, caches catalog/footer metadata identically,
    // and returns batches for exact ground-truth parity verification.
    if let Some(ref s3) = eng.throttled_s3 {
        s3.disable_throttling_for_warmup();
    }
    let warmup_df = eng.ctx.sql(sql).await?;
    let warmup_batches = warmup_df.collect().await?;
    let out_rows: usize = warmup_batches.iter().map(RecordBatch::num_rows).sum();

    let phases = std::env::var_os("SCANDAL_BENCH_PHASES").is_some();
    let mut samples_ms = Vec::with_capacity(iters);
    let mut last_s3 = ThrottledMetrics::default();
    let mut last_scandal = ScandalPlanMetrics::default();

    for _ in 0..iters {
        if let Some(s3) = &eng.throttled_s3 {
            s3.reset_steady_state(false);
        }
        let t0 = Instant::now();
        let df = eng.ctx.sql(sql).await?;
        let plan = df.create_physical_plan().await?;
        let plan_ms = t0.elapsed().as_secs_f64() * 1_000.0;
        let task_ctx = eng.ctx.task_ctx();
        let batches = collect(Arc::clone(&plan), task_ctx).await?;
        let wall_ms = t0.elapsed().as_secs_f64() * 1_000.0;
        if phases {
            eprintln!(
                "phase {} plan_ms={plan_ms:.2} exec_ms={:.2}",
                eng.variant.label(),
                wall_ms - plan_ms
            );
            if samples_ms.len() + 1 == iters {
                print_partition_rows(plan.as_ref(), 0);
                eprintln!(
                    "{}",
                    datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(
                        plan.as_ref()
                    )
                    .indent(true)
                );
            }
        }

        let run_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if run_rows != out_rows {
            return Err(format!(
                "{} non-deterministic row count across iterations: {} vs {}",
                eng.variant.label(),
                run_rows,
                out_rows
            )
            .into());
        }

        if let Some(ref s3) = eng.throttled_s3 {
            last_s3 = s3.metrics();
        }
        last_scandal = extract_scandal_plan_metrics(plan.as_ref());
        samples_ms.push(wall_ms);
    }

    samples_ms.sort_by(f64::total_cmp);
    let median_ms = samples_ms[samples_ms.len() / 2];
    let min_ms = samples_ms[0];

    Ok((
        warmup_batches,
        QueryRunStats {
            median_ms,
            min_ms,
            out_rows,
            s3_metrics: last_s3,
            scandal_metrics: last_scandal,
        },
    ))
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
            "[{qid}] {engine_label} row count mismatch vs reference: expected {}, got {}",
            expected.num_rows(),
            actual.num_rows()
        )
        .into());
    }
    if expected.num_columns() != actual.num_columns() {
        return Err(format!(
            "[{qid}] {engine_label} column count mismatch vs reference: expected {}, got {}",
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

            if let (Some(exact), Some(observed)) = (
                decimal(exp_col.as_ref(), row),
                decimal(act_col.as_ref(), row),
            ) {
                if exact != observed {
                    return Err(format!("[{qid}] {engine_label} decimal mismatch at {col_name} row {row}: {exact:?} vs {observed:?}").into());
                }
            } else if let (Some(ei), Some(ai)) = (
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
                if ef != af
                    && !(ef.is_nan() && af.is_nan())
                    && (!ef.is_finite()
                        || !af.is_finite()
                        || (diff > 1e-4 && (diff / scale) > 1e-6))
                {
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
                        "[{qid}] {engine_label} string mismatch at col '{col_name}' row {row}: expected '{es}', got '{as_str}'\n  expected_rows: {}\n  actual_rows:   {}",
                        format_batch_preview(expected, 8),
                        format_batch_preview(actual, 8),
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

fn format_batch_preview(batch: &RecordBatch, max_rows: usize) -> String {
    let take = batch.num_rows().min(max_rows);
    let mut rows = Vec::with_capacity(take);
    for r in 0..take {
        let mut cells = Vec::with_capacity(batch.num_columns());
        for c in 0..batch.num_columns() {
            let col = batch.column(c);
            if col.is_null(r) {
                cells.push("NULL".to_owned());
            } else if let Some(v) = as_i128(col.as_ref(), r) {
                cells.push(v.to_string());
            } else if let Some(v) = as_f64(col.as_ref(), r) {
                cells.push(format!("{v:.4}"));
            } else if let Some(v) = as_utf8(col.as_ref(), r) {
                cells.push(v.to_owned());
            } else {
                cells.push("?".to_owned());
            }
        }
        rows.push(format!("({})", cells.join(", ")));
    }
    rows.join("; ")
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
        DataType::Date32 => col
            .as_any()
            .downcast_ref::<Date32Array>()
            .map(|a| i128::from(a.value(row))),
        DataType::Date64 => col
            .as_any()
            .downcast_ref::<Date64Array>()
            .map(|a| i128::from(a.value(row))),
        _ => None,
    }
}

/// Compare coefficients at the declared scale without rounding through f64.
fn decimal(col: &dyn Array, row: usize) -> Option<(i128, i8)> {
    match col.data_type() {
        DataType::Decimal64(_, scale) => Some((
            i128::from(col.as_any().downcast_ref::<Decimal64Array>()?.value(row)),
            *scale,
        )),
        DataType::Decimal128(_, scale) => Some((
            col.as_any().downcast_ref::<Decimal128Array>()?.value(row),
            *scale,
        )),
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
