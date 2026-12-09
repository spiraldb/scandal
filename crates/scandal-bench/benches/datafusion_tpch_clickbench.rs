//! Wave 6 Track C — Real DataFusion 56 SQL TPC-H (`SF=0.1` / `SF=1.0`) & ClickBench (`hits`)
//! 4-Way Head-to-Head Benchmark & Host CPU-Contention (`SharedRuntime` vs `DedicatedThread`) Study.
//!
//! Compares on identical Parquet (Zstd-3 + PageIndex) and Vortex (`8,192`-row blocks) files:
//! 1. `df-parquet`: DataFusion 56 native `ParquetExec` (`enable_page_index`, `pruning`,
//!    `pushdown_filters`, `reorder_filters`, `schema_force_view_types`).
//! 2. `vortex-datafusion`: Upstream `vortex-datafusion` (`abf3b3aaf`, `predicate_pushdown = true`).
//! 3. `scandal-df-parquet`: `crates/scandal-datafusion` over Parquet (`SharedRuntime` & `DedicatedThread`).
//! 4. `scandal-df-vortex`: `crates/scandal-datafusion` over Vortex (`SharedRuntime` & `DedicatedThread`).
//!
//! CLI flags:
//! - `--sf <0.1|1.0>` (default `1.0`)
//! - `--cb-rows <N>` (default `1000000` when `sf >= 0.5`, else `100000`; supports `10000000` `10M`-row scale)
//! - `--iters <N>` (default `3`)
//! - `--partitions <P>` (default `16`)
//! - `--only <tpch|clickbench|Q1,Q2,...>`
//! - `--query <Q1..Q22,CB-Q0,CB-Q1,CB-Q20,CB-Q23,CB-Q29>`
//! - `--store <nvme|s3|all>` (default `all`)
//! - `--baseline-only` (runs `df-parquet` + `vortex-datafusion` only)
//! - `--engine <label,...>` (keeps only these engine labels, e.g. `scandal-df-vx(shared)`; for profiling)

#[path = "../src/tpch_gen.rs"]
mod tpch_gen;

use std::fmt;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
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
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::stream::{BoxStream, FuturesUnordered, StreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parking_lot::RwLock;
use scandal::host::IoPumpMode;
use scandal_bench::{ThrottledMetrics, ThrottledObjectStore};
use scandal_datafusion::{
    ScandalExec, ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
};
use tpch_gen::{SqlBenchDatasets, SqlDatasetGen, TableFiles};
use vortex::VortexSessionDefault;
use vortex_datafusion::{VortexFormat, VortexFormatFactory};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;
/// 1 physical BDP at `50 ms × 100 MiB/s = 5 MiB`.
const S3_BDP_BYTES: u64 = 5 * 1024 * 1024;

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
    baseline_only: bool,
    vx_only: bool,
    engine_filter: Option<Vec<String>>,
    df_pushdown_filters: bool,
    parquet_rg_rows: usize,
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
        let mut baseline_only = false;
        let mut vx_only = false;
        let mut engine_filter: Option<Vec<String>> = None;
        let mut df_pushdown_filters = false;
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
                    if val.eq_ignore_ascii_case("tpch") || val.eq_ignore_ascii_case("clickbench") {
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
                        "s3" | "s3_50ms" => StoreFilter::S3,
                        _ => StoreFilter::All,
                    };
                    i += 2;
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
                "--parquet-rg-rows" if i + 1 < raw.len() => {
                    parquet_rg_rows = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                _ => {
                    i += 1;
                }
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
            baseline_only,
            vx_only,
            engine_filter,
            df_pushdown_filters,
            parquet_rg_rows,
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
enum EngineVariant {
    DfParquet,
    VortexDf,
    #[allow(dead_code)]
    ScandalParquet(IoPumpMode),
    #[allow(dead_code)]
    ScandalVortex(IoPumpMode),
}

impl EngineVariant {
    const fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::VortexDf => "vortex-datafusion",
            Self::ScandalParquet(IoPumpMode::SharedRuntime) => "scandal-df-pq(shared)",
            Self::ScandalParquet(IoPumpMode::DedicatedThread) => "scandal-df-pq(dedic)",
            Self::ScandalVortex(IoPumpMode::SharedRuntime) => "scandal-df-vx(shared)",
            Self::ScandalVortex(IoPumpMode::DedicatedThread) => "scandal-df-vx(dedic)",
        }
    }
}

struct SqlQuerySpec {
    id: &'static str,
    heavy_cpu_join_or_agg: bool,
    sql: &'static str,
}

const TPCH_QUERIES: &[SqlQuerySpec] = &[
    SqlQuerySpec {
        id: "Q1",
        heavy_cpu_join_or_agg: false,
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
        id: "Q2",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                s_acctbal,
                s_name,
                n_name,
                p_partkey,
                p_mfgr,
                s_address,
                s_phone,
                s_comment
            FROM part, supplier, partsupp, nation, region
            WHERE p_partkey = ps_partkey
              AND s_suppkey = ps_suppkey
              AND p_size = 15
              AND p_type LIKE '%BRASS'
              AND s_nationkey = n_nationkey
              AND n_regionkey = r_regionkey
              AND r_name = 'EUROPE'
              AND ps_supplycost = (
                  SELECT MIN(ps_supplycost)
                  FROM partsupp, supplier, nation, region
                  WHERE p_partkey = ps_partkey
                    AND s_suppkey = ps_suppkey
                    AND s_nationkey = n_nationkey
                    AND n_regionkey = r_regionkey
                    AND r_name = 'EUROPE'
              )
            ORDER BY s_acctbal DESC, n_name ASC, s_name ASC, p_partkey ASC
            LIMIT 100
        ",
    },
    SqlQuerySpec {
        id: "Q3",
        heavy_cpu_join_or_agg: true,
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
        id: "Q4",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                o_orderpriority,
                COUNT(*) AS order_count
            FROM orders
            WHERE o_orderdate >= 8582
              AND o_orderdate < 8674
              AND EXISTS (
                  SELECT 1
                  FROM lineitem
                  WHERE l_orderkey = o_orderkey
                    AND l_commitdate < l_receiptdate
              )
            GROUP BY o_orderpriority
            ORDER BY o_orderpriority ASC
        ",
    },
    SqlQuerySpec {
        id: "Q5",
        heavy_cpu_join_or_agg: true,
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
        heavy_cpu_join_or_agg: false,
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
        id: "Q7",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                supp_nation,
                cust_nation,
                l_year,
                SUM(volume) AS revenue
            FROM (
                SELECT
                    n1.n_name AS supp_nation,
                    n2.n_name AS cust_nation,
                    CASE WHEN l_shipdate < 9496 THEN 1995 ELSE 1996 END AS l_year,
                    l_extendedprice * (1.0 - l_discount) AS volume
                FROM supplier, lineitem, orders, customer, nation n1, nation n2
                WHERE s_suppkey = l_suppkey
                  AND o_orderkey = l_orderkey
                  AND c_custkey = o_custkey
                  AND s_nationkey = n1.n_nationkey
                  AND c_nationkey = n2.n_nationkey
                  AND (
                      (n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
                      OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')
                  )
                  AND l_shipdate >= 9131
                  AND l_shipdate <= 9861
            ) AS shipping
            GROUP BY supp_nation, cust_nation, l_year
            ORDER BY supp_nation ASC, cust_nation ASC, l_year ASC
        ",
    },
    SqlQuerySpec {
        id: "Q8",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                o_year,
                SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0.0 END) / SUM(volume) AS mkt_share
            FROM (
                SELECT
                    o_year,
                    l_extendedprice * (1.0 - l_discount) AS volume,
                    n2.n_name AS nation
                FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, region
                WHERE p_partkey = l_partkey
                  AND s_suppkey = l_suppkey
                  AND l_orderkey = o_orderkey
                  AND o_custkey = c_custkey
                  AND c_nationkey = n1.n_nationkey
                  AND n1.n_regionkey = r_regionkey
                  AND r_name = 'AMERICA'
                  AND s_nationkey = n2.n_nationkey
                  AND o_orderdate >= 9131
                  AND o_orderdate <= 9861
                  AND p_type = 'ECONOMY ANODIZED STEEL'
            ) AS all_nations
            GROUP BY o_year
            ORDER BY o_year ASC
        ",
    },
    SqlQuerySpec {
        id: "Q9",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                n_name AS nation,
                o_year,
                SUM(l_extendedprice * (1.0 - l_discount) - ps_supplycost * l_quantity) AS sum_profit
            FROM part, supplier, lineitem, partsupp, orders, nation
            WHERE s_suppkey = l_suppkey
              AND ps_suppkey = l_suppkey
              AND ps_partkey = l_partkey
              AND p_partkey = l_partkey
              AND o_orderkey = l_orderkey
              AND s_nationkey = n_nationkey
              AND p_name LIKE '%green%'
            GROUP BY n_name, o_year
            ORDER BY nation ASC, o_year DESC
        ",
    },
    SqlQuerySpec {
        id: "Q10",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                c_custkey,
                c_name,
                SUM(l_extendedprice * (1.0 - l_discount)) AS revenue,
                c_acctbal,
                n_name,
                c_address,
                c_phone,
                c_comment
            FROM customer, orders, lineitem, nation
            WHERE c_custkey = o_custkey
              AND l_orderkey = o_orderkey
              AND o_orderdate >= 8674
              AND o_orderdate < 8766
              AND l_returnflag = 'R'
              AND c_nationkey = n_nationkey
            GROUP BY
                c_custkey,
                c_name,
                c_acctbal,
                c_phone,
                n_name,
                c_address,
                c_comment
            ORDER BY revenue DESC, c_custkey ASC
            LIMIT 20
        ",
    },
    SqlQuerySpec {
        id: "Q11",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                ps_partkey,
                SUM(ps_supplycost * ps_availqty) AS value
            FROM partsupp, supplier, nation
            WHERE ps_suppkey = s_suppkey
              AND s_nationkey = n_nationkey
              AND n_name = 'GERMANY'
            GROUP BY ps_partkey
            HAVING SUM(ps_supplycost * ps_availqty) > (
                SELECT SUM(ps_supplycost * ps_availqty) * __Q11_FRAC__
                FROM partsupp, supplier, nation
                WHERE ps_suppkey = s_suppkey
                  AND s_nationkey = n_nationkey
                  AND n_name = 'GERMANY'
            )
            ORDER BY value DESC, ps_partkey ASC
        ",
    },
    SqlQuerySpec {
        id: "Q12",
        heavy_cpu_join_or_agg: false,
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
        id: "Q13",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                c_count,
                COUNT(*) AS custdist
            FROM (
                SELECT
                    c_custkey,
                    COUNT(o_orderkey) AS c_count
                FROM customer
                LEFT OUTER JOIN orders
                    ON c_custkey = o_custkey
                   AND o_comment NOT LIKE '%special%requests%'
                GROUP BY c_custkey
            ) AS c_orders
            GROUP BY c_count
            ORDER BY custdist DESC, c_count DESC
        ",
    },
    SqlQuerySpec {
        id: "Q14",
        heavy_cpu_join_or_agg: false,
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
        id: "Q15",
        heavy_cpu_join_or_agg: true,
        sql: "
            WITH revenue0 AS (
                SELECT
                    l_suppkey AS supplier_no,
                    ROUND(SUM(l_extendedprice * (1.0 - l_discount)), 2) AS total_revenue
                FROM lineitem
                WHERE l_shipdate >= 9496
                  AND l_shipdate < 9587
                GROUP BY l_suppkey
            )
            SELECT
                s_suppkey,
                s_name,
                s_address,
                s_phone,
                total_revenue
            FROM supplier, revenue0
            WHERE s_suppkey = supplier_no
              AND total_revenue = (
                  SELECT MAX(total_revenue)
                  FROM revenue0
              )
            ORDER BY s_suppkey ASC
        ",
    },
    SqlQuerySpec {
        id: "Q16",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                p_brand,
                p_type,
                p_size,
                COUNT(DISTINCT ps_suppkey) AS supplier_cnt
            FROM partsupp, part
            WHERE p_partkey = ps_partkey
              AND p_brand <> 'Brand#45'
              AND p_type NOT LIKE 'MEDIUM POLISHED%'
              AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
              AND ps_suppkey NOT IN (
                  SELECT s_suppkey
                  FROM supplier
                  WHERE s_comment LIKE '%Customer%Complaints%'
              )
            GROUP BY p_brand, p_type, p_size
            ORDER BY supplier_cnt DESC, p_brand ASC, p_type ASC, p_size ASC
        ",
    },
    SqlQuerySpec {
        id: "Q17",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                SUM(l_extendedprice) / 7.0 AS avg_yearly
            FROM lineitem, part
            WHERE p_partkey = l_partkey
              AND p_brand = 'Brand#23'
              AND p_container = 'MED BOX'
              AND l_quantity < (
                  SELECT 0.2 * AVG(l_quantity)
                  FROM lineitem
                  WHERE l_partkey = p_partkey
              )
        ",
    },
    SqlQuerySpec {
        id: "Q18",
        heavy_cpu_join_or_agg: true,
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
            GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
            ORDER BY o_totalprice DESC, o_orderdate ASC, o_orderkey ASC
            LIMIT 100
        ",
    },
    SqlQuerySpec {
        id: "Q19",
        heavy_cpu_join_or_agg: false,
        sql: "
            SELECT
                SUM(l_extendedprice * (1.0 - l_discount)) AS revenue
            FROM lineitem, part
            WHERE (
                p_partkey = l_partkey
                AND p_brand = 'Brand#12'
                AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
                AND l_quantity >= 1.0 AND l_quantity <= 11.0
                AND p_size >= 1 AND p_size <= 5
                AND l_shipmode IN ('AIR', 'REG AIR')
                AND l_shipinstruct = 'DELIVER IN PERSON'
            ) OR (
                p_partkey = l_partkey
                AND p_brand = 'Brand#23'
                AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
                AND l_quantity >= 10.0 AND l_quantity <= 20.0
                AND p_size >= 1 AND p_size <= 10
                AND l_shipmode IN ('AIR', 'REG AIR')
                AND l_shipinstruct = 'DELIVER IN PERSON'
            ) OR (
                p_partkey = l_partkey
                AND p_brand = 'Brand#34'
                AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
                AND l_quantity >= 20.0 AND l_quantity <= 30.0
                AND p_size >= 1 AND p_size <= 15
                AND l_shipmode IN ('AIR', 'REG AIR')
                AND l_shipinstruct = 'DELIVER IN PERSON'
            )
        ",
    },
    SqlQuerySpec {
        id: "Q20",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                s_name,
                s_address
            FROM supplier, nation
            WHERE s_suppkey IN (
                SELECT ps_suppkey
                FROM partsupp
                WHERE ps_partkey IN (
                    SELECT p_partkey
                    FROM part
                    WHERE p_name LIKE 'forest%'
                )
                  AND ps_availqty > (
                      SELECT 0.5 * SUM(l_quantity)
                      FROM lineitem
                      WHERE l_partkey = ps_partkey
                        AND l_suppkey = ps_suppkey
                        AND l_shipdate >= 8766
                        AND l_shipdate < 9131
                  )
            )
              AND s_nationkey = n_nationkey
              AND n_name = 'CANADA'
            ORDER BY s_name ASC
        ",
    },
    SqlQuerySpec {
        id: "Q21",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                s_name,
                COUNT(*) AS numwait
            FROM supplier, lineitem l1, orders, nation
            WHERE s_suppkey = l1.l_suppkey
              AND o_orderkey = l1.l_orderkey
              AND o_orderstatus = 'F'
              AND l1.l_receiptdate > l1.l_commitdate
              AND EXISTS (
                  SELECT 1
                  FROM lineitem l2
                  WHERE l2.l_orderkey = l1.l_orderkey
                    AND l2.l_suppkey <> l1.l_suppkey
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM lineitem l3
                  WHERE l3.l_orderkey = l1.l_orderkey
                    AND l3.l_suppkey <> l1.l_suppkey
                    AND l3.l_receiptdate > l3.l_commitdate
              )
              AND s_nationkey = n_nationkey
              AND n_name = 'SAUDI ARABIA'
            GROUP BY s_name
            ORDER BY numwait DESC, s_name ASC
            LIMIT 100
        ",
    },
    SqlQuerySpec {
        id: "Q22",
        heavy_cpu_join_or_agg: true,
        sql: "
            SELECT
                cntrycode,
                COUNT(*) AS numcust,
                SUM(c_acctbal) AS totacctbal
            FROM (
                SELECT
                    SUBSTRING(c_phone, 1, 2) AS cntrycode,
                    c_acctbal
                FROM customer
                WHERE SUBSTRING(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
                  AND c_acctbal > (
                      SELECT AVG(c_acctbal)
                      FROM customer
                      WHERE c_acctbal > 0.00
                        AND SUBSTRING(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM orders
                      WHERE o_custkey = c_custkey
                  )
            ) AS custsale
            GROUP BY cntrycode
            ORDER BY cntrycode ASC
        ",
    },
];

const CLICKBENCH_QUERIES: &[SqlQuerySpec] = &[
    SqlQuerySpec {
        id: "CB-Q0",
        heavy_cpu_join_or_agg: false,
        sql: "SELECT COUNT(*) AS c FROM hits",
    },
    SqlQuerySpec {
        id: "CB-Q1",
        heavy_cpu_join_or_agg: false,
        sql: "SELECT COUNT(*) AS c FROM hits WHERE adv_engine_id <> 0",
    },
    SqlQuerySpec {
        id: "CB-Q20",
        heavy_cpu_join_or_agg: false,
        sql: "SELECT COUNT(*) AS c FROM hits WHERE url LIKE '%google%'",
    },
    SqlQuerySpec {
        id: "CB-Q23",
        heavy_cpu_join_or_agg: true,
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
        id: "CB-Q29",
        heavy_cpu_join_or_agg: true,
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
];

#[derive(Copy, Clone, Debug, Default)]
struct ScandalPlanMetrics {
    present: bool,
    cpu_pct: f64,
    io_wait_pct: f64,
    static_pruned: u64,
    dyn_pruned: u64,
    mean_wake_lag_us: u64,
    max_wake_lag_us: u64,
    pump_gets: u64,
    pump_bytes: u64,
    max_in_flight: usize,
}

#[derive(Clone, Debug)]
struct QueryRunStats {
    median_ms: f64,
    min_ms: f64,
    out_rows: usize,
    s3_metrics: ThrottledMetrics,
    scandal_metrics: ScandalPlanMetrics,
}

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
        let mut res = self.current().get_opts(location, options).await?;
        // Real S3 never returns `GetResultPayload::File(std::fs::File, _)`; materializing file
        // payloads into a stream prevents `vortex-io`'s `ObjectStoreReadAt` from stashing the raw
        // local `File` descriptor in `OnceLock<Arc<File>>` and bypassing `BenchS3Store` throttling!
        if matches!(res.payload, object_store::GetResultPayload::File(..)) {
            let meta = res.meta.clone();
            let range = res.range.clone();
            let attributes = res.attributes.clone();
            let extensions = res.extensions.clone();
            let bytes = res.bytes().await?;
            res = GetResult {
                payload: object_store::GetResultPayload::Stream(
                    futures::stream::once(async move { Ok(bytes) }).boxed(),
                ),
                meta,
                range,
                attributes,
                extensions,
            };
        }
        Ok(res)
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
    variant: EngineVariant,
    ctx: SessionContext,
    throttled_s3: Option<Arc<BenchS3Store>>,
    s3_prime_target: Option<(ObjPath, u64)>,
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
        "=== Wave 6: DataFusion 56 SQL TPC-H (SF={:.1}) & ClickBench ({} rows) Benchmark ===",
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
        .worker_threads(args.partitions.max(16))
        .enable_all()
        .build()?;

    let variants: Vec<EngineVariant> = if args.baseline_only {
        vec![EngineVariant::DfParquet, EngineVariant::VortexDf]
    } else if args.vx_only {
        vec![
            EngineVariant::DfParquet,
            EngineVariant::VortexDf,
            EngineVariant::ScandalVortex(IoPumpMode::SharedRuntime),
            EngineVariant::ScandalVortex(IoPumpMode::DedicatedThread),
        ]
    } else {
        vec![
            EngineVariant::DfParquet,
            EngineVariant::VortexDf,
            EngineVariant::ScandalParquet(IoPumpMode::SharedRuntime),
            EngineVariant::ScandalParquet(IoPumpMode::DedicatedThread),
            EngineVariant::ScandalVortex(IoPumpMode::SharedRuntime),
            EngineVariant::ScandalVortex(IoPumpMode::DedicatedThread),
        ]
    };
    let variants: Vec<EngineVariant> = match &args.engine_filter {
        Some(keep) => variants
            .into_iter()
            .filter(|v| keep.iter().any(|k| k.eq_ignore_ascii_case(v.label())))
            .collect(),
        None => variants,
    };

    let backends: Vec<StorageBackend> = match args.store_mode {
        StoreFilter::Nvme => vec![StorageBackend::Nvme],
        StoreFilter::S3 => vec![StorageBackend::S350ms],
        StoreFilter::All => vec![StorageBackend::Nvme, StorageBackend::S350ms],
    };

    let run_tpch = args.only_suite.as_deref().is_none_or(|s| s == "tpch")
        && TPCH_QUERIES.iter().any(|q| args.matches_query(q.id));
    let run_cb = args.only_suite.as_deref().is_none_or(|s| s == "clickbench")
        && CLICKBENCH_QUERIES.iter().any(|q| args.matches_query(q.id));

    for &backend in &backends {
        if run_tpch {
            rt.block_on(run_suite(
                "TPC-H",
                args.sf,
                &datasets.tpch_tables,
                TPCH_QUERIES,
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
                "ClickBench",
                args.sf,
                cb_slice,
                CLICKBENCH_QUERIES,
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
        backend.label(),
        args.partitions,
        args.iters
    );

    let mut engines = Vec::with_capacity(variants.len());
    for &v in variants {
        engines.push(
            build_engine_context(
                v,
                backend,
                tables,
                abs_cache_dir,
                vx_session,
                args.partitions,
                args.df_pushdown_filters,
            )
            .await?,
        );
    }

    if backend == StorageBackend::Nvme {
        println!(
            "\n{:<7} | {:<22} | {:>9} | {:>9} | {:>6} | {:>5} | {:>5} | {:>11} | {:>12} | {:>6}",
            "query",
            "engine",
            "med_ms",
            "min_ms",
            "rows",
            "cpu%",
            "io_w%",
            "stat/dyn_pr",
            "wake_us(m/x)",
            "max_if"
        );
        println!("{}", "-".repeat(112));
    } else {
        println!(
            "\n{:<7} | {:<22} | {:>9} | {:>7} | {:>8} | {:>6} | {:>5} | {:>5} | {:>11} | {:>12}",
            "query",
            "engine",
            "med_ms",
            "s3_gets",
            "s3_mib",
            "max_if",
            "cpu%",
            "io_w%",
            "stat/dyn_pr",
            "wake_us(m/x)"
        );
        println!("{}", "-".repeat(116));
    }

    let mut contention_rows: Vec<ContentionRow> = Vec::new();

    for q in queries {
        if !args.matches_query(q.id) {
            continue;
        }

        let mut baseline_batch: Option<RecordBatch> = None;
        let mut per_variant_stats: Vec<(EngineVariant, QueryRunStats)> =
            Vec::with_capacity(engines.len());

        let q11_frac = 0.0001 / sf.max(0.01);
        let resolved_sql = q.sql.replace("__Q11_FRAC__", &format!("{q11_frac:.8}"));

        for eng in &engines {
            let (warmup_batches, stats) =
                execute_query_bench(eng, &resolved_sql, args.iters).await?;
            let merged = merge_non_empty_batches(&warmup_batches)?;
            if merged.num_rows() == 0 {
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
            per_variant_stats.push((eng.variant, stats));
        }

        if q.heavy_cpu_join_or_agg {
            record_contention_pair(
                q.id,
                "scandal-df-pq",
                EngineVariant::ScandalParquet(IoPumpMode::SharedRuntime),
                EngineVariant::ScandalParquet(IoPumpMode::DedicatedThread),
                &per_variant_stats,
                &mut contention_rows,
            );
            record_contention_pair(
                q.id,
                "scandal-df-vx",
                EngineVariant::ScandalVortex(IoPumpMode::SharedRuntime),
                EngineVariant::ScandalVortex(IoPumpMode::DedicatedThread),
                &per_variant_stats,
                &mut contention_rows,
            );
        }
    }

    if !contention_rows.is_empty() {
        println!(
            "\n--- {suite_name} ({}) Host CPU-Contention Summary: SharedRuntime vs DedicatedThread ---",
            backend.label()
        );
        println!(
            "{:<7} | {:<15} | {:>11} | {:>15} | {:>11} | {:>15} | {:>10}",
            "query",
            "format_engine",
            "shared_ms",
            "sh_wake_us(m/x)",
            "dedic_ms",
            "de_wake_us(m/x)",
            "speedup"
        );
        println!("{}", "-".repeat(98));
        for r in contention_rows {
            let speedup = if r.dedic_ms > 0.0 {
                r.shared_ms / r.dedic_ms
            } else {
                1.0
            };
            println!(
                "{:<7} | {:<15} | {:>11.2} | {:>15} | {:>11.2} | {:>15} | {:>9.2}x",
                r.qid,
                r.family,
                r.shared_ms,
                format!("{}/{}", r.sh_mean_us, r.sh_max_us),
                r.dedic_ms,
                format!("{}/{}", r.de_mean_us, r.de_max_us),
                speedup
            );
        }
    }

    Ok(())
}

struct ContentionRow {
    qid: &'static str,
    family: &'static str,
    shared_ms: f64,
    sh_mean_us: u64,
    sh_max_us: u64,
    dedic_ms: f64,
    de_mean_us: u64,
    de_max_us: u64,
}

fn record_contention_pair(
    qid: &'static str,
    family: &'static str,
    shared_v: EngineVariant,
    dedic_v: EngineVariant,
    stats: &[(EngineVariant, QueryRunStats)],
    out: &mut Vec<ContentionRow>,
) {
    let sh = stats.iter().find(|(v, _)| *v == shared_v);
    let de = stats.iter().find(|(v, _)| *v == dedic_v);
    if let (Some((_, s)), Some((_, d))) = (sh, de) {
        out.push(ContentionRow {
            qid,
            family,
            shared_ms: s.median_ms,
            sh_mean_us: s.scandal_metrics.mean_wake_lag_us,
            sh_max_us: s.scandal_metrics.max_wake_lag_us,
            dedic_ms: d.median_ms,
            de_mean_us: d.scandal_metrics.mean_wake_lag_us,
            de_max_us: d.scandal_metrics.max_wake_lag_us,
        });
    }
}

fn print_query_row(
    qid: &str,
    variant: EngineVariant,
    backend: StorageBackend,
    stats: &QueryRunStats,
) {
    let m = &stats.scandal_metrics;
    let (cpu_s, iow_s, pr_s, wake_s, max_if_s) = if m.present {
        (
            format!("{:>4.0}%", m.cpu_pct),
            format!("{:>4.0}%", m.io_wait_pct),
            format!("{}/{}", m.static_pruned, m.dyn_pruned),
            format!("{}/{}", m.mean_wake_lag_us, m.max_wake_lag_us),
            format!("{}", m.max_in_flight),
        )
    } else {
        (
            "-".to_owned(),
            "-".to_owned(),
            "-".to_owned(),
            "-".to_owned(),
            "-".to_owned(),
        )
    };

    if backend == StorageBackend::Nvme {
        let if_or_gets = if m.present {
            format!("{}/{}", m.pump_gets, m.max_in_flight)
        } else {
            max_if_s
        };
        println!(
            "{:<7} | {:<22} | {:>9.2} | {:>9.2} | {:>6} | {:>5} | {:>5} | {:>11} | {:>12} | {:>6}",
            qid,
            variant.label(),
            stats.median_ms,
            stats.min_ms,
            stats.out_rows,
            cpu_s,
            iow_s,
            pr_s,
            wake_s,
            if_or_gets,
        );
    } else {
        let eff_gets = if stats.s3_metrics.gets > 0 {
            stats.s3_metrics.gets
        } else {
            m.pump_gets
        };
        let eff_bytes = if stats.s3_metrics.bytes > 0 {
            stats.s3_metrics.bytes
        } else {
            m.pump_bytes
        };
        let s3_mib = (eff_bytes as f64) / (1024.0 * 1024.0);
        println!(
            "{:<7} | {:<22} | {:>9.2} | {:>7} | {:>8.2} | {:>6} | {:>5} | {:>5} | {:>11} | {:>12}",
            qid,
            variant.label(),
            stats.median_ms,
            eff_gets,
            s3_mib,
            stats.s3_metrics.max_in_flight,
            cpu_s,
            iow_s,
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
    partitions: usize,
    df_pushdown_filters: bool,
) -> BenchResult<EngineContext> {
    let mut cfg = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_collect_statistics(true);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = df_pushdown_filters;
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
    if let Some(file_formats) = state_builder.file_formats() {
        file_formats.push(Arc::clone(&factory) as _);
    }

    let ctx = SessionContext::new_with_state(state_builder.build());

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

    let mut s3_prime_target: Option<(ObjPath, u64)> = None;

    for t in tables {
        let (sample_path, sample_ext) = match variant {
            EngineVariant::DfParquet | EngineVariant::ScandalParquet(_) => {
                (&t.parquet_path, "parquet")
            }
            EngineVariant::VortexDf | EngineVariant::ScandalVortex(_) => (&t.vortex_path, "vortex"),
        };
        if backend == StorageBackend::S350ms {
            for (fpath, flen) in collect_data_files(sample_path, sample_ext)? {
                if s3_prime_target.as_ref().is_none_or(|(_, cur)| flen > *cur) {
                    let obj_p = rel_object_path(&fpath, abs_cache_dir)?;
                    s3_prime_target = Some((obj_p, flen));
                }
            }
        }

        match variant {
            EngineVariant::DfParquet => {
                let url_str = table_url_string(&t.parquet_path, abs_cache_dir, backend)?;
                let table_url = ListingTableUrl::parse(&url_str)?;
                let format = Arc::new(
                    ParquetFormat::default()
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
                let format = Arc::new(VortexFormat::new(vx_session.clone()));
                let opts = ListingOptions::new(format);
                let lcfg = ListingTableConfig::new(table_url)
                    .with_listing_options(opts)
                    .infer_schema(&ctx.state())
                    .await?;
                let provider = Arc::new(ListingTable::try_new(lcfg)?);
                ctx.register_table(t.name, provider)?;
            }
            EngineVariant::ScandalParquet(mode) | EngineVariant::ScandalVortex(mode) => {
                register_scandal_table(
                    &ctx,
                    variant,
                    mode,
                    backend,
                    t,
                    abs_cache_dir,
                    throttled_s3.as_ref(),
                    vx_session,
                )
                .await?;
            }
        }
    }

    Ok(EngineContext {
        variant,
        ctx,
        throttled_s3,
        s3_prime_target,
    })
}

#[allow(clippy::too_many_arguments)]
async fn register_scandal_table(
    ctx: &SessionContext,
    variant: EngineVariant,
    mode: IoPumpMode,
    backend: StorageBackend,
    t: &TableFiles,
    abs_cache_dir: &Path,
    throttled_s3: Option<&Arc<BenchS3Store>>,
    _vx_session: &VortexSession,
) -> BenchResult {
    let (format, ext, file_path) = match variant {
        EngineVariant::ScandalParquet(_) => (ScandalFormat::Parquet, "parquet", &t.parquet_path),
        EngineVariant::ScandalVortex(_) => (ScandalFormat::Vortex, "vortex", &t.vortex_path),
        EngineVariant::DfParquet | EngineVariant::VortexDf => {
            return Err("unexpected non-scandal variant in register_scandal_table".into());
        }
    };
    let cfg = ScandalTableConfig::new().with_io_pump_mode(mode);
    let shards = collect_data_files(file_path, ext)?;

    let provider = match backend {
        StorageBackend::Nvme => {
            let abs_files: Vec<std::path::PathBuf> = shards
                .into_iter()
                .map(|(p, _)| std::fs::canonicalize(p))
                .collect::<Result<_, _>>()?;
            ScandalTableProvider::try_from_local_paths(format, abs_files, cfg).await?
        }
        StorageBackend::S350ms => {
            let s3 = throttled_s3.ok_or("missing BenchS3Store for S350ms backend")?;
            let entries: Vec<ScandalObjectEntry> = shards
                .into_iter()
                .map(|(p, len)| {
                    Ok(ScandalObjectEntry::with_size(
                        rel_object_path(&p, abs_cache_dir)?,
                        len,
                    ))
                })
                .collect::<BenchResult<_>>()?;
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

    let mut samples_ms = Vec::with_capacity(iters);
    let mut last_s3 = ThrottledMetrics::default();
    let mut last_scandal = ScandalPlanMetrics::default();

    for _ in 0..iters {
        if let (Some(s3), Some((prime_path, prime_len))) =
            (eng.throttled_s3.as_ref(), eng.s3_prime_target.as_ref())
        {
            s3.reset_steady_state(prime_path, *prime_len).await?;
        }
        let t0 = Instant::now();
        let df = eng.ctx.sql(sql).await?;
        let plan = df.create_physical_plan().await?;
        let task_ctx = eng.ctx.task_ctx();
        let batches = collect(Arc::clone(&plan), task_ctx).await?;
        let wall_ms = t0.elapsed().as_secs_f64() * 1_000.0;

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

fn extract_scandal_plan_metrics(plan: &dyn ExecutionPlan) -> ScandalPlanMetrics {
    let mut static_pruned = 0u64;
    let mut dyn_pruned = 0u64;
    let mut max_wake_us = 0u64;
    let mut sum_wake_us = 0u64;
    let mut wake_nodes = 0u64;
    let mut pump_gets = 0u64;
    let mut pump_bytes = 0u64;
    let mut max_if = 0usize;
    let mut found = false;

    visit_plan_metrics(
        plan,
        &mut found,
        &mut static_pruned,
        &mut dyn_pruned,
        &mut sum_wake_us,
        &mut max_wake_us,
        &mut wake_nodes,
        &mut pump_gets,
        &mut pump_bytes,
        &mut max_if,
    );

    if !found {
        return ScandalPlanMetrics::default();
    }

    ScandalPlanMetrics {
        present: true,
        cpu_pct: 0.0,
        io_wait_pct: 0.0,
        static_pruned,
        dyn_pruned,
        mean_wake_lag_us: sum_wake_us.checked_div(wake_nodes).unwrap_or(0),
        max_wake_lag_us: max_wake_us,
        pump_gets,
        pump_bytes,
        max_in_flight: max_if,
    }
}

#[allow(clippy::too_many_arguments)]
fn visit_plan_metrics(
    plan: &dyn ExecutionPlan,
    found: &mut bool,
    static_pruned: &mut u64,
    dyn_pruned: &mut u64,
    sum_wake_us: &mut u64,
    max_wake_us: &mut u64,
    wake_nodes: &mut u64,
    pump_gets: &mut u64,
    pump_bytes: &mut u64,
    max_if: &mut usize,
) {
    if let Some(sc_exec) = (plan as &dyn std::any::Any).downcast_ref::<ScandalExec>() {
        *found = true;
        let tel = sc_exec.telemetry();
        *static_pruned += tel.scan.zones_pruned_static;
        *dyn_pruned += tel.scan.zones_pruned_dynamic;
        let mean_us = tel.pump.mean_wake_lag_us();
        let peak_us = tel.pump.max_wake_lag_us();
        if tel.pump.pump_wakes > 0 {
            *sum_wake_us += mean_us;
            *wake_nodes += 1;
        }
        *max_wake_us = (*max_wake_us).max(peak_us);
        *pump_gets += tel.pump.physical_gets;
        *pump_bytes += tel.pump.bytes_read;
        *max_if = (*max_if).max(tel.pump.max_in_flight_reads);
    } else if plan.name().contains("Scandal")
        && let Some(metrics) = plan.metrics()
    {
        *found = true;
        for entry in metrics.iter() {
            let name = entry.value().name();
            let val = entry.value().as_usize() as u64;
            match name {
                "zones_pruned_static" => *static_pruned += val,
                "zones_pruned_dynamic" => *dyn_pruned += val,
                "io_pump_wake_lag_us" | "io_pump_mean_wake_lag_us" => {
                    *sum_wake_us += val;
                    *wake_nodes += 1;
                    *max_wake_us = (*max_wake_us).max(val);
                }
                "io_pump_max_wake_lag_us" => {
                    *max_wake_us = (*max_wake_us).max(val);
                }
                "physical_gets" => *pump_gets += val,
                "bytes_read" => *pump_bytes += val,
                "max_in_flight" => *max_if = (*max_if).max(entry.value().as_usize()),
                _ => {}
            }
        }
    }

    for child in plan.children() {
        visit_plan_metrics(
            child.as_ref(),
            found,
            static_pruned,
            dyn_pruned,
            sum_wake_us,
            max_wake_us,
            wake_nodes,
            pump_gets,
            pump_bytes,
            max_if,
        );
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
