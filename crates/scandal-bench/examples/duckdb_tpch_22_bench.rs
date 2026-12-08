//! Wave 20B — Full 22/22 TPC-H (`SF=1.0`, `8.66M` rows across all 8 tables) DataFusion 56 SQL
//! Benchmark & Exact Parity Suite Directly Over Pure-Rust `.duckdb` (`tpch_sf1.duckdb`).
//!
//! Compares on identical `SF=1.0` TPC-H data across **Local NVMe (`pread`)** and **Cloud S3 (`s3_50ms`)**:
//! 1. `df-parquet`: DataFusion 56 native `ParquetExec` (page index + pruning + filter pushdown).
//! 2. `scandal-df-pq`: `scandal-datafusion` over Parquet.
//! 3. `scandal-df-vx`: `scandal-datafusion` over Vortex.
//! 4. `df-scandal-duckdb`: `scandal-datafusion` (`--features duckdb`, zero C/C++ `libduckdb` linked!)
//!    over `tpch_sf1.duckdb` via `ScandalTableProvider::try_from_duckdb_path` (NVMe) and
//!    `ScandalTableProvider::try_from_duckdb_object_store` (`s3_50ms`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::cast_possible_truncation
)]

#[allow(dead_code)]
#[path = "../src/tpch_gen.rs"]
mod tpch_gen;

use std::fmt;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::Command;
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
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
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
use tpch_gen::{SqlDatasetGen, TableFiles};
use vortex::VortexSessionDefault;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const S3_TTFB: Duration = Duration::from_millis(50);
const S3_BW_BYTES_PER_SEC: u64 = 100 * 1024 * 1024;
const S3_BDP_BYTES: u64 = 5 * 1024 * 1024;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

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
enum EngineKind {
    DfParquet,
    ScandalParquet,
    ScandalVortex,
    ScandalDuckDb,
}

impl EngineKind {
    const fn label(self) -> &'static str {
        match self {
            Self::DfParquet => "df-parquet",
            Self::ScandalParquet => "scandal-df-pq",
            Self::ScandalVortex => "scandal-df-vx",
            Self::ScandalDuckDb => "df-scandal-duckdb",
        }
    }
}

#[derive(Clone, Debug)]
struct CliArgs {
    nvme_iters: usize,
    s3_iters: usize,
    partitions: usize,
    store_filter: Option<StorageBackend>,
    query_filter: Option<Vec<String>>,
    duckdb_only: bool,
}

impl CliArgs {
    fn parse() -> BenchResult<Self> {
        let raw: Vec<String> = std::env::args().skip(1).collect();
        let mut nvme_iters = 3_usize;
        let mut s3_iters = 1_usize;
        let mut partitions = 16_usize;
        let mut store_filter = None;
        let mut query_filter: Option<Vec<String>> = None;
        let mut duckdb_only = false;

        let mut i = 0;
        while i < raw.len() {
            match raw[i].as_str() {
                "--iters" if i + 1 < raw.len() => {
                    let n = raw[i + 1].parse::<usize>()?.max(1);
                    nvme_iters = n;
                    s3_iters = n;
                    i += 2;
                }
                "--nvme-iters" if i + 1 < raw.len() => {
                    nvme_iters = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                "--s3-iters" if i + 1 < raw.len() => {
                    s3_iters = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                "--partitions" if i + 1 < raw.len() => {
                    partitions = raw[i + 1].parse::<usize>()?.max(1);
                    i += 2;
                }
                "--store" if i + 1 < raw.len() => {
                    store_filter = match raw[i + 1].as_str() {
                        "nvme" => Some(StorageBackend::Nvme),
                        "s3" | "s3_50ms" => Some(StorageBackend::S350ms),
                        _ => None,
                    };
                    i += 2;
                }
                "--query" | "--only" if i + 1 < raw.len() => {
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
                "--duckdb-only" => {
                    duckdb_only = true;
                    i += 1;
                }
                _ => i += 1,
            }
        }

        Ok(Self {
            nvme_iters,
            s3_iters,
            partitions,
            store_filter,
            query_filter,
            duckdb_only,
        })
    }

    fn matches_query(&self, qid: &str) -> bool {
        match &self.query_filter {
            None => true,
            Some(list) => list.iter().any(|q| q.eq_ignore_ascii_case(qid)),
        }
    }
}

struct SqlQuerySpec {
    id: &'static str,
    sql: &'static str,
}

const TPCH_QUERIES: &[SqlQuerySpec] = &[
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
        id: "Q2",
        sql: "
            SELECT
                s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment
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
        id: "Q7",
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
        sql: "
            SELECT
                c_custkey, c_name,
                SUM(l_extendedprice * (1.0 - l_discount)) AS revenue,
                c_acctbal, n_name, c_address, c_phone, c_comment
            FROM customer, orders, lineitem, nation
            WHERE c_custkey = o_custkey
              AND l_orderkey = o_orderkey
              AND o_orderdate >= 8674
              AND o_orderdate < 8766
              AND l_returnflag = 'R'
              AND c_nationkey = n_nationkey
            GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
            ORDER BY revenue DESC, c_custkey ASC
            LIMIT 20
        ",
    },
    SqlQuerySpec {
        id: "Q11",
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
                SELECT SUM(ps_supplycost * ps_availqty) * 0.00010000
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
                s_suppkey, s_name, s_address, s_phone, total_revenue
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
        sql: "
            SELECT
                p_brand, p_type, p_size,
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
        sql: "
            SELECT
                c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice,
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
        sql: "
            SELECT
                s_name, s_address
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
    kind: EngineKind,
    ctx: SessionContext,
    throttled_s3: Option<Arc<BenchS3Store>>,
    s3_prime_target: Option<(ObjPath, u64)>,
}

#[derive(Copy, Clone, Debug, Default)]
struct QueryStats {
    median_ms: f64,
    gets: u64,
    bytes: u64,
    static_pruned: u64,
    dyn_pruned: u64,
}

fn ensure_duckdb_8table_file(abs_cache_dir: &Path, tables: &[TableFiles]) -> BenchResult<PathBuf> {
    let db_path = abs_cache_dir.join("tpch_sf1_v3/tpch_sf1.duckdb");
    if db_path.exists() && std::fs::metadata(&db_path)?.len() > 80 * 1024 * 1024 {
        return Ok(db_path);
    }
    let duckdb_bin = std::env::var("DUCKDB_BIN").unwrap_or_else(|_| {
        let brew = "/opt/homebrew/bin/duckdb";
        if Path::new(brew).exists() {
            brew.to_string()
        } else {
            "duckdb".to_string()
        }
    });
    let mut sql = String::new();
    for t in tables {
        sql.push_str(&format!(
            "CREATE OR REPLACE TABLE {} AS SELECT * FROM read_parquet('{}'); ",
            t.name,
            t.parquet_path.display()
        ));
    }
    sql.push_str("CHECKPOINT;");
    let status = Command::new(&duckdb_bin)
        .arg(&db_path)
        .args(["-c", &sql])
        .status()?;
    if !status.success() {
        return Err(format!("Failed to build {}", db_path.display()).into());
    }
    Ok(db_path)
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

    let datasets = SqlDatasetGen::ensure_all(&abs_cache_dir, 1.0, 100_000, &vx_session)?;
    let duckdb_path = ensure_duckdb_8table_file(&abs_cache_dir, &datasets.tpch_tables)?;
    let duckdb_bytes = std::fs::metadata(&duckdb_path)?.len();

    println!(
        "=== Wave 20B: 22/22 TPC-H SF=1.0 (`8.66M` rows) Pure-Rust `.duckdb` SQL Benchmark ==="
    );
    println!(
        "  DuckDB file: {} ({:.2} MiB, zero C/C++ `libduckdb` linked!)",
        duckdb_path.display(),
        (duckdb_bytes as f64) / (1024.0 * 1024.0)
    );

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.partitions.max(16))
        .enable_all()
        .build()?;

    let engines = if args.duckdb_only {
        vec![EngineKind::DfParquet, EngineKind::ScandalDuckDb]
    } else {
        vec![
            EngineKind::DfParquet,
            EngineKind::ScandalParquet,
            EngineKind::ScandalVortex,
            EngineKind::ScandalDuckDb,
        ]
    };

    let backends = match args.store_filter {
        Some(b) => vec![b],
        None => vec![StorageBackend::Nvme, StorageBackend::S350ms],
    };

    for backend in backends {
        let iters = match backend {
            StorageBackend::Nvme => args.nvme_iters,
            StorageBackend::S350ms => args.s3_iters,
        };
        rt.block_on(run_tpch_22(
            backend,
            &engines,
            &datasets.tpch_tables,
            &duckdb_path,
            &abs_cache_dir,
            args.partitions,
            iters,
            &args,
        ))?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_tpch_22(
    backend: StorageBackend,
    engines: &[EngineKind],
    tables: &[TableFiles],
    duckdb_path: &Path,
    abs_cache_dir: &Path,
    partitions: usize,
    iters: usize,
    args: &CliArgs,
) -> BenchResult {
    println!(
        "\n=== TPC-H 22-Query Suite (SF=1.0, backend={}, partitions={partitions}, iters={iters}) ===",
        backend.label()
    );

    let mut contexts = Vec::with_capacity(engines.len());
    for &kind in engines {
        contexts.push(
            build_context(
                kind,
                backend,
                tables,
                duckdb_path,
                abs_cache_dir,
                partitions,
            )
            .await?,
        );
    }

    println!(
        "{:<5} | {:>10} | {:>10} | {:>10} | {:>11} | {:>13} | {:>13} | {:>13} | {:>11}",
        "Query",
        "df-pq(ms)",
        "sc-pq(ms)",
        "sc-vx(ms)",
        "sc-duck(ms)",
        "df-pq G/MiB",
        "sc-pq G/MiB",
        "sc-vx G/MiB",
        "duck G/MiB",
    );
    println!("{}", "-".repeat(120));

    let mut per_engine_all: Vec<Vec<QueryStats>> = vec![Vec::new(); engines.len()];

    for q in TPCH_QUERIES {
        if !args.matches_query(q.id) {
            continue;
        }
        let mut baseline: Option<RecordBatch> = None;
        let mut row_stats: Vec<(EngineKind, QueryStats)> = Vec::with_capacity(contexts.len());

        for (e_idx, eng) in contexts.iter().enumerate() {
            let (warmup_batches, st) = execute_query(eng, q.sql, iters).await?;
            let merged = merge_non_empty_batches(&warmup_batches)?;
            if merged.num_rows() == 0 {
                return Err(format!("[{}] {} returned 0 rows", q.id, eng.kind.label()).into());
            }
            if let Some(ref exp) = baseline {
                verify_batches_parity(q.id, eng.kind.label(), exp, &merged)?;
            } else {
                baseline = Some(merged);
            }
            per_engine_all[e_idx].push(st);
            row_stats.push((eng.kind, st));
        }

        let find_st = |k: EngineKind| -> Option<QueryStats> {
            row_stats.iter().find_map(|&(ek, s)| (ek == k).then_some(s))
        };
        let fmt_ms = |opt: Option<QueryStats>| -> String {
            opt.map_or_else(|| "-".to_owned(), |s| format!("{:.2}", s.median_ms))
        };
        let fmt_gm = |opt: Option<QueryStats>| -> String {
            opt.map_or_else(
                || "-".to_owned(),
                |s| format!("{}g/{:.1}M", s.gets, (s.bytes as f64) / (1024.0 * 1024.0)),
            )
        };
        let duck_st = find_st(EngineKind::ScandalDuckDb).unwrap_or_default();
        println!(
            "{:<5} | {:>10} | {:>10} | {:>10} | {:>11.2} | {:>13} | {:>13} | {:>13} | {:>11} [pr:{}/{}]",
            q.id,
            fmt_ms(find_st(EngineKind::DfParquet)),
            fmt_ms(find_st(EngineKind::ScandalParquet)),
            fmt_ms(find_st(EngineKind::ScandalVortex)),
            duck_st.median_ms,
            fmt_gm(find_st(EngineKind::DfParquet)),
            fmt_gm(find_st(EngineKind::ScandalParquet)),
            fmt_gm(find_st(EngineKind::ScandalVortex)),
            fmt_gm(find_st(EngineKind::ScandalDuckDb)),
            duck_st.static_pruned,
            duck_st.dyn_pruned,
        );
    }

    println!(
        "\n--- Aggregate Summary ({}, {} queries, 100% SQL parity verified) ---",
        backend.label(),
        per_engine_all.first().map_or(0, Vec::len)
    );
    println!(
        "{:<18} | {:>10} | {:>11} | {:>14} | {:>9} | {:>10} | {:>9} | {:>12}",
        "Engine", "Sum (s)", "Geomean(ms)", "vs df-pq(g/s)", "GETs", "MiB", "Wins", "Pruned(st/dy)"
    );
    println!("{}", "-".repeat(110));

    let geomean = |xs: &[QueryStats]| -> f64 {
        if xs.is_empty() {
            return 0.0;
        }
        let log_sum: f64 = xs.iter().map(|s| s.median_ms.max(0.001).ln()).sum();
        (log_sum / (xs.len() as f64)).exp()
    };
    let df_xs = &per_engine_all[0];
    let df_gm = geomean(df_xs).max(0.001);
    let df_sum_s = (df_xs.iter().map(|s| s.median_ms).sum::<f64>() / 1_000.0).max(0.0001);

    for (idx, &kind) in engines.iter().enumerate() {
        let xs = &per_engine_all[idx];
        let sum_s: f64 = xs.iter().map(|s| s.median_ms).sum::<f64>() / 1_000.0;
        let gm = geomean(xs);
        let gets: u64 = xs.iter().map(|s| s.gets).sum();
        let mib: f64 = xs.iter().map(|s| s.bytes).sum::<u64>() as f64 / (1024.0 * 1024.0);
        let st_p: u64 = xs.iter().map(|s| s.static_pruned).sum();
        let dy_p: u64 = xs.iter().map(|s| s.dyn_pruned).sum();
        let wins = xs
            .iter()
            .zip(df_xs.iter())
            .filter(|(a, b)| a.median_ms < b.median_ms)
            .count();
        let ratio_str = format!(
            "{:.2}x/{:.2}x",
            df_gm / gm.max(0.001),
            df_sum_s / sum_s.max(0.0001)
        );
        let wins_str = if idx == 0 {
            "-".to_owned()
        } else {
            format!("{wins}/{}", xs.len())
        };
        println!(
            "{:<18} | {:>9.2}s | {:>9.2}ms | {:>14} | {:>9} | {:>9.2}M | {:>9} | {:>6}/{:<6}",
            kind.label(),
            sum_s,
            gm,
            ratio_str,
            gets,
            mib,
            wins_str,
            st_p,
            dy_p,
        );
    }

    Ok(())
}

async fn build_context(
    kind: EngineKind,
    backend: StorageBackend,
    tables: &[TableFiles],
    duckdb_path: &Path,
    abs_cache_dir: &Path,
    partitions: usize,
) -> BenchResult<EngineContext> {
    let mut cfg = SessionConfig::new()
        .with_target_partitions(partitions)
        .with_collect_statistics(true);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = true;
    cfg.options_mut().execution.parquet.reorder_filters = true;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;

    let mut state_builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features();
    if kind != EngineKind::DfParquet {
        state_builder = scandal_datafusion::register_scandal_rules(state_builder);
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

    let abs_duck = std::fs::canonicalize(duckdb_path)?;
    let duck_len = std::fs::metadata(&abs_duck)?.len();
    let duck_obj_path = rel_object_path(&abs_duck, abs_cache_dir)?;

    let mut s3_prime_target: Option<(ObjPath, u64)> = None;
    if backend == StorageBackend::S350ms && kind == EngineKind::ScandalDuckDb {
        s3_prime_target = Some((duck_obj_path.clone(), duck_len));
    }

    for t in tables {
        if backend == StorageBackend::S350ms && kind != EngineKind::ScandalDuckDb {
            let (sample_path, ext) = if kind == EngineKind::ScandalVortex {
                (&t.vortex_path, "vortex")
            } else {
                (&t.parquet_path, "parquet")
            };
            for (fp, flen) in collect_data_files(sample_path, ext)? {
                if s3_prime_target.as_ref().is_none_or(|(_, cur)| flen > *cur) {
                    s3_prime_target = Some((rel_object_path(&fp, abs_cache_dir)?, flen));
                }
            }
        }

        match kind {
            EngineKind::DfParquet => {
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
                ctx.register_table(t.name, Arc::new(ListingTable::try_new(lcfg)?))?;
            }
            EngineKind::ScandalParquet | EngineKind::ScandalVortex => {
                let (fmt, ext, path) = if kind == EngineKind::ScandalParquet {
                    (ScandalFormat::Parquet, "parquet", &t.parquet_path)
                } else {
                    (ScandalFormat::Vortex, "vortex", &t.vortex_path)
                };
                let sc_cfg = ScandalTableConfig::new().with_io_pump_mode(IoPumpMode::SharedRuntime);
                let shards = collect_data_files(path, ext)?;
                let prov = match backend {
                    StorageBackend::Nvme => {
                        let abs_files: Vec<PathBuf> = shards
                            .into_iter()
                            .map(|(p, _)| std::fs::canonicalize(p))
                            .collect::<Result<_, _>>()?;
                        ScandalTableProvider::try_from_local_paths(fmt, abs_files, sc_cfg).await?
                    }
                    StorageBackend::S350ms => {
                        let s3 = throttled_s3.as_ref().ok_or("missing s3")?;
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
                            fmt,
                            Arc::clone(s3) as Arc<dyn ObjectStore>,
                            entries,
                            sc_cfg,
                        )
                        .await?
                    }
                };
                ctx.register_table(t.name, Arc::new(prov))?;
            }
            EngineKind::ScandalDuckDb => {
                let sc_cfg = ScandalTableConfig::new().with_io_pump_mode(IoPumpMode::SharedRuntime);
                let prov = match backend {
                    StorageBackend::Nvme => {
                        ScandalTableProvider::try_from_duckdb_path(&abs_duck, t.name, sc_cfg)
                            .await?
                    }
                    StorageBackend::S350ms => {
                        let s3 = throttled_s3.as_ref().ok_or("missing s3")?;
                        ScandalTableProvider::try_from_duckdb_object_store(
                            Arc::clone(s3) as Arc<dyn ObjectStore>,
                            ScandalObjectEntry::with_size(duck_obj_path.clone(), duck_len),
                            t.name,
                            sc_cfg,
                        )
                        .await?
                    }
                };
                ctx.register_table(t.name, Arc::new(prov))?;
            }
        }
    }

    Ok(EngineContext {
        kind,
        ctx,
        throttled_s3,
        s3_prime_target,
    })
}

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

fn rel_object_path(file_path: &Path, abs_cache_dir: &Path) -> BenchResult<ObjPath> {
    let abs_file = std::fs::canonicalize(file_path)?;
    let rel = abs_file.strip_prefix(abs_cache_dir)?;
    let slash = rel.to_string_lossy().replace('\\', "/");
    Ok(ObjPath::from(slash.as_str()))
}

async fn execute_query(
    eng: &EngineContext,
    sql: &str,
    iters: usize,
) -> BenchResult<(Vec<RecordBatch>, QueryStats)> {
    if let Some(ref s3) = eng.throttled_s3 {
        s3.disable_throttling_for_warmup();
    }
    let warmup_batches = eng.ctx.sql(sql).await?.collect().await?;
    let out_rows: usize = warmup_batches.iter().map(RecordBatch::num_rows).sum();

    let mut samples = Vec::with_capacity(iters);
    let mut last_gets = 0_u64;
    let mut last_bytes = 0_u64;
    let mut last_st = 0_u64;
    let mut last_dy = 0_u64;

    for _ in 0..iters {
        if let (Some(s3), Some((prime_p, prime_len))) =
            (eng.throttled_s3.as_ref(), eng.s3_prime_target.as_ref())
        {
            s3.reset_steady_state(prime_p, *prime_len).await?;
        }
        let t0 = Instant::now();
        let df = eng.ctx.sql(sql).await?;
        let plan = df.create_physical_plan().await?;
        let batches = collect(Arc::clone(&plan), eng.ctx.task_ctx()).await?;
        let wall_ms = t0.elapsed().as_secs_f64() * 1_000.0;

        let run_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if run_rows != out_rows {
            return Err(format!("row count drift on {}", eng.kind.label()).into());
        }

        let mut p_gets = 0_u64;
        let mut p_bytes = 0_u64;
        let mut st_pr = 0_u64;
        let mut dy_pr = 0_u64;
        collect_scandal_metrics(
            plan.as_ref(),
            &mut p_gets,
            &mut p_bytes,
            &mut st_pr,
            &mut dy_pr,
        );

        if let Some(ref s3) = eng.throttled_s3 {
            let m = s3.metrics();
            last_gets = if m.gets > 0 { m.gets } else { p_gets };
            last_bytes = if m.bytes > 0 { m.bytes } else { p_bytes };
        } else {
            last_gets = p_gets;
            last_bytes = p_bytes;
        }
        last_st = st_pr;
        last_dy = dy_pr;
        samples.push(wall_ms);
    }

    samples.sort_by(f64::total_cmp);
    Ok((
        warmup_batches,
        QueryStats {
            median_ms: samples[samples.len() / 2],
            gets: last_gets,
            bytes: last_bytes,
            static_pruned: last_st,
            dyn_pruned: last_dy,
        },
    ))
}

fn collect_scandal_metrics(
    plan: &dyn ExecutionPlan,
    gets: &mut u64,
    bytes: &mut u64,
    st_pruned: &mut u64,
    dy_pruned: &mut u64,
) {
    if let Some(sc) = (plan as &dyn std::any::Any).downcast_ref::<ScandalExec>() {
        let tel = sc.telemetry();
        *gets += tel.pump.physical_gets;
        *bytes += tel.pump.bytes_read;
        *st_pruned += tel.scan.zones_pruned_static;
        *dy_pruned += tel.scan.zones_pruned_dynamic;
    }
    for child in plan.children() {
        collect_scandal_metrics(child.as_ref(), gets, bytes, st_pruned, dy_pruned);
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
            "[{qid}] {engine_label} col count mismatch vs df-parquet: expected {}, got {}",
            expected.num_columns(),
            actual.num_columns()
        )
        .into());
    }
    for col_idx in 0..expected.num_columns() {
        let exp_col = expected.column(col_idx);
        let act_col = actual.column(col_idx);
        let col_name = expected.schema().field(col_idx).name().clone();
        for row in 0..expected.num_rows() {
            if exp_col.is_null(row) != act_col.is_null(row) {
                return Err(format!(
                    "[{qid}] {engine_label} null mismatch at '{col_name}' row {row}"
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
                        "[{qid}] {engine_label} int mismatch at '{col_name}' row {row}: {ei} vs {ai}"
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
                        "[{qid}] {engine_label} float mismatch at '{col_name}' row {row}: {ef:.6} vs {af:.6}"
                    )
                    .into());
                }
            } else if let (Some(es), Some(as_str)) = (
                as_utf8(exp_col.as_ref(), row),
                as_utf8(act_col.as_ref(), row),
            ) {
                if es != as_str {
                    return Err(format!(
                        "[{qid}] {engine_label} str mismatch at '{col_name}' row {row}: '{es}' vs '{as_str}'"
                    )
                    .into());
                }
            } else {
                return Err(format!(
                    "[{qid}] {engine_label} unsupported col comparison '{col_name}': {:?} vs {:?}",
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
