//! 6-Way DuckDB v2.0 TPC-H (SF=1, 22q) & ClickBench (10M rows, 9q) Sweep (NVMe):
//! 1. `duckdb-pq`      : Native DuckDB `read_parquet`
//! 2. `scandal-pq`     : `scandal_parquet` (`ScanEngineMode::V3`)
//! 3. `scandal-pq+opt` : `scandal_parquet` (`ScanEngineMode::V3Opt`)
//! 4. `vortex-v1`      : `read_vortex` (`ScanEngineMode::V1`, upstream baseline)
//! 5. `scandal-vx`     : `read_vortex` (`ScanEngineMode::V3`)
//! 6. `scandal-vx+opt` : `read_vortex` (`ScanEngineMode::V3Opt`)
//!
//! V3Opt also enables UNNEST pushdown. These queries have no UNNEST, so the two
//! Scandal modes provide a repeatability control. Both can push aggregates.
//! Use `--query Q1,Q6,CB-Q23` to select queries by their printed labels.
//! Use `--query CB-Q2,CB-SUM,CB-AVG` to include the two single-aggregate controls.
//! Set `SCANDAL_BENCH_PHASES=1` to print each engine's plan before warmup.
//! Each sample times DuckDB through materialization. We check every result
//! against the native Parquet warmup after stopping the timer.

#![allow(clippy::use_debug, reason = "benchmark harness prints debug output")]
#![allow(clippy::print_stdout, reason = "benchmark harness prints results")]
#![allow(clippy::print_stderr, reason = "benchmark harness prints progress")]
#![allow(clippy::cast_precision_loss, reason = "benchmark timing math")]

use std::path::{Path, PathBuf};
use std::time::Instant;

use scandal_duckdb::{Database, ExtractedValue as Cell, QueryResult, ScanEngineMode};
use vortex_error::{VortexResult, vortex_bail};

const TPCH_TABLES: [&str; 8] = [
    "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Engine {
    DuckDbPq,
    ScandalPq,
    ScandalPqOpt,
    VortexV1,
    ScandalVx,
    ScandalVxOpt,
}

impl Engine {
    const ALL: [Self; 6] = [
        Self::DuckDbPq,
        Self::ScandalPq,
        Self::ScandalPqOpt,
        Self::VortexV1,
        Self::ScandalVx,
        Self::ScandalVxOpt,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::DuckDbPq => "duckdb-pq",
            Self::ScandalPq => "scandal-pq",
            Self::ScandalPqOpt => "scandal-pq+opt",
            Self::VortexV1 => "vortex-v1",
            Self::ScandalVx => "scandal-vx",
            Self::ScandalVxOpt => "scandal-vx+opt",
        }
    }

    const fn mode(self) -> ScanEngineMode {
        match self {
            Self::DuckDbPq | Self::VortexV1 => ScanEngineMode::V1,
            Self::ScandalPq | Self::ScandalVx => ScanEngineMode::V3,
            Self::ScandalPqOpt | Self::ScandalVxOpt => ScanEngineMode::V3Opt,
        }
    }

    fn view_sql(self, table: &str, pq_path: &Path, vx_path: &Path) -> String {
        match self {
            Self::DuckDbPq => format!(
                "CREATE OR REPLACE VIEW {table} AS SELECT * FROM read_parquet('{}');",
                pq_path.display()
            ),
            Self::ScandalPq | Self::ScandalPqOpt => format!(
                "CREATE OR REPLACE VIEW {table} AS SELECT * FROM scandal_parquet('{}');",
                pq_path.display()
            ),
            Self::VortexV1 | Self::ScandalVx | Self::ScandalVxOpt => format!(
                "CREATE OR REPLACE VIEW {table} AS SELECT * FROM read_vortex('{}');",
                vx_path.display()
            ),
        }
    }
}

fn tpch_queries() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "Q1",
            "SELECT l_returnflag, l_linestatus,
                    SUM(l_quantity) AS sum_qty,
                    SUM(l_extendedprice) AS sum_base_price,
                    SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
                    SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
                    AVG(l_quantity) AS avg_qty,
                    AVG(l_extendedprice) AS avg_price,
                    AVG(l_discount) AS avg_disc,
                    COUNT(*) AS count_order
             FROM lineitem
             WHERE l_shipdate <= DATE '1998-09-02'
             GROUP BY l_returnflag, l_linestatus
             ORDER BY l_returnflag, l_linestatus",
        ),
        (
            "Q2",
            "SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment
             FROM part, supplier, partsupp, nation, region
             WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey
               AND p_size = 15 AND p_type LIKE '%BRASS'
               AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
               AND r_name = 'EUROPE'
               AND ps_supplycost = (
                 SELECT MIN(ps_supplycost)
                 FROM partsupp, supplier, nation, region
                 WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey
                   AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
                   AND r_name = 'EUROPE'
               )
             ORDER BY s_acctbal DESC, n_name, s_name, p_partkey
             LIMIT 100",
        ),
        (
            "Q3",
            "SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
                    o_orderdate, o_shippriority
             FROM customer, orders, lineitem
             WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey
               AND l_orderkey = o_orderkey
               AND o_orderdate < DATE '1995-03-15'
               AND l_shipdate > DATE '1995-03-15'
             GROUP BY l_orderkey, o_orderdate, o_shippriority
             ORDER BY revenue DESC, o_orderdate, l_orderkey
             LIMIT 10",
        ),
        (
            "Q4",
            "SELECT o_orderpriority, COUNT(*) AS order_count
             FROM orders
             WHERE o_orderdate >= DATE '1993-07-01'
               AND o_orderdate < DATE '1993-10-01'
               AND EXISTS (
                 SELECT * FROM lineitem
                 WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate
               )
             GROUP BY o_orderpriority
             ORDER BY o_orderpriority",
        ),
        (
            "Q5",
            "SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue
             FROM customer, orders, lineitem, supplier, nation, region
             WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
               AND l_suppkey = s_suppkey AND c_nationkey = s_nationkey
               AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey
               AND r_name = 'ASIA'
               AND o_orderdate >= DATE '1994-01-01'
               AND o_orderdate < DATE '1995-01-01'
             GROUP BY n_name
             ORDER BY revenue DESC, n_name",
        ),
        (
            "Q6",
            "SELECT SUM(l_extendedprice * l_discount) AS revenue
             FROM lineitem
             WHERE l_shipdate >= DATE '1994-01-01'
               AND l_shipdate < DATE '1995-01-01'
               AND l_discount BETWEEN 0.05 AND 0.07
               AND l_quantity < 24",
        ),
        (
            "Q7",
            "SELECT supp_nation, cust_nation, l_year, SUM(volume) AS revenue
             FROM (
               SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation,
                      EXTRACT(YEAR FROM l_shipdate) AS l_year,
                      l_extendedprice * (1 - l_discount) AS volume
               FROM supplier, lineitem, orders, customer, nation n1, nation n2
               WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey
                 AND c_custkey = o_custkey AND s_nationkey = n1.n_nationkey
                 AND c_nationkey = n2.n_nationkey
                 AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
                   OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE'))
                 AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
             ) AS shipping
             GROUP BY supp_nation, cust_nation, l_year
             ORDER BY supp_nation, cust_nation, l_year",
        ),
        (
            "Q8",
            "SELECT o_year,
                    SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / SUM(volume) AS mkt_share
             FROM (
               SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year,
                      l_extendedprice * (1 - l_discount) AS volume,
                      n2.n_name AS nation
               FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, region
               WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey
                 AND l_orderkey = o_orderkey AND o_custkey = c_custkey
                 AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey
                 AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey
                 AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
                 AND p_type = 'ECONOMY ANODIZED STEEL'
             ) AS all_nations
             GROUP BY o_year
             ORDER BY o_year",
        ),
        (
            "Q9",
            "SELECT nation, o_year, SUM(amount) AS sum_profit
             FROM (
               SELECT n_name AS nation, EXTRACT(YEAR FROM o_orderdate) AS o_year,
                      l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
               FROM part, supplier, lineitem, partsupp, orders, nation
               WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey
                 AND ps_partkey = l_partkey AND p_partkey = l_partkey
                 AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey
                 AND p_name LIKE '%green%'
             ) AS profit
             GROUP BY nation, o_year
             ORDER BY nation, o_year DESC",
        ),
        (
            "Q10",
            "SELECT c_custkey, c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
                    c_acctbal, n_name, c_address, c_phone, c_comment
             FROM customer, orders, lineitem, nation
             WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
               AND o_orderdate >= DATE '1993-10-01' AND o_orderdate < DATE '1994-01-01'
               AND l_returnflag = 'R' AND c_nationkey = n_nationkey
             GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
             ORDER BY revenue DESC, c_custkey
             LIMIT 20",
        ),
        (
            "Q11",
            "SELECT ps_partkey, SUM(ps_supplycost * ps_availqty) AS value
             FROM partsupp, supplier, nation
             WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY'
             GROUP BY ps_partkey
             HAVING SUM(ps_supplycost * ps_availqty) > (
               SELECT SUM(ps_supplycost * ps_availqty) * 0.0001
               FROM partsupp, supplier, nation
               WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY'
             )
             ORDER BY value DESC, ps_partkey",
        ),
        (
            "Q12",
            "SELECT l_shipmode,
                    SUM(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_line_count,
                    SUM(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_line_count
             FROM orders, lineitem
             WHERE o_orderkey = l_orderkey
               AND l_shipmode IN ('MAIL', 'SHIP')
               AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate
               AND l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01'
             GROUP BY l_shipmode
             ORDER BY l_shipmode",
        ),
        (
            "Q13",
            "SELECT c_count, COUNT(*) AS custdist
             FROM (
               SELECT c_custkey, COUNT(o_orderkey) AS c_count
               FROM customer LEFT OUTER JOIN orders
                 ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%'
               GROUP BY c_custkey
             ) AS c_orders
             GROUP BY c_count
             ORDER BY custdist DESC, c_count DESC",
        ),
        (
            "Q14",
            "SELECT 100.00 * SUM(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END)
                    / SUM(l_extendedprice * (1 - l_discount)) AS promo_revenue
             FROM lineitem, part
             WHERE l_partkey = p_partkey
               AND l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01'",
        ),
        (
            "Q15",
            "WITH revenue AS (
               SELECT l_suppkey AS supplier_no,
                      SUM(l_extendedprice * (1 - l_discount)) AS total_revenue
               FROM lineitem
               WHERE l_shipdate >= DATE '1996-01-01' AND l_shipdate < DATE '1996-04-01'
               GROUP BY l_suppkey
             )
             SELECT s_suppkey, s_name, s_address, s_phone, total_revenue
             FROM supplier, revenue
             WHERE s_suppkey = supplier_no
               AND total_revenue = (SELECT MAX(total_revenue) FROM revenue)
             ORDER BY s_suppkey",
        ),
        (
            "Q16",
            "SELECT p_brand, p_type, p_size, COUNT(DISTINCT ps_suppkey) AS supplier_cnt
             FROM partsupp, part
             WHERE p_partkey = ps_partkey
               AND p_brand <> 'Brand#45'
               AND p_type NOT LIKE 'MEDIUM POLISHED%'
               AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
               AND ps_suppkey NOT IN (
                 SELECT s_suppkey FROM supplier WHERE s_comment LIKE '%Customer%Complaints%'
               )
             GROUP BY p_brand, p_type, p_size
             ORDER BY supplier_cnt DESC, p_brand, p_type, p_size",
        ),
        (
            "Q17",
            "SELECT SUM(l_extendedprice) / 7.0 AS avg_yearly
             FROM lineitem, part
             WHERE p_partkey = l_partkey
               AND p_brand = 'Brand#23' AND p_container = 'MED BOX'
               AND l_quantity < (
                 SELECT 0.2 * AVG(l_quantity) FROM lineitem WHERE l_partkey = p_partkey
               )",
        ),
        (
            "Q18",
            "SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, SUM(l_quantity)
             FROM customer, orders, lineitem
             WHERE o_orderkey IN (
               SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 300
             )
               AND c_custkey = o_custkey AND o_orderkey = l_orderkey
             GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
             ORDER BY o_totalprice DESC, o_orderdate, o_orderkey
             LIMIT 100",
        ),
        (
            "Q19",
            "SELECT SUM(l_extendedprice * (1 - l_discount)) AS revenue
             FROM lineitem, part
             WHERE (
               p_partkey = l_partkey AND p_brand = 'Brand#12'
               AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
               AND l_quantity >= 1 AND l_quantity <= 11
               AND p_size BETWEEN 1 AND 5
               AND l_shipmode IN ('AIR', 'AIR REG')
               AND l_shipinstruct = 'DELIVER IN PERSON'
             ) OR (
               p_partkey = l_partkey AND p_brand = 'Brand#23'
               AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
               AND l_quantity >= 10 AND l_quantity <= 20
               AND p_size BETWEEN 1 AND 10
               AND l_shipmode IN ('AIR', 'AIR REG')
               AND l_shipinstruct = 'DELIVER IN PERSON'
             ) OR (
               p_partkey = l_partkey AND p_brand = 'Brand#34'
               AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
               AND l_quantity >= 20 AND l_quantity <= 30
               AND p_size BETWEEN 1 AND 15
               AND l_shipmode IN ('AIR', 'AIR REG')
               AND l_shipinstruct = 'DELIVER IN PERSON'
             )",
        ),
        (
            "Q20",
            "SELECT s_name, s_address
             FROM supplier, nation
             WHERE s_suppkey IN (
               SELECT ps_suppkey FROM partsupp
               WHERE ps_partkey IN (SELECT p_partkey FROM part WHERE p_name LIKE 'forest%')
                 AND ps_availqty > (
                   SELECT 0.5 * SUM(l_quantity) FROM lineitem
                   WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey
                     AND l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
                 )
             )
               AND s_nationkey = n_nationkey AND n_name = 'CANADA'
             ORDER BY s_name",
        ),
        (
            "Q21",
            "SELECT s_name, COUNT(*) AS numwait
             FROM supplier, lineitem l1, orders, nation
             WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey
               AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate
               AND EXISTS (
                 SELECT * FROM lineitem l2
                 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey
               )
               AND NOT EXISTS (
                 SELECT * FROM lineitem l3
                 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey
                   AND l3.l_receiptdate > l3.l_commitdate
               )
               AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA'
             GROUP BY s_name
             ORDER BY numwait DESC, s_name
             LIMIT 100",
        ),
        (
            "Q22",
            "SELECT cntrycode, COUNT(*) AS numcust, SUM(c_acctbal) AS totacctbal
             FROM (
               SELECT SUBSTRING(c_phone, 1, 2) AS cntrycode, c_acctbal
               FROM customer
               WHERE SUBSTRING(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
                 AND c_acctbal > (
                   SELECT AVG(c_acctbal) FROM customer
                   WHERE c_acctbal > 0.00
                     AND SUBSTRING(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')
                 )
                 AND NOT EXISTS (SELECT * FROM orders WHERE o_custkey = c_custkey)
             ) AS custsale
             GROUP BY cntrycode
             ORDER BY cntrycode",
        ),
    ]
}

fn clickbench_queries() -> Vec<(&'static str, &'static str)> {
    vec![
        ("CB-Q0", "SELECT COUNT(*) AS c FROM hits"),
        (
            "CB-Q1",
            "SELECT COUNT(*) AS c FROM hits WHERE adv_engine_id <> 0",
        ),
        (
            "CB-Q2",
            "SELECT SUM(adv_engine_id) AS s, COUNT(*) AS c, AVG(region_id) AS a FROM hits",
        ),
        (
            "CB-Q6",
            "SELECT MIN(event_date) AS lo, MAX(event_date) AS hi FROM hits",
        ),
        (
            "CB-Q20",
            "SELECT COUNT(*) AS c FROM hits WHERE url LIKE '%google%'",
        ),
        (
            "CB-Q23",
            "SELECT search_phrase, MIN(url) AS min_url, COUNT(*) AS c
             FROM hits
             WHERE url LIKE '%google%' AND search_phrase <> ''
             GROUP BY search_phrase
             ORDER BY c DESC, search_phrase ASC
             LIMIT 10",
        ),
        (
            "CB-Q24",
            "SELECT watch_id, event_time, url
             FROM hits
             WHERE search_phrase <> ''
             ORDER BY event_time ASC, watch_id ASC
             LIMIT 10",
        ),
        (
            "CB-Q29",
            "SELECT user_id, COUNT(*) AS c
             FROM hits
             GROUP BY user_id
             ORDER BY c DESC, user_id ASC
             LIMIT 10",
        ),
        (
            "CB-Q33",
            "SELECT url, COUNT(*) AS c
             FROM hits
             GROUP BY url
             ORDER BY c DESC, url ASC
             LIMIT 10",
        ),
    ]
}

struct Answer {
    columns: u64,
    rows: u64,
    cells: Vec<Cell>,
}

impl Answer {
    fn collect(result: QueryResult, qid: &str, engine: &str) -> VortexResult<Self> {
        let columns = result.column_count();
        let mut cells = Vec::new();
        let mut rows = 0;
        for chunk in result {
            if chunk.column_count() as u64 != columns {
                vortex_bail!("{qid} {engine} inconsistent column count at row {rows}");
            }
            for i in 0..chunk.len() {
                for col in 0..chunk.column_count() {
                    let Some(value) = chunk.get_vector(col).get_value(i, chunk.len()) else {
                        vortex_bail!("{qid} {engine} missing value at row {rows}, column {col}");
                    };
                    let cell = value.extract();
                    if matches!(cell, Cell::Unsupported(_) | Cell::List(_)) {
                        vortex_bail!(
                            "{qid} {engine} unsupported cell at row {rows}, column {col}: {cell:?}"
                        );
                    }
                    cells.push(cell);
                }
                rows += 1;
            }
        }
        Ok(Self {
            columns,
            rows,
            cells,
        })
    }

    fn verify(&self, actual: &Self, qid: &str, engine: &str) -> VortexResult<()> {
        if (self.rows, self.columns) != (actual.rows, actual.columns) {
            vortex_bail!(
                "{qid} {engine} produced {}x{}, native DuckDB produced {}x{}",
                actual.rows,
                actual.columns,
                self.rows,
                self.columns
            );
        }
        for (i, (a, b)) in self.cells.iter().zip(&actual.cells).enumerate() {
            if !same_value(a, b) {
                let index = i as u64;
                vortex_bail!(
                    "{qid} {engine} row {}, column {}: got {b:?}, native DuckDB returned {a:?}",
                    index / self.columns,
                    index % self.columns
                );
            }
        }
        Ok(())
    }
}

fn same_value(expected: &Cell, actual: &Cell) -> bool {
    match (expected, actual) {
        (Cell::Null, Cell::Null) => true,
        (Cell::Decimal(_, scale, x), Cell::Decimal(_, actual_scale, y)) => {
            scale == actual_scale && x == y
        }
        (Cell::Float(x), Cell::Float(y)) => close(f64::from(*x), f64::from(*y), 1e-6),
        (Cell::Double(x), Cell::Double(y)) => close(*x, *y, 1e-10),
        (Cell::TinyInt(x), Cell::TinyInt(y)) => x == y,
        (Cell::SmallInt(x), Cell::SmallInt(y)) => x == y,
        (Cell::Integer(x), Cell::Integer(y)) => x == y,
        (Cell::BigInt(x), Cell::BigInt(y)) => x == y,
        (Cell::HugeInt(x), Cell::HugeInt(y)) => x == y,
        (Cell::UTinyInt(x), Cell::UTinyInt(y)) => x == y,
        (Cell::USmallInt(x), Cell::USmallInt(y)) => x == y,
        (Cell::UInteger(x), Cell::UInteger(y)) => x == y,
        (Cell::UBigInt(x), Cell::UBigInt(y)) => x == y,
        (Cell::UHugeInt(x), Cell::UHugeInt(y)) => x == y,
        (Cell::Boolean(x), Cell::Boolean(y)) => x == y,
        (Cell::Varchar(x), Cell::Varchar(y)) => x == y,
        (Cell::Blob(x), Cell::Blob(y)) => x == y,
        (Cell::Date(x), Cell::Date(y)) => x == y,
        (Cell::Time(x), Cell::Time(y)) => x == y,
        (Cell::TimeNs(x), Cell::TimeNs(y)) => x == y,
        (Cell::TimestampNs(x), Cell::TimestampNs(y)) => x == y,
        (Cell::Timestamp(x), Cell::Timestamp(y)) => x == y,
        (Cell::TimestampMs(x), Cell::TimestampMs(y)) => x == y,
        (Cell::TimestampS(x), Cell::TimestampS(y)) => x == y,
        (Cell::TimestampTz(x), Cell::TimestampTz(y)) => x == y,
        (Cell::TimestampTzNs(x), Cell::TimestampTzNs(y)) => x == y,
        _ => false,
    }
}

// Parallel reductions can change summation order. Never apply a relative tolerance to infinity.
fn close(a: f64, b: f64, tolerance: f64) -> bool {
    a == b
        || (a.is_nan() && b.is_nan())
        || (a.is_finite() && b.is_finite() && (a - b).abs() <= tolerance * a.abs().max(1.0))
}

fn run_suite(
    suite_name: &str,
    tables: &[(&str, PathBuf, PathBuf)],
    queries: &[(&str, &str)],
    threads: usize,
    iters: usize,
) -> VortexResult<()> {
    let count = queries.len();
    let explain = std::env::var("SCANDAL_BENCH_PHASES").as_deref() == Ok("1");
    println!(
        "\n=== DuckDB v2.0 {suite_name} ({count}q) (threads={threads}, iters={iters}, med ms) ==="
    );
    println!(
        "{:<7} | {:>9} | {:>10} | {:>14} | {:>9} | {:>10} | {:>14} | {:>7} | {:>7}",
        "query", "dk-pq", "sc-pq", "sc-pq+opt", "vx-v1", "sc-vx", "sc-vx+opt", "dk/pq+", "v1/vx+"
    );
    println!("{}", "-".repeat(107));

    let mut sums = [0.0_f64; 6];
    let mut log_sums = [0.0_f64; 6];

    // Pre-create one DB per engine so setup doesn't contaminate per-query numbers,
    // and set the global ScanEngineMode before each engine's execution.
    let mut dbs = Vec::with_capacity(6);
    for &engine in &Engine::ALL {
        scandal_duckdb::set_scan_mode(engine.mode());
        let db = Database::open_in_memory()?;
        scandal_duckdb::initialize(&db)?;
        let conn = db.connect()?;
        conn.query(&format!("SET threads = {threads};"))?;
        for (tbl, pq, vx) in tables {
            conn.query(&engine.view_sql(tbl, pq, vx))?;
        }
        dbs.push((engine, db, conn));
    }

    for &(qid, sql) in queries {
        let mut times = [0.0_f64; 6];
        let mut native = None;
        for (idx, (engine, _db, conn)) in dbs.iter().enumerate() {
            scandal_duckdb::set_scan_mode(engine.mode());
            let label = engine.label();
            if explain {
                let plan = Answer::collect(conn.query(&format!("EXPLAIN {sql}"))?, qid, label)?;
                eprintln!("{qid} {label} EXPLAIN");
                for cell in plan.cells {
                    if let Cell::Varchar(text) = cell {
                        eprintln!("{}", text.as_str());
                    }
                }
            }
            let warmup = Answer::collect(conn.query(sql)?, qid, label)?;
            if *engine == Engine::DuckDbPq {
                native = Some(warmup);
            } else if let Some(expected) = &native {
                expected.verify(&warmup, qid, label)?;
            }
            let Some(expected) = &native else {
                vortex_bail!("native DuckDB must run first");
            };

            let mut samples = Vec::with_capacity(iters);
            for iteration in 1..=iters {
                let start = Instant::now();
                // duckdb_query returns the complete materialized result.
                let result = conn.query(sql)?;
                let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
                let sample = format!("{label} iteration {iteration}");
                let actual = Answer::collect(result, qid, &sample)?;
                expected.verify(&actual, qid, &sample)?;
                samples.push(elapsed_ms);
            }
            eprintln!("{qid} {label} samples_ms={samples:?}");
            samples.sort_by(f64::total_cmp);
            let med_ms = samples[samples.len() / 2];
            times[idx] = med_ms;
            sums[idx] += med_ms;
            log_sums[idx] += med_ms.max(0.001).ln();
        }
        println!(
            "{:<7} | {:>9.2} | {:>10.2} | {:>14.2} | {:>9.2} | {:>10.2} | {:>14.2} | {:>6.2}x | {:>6.2}x",
            qid,
            times[0],
            times[1],
            times[2],
            times[3],
            times[4],
            times[5],
            times[0] / times[2].max(0.001),
            times[3] / times[5].max(0.001),
        );
    }

    let count = count as f64;
    let gms: Vec<f64> = log_sums.iter().map(|ls| (ls / count).exp()).collect();
    println!("{}", "-".repeat(107));
    println!(
        "{:<7} | {:>9.2} | {:>10.2} | {:>14.2} | {:>9.2} | {:>10.2} | {:>14.2} | {:>6.2}x | {:>6.2}x",
        "SUM",
        sums[0],
        sums[1],
        sums[2],
        sums[3],
        sums[4],
        sums[5],
        sums[0] / sums[2].max(0.001),
        sums[3] / sums[5].max(0.001),
    );
    println!(
        "{:<7} | {:>9.2} | {:>10.2} | {:>14.2} | {:>9.2} | {:>10.2} | {:>14.2} | {:>6.2}x | {:>6.2}x",
        "GEOMEAN",
        gms[0],
        gms[1],
        gms[2],
        gms[3],
        gms[4],
        gms[5],
        gms[0] / gms[2].max(0.001),
        gms[3] / gms[5].max(0.001),
    );
    Ok(())
}

fn main() -> VortexResult<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut threads = 16usize;
    let mut iters = 3usize;
    let mut selected = Vec::new();
    let mut suite = "all".to_owned();
    let mut data_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."))
        .join("target/bench-data");

    let mut idx = 0;
    while idx < args.len() {
        match args[idx].as_str() {
            "--threads" if idx + 1 < args.len() => {
                threads = args[idx + 1].parse().unwrap_or(0);
                idx += 2;
            }
            "--iters" if idx + 1 < args.len() => {
                iters = args[idx + 1].parse().unwrap_or(0);
                idx += 2;
            }
            "--query" if idx + 1 < args.len() => {
                selected.extend(args[idx + 1].split(','));
                idx += 2;
            }
            "--suite" if idx + 1 < args.len() => {
                suite.clone_from(&args[idx + 1]);
                idx += 2;
            }
            "--data-dir" if idx + 1 < args.len() => {
                data_dir = PathBuf::from(&args[idx + 1]);
                idx += 2;
            }
            arg => vortex_bail!("unknown argument or missing value for {arg}"),
        }
    }

    if !matches!(suite.as_str(), "all" | "tpch" | "clickbench") {
        vortex_bail!("unknown suite {suite}");
    }
    if threads == 0 {
        vortex_bail!("--threads must be positive");
    }
    if iters == 0 {
        vortex_bail!("--iters must be positive");
    }

    let mut tpch = tpch_queries();
    let mut clickbench = clickbench_queries();
    if !selected.is_empty() {
        clickbench.extend([
            ("CB-SUM", "SELECT SUM(adv_engine_id) AS s FROM hits"),
            ("CB-AVG", "SELECT AVG(region_id) AS a FROM hits"),
        ]);
    }
    tpch.retain(|(id, _)| suite != "clickbench" && (selected.is_empty() || selected.contains(id)));
    clickbench.retain(|(id, _)| suite != "tpch" && (selected.is_empty() || selected.contains(id)));
    for id in selected {
        if !tpch.iter().chain(&clickbench).any(|(qid, _)| *qid == id) {
            vortex_bail!("unknown query {id} for suite {suite}");
        }
    }

    if !tpch.is_empty() {
        let tpch_root = data_dir.join("tpchgen_sf1");
        let tables: Vec<(&str, PathBuf, PathBuf)> = TPCH_TABLES
            .iter()
            .map(|&name| {
                (
                    name,
                    tpch_root.join("parquet").join(format!("{name}.parquet")),
                    tpch_root.join("vortex").join(format!("{name}.vortex")),
                )
            })
            .collect();
        run_suite("TPC-H SF=1", &tables, &tpch, threads, iters)?;
    }

    if !clickbench.is_empty() {
        let cb_root = data_dir.join("clickbench_sql_10000000");
        let tables = vec![(
            "hits",
            cb_root.join("parquet").join("hits.parquet"),
            cb_root.join("vortex").join("hits.vortex"),
        )];
        run_suite("ClickBench 10M", &tables, &clickbench, threads, iters)?;
    }

    Ok(())
}
