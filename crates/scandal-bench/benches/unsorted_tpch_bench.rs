//! Unsorted `tpchgen-arrow` 4.0 TPC-H SF=1 (22 queries) 4-way Local NVMe benchmark:
//!
//! Compares on identical real unsorted TPC-H SF=1 Parquet & Vortex files (DataFusion 56,
//! `partitions = 16`, real `Date32`, `Decimal128(15, 2)`, and full comments):
//! 1. `df-parquet`: DataFusion 56 native `ParquetFormat` (default config).
//! 2. `vortex-v1`: Upstream `vortex-datafusion` (`VortexFormat`, `predicate_pushdown = true`).
//! 3. `scandal-pq`: `scandal-datafusion` over Parquet.
//! 4. `scandal-vx`: `scandal-datafusion` over Vortex.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{
    ArrayRef as ArrowArrayRef, RecordBatch, RecordBatchReader, StructArray as ArrowStructArray,
};
use arrow_schema::Field;
use datafusion::common::GetExt;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::provider::DefaultTableFactory;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::SinkExt;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::host::IoPumpMode;
use scandal_datafusion::{
    ScandalFormat, ScandalTableConfig, ScandalTableProvider, register_scandal_new_rules,
    register_scandal_rules,
};
use tpchgen::generators::{
    CustomerGenerator, LineItemGenerator, NationGenerator, OrderGenerator, PartGenerator,
    PartSuppGenerator, RegionGenerator, SupplierGenerator,
};
use tpchgen_arrow::{
    CustomerArrow, LineItemArrow, NationArrow, OrderArrow, PartArrow, PartSuppArrow, RegionArrow,
    SupplierArrow,
};
use vortex::VortexSessionDefault;
use vortex_array::dtype::Nullability;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_datafusion::{VortexFormat, VortexFormatFactory};
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

type BenchResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const TABLES: [&str; 8] = [
    "region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem",
];

fn median(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    vals[vals.len() / 2]
}

fn geomean(vals: &[f64]) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    let sum_ln: f64 = vals.iter().map(|v| v.max(1e-6).ln()).sum();
    (sum_ln / (vals.len() as f64)).exp()
}

fn write_table_from_iter<I: RecordBatchReader + Send + 'static>(
    rt: &tokio::runtime::Runtime,
    vx_session: &VortexSession,
    pq_path: &Path,
    vx_path: &Path,
    rg_rows: usize,
    make_iter: impl Fn() -> I,
) -> BenchResult {
    if !pq_path.exists() {
        let iter = make_iter();
        let schema = iter.schema();
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_max_row_group_row_count(Some(rg_rows))
            .build();
        let tmp = pq_path.with_extension("parquet.tmp");
        let file = std::fs::File::create(&tmp)?;
        let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
        for batch in iter {
            writer.write(&batch?)?;
        }
        writer.close()?;
        std::fs::rename(&tmp, pq_path)?;
    }

    if !vx_path.exists() {
        let iter = make_iter();
        let schema = iter.schema();
        let struct_field = Field::new_struct("root", schema.fields().clone(), false);
        let vx_dtype = vx_session
            .arrow()
            .from_arrow_datatype(struct_field.data_type(), Nullability::NonNullable)?;
        let sess = vx_session.clone();
        let tmp = vx_path.with_extension("vortex.tmp");
        rt.block_on(async move {
            let (mut tx, rx) = futures::channel::mpsc::channel(4);
            let producer = tokio::task::spawn_blocking(move || -> BenchResult {
                for batch in iter {
                    let st: ArrowArrayRef = Arc::new(ArrowStructArray::from(batch?));
                    let arr = sess.arrow().from_arrow_array(st, &struct_field)?;
                    futures::executor::block_on(tx.send(Ok(arr)))
                        .map_err(|e| format!("send chunk failed: {e}"))?;
                }
                Ok(())
            });
            let stream = ArrayStreamAdapter::new(vx_dtype, rx);
            let mut file = tokio::fs::File::create(&tmp).await?;
            let strategy = WriteStrategyBuilder::from_session(vx_session).build();
            vx_session
                .write_options()
                .with_strategy(strategy)
                .write(&mut file, stream)
                .await?;
            drop(file);
            producer
                .await
                .map_err(|e| format!("producer join failed: {e}"))??;
            std::fs::rename(&tmp, vx_path)?;
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })?;
    }
    Ok(())
}

fn ensure_unsorted_tpch_sf1(
    rt: &tokio::runtime::Runtime,
    vx_session: &VortexSession,
    dir: &Path,
    sf: f64,
    rg_rows: usize,
) -> BenchResult {
    let pq_dir = dir.join("parquet");
    let vx_dir = dir.join("vortex");
    std::fs::create_dir_all(&pq_dir)?;
    std::fs::create_dir_all(&vx_dir)?;

    let batch_size = 65_536usize;
    write_table_from_iter(
        rt,
        vx_session,
        &pq_dir.join("region.parquet"),
        &vx_dir.join("region.vortex"),
        rg_rows,
        || RegionArrow::new(RegionGenerator::new(sf, 1, 1)).with_batch_size(batch_size),
    )?;
    write_table_from_iter(
        rt,
        vx_session,
        &pq_dir.join("nation.parquet"),
        &vx_dir.join("nation.vortex"),
        rg_rows,
        || NationArrow::new(NationGenerator::new(sf, 1, 1)).with_batch_size(batch_size),
    )?;
    write_table_from_iter(
        rt,
        vx_session,
        &pq_dir.join("supplier.parquet"),
        &vx_dir.join("supplier.vortex"),
        rg_rows,
        || SupplierArrow::new(SupplierGenerator::new(sf, 1, 1)).with_batch_size(batch_size),
    )?;
    write_table_from_iter(
        rt,
        vx_session,
        &pq_dir.join("customer.parquet"),
        &vx_dir.join("customer.vortex"),
        rg_rows,
        || CustomerArrow::new(CustomerGenerator::new(sf, 1, 1)).with_batch_size(batch_size),
    )?;
    write_table_from_iter(
        rt,
        vx_session,
        &pq_dir.join("part.parquet"),
        &vx_dir.join("part.vortex"),
        rg_rows,
        || PartArrow::new(PartGenerator::new(sf, 1, 1)).with_batch_size(batch_size),
    )?;
    write_table_from_iter(
        rt,
        vx_session,
        &pq_dir.join("partsupp.parquet"),
        &vx_dir.join("partsupp.vortex"),
        rg_rows,
        || PartSuppArrow::new(PartSuppGenerator::new(sf, 1, 1)).with_batch_size(batch_size),
    )?;
    write_table_from_iter(
        rt,
        vx_session,
        &pq_dir.join("orders.parquet"),
        &vx_dir.join("orders.vortex"),
        rg_rows,
        || OrderArrow::new(OrderGenerator::new(sf, 1, 1)).with_batch_size(batch_size),
    )?;
    write_table_from_iter(
        rt,
        vx_session,
        &pq_dir.join("lineitem.parquet"),
        &vx_dir.join("lineitem.vortex"),
        rg_rows,
        || LineItemArrow::new(LineItemGenerator::new(sf, 1, 1)).with_batch_size(batch_size),
    )?;
    Ok(())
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
             ORDER BY revenue DESC, o_orderdate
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
             ORDER BY revenue DESC",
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
             ORDER BY revenue DESC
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
             ORDER BY value DESC",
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
             ORDER BY o_totalprice DESC, o_orderdate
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

async fn make_df_parquet_ctx(pq_dir: &Path, partitions: usize) -> BenchResult<SessionContext> {
    let mut cfg = SessionConfig::new().with_target_partitions(partitions);
    cfg.options_mut().execution.parquet.enable_page_index = true;
    cfg.options_mut().execution.parquet.pruning = true;
    cfg.options_mut().execution.parquet.pushdown_filters = false;
    cfg.options_mut().execution.parquet.schema_force_view_types = true;
    let ctx = SessionContext::new_with_config(cfg);
    for tbl in TABLES {
        let p = std::fs::canonicalize(pq_dir.join(format!("{tbl}.parquet")))?;
        let url = ListingTableUrl::parse(format!("file://{}", p.display()))?;
        let fmt = Arc::new(ParquetFormat::default().with_enable_pruning(true));
        let opts = ListingOptions::new(fmt).with_file_extension(".parquet");
        let schema = opts.infer_schema(&ctx.state(), &url).await?;
        let lcfg = ListingTableConfig::new(url)
            .with_listing_options(opts)
            .with_schema(schema);
        ctx.register_table(tbl, Arc::new(ListingTable::try_new(lcfg)?))?;
    }
    Ok(ctx)
}

async fn make_vortex_v1_ctx(
    vx_dir: &Path,
    vx_session: &VortexSession,
    partitions: usize,
) -> BenchResult<SessionContext> {
    let factory = Arc::new(VortexFormatFactory::new_with_session(vx_session.clone()));
    let mut cfg = SessionConfig::new().with_target_partitions(partitions);
    cfg.options_mut().execution.parquet.schema_force_view_types = true;
    let state = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features()
        .with_table_factory(
            factory.get_ext().to_uppercase(),
            Arc::new(DefaultTableFactory::new()),
        )
        .with_file_formats(vec![factory])
        .build();
    let ctx = SessionContext::new_with_state(state);
    for tbl in TABLES {
        let p = std::fs::canonicalize(vx_dir.join(format!("{tbl}.vortex")))?;
        let url = ListingTableUrl::parse(format!("file://{}", p.display()))?;
        let fmt = Arc::new(VortexFormat::new(vx_session.clone()));
        let opts = ListingOptions::new(fmt).with_file_extension(".vortex");
        let schema = opts.infer_schema(&ctx.state(), &url).await?;
        let lcfg = ListingTableConfig::new(url)
            .with_listing_options(opts)
            .with_schema(schema);
        ctx.register_table(tbl, Arc::new(ListingTable::try_new(lcfg)?))?;
    }
    Ok(ctx)
}

async fn make_scandal_ctx(
    fmt: ScandalFormat,
    dir: &Path,
    ext: &str,
    partitions: usize,
    with_rules: bool,
) -> BenchResult<SessionContext> {
    let cfg = SessionConfig::new().with_target_partitions(partitions);
    let mut builder = SessionStateBuilder::new()
        .with_config(cfg)
        .with_default_features();
    if with_rules {
        builder = register_scandal_rules(builder);
        builder = register_scandal_new_rules(builder);
    }
    let ctx = SessionContext::new_with_state(builder.build());
    for tbl in TABLES {
        let p = std::fs::canonicalize(dir.join(format!("{tbl}.{ext}")))?;
        let tcfg = ScandalTableConfig::new().with_io_pump_mode(IoPumpMode::SharedRuntime);
        let prov = ScandalTableProvider::try_from_local_path(fmt, &p, tcfg).await?;
        ctx.register_table(tbl, Arc::new(prov))?;
    }
    Ok(ctx)
}

async fn bench_query(ctx: &SessionContext, sql: &str, iters: usize) -> BenchResult<(f64, usize)> {
    // 1 warmup iteration
    let warm = ctx.sql(sql).await?.collect().await?;
    let rows: usize = warm.iter().map(RecordBatch::num_rows).sum();
    let mut times = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let out = ctx.sql(sql).await?.collect().await?;
        let r: usize = out.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(r, rows);
        times.push(t0.elapsed().as_secs_f64() * 1_000.0);
    }
    Ok((median(&mut times), rows))
}

fn main() -> BenchResult {
    let mut iters: usize = 3;
    let mut partitions: usize = 16;
    let mut rg_rows: usize = 122_880;
    let mut with_rules = false;
    let mut query_filter: Option<Vec<String>> = None;
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < raw.len() {
        match raw[i].as_str() {
            "--iters" if i + 1 < raw.len() => {
                iters = raw[i + 1].parse()?;
                i += 2;
            }
            "--partitions" if i + 1 < raw.len() => {
                partitions = raw[i + 1].parse()?;
                i += 2;
            }
            "--rg-rows" if i + 1 < raw.len() => {
                rg_rows = raw[i + 1].parse()?;
                i += 2;
            }
            "--with-rules" => {
                with_rules = true;
                i += 1;
            }
            "--query" if i + 1 < raw.len() => {
                query_filter = Some(
                    raw[i + 1]
                        .split(',')
                        .map(|s| s.trim().to_ascii_uppercase())
                        .collect(),
                );
                i += 2;
            }
            _ => i += 1,
        }
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let vx_session = VortexSession::default().with_tokio();
    let dir = PathBuf::from(format!(
        "target/bench-data/unsorted_tpchgen_sf1_rg{rg_rows}"
    ));
    eprintln!(
        "Ensuring unsorted tpchgen-arrow SF=1 dataset at {}...",
        dir.display()
    );
    ensure_unsorted_tpch_sf1(&rt, &vx_session, &dir, 1.0, rg_rows)?;

    rt.block_on(async {
        let pq_dir = dir.join("parquet");
        let vx_dir = dir.join("vortex");
        let ctx_df_pq = make_df_parquet_ctx(&pq_dir, partitions).await?;
        let ctx_vx_v1 = make_vortex_v1_ctx(&vx_dir, &vx_session, partitions).await?;
        let ctx_sc_pq =
            make_scandal_ctx(ScandalFormat::Parquet, &pq_dir, "parquet", partitions, with_rules)
                .await?;
        let ctx_sc_vx =
            make_scandal_ctx(ScandalFormat::Vortex, &vx_dir, "vortex", partitions, with_rules)
                .await?;

        println!(
            "=== Unsorted tpchgen-arrow SF=1 (Local NVMe, partitions={partitions}, rg_rows={rg_rows}, iters={iters}, rules={with_rules}) ==="
        );
        println!(
            "{:<4} | {:>9} | {:>9} | {:>9} | {:>9} | {:>8} | {:>8} | {:>6}",
            "Q", "df-pq", "vx-v1", "sc-pq", "sc-vx", "df/sc-pq", "v1/sc-vx", "rows"
        );
        println!("{}", "-".repeat(82));

        let mut df_pq_all = Vec::new();
        let mut vx_v1_all = Vec::new();
        let mut sc_pq_all = Vec::new();
        let mut sc_vx_all = Vec::new();

        for (qname, sql) in tpch_queries() {
            if let Some(ref flt) = query_filter
                && !flt.iter().any(|f| f == qname)
            {
                continue;
            }
            let (t_df_pq, r0) = bench_query(&ctx_df_pq, sql, iters).await?;
            let (t_vx_v1, r1) = bench_query(&ctx_vx_v1, sql, iters).await?;
            let (t_sc_pq, r2) = bench_query(&ctx_sc_pq, sql, iters).await?;
            let (t_sc_vx, r3) = bench_query(&ctx_sc_vx, sql, iters).await?;
            assert_eq!(r0, r1, "{qname}: vx-v1 row mismatch");
            assert_eq!(r0, r2, "{qname}: sc-pq row mismatch");
            assert_eq!(r0, r3, "{qname}: sc-vx row mismatch");
            println!(
                "{:<4} | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>7.2}x | {:>7.2}x | {:>6}",
                qname,
                t_df_pq,
                t_vx_v1,
                t_sc_pq,
                t_sc_vx,
                t_df_pq / t_sc_pq,
                t_vx_v1 / t_sc_vx,
                r0
            );
            df_pq_all.push(t_df_pq);
            vx_v1_all.push(t_vx_v1);
            sc_pq_all.push(t_sc_pq);
            sc_vx_all.push(t_sc_vx);
        }

        let s_df_pq: f64 = df_pq_all.iter().sum();
        let s_vx_v1: f64 = vx_v1_all.iter().sum();
        let s_sc_pq: f64 = sc_pq_all.iter().sum();
        let s_sc_vx: f64 = sc_vx_all.iter().sum();
        let g_df_pq = geomean(&df_pq_all);
        let g_vx_v1 = geomean(&vx_v1_all);
        let g_sc_pq = geomean(&sc_pq_all);
        let g_sc_vx = geomean(&sc_vx_all);
        println!("{}", "-".repeat(82));
        println!(
            "{:<4} | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>7.2}x | {:>7.2}x |",
            "SUM",
            s_df_pq,
            s_vx_v1,
            s_sc_pq,
            s_sc_vx,
            s_df_pq / s_sc_pq,
            s_vx_v1 / s_sc_vx
        );
        println!(
            "{:<4} | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>8.2}m | {:>7.2}x | {:>7.2}x |",
            "GM",
            g_df_pq,
            g_vx_v1,
            g_sc_pq,
            g_sc_vx,
            g_df_pq / g_sc_pq,
            g_vx_v1 / g_sc_vx
        );
        Ok(())
    })
}
