//! Real `tpchgen-arrow` 4.0 TPC-H (`SF=0.1` / `SF=1.0` / `SF=10.0`, all 8 tables) and
//! ClickBench SQL (`hits`) Parquet (`ZSTD(3)` + `PageIndex`) & Vortex dataset generator,
//! plus canonical 22-query TPC-H SQL definitions for DataFusion benchmarks.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    ArrayRef as ArrowArrayRef, Int32Array, Int64Array, RecordBatch, RecordBatchReader, StringArray,
    StructArray as ArrowStructArray,
};
use arrow_schema::{DataType, Field, Schema};
use futures::SinkExt;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::reader::{FileReader, SerializedFileReader};
use tpchgen::generators::{
    CustomerGenerator, LineItemGenerator, NationGenerator, OrderGenerator, PartGenerator,
    PartSuppGenerator, RegionGenerator, SupplierGenerator,
};
use tpchgen_arrow::{
    CustomerArrow, LineItemArrow, NationArrow, OrderArrow, PartArrow, PartSuppArrow, RegionArrow,
    SupplierArrow,
};
use vortex_array::dtype::Nullability;
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_session::VortexSession;

type GenResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Canonical 8 TPC-H table names in generation order.
pub const TPCH_TABLE_NAMES: [&str; 8] = [
    "region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem",
];

const TPCHGEN_BATCH_SIZE: usize = 65_536;

/// Paths and row counts for a single generated SQL table in both Parquet and Vortex formats.
#[derive(Clone, Debug)]
pub struct TableFiles {
    pub name: &'static str,
    pub parquet_path: PathBuf,
    pub vortex_path: PathBuf,
    pub row_count: usize,
}

/// Complete TPC-H 8-table + ClickBench `hits` dataset directory manifest.
#[derive(Clone, Debug)]
pub struct SqlBenchDatasets {
    pub tpch_tables: Vec<TableFiles>,
    pub clickbench_hits: TableFiles,
}

/// Streaming `tpchgen-arrow` 4.0 TPC-H & ClickBench SQL dataset builder.
pub struct SqlDatasetGen;

impl SqlDatasetGen {
    /// Returns the fresh cache directory tag for `tpchgen-arrow` 4.0 datasets so legacy
    /// synthetic sorted `tpch_sf1_v3` files are never reused.
    #[must_use]
    pub fn tpch_cache_tag(scale_factor: f64, parquet_rg_rows: usize) -> String {
        let base_tag = if (scale_factor - 1.0).abs() < 1e-6 {
            "tpchgen_sf1".to_owned()
        } else if (scale_factor - 0.1).abs() < 1e-6 {
            "tpchgen_sf01".to_owned()
        } else if (scale_factor - 10.0).abs() < 1e-6 {
            "tpchgen_sf10".to_owned()
        } else {
            format!("tpchgen_sf_{scale_factor:.2}")
        };
        if parquet_rg_rows == 122_880 {
            base_tag
        } else {
            format!("{base_tag}_rg{parquet_rg_rows}")
        }
    }

    /// Ensures all 8 TPC-H tables at `scale_factor` (`122,880`-row Parquet row groups) exist
    /// under `base_cache_dir`, without generating ClickBench `hits`.
    pub fn ensure_tpch_only(
        base_cache_dir: &Path,
        scale_factor: f64,
        vx_session: &VortexSession,
    ) -> GenResult<Vec<TableFiles>> {
        Self::ensure_tpch_only_with_rg(base_cache_dir, scale_factor, 122_880, vx_session)
    }

    /// Ensures all 8 TPC-H tables at `scale_factor` with `parquet_rg_rows` exist under
    /// `base_cache_dir`, without generating ClickBench `hits`.
    pub fn ensure_tpch_only_with_rg(
        base_cache_dir: &Path,
        scale_factor: f64,
        parquet_rg_rows: usize,
        vx_session: &VortexSession,
    ) -> GenResult<Vec<TableFiles>> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        Self::ensure_tpch_tables_on_rt(
            &rt,
            base_cache_dir,
            scale_factor,
            parquet_rg_rows,
            vx_session,
        )
    }

    /// Ensures all 8 TPC-H tables at `scale_factor` (`0.1` or `1.0`) and ClickBench `hits`
    /// (`cb_rows`) exist under `base_cache_dir`, generating any missing Parquet/Vortex files.
    pub fn ensure_all(
        base_cache_dir: &Path,
        scale_factor: f64,
        cb_rows: usize,
        vx_session: &VortexSession,
    ) -> GenResult<SqlBenchDatasets> {
        Self::ensure_all_with_rg(base_cache_dir, scale_factor, cb_rows, 122_880, vx_session)
    }

    /// Same as [`Self::ensure_all`], but configures the Parquet row-group size (`parquet_rg_rows`)
    /// and isolates the cache directory when a non-default row-group size is requested.
    pub fn ensure_all_with_rg(
        base_cache_dir: &Path,
        scale_factor: f64,
        cb_rows: usize,
        parquet_rg_rows: usize,
        vx_session: &VortexSession,
    ) -> GenResult<SqlBenchDatasets> {
        let cb_tag = if cb_rows == 1_000_000 {
            "clickbench_sql".to_owned()
        } else {
            format!("clickbench_sql_{cb_rows}")
        };
        let cb_pq_dir = base_cache_dir.join(&cb_tag).join("parquet");
        let cb_vx_dir = base_cache_dir.join(&cb_tag).join("vortex");
        std::fs::create_dir_all(&cb_pq_dir)?;
        std::fs::create_dir_all(&cb_vx_dir)?;

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;

        let cb_chunk = 200_000usize;
        let clickbench_hits = Self::ensure_table_chunked(
            &rt,
            vx_session,
            "hits",
            &cb_pq_dir,
            &cb_vx_dir,
            cb_rows,
            100_000,
            cb_rows.max(1).div_ceil(cb_chunk),
            |idx| {
                let pos = idx * cb_chunk;
                let end = (pos + cb_chunk).min(cb_rows);
                build_clickbench_hits_chunk(pos, end, cb_rows)
            },
        )?;

        let tpch_tables = Self::ensure_tpch_tables_on_rt(
            &rt,
            base_cache_dir,
            scale_factor,
            parquet_rg_rows,
            vx_session,
        )?;

        Ok(SqlBenchDatasets {
            tpch_tables,
            clickbench_hits,
        })
    }

    fn ensure_tpch_tables_on_rt(
        rt: &tokio::runtime::Runtime,
        base_cache_dir: &Path,
        scale_factor: f64,
        parquet_rg_rows: usize,
        vx_session: &VortexSession,
    ) -> GenResult<Vec<TableFiles>> {
        // Reuse pre-generated sharded SF=10 `tpchgen_sf10` dataset (`_COMPLETE` markers) when present.
        if (scale_factor - 10.0).abs() < 1e-6 && parquet_rg_rows == 122_880 {
            let sf10_pq = base_cache_dir.join("tpchgen_sf10").join("parquet");
            let sf10_vx = base_cache_dir.join("tpchgen_sf10").join("vortex");
            let all_ready = TPCH_TABLE_NAMES.iter().all(|name| {
                sf10_pq.join(name).join("_COMPLETE").exists()
                    && sf10_vx.join(name).join("_COMPLETE").exists()
            });
            if all_ready {
                let mut tpch_tables = Vec::with_capacity(TPCH_TABLE_NAMES.len());
                for name in TPCH_TABLE_NAMES {
                    let pq_dir = sf10_pq.join(name);
                    let row_count = parquet_row_count(&pq_dir)?;
                    tpch_tables.push(TableFiles {
                        name,
                        parquet_path: pq_dir,
                        vortex_path: sf10_vx.join(name),
                        row_count,
                    });
                }
                return Ok(tpch_tables);
            }
        }

        let sf_tag = Self::tpch_cache_tag(scale_factor, parquet_rg_rows);
        let tpch_pq_dir = base_cache_dir.join(&sf_tag).join("parquet");
        let tpch_vx_dir = base_cache_dir.join(&sf_tag).join("vortex");
        std::fs::create_dir_all(&tpch_pq_dir)?;
        std::fs::create_dir_all(&tpch_vx_dir)?;

        let sf = scale_factor;
        let region = Self::ensure_table_from_reader(
            rt,
            vx_session,
            "region",
            &tpch_pq_dir,
            &tpch_vx_dir,
            parquet_rg_rows,
            || RegionArrow::new(RegionGenerator::new(sf, 1, 1)).with_batch_size(TPCHGEN_BATCH_SIZE),
        )?;
        let nation = Self::ensure_table_from_reader(
            rt,
            vx_session,
            "nation",
            &tpch_pq_dir,
            &tpch_vx_dir,
            parquet_rg_rows,
            || NationArrow::new(NationGenerator::new(sf, 1, 1)).with_batch_size(TPCHGEN_BATCH_SIZE),
        )?;
        let supplier = Self::ensure_table_from_reader(
            rt,
            vx_session,
            "supplier",
            &tpch_pq_dir,
            &tpch_vx_dir,
            parquet_rg_rows,
            || {
                SupplierArrow::new(SupplierGenerator::new(sf, 1, 1))
                    .with_batch_size(TPCHGEN_BATCH_SIZE)
            },
        )?;
        let customer = Self::ensure_table_from_reader(
            rt,
            vx_session,
            "customer",
            &tpch_pq_dir,
            &tpch_vx_dir,
            parquet_rg_rows,
            || {
                CustomerArrow::new(CustomerGenerator::new(sf, 1, 1))
                    .with_batch_size(TPCHGEN_BATCH_SIZE)
            },
        )?;
        let part = Self::ensure_table_from_reader(
            rt,
            vx_session,
            "part",
            &tpch_pq_dir,
            &tpch_vx_dir,
            parquet_rg_rows,
            || PartArrow::new(PartGenerator::new(sf, 1, 1)).with_batch_size(TPCHGEN_BATCH_SIZE),
        )?;
        let partsupp = Self::ensure_table_from_reader(
            rt,
            vx_session,
            "partsupp",
            &tpch_pq_dir,
            &tpch_vx_dir,
            parquet_rg_rows,
            || {
                PartSuppArrow::new(PartSuppGenerator::new(sf, 1, 1))
                    .with_batch_size(TPCHGEN_BATCH_SIZE)
            },
        )?;
        let orders = Self::ensure_table_from_reader(
            rt,
            vx_session,
            "orders",
            &tpch_pq_dir,
            &tpch_vx_dir,
            parquet_rg_rows,
            || OrderArrow::new(OrderGenerator::new(sf, 1, 1)).with_batch_size(TPCHGEN_BATCH_SIZE),
        )?;
        let lineitem = Self::ensure_table_from_reader(
            rt,
            vx_session,
            "lineitem",
            &tpch_pq_dir,
            &tpch_vx_dir,
            parquet_rg_rows,
            || {
                LineItemArrow::new(LineItemGenerator::new(sf, 1, 1))
                    .with_batch_size(TPCHGEN_BATCH_SIZE)
            },
        )?;

        Ok(vec![
            region, nation, supplier, customer, part, partsupp, orders, lineitem,
        ])
    }

    fn ensure_table_from_reader<I>(
        rt: &tokio::runtime::Runtime,
        vx_session: &VortexSession,
        name: &'static str,
        pq_dir: &Path,
        vx_dir: &Path,
        parquet_rg_rows: usize,
        make_iter: impl Fn() -> I,
    ) -> GenResult<TableFiles>
    where
        I: RecordBatchReader + Send + 'static,
    {
        let pq_path = pq_dir.join(format!("{name}.parquet"));
        let vx_path = vx_dir.join(format!("{name}.vortex"));

        let mut counted_rows: Option<usize> = None;

        if !pq_path.exists() {
            let iter = make_iter();
            let schema = iter.schema();
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
                .set_statistics_enabled(EnabledStatistics::Page)
                .set_max_row_group_row_count(Some(parquet_rg_rows))
                .build();
            let tmp = pq_path.with_extension("parquet.tmp");
            let file = File::create(&tmp)?;
            let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
            let mut rows = 0usize;
            for batch in iter {
                let batch = batch?;
                rows += batch.num_rows();
                writer.write(&batch)?;
            }
            writer.close()?;
            std::fs::rename(&tmp, &pq_path)?;
            counted_rows = Some(rows);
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
            let vx_dst = vx_path.clone();
            let rows = rt.block_on(async move {
                let (mut tx, rx) = futures::channel::mpsc::channel(4);
                let producer = tokio::task::spawn_blocking(move || -> GenResult<usize> {
                    let mut total = 0usize;
                    for batch in iter {
                        let batch = batch?;
                        total += batch.num_rows();
                        let st: ArrowArrayRef = Arc::new(ArrowStructArray::from(batch));
                        let arr = sess.arrow().from_arrow_array(st, &struct_field)?;
                        futures::executor::block_on(tx.send(Ok(arr)))
                            .map_err(|e| format!("send chunk failed: {e}"))?;
                    }
                    Ok(total)
                });
                let stream = ArrayStreamAdapter::new(vx_dtype, rx);
                let mut file = tokio::fs::File::create(&tmp).await?;
                let strategy = WriteStrategyBuilder::from_session(vx_session).build();
                vx_session
                    .write_options()
                    .with_strategy(strategy)
                    .write(&mut file, stream)
                    .await?;
                tokio::io::AsyncWriteExt::flush(&mut file).await?;
                drop(file);
                let total = producer
                    .await
                    .map_err(|e| format!("producer join failed: {e}"))??;
                std::fs::rename(&tmp, &vx_dst)?;
                Ok::<usize, Box<dyn std::error::Error + Send + Sync>>(total)
            })?;
            counted_rows = Some(rows);
        }

        let row_count = match counted_rows {
            Some(n) => n,
            None => parquet_row_count(&pq_path)?,
        };

        Ok(TableFiles {
            name,
            parquet_path: pq_path,
            vortex_path: vx_path,
            row_count,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn ensure_table_chunked<F>(
        rt: &tokio::runtime::Runtime,
        vx_session: &VortexSession,
        name: &'static str,
        pq_dir: &Path,
        vx_dir: &Path,
        row_count: usize,
        rg_rows: usize,
        num_chunks: usize,
        make_chunk: F,
    ) -> GenResult<TableFiles>
    where
        F: Fn(usize) -> GenResult<RecordBatch> + Send + Sync,
    {
        let pq_path = pq_dir.join(format!("{name}.parquet"));
        let vx_path = vx_dir.join(format!("{name}.vortex"));
        if pq_path.exists() && vx_path.exists() {
            return Ok(TableFiles {
                name,
                parquet_path: pq_path,
                vortex_path: vx_path,
                row_count,
            });
        }
        if num_chunks == 0 {
            return Err(format!("empty generated chunks for {name}").into());
        }

        let first_batch = make_chunk(0)?;
        let schema = first_batch.schema();

        if !pq_path.exists() {
            let props = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
                .set_dictionary_page_size_limit(128 * 1024)
                .set_max_row_group_row_count(Some(rg_rows))
                .set_data_page_row_count_limit(8_192)
                .set_statistics_enabled(EnabledStatistics::Page)
                .build();
            let tmp = pq_path.with_extension("parquet.tmp");
            let f = File::create(&tmp)?;
            let mut writer = ArrowWriter::try_new(f, Arc::clone(&schema), Some(props))?;
            writer.write(&first_batch)?;
            for idx in 1..num_chunks {
                let batch = make_chunk(idx)?;
                writer.write(&batch)?;
            }
            writer.close()?;
            std::fs::rename(&tmp, &pq_path)?;
        }

        if !vx_path.exists() {
            let probe_vx = vx_session
                .arrow()
                .from_arrow_record_batch(first_batch, schema.as_ref())?;
            let dt = probe_vx.dtype().clone();
            drop(probe_vx);

            let sess_stream = vx_session.clone();
            let sess_write = vx_session.clone();
            let schema_stream = Arc::clone(&schema);
            let tmp = vx_path.with_extension("vortex.tmp");
            let tmp_c = tmp.clone();
            let make_ref = &make_chunk;

            rt.block_on(async move {
                let (mut tx, rx) = futures::channel::mpsc::channel(2);
                let producer = async move {
                    for idx in 0..num_chunks {
                        let rb = make_ref(idx)?;
                        let vx_res = sess_stream
                            .arrow()
                            .from_arrow_record_batch(rb, schema_stream.as_ref());
                        if tx.send(vx_res).await.is_err() {
                            break;
                        }
                    }
                    drop(tx);
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
                };
                let consumer = async move {
                    let strategy = WriteStrategyBuilder::from_session(&sess_write).build();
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
            std::fs::rename(&tmp, &vx_path)?;
        }

        Ok(TableFiles {
            name,
            parquet_path: pq_path,
            vortex_path: vx_path,
            row_count,
        })
    }
}

fn parquet_row_count(path: &Path) -> GenResult<usize> {
    if path.is_dir() {
        let mut total = 0usize;
        for entry in std::fs::read_dir(path)? {
            let p = entry?.path();
            if p.is_file() && p.extension().and_then(|e| e.to_str()) == Some("parquet") {
                total += parquet_single_file_rows(&p)?;
            }
        }
        Ok(total)
    } else {
        parquet_single_file_rows(path)
    }
}

fn parquet_single_file_rows(path: &Path) -> GenResult<usize> {
    let file = File::open(path)?;
    let reader = SerializedFileReader::new(file)?;
    let rows = reader.metadata().file_metadata().num_rows();
    Ok(usize::try_from(rows).unwrap_or(0))
}

/// Canonical 22 official TPC-H SQL queries against `tpchgen-arrow` 4.0 schemas
/// (`Date32` dates, `Decimal128(15, 2)` arithmetic, `EXTRACT(YEAR FROM ...)`).
#[must_use]
pub fn tpch_queries() -> Vec<(&'static str, &'static str)> {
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

fn build_clickbench_hits_chunk(
    pos: usize,
    end: usize,
    total_rows: usize,
) -> GenResult<RecordBatch> {
    const SEARCH_PHRASES: [&str; 24] = [
        "vortex columnar format",
        "parquet rust vectorized scan",
        "datafusion sql engine",
        "sans io storage scheduler",
        "clickhouse analytics benchmark",
        "duckdb vectorized execution",
        "iceberg deletion vectors puffin",
        "s3 range coalescing latency",
        "dremel repetition definition levels",
        "bloom filter dictionary pushdown",
        "arrow string view zero copy",
        "lsm compaction loser tree",
        "simd bitunpacking neon",
        "semi join zone galloping",
        "distributed query splitters",
        "cloud object store bandwidth",
        "late materialization rowset",
        "roaring bitmap treemap",
        "variant shredding json",
        "fixed size list embeddings",
        "fsst string compression",
        "alp floating point encoding",
        "frame of reference delta",
        "hash join runtime filter",
    ];

    let schema = Arc::new(Schema::new(vec![
        Field::new("watch_id", DataType::Int64, false),
        Field::new("user_id", DataType::Int64, false),
        Field::new("event_time", DataType::Int64, false),
        Field::new("event_date", DataType::Int32, false),
        Field::new("adv_engine_id", DataType::Int32, false),
        Field::new("region_id", DataType::Int32, false),
        Field::new("counter_id", DataType::Int32, false),
        Field::new("title", DataType::Utf8, false),
        Field::new("url", DataType::Utf8, false),
        Field::new("search_phrase", DataType::Utf8, false),
    ]));

    let distinct_users = (total_rows / 6).max(500) as u64;
    let len = end - pos;
    let mut watch_ids = Vec::with_capacity(len);
    let mut user_ids = Vec::with_capacity(len);
    let mut event_times = Vec::with_capacity(len);
    let mut event_dates = Vec::with_capacity(len);
    let mut adv_ids = Vec::with_capacity(len);
    let mut region_ids = Vec::with_capacity(len);
    let mut counter_ids = Vec::with_capacity(len);
    let mut titles = Vec::with_capacity(len);
    let mut urls = Vec::with_capacity(len);
    let mut phrases: Vec<&'static str> = Vec::with_capacity(len);

    for i in pos..end {
        let h = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        watch_ids.push(1_000_000_000i64 + (i as i64));
        // Zipf-like power-user skew + broad high-cardinality tail (`distinct_users`) for CB-Q29!
        let uid = if i % 16 == 0 {
            10_000 + i64::try_from((h >> 12) % 64).unwrap_or(0)
        } else {
            100_000 + i64::try_from((h >> 16) % distinct_users).unwrap_or(0)
        };
        user_ids.push(uid);
        event_times.push(1_372_636_800i64 + (i as i64) * 2);
        event_dates.push(15_887 + i32::try_from(i / 50_000).unwrap_or(0));

        // Clustered ad-campaign bursts (`~3%` non-zero `adv_engine_id`) so zone pruning shines on CB-Q1!
        let in_ad_burst = ((i / 8_192) % 8 == 3) && (i % 4 == 0);
        adv_ids.push(if in_ad_burst {
            1 + i32::try_from((h >> 8) % 12).unwrap_or(0)
        } else {
            0
        });
        region_ids.push(i32::try_from((h >> 24) % 250).unwrap_or(0));
        counter_ids.push(i32::try_from((h >> 32) % 5_000).unwrap_or(0));

        // ~2% of URLs contain "google" (and carry non-empty Zipfian `search_phrase`) for CB-Q20 & CB-Q23!
        let is_google = (i % 53) == 7;
        if is_google {
            let p_idx = usize::try_from(((h >> 40) & (h >> 45)) % 24).unwrap_or(0);
            let phrase = SEARCH_PHRASES[p_idx];
            titles.push(format!("Google Search — {phrase} — Page {}", i % 97));
            urls.push(format!(
                "https://www.google.com/search?q={}&cid={:08x}&ref=organic",
                phrase.replace(' ', "+"),
                h & 0xFFFF_FFFF
            ));
            phrases.push(phrase);
        } else {
            titles.push(format!(
                "Analytics Portal Dashboard — Metric View #{:06} — Segment {}",
                i % 50_000,
                i % 19
            ));
            urls.push(format!(
                "https://analytics.example.org/projects/{}/events/{:08x}?tab=overview",
                (i * 7) % 4_096,
                h & 0xFFFF_FFFF
            ));
            phrases.push(if i % 11 == 0 {
                SEARCH_PHRASES[i % SEARCH_PHRASES.len()]
            } else {
                ""
            });
        }
    }

    let title_arr = StringArray::from_iter_values(titles.iter().map(String::as_str));
    let url_arr = StringArray::from_iter_values(urls.iter().map(String::as_str));
    let phrase_arr = StringArray::from(phrases);

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(watch_ids)),
            Arc::new(Int64Array::from(user_ids)),
            Arc::new(Int64Array::from(event_times)),
            Arc::new(Int32Array::from(event_dates)),
            Arc::new(Int32Array::from(adv_ids)),
            Arc::new(Int32Array::from(region_ids)),
            Arc::new(Int32Array::from(counter_ids)),
            Arc::new(title_arr),
            Arc::new(url_arr),
            Arc::new(phrase_arr),
        ],
    )?)
}
