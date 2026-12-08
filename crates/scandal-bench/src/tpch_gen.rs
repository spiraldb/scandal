//! Deterministic TPC-H (`SF=0.1` / `SF=1.0`, all 8 tables) and ClickBench SQL (`hits`)
//! Parquet (Zstd-3 + PageIndex) & Vortex dataset generator for Wave 6 DataFusion SQL benchmarks.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    ArrayRef as ArrowArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use futures::SinkExt;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use vortex_array::stream::ArrayStreamAdapter;
use vortex_arrow::ArrowSessionExt;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_session::VortexSession;

type GenResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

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

/// Deterministic TPC-H & ClickBench SQL dataset builder.
pub struct SqlDatasetGen;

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

const ORDER_PRIORITIES: [&str; 5] = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];

const SHIP_MODES: [&str; 7] = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"];

const DISC_RATES: [f64; 11] = [
    0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10,
];

const TAX_RATES: [f64; 9] = [0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08];

impl SqlDatasetGen {
    /// Ensures all 8 TPC-H tables at `scale_factor` (`0.1` or `1.0`) and ClickBench `hits`
    /// (`cb_rows`) exist under `base_cache_dir`, generating any missing Parquet/Vortex files.
    #[allow(dead_code)]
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
        let base_tag = if (scale_factor - 1.0).abs() < 1e-6 {
            "tpch_sf1_v3".to_owned()
        } else if (scale_factor - 0.1).abs() < 1e-6 {
            "tpch_sf01_v3".to_owned()
        } else if (scale_factor - 10.0).abs() < 1e-6
            && base_cache_dir
                .join("tpch_sf10/parquet/lineitem/_COMPLETE")
                .exists()
        {
            "tpch_sf10".to_owned()
        } else {
            format!("tpch_sf_{scale_factor:.2}_v3")
        };
        let sf_tag = if parquet_rg_rows == 122_880 {
            base_tag
        } else if parquet_rg_rows == 1_000_000 && (scale_factor - 1.0).abs() < 1e-6 {
            "tpch_sf1_rg1m".to_owned()
        } else {
            format!("{base_tag}_rg{parquet_rg_rows}")
        };
        let tpch_pq_dir = base_cache_dir.join(&sf_tag).join("parquet");
        let tpch_vx_dir = base_cache_dir.join(&sf_tag).join("vortex");
        std::fs::create_dir_all(&tpch_pq_dir)?;
        std::fs::create_dir_all(&tpch_vx_dir)?;

        let cb_tag = if cb_rows == 1_000_000 {
            "clickbench_sql".to_owned()
        } else {
            format!("clickbench_sql_{cb_rows}")
        };
        let cb_pq_dir = base_cache_dir.join(&cb_tag).join("parquet");
        let cb_vx_dir = base_cache_dir.join(&cb_tag).join("vortex");
        std::fs::create_dir_all(&cb_pq_dir)?;
        std::fs::create_dir_all(&cb_vx_dir)?;

        let num_suppliers = Self::scale_count(10_000, scale_factor);
        let num_customers = Self::scale_count(150_000, scale_factor);
        let num_parts = Self::scale_count(200_000, scale_factor);
        // Multiply by 7 so exact 1+2+3+4+5+6+7 = 28 lineitems per 7 orders averages 4.0000!
        let order_groups = Self::scale_count(1_500_000, scale_factor).div_ceil(7);
        let num_orders = order_groups * 7;
        let num_lineitems = order_groups * 28;
        let num_partsupp = num_parts * 4;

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

        // Reuse pre-generated sharded SF=10 dataset (`target/bench-data/tpch_sf10`) when present.
        if (scale_factor - 10.0).abs() < 1e-6 {
            let sf10_pq = base_cache_dir.join("tpch_sf10").join("parquet");
            let sf10_vx = base_cache_dir.join("tpch_sf10").join("vortex");
            let specs: [(&'static str, usize); 8] = [
                ("region", 5),
                ("nation", 25),
                ("supplier", num_suppliers),
                ("customer", num_customers),
                ("part", num_parts),
                ("partsupp", num_partsupp),
                ("orders", num_orders),
                ("lineitem", num_lineitems),
            ];
            let all_ready = specs.iter().all(|(name, _)| {
                sf10_pq.join(name).join("_COMPLETE").exists()
                    && sf10_vx.join(name).join("_COMPLETE").exists()
            });
            if all_ready {
                let tpch_tables = specs
                    .into_iter()
                    .map(|(name, row_count)| TableFiles {
                        name,
                        parquet_path: sf10_pq.join(name),
                        vortex_path: sf10_vx.join(name),
                        row_count,
                    })
                    .collect();
                return Ok(SqlBenchDatasets {
                    tpch_tables,
                    clickbench_hits,
                });
            }
        }

        let region = Self::ensure_table_chunked(
            &rt,
            vx_session,
            "region",
            &tpch_pq_dir,
            &tpch_vx_dir,
            5,
            8_192,
            1,
            |_| build_region_batch(),
        )?;
        let nation = Self::ensure_table_chunked(
            &rt,
            vx_session,
            "nation",
            &tpch_pq_dir,
            &tpch_vx_dir,
            25,
            8_192,
            1,
            |_| build_nation_batch(),
        )?;
        let supplier = Self::ensure_table_chunked(
            &rt,
            vx_session,
            "supplier",
            &tpch_pq_dir,
            &tpch_vx_dir,
            num_suppliers,
            65_536,
            1,
            |_| build_supplier_batch(num_suppliers),
        )?;
        let cust_chunk = 100_000usize;
        let customer = Self::ensure_table_chunked(
            &rt,
            vx_session,
            "customer",
            &tpch_pq_dir,
            &tpch_vx_dir,
            num_customers,
            65_536,
            num_customers.div_ceil(cust_chunk),
            |idx| {
                let pos = idx * cust_chunk;
                let end = (pos + cust_chunk).min(num_customers);
                build_customer_chunk(pos, end)
            },
        )?;
        let part_chunk = 100_000usize;
        let part = Self::ensure_table_chunked(
            &rt,
            vx_session,
            "part",
            &tpch_pq_dir,
            &tpch_vx_dir,
            num_parts,
            65_536,
            num_parts.div_ceil(part_chunk),
            |idx| {
                let pos = idx * part_chunk;
                let end = (pos + part_chunk).min(num_parts);
                build_part_chunk(pos, end)
            },
        )?;
        let ps_parts_per_chunk = 50_000usize;
        let partsupp = Self::ensure_table_chunked(
            &rt,
            vx_session,
            "partsupp",
            &tpch_pq_dir,
            &tpch_vx_dir,
            num_partsupp,
            100_000,
            num_parts.div_ceil(ps_parts_per_chunk),
            |idx| {
                let p_pos = idx * ps_parts_per_chunk;
                let p_end = (p_pos + ps_parts_per_chunk).min(num_parts);
                build_partsupp_chunk(p_pos, p_end, num_suppliers)
            },
        )?;
        let ord_chunk = 250_000usize;
        let orders = Self::ensure_table_chunked(
            &rt,
            vx_session,
            "orders",
            &tpch_pq_dir,
            &tpch_vx_dir,
            num_orders,
            parquet_rg_rows,
            num_orders.div_ceil(ord_chunk),
            |idx| {
                let pos = idx * ord_chunk;
                let end = (pos + ord_chunk).min(num_orders);
                build_orders_chunk(pos, end, num_orders, num_customers)
            },
        )?;
        // `70_000` orders (`10_000` 7-order groups) = exact `280_000` lineitems per chunk!
        let li_orders_per_chunk = 70_000usize;
        let lineitem = Self::ensure_table_chunked(
            &rt,
            vx_session,
            "lineitem",
            &tpch_pq_dir,
            &tpch_vx_dir,
            num_lineitems,
            parquet_rg_rows,
            num_orders.div_ceil(li_orders_per_chunk),
            |idx| {
                let ord_pos = idx * li_orders_per_chunk;
                let ord_end = (ord_pos + li_orders_per_chunk).min(num_orders);
                build_lineitem_chunk(ord_pos, ord_end, num_orders, num_parts, num_suppliers)
            },
        )?;

        Ok(SqlBenchDatasets {
            tpch_tables: vec![
                region, nation, supplier, customer, part, partsupp, orders, lineitem,
            ],
            clickbench_hits,
        })
    }

    fn scale_count(base_sf1: usize, sf: f64) -> usize {
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let n = ((base_sf1 as f64) * sf).round() as usize;
        n.max(1)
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

#[inline]
fn suppkey_for_part(partkey: i64, slot: i64, num_suppliers: i64) -> i64 {
    let step = (num_suppliers / 4).max(1) + 1;
    ((partkey - 1 + slot * step) % num_suppliers) + 1
}

#[inline]
fn order_date_days(ord_idx: usize, num_orders: usize) -> i32 {
    // Monotonic date trend across `1992-01-01` (`8035`) .. `1998-08-01` (`10439`) + tiny jitter
    // so date predicates (`Q1`, `Q3`, `Q5`, `Q6`, `Q12`) prune realistic RowGroup/zone prefixes!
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

fn build_region_batch() -> GenResult<RecordBatch> {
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

fn build_nation_batch() -> GenResult<RecordBatch> {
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

fn build_supplier_batch(num_suppliers: usize) -> GenResult<RecordBatch> {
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
    let skeys = Int64Array::from_iter_values((1..=num_suppliers).map(|k| k as i64));
    let names: Vec<String> = (1..=num_suppliers)
        .map(|k| format!("Supplier#{k:09}"))
        .collect();
    let snames = StringArray::from_iter_values(names.iter().map(String::as_str));
    let addrs: Vec<String> = (1..=num_suppliers)
        .map(|k| format!("SuppAddr#{k:07} Industrial Way #{}", (k * 17) % 500))
        .collect();
    let saddrs = StringArray::from_iter_values(addrs.iter().map(String::as_str));
    let nkey_vec: Vec<i32> = (0..num_suppliers)
        .map(|i| i32::try_from((i * 7 + 3) % 25).unwrap_or(0))
        .collect();
    let phones: Vec<String> = (1..=num_suppliers)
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
        (0..num_suppliers).map(|i| -900.0 + f64::from(i32::try_from(i % 10_900).unwrap_or(0))),
    );
    let comments = StringArray::from_iter_values((0..num_suppliers).map(|i| {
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

fn build_customer_chunk(pos: usize, end: usize) -> GenResult<RecordBatch> {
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

fn build_part_chunk(pos: usize, end: usize) -> GenResult<RecordBatch> {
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

    // Derive `p_mfgr`, `p_brand`, `p_type`, `p_size`, and `p_container` from independent SplitMix64
    // bit slices so multi-attribute predicates (`Q2`, `Q8`, `Q16`, `Q17`, `Q19`) stay uncorrelated!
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

    let pmfgrs_arr = StringArray::from(pmfgrs);
    let pbrands = StringArray::from_iter_values(brands.iter().map(String::as_str));
    let ptypes_arr = StringArray::from(ptypes);
    let psizes_arr = Int32Array::from(psizes);
    let pcontainers_arr = StringArray::from(pcontainers);

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(pkeys),
            Arc::new(pnames),
            Arc::new(pmfgrs_arr),
            Arc::new(pbrands),
            Arc::new(ptypes_arr),
            Arc::new(psizes_arr),
            Arc::new(pcontainers_arr),
        ],
    )?)
}

fn build_partsupp_chunk(
    p_pos: usize,
    p_end: usize,
    num_suppliers: usize,
) -> GenResult<RecordBatch> {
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
) -> GenResult<RecordBatch> {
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
        // In TPC-H, every 3rd customer has 0 orders; map orders onto non-divisible-by-3 custkeys!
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
    let oprio = StringArray::from_iter_values((pos..end).map(|i| ORDER_PRIORITIES[(i * 3) % 5]));
    let sprio = Int32Array::from_iter_values((pos..end).map(|_| 0));
    let oyear =
        Int32Array::from_iter_values(odate_vec.iter().map(|&d| 1992 + (d - 8_035).max(0) / 365));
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
) -> GenResult<RecordBatch> {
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
        // Every 20th 7-item order gets heavy quantities (`44..=50`) so `SUM(l_quantity) > 300` for Q18!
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
            lstats.push(if sdate <= 9_300 { "F" } else { "O" });
            sdates.push(sdate);
            cdates.push(cdate);
            rdates.push(rdate);
            sinstr.push(if (seed & 3) == 0 {
                "DELIVER IN PERSON"
            } else {
                "NONE"
            });
            smodes.push(SHIP_MODES[usize::try_from((seed >> 8) % 7).unwrap_or(0)]);
        }
    }

    let rflags_arr: ArrowArrayRef = Arc::new(StringArray::from(rflags));
    let lstats_arr: ArrowArrayRef = Arc::new(StringArray::from(lstats));
    let sinstr_arr: ArrowArrayRef = Arc::new(StringArray::from(sinstr));
    let smodes_arr: ArrowArrayRef = Arc::new(StringArray::from(smodes));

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
            rflags_arr,
            lstats_arr,
            Arc::new(Int32Array::from(sdates)),
            Arc::new(Int32Array::from(cdates)),
            Arc::new(Int32Array::from(rdates)),
            sinstr_arr,
            smodes_arr,
        ],
    )?)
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
