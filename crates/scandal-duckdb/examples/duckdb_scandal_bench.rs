//! 5-Way DuckDB v1.5.2 Storage & Engine Head-to-Head Benchmark (`6M`-row `tpch_sf1`, NVMe, 16 threads):
//! 1. `duckdb-db`: Native DuckDB scanning its own `.duckdb` table (`SELECT ... FROM lineitem`)
//! 2. `duckdb-pq`: Native DuckDB `read_parquet('.../lineitem.parquet')`
//! 3. `scandal-db`: DuckDB scanning `.duckdb` via `scandal_duckdb('.../tpch_sf1.duckdb', 'lineitem')`
//! 4. `scandal-pq`: DuckDB scanning `.parquet` via `scandal_parquet('.../lineitem.parquet')`
//! 5. `scandal-vx`: DuckDB scanning `.vortex` via `scandal_vortex('.../lineitem.vortex')`

use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use arrow_array::Int64Array;
use duckdb::Connection;
use scandal::compile::{Blueprint, EvidenceEvaluator};
use scandal::host::{HostIoDriver, LocalFileDriver, SyncPullScanner};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::kernel::CoalesceConfig;
use scandal::plan::{
    ColMask, CompareOperator, FieldId, FloatOrder, IoCx, ScalarCompareMode, bound,
};
use scandal::scan::{OrderMode, Progress, Scan};
use scandal_duckdb::register_scandal_functions;
use scandal_duckdb_format::DuckDbDatabase;
use vortex_array::scalar::Scalar;
use vortex_session::VortexSession;

struct QuerySpec {
    name: &'static str,
    sql_duckdb_db: String,
    sql_duckdb_pq: String,
    sql_scandal_db: String,
    sql_scandal_pq: String,
    sql_scandal_vx: String,
}

fn bench_query<F: FnMut() -> Result<i64, duckdb::Error>>(
    iters: usize,
    mut f: F,
) -> Result<(f64, f64, i64), duckdb::Error> {
    // Untimed warmup pass (warms OS page cache and table metadata identically across all 5 engines).
    let warmup_val = f()?;
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let v = f()?;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(
            v, warmup_val,
            "non-deterministic query output across iterations"
        );
        samples.push(ms);
    }
    samples.sort_by(f64::total_cmp);
    let best_ms = samples[0];
    let med_ms = samples[samples.len() / 2];
    Ok((med_ms, best_ms, warmup_val))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .ok_or("missing parent")?
        .parent()
        .ok_or("missing workspace root")?;
    let pq_li = root.join("target/bench-data/tpch_sf1/parquet/lineitem.parquet");
    let vx_li = root.join("target/bench-data/tpch_sf1/vortex/lineitem.vortex");
    let pq_part = root.join("target/bench-data/tpch_sf1/parquet/part.parquet");
    let vx_part = root.join("target/bench-data/tpch_sf1/vortex/part.vortex");
    let duckdb_file = root.join("target/bench-data/tpch_sf1/tpch_sf1.duckdb");

    let need_create = !duckdb_file.exists();
    let conn = Connection::open(&duckdb_file)?;
    conn.execute_batch("PRAGMA threads=16;")?;
    register_scandal_functions(&conn)?;

    if need_create {
        eprintln!("Creating native .duckdb tables (lineitem + part)...");
        conn.execute_batch(&format!(
            "CREATE TABLE lineitem AS SELECT * FROM read_parquet('{}'); \
             CREATE TABLE part AS SELECT * FROM read_parquet('{}'); \
             CHECKPOINT;",
            pq_li.display(),
            pq_part.display()
        ))?;
    } else {
        conn.execute_batch("CHECKPOINT;")?;
    }

    let mut hdr = [0u8; 64];
    if let Ok(mut f) = File::open(&duckdb_file) {
        let _ = f.read(&mut hdr);
        println!(
            "=== .duckdb v1.5.2 Header (64B) ===\n  magic_at_8: {:?}, file_size: {:.2} MiB",
            std::str::from_utf8(&hdr[8..12]).unwrap_or("?"),
            (std::fs::metadata(&duckdb_file)?.len() as f64) / (1024.0 * 1024.0),
        );
    }

    let db_s = duckdb_file.display().to_string();
    let pq_li_s = pq_li.display().to_string();
    let vx_li_s = vx_li.display().to_string();
    let pq_part_s = pq_part.display().to_string();
    let vx_part_s = vx_part.display().to_string();

    let q1_wrap = |src: &str| {
        format!(
            "SELECT CAST(SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS BIGINT) \
             FROM (SELECT l_returnflag, l_linestatus, SUM(l_quantity), SUM(l_extendedprice), \
                          SUM(l_extendedprice * (1 - l_discount)) AS l_extendedprice, \
                          AVG(l_discount) AS l_discount, AVG(l_tax) AS l_tax, COUNT(*) \
                   FROM {src} WHERE l_shipdate <= 10471 \
                   GROUP BY l_returnflag, l_linestatus)"
        )
    };
    let q6_filter = "l_shipdate >= 8766 AND l_shipdate < 9131 AND l_discount >= 0.05 AND l_discount <= 0.07 AND l_quantity < 24";

    let queries = vec![
        QuerySpec {
            name: "Q1 (7-col agg)",
            sql_duckdb_db: q1_wrap("lineitem"),
            sql_duckdb_pq: q1_wrap(&format!("read_parquet('{pq_li_s}')")),
            sql_scandal_db: q1_wrap(&format!(
                "scandal_duckdb('{db_s}', 'lineitem', filter := 'l_shipdate <= 10471')"
            )),
            sql_scandal_pq: q1_wrap(&format!(
                "scandal_parquet('{pq_li_s}', filter := 'l_shipdate <= 10471')"
            )),
            sql_scandal_vx: q1_wrap(&format!(
                "scandal_vortex('{vx_li_s}', filter := 'l_shipdate <= 10471')"
            )),
        },
        QuerySpec {
            name: "Q6 (1.9% filter)",
            sql_duckdb_db: format!(
                "SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM lineitem WHERE {q6_filter}"
            ),
            sql_duckdb_pq: format!(
                "SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM read_parquet('{pq_li_s}') WHERE {q6_filter}"
            ),
            sql_scandal_db: format!(
                "SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM scandal_duckdb('{db_s}', 'lineitem', filter := '{q6_filter}')"
            ),
            sql_scandal_pq: format!(
                "SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM scandal_parquet('{pq_li_s}', filter := '{q6_filter}')"
            ),
            sql_scandal_vx: format!(
                "SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM scandal_vortex('{vx_li_s}', filter := '{q6_filter}')"
            ),
        },
        QuerySpec {
            name: "Range (orderkey)",
            sql_duckdb_db: "SELECT COUNT(*) FROM lineitem WHERE l_orderkey BETWEEN 100000 AND 120000"
                .to_string(),
            sql_duckdb_pq: format!(
                "SELECT COUNT(*) FROM read_parquet('{pq_li_s}') WHERE l_orderkey BETWEEN 100000 AND 120000"
            ),
            sql_scandal_db: format!(
                "SELECT COUNT(*) FROM scandal_duckdb('{db_s}', 'lineitem', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"
            ),
            sql_scandal_pq: format!(
                "SELECT COUNT(*) FROM scandal_parquet('{pq_li_s}', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"
            ),
            sql_scandal_vx: format!(
                "SELECT COUNT(*) FROM scandal_vortex('{vx_li_s}', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"
            ),
        },
        QuerySpec {
            name: "Wide 2-col proj",
            sql_duckdb_db:
                "SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM lineitem WHERE l_orderkey BETWEEN 100000 AND 120000"
                    .to_string(),
            sql_duckdb_pq: format!(
                "SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM read_parquet('{pq_li_s}') WHERE l_orderkey BETWEEN 100000 AND 120000"
            ),
            sql_scandal_db: format!(
                "SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM scandal_duckdb('{db_s}', 'lineitem', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"
            ),
            sql_scandal_pq: format!(
                "SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM scandal_parquet('{pq_li_s}', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"
            ),
            sql_scandal_vx: format!(
                "SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM scandal_vortex('{vx_li_s}', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"
            ),
        },
        QuerySpec {
            name: "Q14 (li ⋈ part)",
            sql_duckdb_db:
                "SELECT COUNT(*) FROM lineitem l JOIN part p ON l.l_partkey = p.p_partkey WHERE l.l_shipdate >= 9009 AND l.l_shipdate < 9039"
                    .to_string(),
            sql_duckdb_pq: format!(
                "SELECT COUNT(*) FROM read_parquet('{pq_li_s}') l JOIN read_parquet('{pq_part_s}') p ON l.l_partkey = p.p_partkey WHERE l.l_shipdate >= 9009 AND l.l_shipdate < 9039"
            ),
            sql_scandal_db: format!(
                "SELECT COUNT(*) FROM scandal_duckdb('{db_s}', 'lineitem', filter := 'l_shipdate >= 9009 AND l_shipdate < 9039') l JOIN scandal_duckdb('{db_s}', 'part') p ON l.l_partkey = p.p_partkey"
            ),
            sql_scandal_pq: format!(
                "SELECT COUNT(*) FROM scandal_parquet('{pq_li_s}', filter := 'l_shipdate >= 9009 AND l_shipdate < 9039') l JOIN scandal_parquet('{pq_part_s}') p ON l.l_partkey = p.p_partkey"
            ),
            sql_scandal_vx: format!(
                "SELECT COUNT(*) FROM scandal_vortex('{vx_li_s}', filter := 'l_shipdate >= 9009 AND l_shipdate < 9039') l JOIN scandal_vortex('{vx_part_s}') p ON l.l_partkey = p.p_partkey"
            ),
        },
    ];

    let iters = 5usize;
    println!(
        "\n=== DuckDB v1.5.2 5-Way Storage & Scan Benchmark (PRAGMA threads=16, NVMe, iters={iters}, med / best ms) ==="
    );
    println!(
        "{:<17} | {:>15} | {:>15} | {:>15} | {:>15} | {:>15} | {:>11}",
        "Query", "duckdb-db", "duckdb-pq", "scandal-db", "scandal-pq", "scandal-vx", "sc-db/dk-db"
    );
    println!("{}", "-".repeat(121));

    let mut sum_dk_db = 0.0;
    let mut sum_dk_pq = 0.0;
    let mut sum_sc_db = 0.0;
    let mut sum_sc_pq = 0.0;
    let mut sum_sc_vx = 0.0;

    for q in &queries {
        let run =
            |sql: &str| -> Result<i64, duckdb::Error> { conn.query_row(sql, [], |r| r.get(0)) };
        let (m_ddb, b_ddb, v_ddb) = bench_query(iters, || run(&q.sql_duckdb_db))?;
        let (m_dpq, b_dpq, v_dpq) = bench_query(iters, || run(&q.sql_duckdb_pq))?;
        let (m_sdb, b_sdb, v_sdb) = bench_query(iters, || run(&q.sql_scandal_db))?;
        let (m_spq, b_spq, v_spq) = bench_query(iters, || run(&q.sql_scandal_pq))?;
        let (m_svx, b_svx, v_svx) = bench_query(iters, || run(&q.sql_scandal_vx))?;

        assert!(v_ddb > 0, "{} returned non-positive result", q.name);
        assert_eq!(v_ddb, v_dpq, "{} duckdb-pq parity mismatch", q.name);
        assert_eq!(v_ddb, v_sdb, "{} scandal-db parity mismatch", q.name);
        assert_eq!(v_ddb, v_spq, "{} scandal-pq parity mismatch", q.name);
        assert_eq!(v_ddb, v_svx, "{} scandal-vx parity mismatch", q.name);

        sum_dk_db += m_ddb;
        sum_dk_pq += m_dpq;
        sum_sc_db += m_sdb;
        sum_sc_pq += m_spq;
        sum_sc_vx += m_svx;

        println!(
            "{:<17} | {:>6.2}/{:>5.2} ms | {:>6.2}/{:>5.2} ms | {:>6.2}/{:>5.2} ms | {:>6.2}/{:>5.2} ms | {:>6.2}/{:>5.2} ms | {:>9.2}x",
            q.name,
            m_ddb,
            b_ddb,
            m_dpq,
            b_dpq,
            m_sdb,
            b_sdb,
            m_spq,
            b_spq,
            m_svx,
            b_svx,
            m_ddb / m_sdb,
        );
    }
    println!("{}", "-".repeat(121));
    println!(
        "{:<17} | {:>12.2} ms | {:>12.2} ms | {:>12.2} ms | {:>12.2} ms | {:>12.2} ms | {:>9.2}x",
        "TOTAL (med_ms)",
        sum_dk_db,
        sum_dk_pq,
        sum_sc_db,
        sum_sc_pq,
        sum_sc_vx,
        sum_dk_db / sum_sc_db,
    );

    // Section 2: Direct pure-Rust `scandal::Scan` over `.duckdb` (bypassing C `VTab` DataChunk FFI)
    run_direct_scandal_vs_duckdb(&conn, &duckdb_file, iters)?;

    Ok(())
}

fn run_direct_scandal_vs_duckdb(
    conn: &Connection,
    duckdb_file: &Path,
    iters: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    use vortex::VortexSessionDefault;
    let session = VortexSession::default();
    vortex_file::register_default_encodings(&session);
    vortex_temporal::initialize(&session);
    EvidenceEvaluator::register_rules(&session);

    let file = Arc::new(File::open(duckdb_file)?);
    let file_len = file.metadata()?.len();
    let open_sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj_id = open_sched.register(ObjectSpec::new(
        ObjectIdentity::named(duckdb_file.to_string_lossy().as_ref()),
        16,
        Some(CoalesceConfig::nvme()),
        Some(file_len),
    ));
    let open_drv = LocalFileDriver::new();
    open_drv.insert(obj_id, Arc::clone(&file), file_len);
    let scope = open_sched.scope();
    let mut io_sess = open_sched.session(&scope);
    let mut io_cx = IoCx::new(&open_sched, &mut io_sess, Some(&scope));

    let db = {
        let mut pinned = Box::pin(DuckDbDatabase::open(obj_id, &mut io_cx));
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            match pinned.as_mut().poll(&mut cx) {
                Poll::Ready(res) => break res?,
                Poll::Pending => {
                    let _ = open_drv.drive_sync(&open_sched, 64);
                }
            }
        }
    };
    let li_plan = db.table_plan("lineitem")?;
    let dtype = li_plan.dtype().clone();

    println!(
        "\n=== Direct Pure-Rust `scandal::Scan(.duckdb)` vs `duckdb-db` (Isolating C VTab FFI Overhead) ==="
    );
    println!(
        "{:<22} | {:>15} | {:>15} | {:>11}",
        "Case", "duckdb-db", "direct-scandal", "speedup"
    );
    println!("{}", "-".repeat(72));

    // 1. Range COUNT(*) (`l_orderkey BETWEEN 100000 AND 120000`)
    let range_expr = bound::and_collect([
        bound::compare_with_mode(
            CompareOperator::Gte,
            ScalarCompareMode::new(FloatOrder::TotalOrder),
            bound::col("l_orderkey", dtype.clone()),
            bound::lit(Scalar::from(100_000_i64)),
        ),
        bound::compare_with_mode(
            CompareOperator::Lte,
            ScalarCompareMode::new(FloatOrder::TotalOrder),
            bound::col("l_orderkey", dtype.clone()),
            bound::lit(Scalar::from(120_000_i64)),
        ),
    ]);
    let bp_range = Arc::new(Blueprint::compile(
        &dtype,
        range_expr.clone(),
        ColMask::from_indices(vec![]),
    )?);

    let (m_dk_rng, b_dk_rng, v_dk_rng) = bench_query(iters, || {
        conn.query_row(
            "SELECT COUNT(*) FROM lineitem WHERE l_orderkey BETWEEN 100000 AND 120000",
            [],
            |r| r.get(0),
        )
    })?;
    let (m_sc_rng, b_sc_rng, v_sc_rng) = bench_query(iters, || {
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let oid = sched.register(ObjectSpec::new(
            ObjectIdentity::named(duckdb_file.to_string_lossy().as_ref()),
            16,
            Some(CoalesceConfig::nvme()),
            Some(file_len),
        ));
        debug_assert_eq!(oid, obj_id);
        let drv = LocalFileDriver::new();
        drv.insert(oid, Arc::clone(&file), file_len);
        let scan = Scan::open_with_scheduler(
            Arc::clone(&li_plan),
            Arc::clone(&bp_range),
            Arc::clone(&sched),
            OrderMode::Unordered,
        )
        .with_session(session.clone());
        let mut w = scan.worker();
        let mut total = 0_i64;
        let mut tick = 1_000_u64;
        loop {
            tick += 250;
            match w.step(tick).expect("step") {
                Progress::Batch(arr) => total += arr.len() as i64,
                Progress::Yield | Progress::Blocked(_) => {
                    let _ = drv.drive_sync(&sched, 32);
                }
                Progress::Done => break,
            }
        }
        Ok(total)
    })?;
    assert_eq!(v_dk_rng, v_sc_rng);
    println!(
        "{:<22} | {:>6.2}/{:>5.2} ms | {:>6.2}/{:>5.2} ms | {:>9.2}x",
        "Range COUNT(*)",
        m_dk_rng,
        b_dk_rng,
        m_sc_rng,
        b_sc_rng,
        m_dk_rng / m_sc_rng,
    );

    // 2. Wide 2-col projection (`SUM(l_orderkey + l_partkey)` where `l_orderkey BETWEEN 100000 AND 120000`)
    let bp_wide = Arc::new(Blueprint::compile(
        &dtype,
        range_expr,
        ColMask::from_indices(vec![FieldId(0), FieldId(1)]),
    )?);
    let (m_dk_wide, b_dk_wide, v_dk_wide) = bench_query(iters, || {
        conn.query_row(
            "SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM lineitem WHERE l_orderkey BETWEEN 100000 AND 120000",
            [],
            |r| r.get(0),
        )
    })?;
    let (m_sc_wide, b_sc_wide, v_sc_wide) = bench_query(iters, || {
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let oid = sched.register(ObjectSpec::new(
            ObjectIdentity::named(duckdb_file.to_string_lossy().as_ref()),
            16,
            Some(CoalesceConfig::nvme()),
            Some(file_len),
        ));
        let drv = LocalFileDriver::new();
        drv.insert(oid, Arc::clone(&file), file_len);
        let io_drv: Arc<dyn HostIoDriver> = Arc::new(drv);
        let scan = Arc::new(
            Scan::open_with_scheduler(
                Arc::clone(&li_plan),
                Arc::clone(&bp_wide),
                sched,
                OrderMode::Unordered,
            )
            .with_session(session.clone()),
        );
        let mut pull = SyncPullScanner::new(scan, 1, io_drv);
        let mut sum = 0_i64;
        while let Some(rb) = pull.next_batch().expect("batch") {
            let c0 = rb
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64");
            let c1 = rb
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64");
            for (&a, &b) in c0.values().iter().zip(c1.values().iter()) {
                sum += a + b;
            }
        }
        Ok(sum)
    })?;
    assert_eq!(v_dk_wide, v_sc_wide);
    println!(
        "{:<22} | {:>6.2}/{:>5.2} ms | {:>6.2}/{:>5.2} ms | {:>9.2}x",
        "Wide 2-col SUM",
        m_dk_wide,
        b_dk_wide,
        m_sc_wide,
        b_sc_wide,
        m_dk_wide / m_sc_wide,
    );

    Ok(())
}
