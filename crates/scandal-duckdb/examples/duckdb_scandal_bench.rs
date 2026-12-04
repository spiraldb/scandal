use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::time::Instant;

use duckdb::Connection;
use scandal_duckdb::register_scandal_functions;

fn bench_query<F: FnMut() -> i64>(iters: usize, mut f: F) -> (f64, i64) {
    let mut best_ms = f64::MAX;
    let mut val = 0;
    for _ in 0..iters {
        let t0 = Instant::now();
        val = f();
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        if ms < best_ms {
            best_ms = ms;
        }
    }
    (best_ms, val)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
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
        eprintln!("Creating native .duckdb table...");
        conn.execute_batch(&format!(
            "CREATE TABLE lineitem AS SELECT * FROM read_parquet('{}'); \
             CREATE TABLE part AS SELECT * FROM read_parquet('{}');",
            pq_li.display(),
            pq_part.display()
        ))?;
    }

    // Step 4: .duckdb v1.5.2 Format Recon
    let mut hdr = [0u8; 64];
    if let Ok(mut f) = File::open(&duckdb_file) {
        let _ = f.read(&mut hdr);
        println!(
            "=== .duckdb v1.5.2 Header (64B) ===\nmagic_at_8: {:?}, bytes[0..32]: {:02x?}",
            std::str::from_utf8(&hdr[8..12]).unwrap_or("?"),
            &hdr[0..32]
        );
    }
    {
        let mut stmt = conn.prepare(
            "SELECT column_name, segment_type, compression, SUM(count) AS rows \
             FROM pragma_storage_info('lineitem') \
             GROUP BY column_name, segment_type, compression \
             ORDER BY column_name LIMIT 12",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
            ))
        })?;
        println!("=== PRAGMA storage_info('lineitem') (sample) ===");
        for r in rows {
            let (col, seg, comp, cnt) = r?;
            println!("  {col:18} {seg:10} {comp:14} rows={cnt}");
        }
    }

    let pq_li_s = pq_li.display().to_string();
    let vx_li_s = vx_li.display().to_string();
    let pq_part_s = pq_part.display().to_string();
    let vx_part_s = vx_part.display().to_string();

    let queries: Vec<(&str, String, String, String, String)> = vec![
        (
            "Q1 (7-col agg)",
            format!(
                "SELECT CAST(SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS BIGINT) \
                 FROM (SELECT l_returnflag, l_linestatus, SUM(l_quantity), SUM(l_extendedprice), \
                              SUM(l_extendedprice * (1 - l_discount)) AS l_extendedprice, \
                              AVG(l_discount) AS l_discount, AVG(l_tax) AS l_tax, COUNT(*) \
                       FROM read_parquet('{pq_li_s}') WHERE l_shipdate <= 10471 \
                       GROUP BY l_returnflag, l_linestatus)"
            ),
            "SELECT CAST(SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS BIGINT) \
             FROM (SELECT l_returnflag, l_linestatus, SUM(l_quantity), SUM(l_extendedprice), \
                          SUM(l_extendedprice * (1 - l_discount)) AS l_extendedprice, \
                          AVG(l_discount) AS l_discount, AVG(l_tax) AS l_tax, COUNT(*) \
                   FROM lineitem WHERE l_shipdate <= 10471 \
                   GROUP BY l_returnflag, l_linestatus)"
                .to_string(),
            format!(
                "SELECT CAST(SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS BIGINT) \
                 FROM (SELECT l_returnflag, l_linestatus, SUM(l_quantity), SUM(l_extendedprice), \
                              SUM(l_extendedprice * (1 - l_discount)) AS l_extendedprice, \
                              AVG(l_discount) AS l_discount, AVG(l_tax) AS l_tax, COUNT(*) \
                       FROM scandal_parquet('{pq_li_s}') WHERE l_shipdate <= 10471 \
                       GROUP BY l_returnflag, l_linestatus)"
            ),
            format!(
                "SELECT CAST(SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS BIGINT) \
                 FROM (SELECT l_returnflag, l_linestatus, SUM(l_quantity), SUM(l_extendedprice), \
                              SUM(l_extendedprice * (1 - l_discount)) AS l_extendedprice, \
                              AVG(l_discount) AS l_discount, AVG(l_tax) AS l_tax, COUNT(*) \
                       FROM scandal_vortex('{vx_li_s}') WHERE l_shipdate <= 10471 \
                       GROUP BY l_returnflag, l_linestatus)"
            ),
        ),
        (
            "Q6 (1.9% filter)",
            format!(
                "SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM read_parquet('{pq_li_s}') \
                 WHERE l_shipdate >= 8766 AND l_shipdate < 9131 AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"
            ),
            "SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM lineitem \
             WHERE l_shipdate >= 8766 AND l_shipdate < 9131 AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"
                .to_string(),
            format!(
                "SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM scandal_parquet('{pq_li_s}', \
                 filter := 'l_shipdate >= 8766 AND l_shipdate < 9131 AND l_discount >= 0.05 AND l_discount <= 0.07 AND l_quantity < 24')"
            ),
            format!(
                "SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM scandal_vortex('{vx_li_s}', \
                 filter := 'l_shipdate >= 8766 AND l_shipdate < 9131 AND l_discount >= 0.05 AND l_discount <= 0.07 AND l_quantity < 24')"
            ),
        ),
        (
            "Range (orderkey)",
            format!("SELECT COUNT(*) FROM read_parquet('{pq_li_s}') WHERE l_orderkey BETWEEN 100000 AND 120000"),
            "SELECT COUNT(*) FROM lineitem WHERE l_orderkey BETWEEN 100000 AND 120000".to_string(),
            format!("SELECT COUNT(*) FROM scandal_parquet('{pq_li_s}', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"),
            format!("SELECT COUNT(*) FROM scandal_vortex('{vx_li_s}', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"),
        ),
        (
            "Wide 2-col proj",
            format!("SELECT SUM(l_orderkey + l_partkey) FROM read_parquet('{pq_li_s}') WHERE l_orderkey BETWEEN 100000 AND 120000"),
            "SELECT SUM(l_orderkey + l_partkey) FROM lineitem WHERE l_orderkey BETWEEN 100000 AND 120000".to_string(),
            format!("SELECT SUM(l_orderkey + l_partkey) FROM scandal_parquet('{pq_li_s}', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"),
            format!("SELECT SUM(l_orderkey + l_partkey) FROM scandal_vortex('{vx_li_s}', filter := 'l_orderkey >= 100000 AND l_orderkey <= 120000')"),
        ),
        (
            "Q14 (li ⋈ part)",
            format!(
                "SELECT COUNT(*) FROM read_parquet('{pq_li_s}') l JOIN read_parquet('{pq_part_s}') p ON l.l_partkey = p.p_partkey \
                 WHERE l.l_shipdate >= 9009 AND l.l_shipdate < 9039"
            ),
            "SELECT COUNT(*) FROM lineitem l JOIN part p ON l.l_partkey = p.p_partkey \
             WHERE l.l_shipdate >= 9009 AND l.l_shipdate < 9039"
                .to_string(),
            format!(
                "SELECT COUNT(*) FROM scandal_parquet('{pq_li_s}') l JOIN scandal_parquet('{pq_part_s}') p ON l.l_partkey = p.p_partkey \
                 WHERE l.l_shipdate >= 9009 AND l.l_shipdate < 9039"
            ),
            format!(
                "SELECT COUNT(*) FROM scandal_vortex('{vx_li_s}') l JOIN scandal_vortex('{vx_part_s}') p ON l.l_partkey = p.p_partkey \
                 WHERE l.l_shipdate >= 9009 AND l.l_shipdate < 9039"
            ),
        ),
    ];

    println!("\n=== DuckDB v1.5.2 (PRAGMA threads=16, NVMe, iters=3 best ms) ===");
    println!(
        "{:<18} | {:>10} | {:>10} | {:>10} | {:>10}",
        "Query", "duckdb-pq", "duckdb-db", "scandal-pq", "scandal-vx"
    );
    println!("{}", "-".repeat(70));
    for (name, q_pq, q_db, q_spq, q_svx) in queries {
        let run =
            |sql: &str| -> Result<i64, duckdb::Error> { conn.query_row(sql, [], |r| r.get(0)) };
        let (t_pq, v_pq) = bench_query(3, || run(&q_pq).unwrap_or(-1));
        let (t_db, v_db) = bench_query(3, || run(&q_db).unwrap_or(-1));
        let (t_spq, v_spq) = bench_query(3, || run(&q_spq).unwrap_or(-1));
        let (t_svx, v_svx) = bench_query(3, || run(&q_svx).unwrap_or(-1));
        assert!(v_pq > 0, "{name} returned non-positive result");
        assert_eq!(v_pq, v_db);
        assert_eq!(v_pq, v_spq);
        assert_eq!(v_pq, v_svx);
        println!(
            "{:<18} | {:>7.2} ms | {:>7.2} ms | {:>7.2} ms | {:>7.2} ms",
            name, t_pq, t_db, t_spq, t_svx
        );
    }

    Ok(())
}
