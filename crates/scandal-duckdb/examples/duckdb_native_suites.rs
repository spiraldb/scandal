//! DuckDB v2.0 Full SQL Suites (TPC-H SF=1 22q & ClickBench 43q, NVMe)
//! comparing:
//! 1. Native DuckDB (`.duckdb` native storage)
//! 2. Native DuckDB (`read_parquet`)
//! 3. DuckDB + Scandal (`read_vortex` with Scandal sans-IO engine)

use std::path::{Path, PathBuf};
use std::time::Instant;

use scandal_duckdb::{ConnectionRef, Database};
use vortex_error::{VortexResult, vortex_err};

fn bench_root() -> VortexResult<PathBuf> {
    std::env::var("VORTEX_BENCH_DIR")
        .map(PathBuf::from)
        .map_err(|_| {
            vortex_err!(
                "VORTEX_BENCH_DIR must be set (e.g., VORTEX_BENCH_DIR=/path/to/vortex/vortex-bench)"
            )
        })
}

fn run_query(conn: &ConnectionRef, sql: &str) -> VortexResult<u64> {
    let result = conn.query(sql)?;
    let mut rows = 0u64;
    for chunk in result {
        rows += chunk.len();
    }
    Ok(rows)
}

fn bench_query(conn: &ConnectionRef, sql: &str, iters: usize) -> VortexResult<(f64, u64)> {
    let warmup_rows = run_query(conn, sql)?;
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let rows = run_query(conn, sql)?;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(rows, warmup_rows, "non-deterministic row count");
        samples.push(ms);
    }
    samples.sort_by(f64::total_cmp);
    Ok((samples[samples.len() / 2], warmup_rows))
}

fn load_tpch_queries(dir: &Path) -> VortexResult<Vec<(usize, String)>> {
    let mut out = Vec::with_capacity(22);
    for q in 1..=22 {
        let p = dir.join(format!("q{q}.sql"));
        let sql =
            std::fs::read_to_string(&p).map_err(|e| vortex_err!("read {}: {e}", p.display()))?;
        out.push((q, sql));
    }
    Ok(out)
}

fn load_clickbench_queries(path: &Path) -> VortexResult<Vec<(usize, String)>> {
    let raw =
        std::fs::read_to_string(path).map_err(|e| vortex_err!("read {}: {e}", path.display()))?;
    let queries = raw
        .lines()
        .map(|l| l.split("--").next().unwrap_or(l))
        .collect::<Vec<_>>()
        .join("\n")
        .replace("OCTET_LENGTH(\"URL\")", "STRLEN(\"URL\")")
        .replace("OCTET_LENGTH(\"Referer\")", "STRLEN(\"Referer\")")
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .enumerate()
        .collect();
    Ok(queries)
}

fn run_tpch(bench_root: &Path, iters: usize) -> VortexResult<()> {
    let pq_dir = bench_root.join("data/tpch/1.0/parquet");
    let vx_dir = bench_root.join("data/tpch/1.0/vortex-file-compressed");
    let sql_dir = bench_root.join("sql/tpch");
    let queries = load_tpch_queries(&sql_dir)?;
    let tables = [
        "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
    ];

    let tmp_dir = tempfile::tempdir().map_err(|e| vortex_err!("tempdir: {e}"))?;
    let db_path = tmp_dir.path().join("tpch_sf1_native.duckdb");

    // 1. Native .duckdb
    let db_native = Database::open(&db_path)?;
    let conn_native = db_native.connect()?;
    for t in tables {
        let p = pq_dir.join(format!("{t}_0001.parquet"));
        conn_native.query(&format!(
            "CREATE TABLE {t} AS SELECT * FROM read_parquet('{}');",
            p.display()
        ))?;
    }
    conn_native.query("CHECKPOINT;")?;

    // 2. Native read_parquet
    let db_pq = Database::open_in_memory()?;
    let conn_pq = db_pq.connect()?;
    for t in tables {
        let p = pq_dir.join(format!("{t}_0001.parquet"));
        conn_pq.query(&format!(
            "CREATE VIEW {t} AS SELECT * FROM read_parquet('{}');",
            p.display()
        ))?;
    }

    // 3. DuckDB + Scandal (Vortex)
    scandal_duckdb::set_scan_mode(scandal_duckdb::ScanEngineMode::V3Opt);
    let db_vx = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db_vx)?;
    let conn_vx = db_vx.connect()?;
    for t in tables {
        let p = vx_dir.join(format!("{t}_0001.vortex"));
        conn_vx.query(&format!(
            "CREATE VIEW {t} AS SELECT * FROM read_vortex('{}');",
            p.display()
        ))?;
    }

    println!("\n=== DuckDB v2.0 TPC-H SF=1 (22q, NVMe, iters={iters}, med ms) ===");
    println!(
        "{:<5} | {:>10} | {:>10} | {:>10} | {:>8} | {:>8}",
        "query", "dk-db ms", "dk-pq ms", "sc-vx ms", "vx/pq", "vx/db"
    );
    println!("{}", "-".repeat(66));

    let (mut s_db, mut s_pq, mut s_vx) = (0.0, 0.0, 0.0);
    let (mut l_db, mut l_pq, mut l_vx) = (0.0, 0.0, 0.0);
    let mut wins_vs_pq = 0usize;
    for (q, sql) in &queries {
        let (m_db, r_db) = bench_query(&conn_native, sql, iters)?;
        let (m_pq, r_pq) = bench_query(&conn_pq, sql, iters)?;
        let (m_vx, r_vx) = bench_query(&conn_vx, sql, iters)?;
        assert_eq!(r_db, r_pq, "Q{q} row mismatch db vs pq");
        assert_eq!(r_db, r_vx, "Q{q} row mismatch db vs vx");
        s_db += m_db;
        s_pq += m_pq;
        s_vx += m_vx;
        l_db += m_db.max(0.001).ln();
        l_pq += m_pq.max(0.001).ln();
        l_vx += m_vx.max(0.001).ln();
        if m_vx < m_pq {
            wins_vs_pq += 1;
        }
        println!(
            "Q{q:<4} | {:>10.2} | {:>10.2} | {:>10.2} | {:>7.2}x | {:>7.2}x",
            m_db,
            m_pq,
            m_vx,
            m_pq / m_vx,
            m_db / m_vx,
        );
    }
    let n = queries.len() as f64;
    let (g_db, g_pq, g_vx) = ((l_db / n).exp(), (l_pq / n).exp(), (l_vx / n).exp());
    println!("{}", "-".repeat(66));
    println!(
        "SUM   | {:>10.2} | {:>10.2} | {:>10.2} | {:>7.2}x | {:>7.2}x",
        s_db,
        s_pq,
        s_vx,
        s_pq / s_vx,
        s_db / s_vx,
    );
    println!(
        "GM    | {:>10.2} | {:>10.2} | {:>10.2} | {:>7.2}x | {:>7.2}x (wins vs pq={wins_vs_pq}/22)",
        g_db,
        g_pq,
        g_vx,
        g_pq / g_vx,
        g_db / g_vx,
    );
    Ok(())
}

fn run_clickbench(bench_root: &Path, iters: usize) -> VortexResult<()> {
    let pq_dir = bench_root.join("data/clickbench_partitioned/parquet");
    let vx_dir = bench_root.join("data/clickbench_partitioned/vortex-file-compressed");
    let sql_path = bench_root.join("sql/clickbench_queries.sql");
    let queries = load_clickbench_queries(&sql_path)?;

    let db_path = Path::new("/tmp/clickbench_native_v2.duckdb");
    let need_load = !db_path.exists();
    let db_native = Database::open(db_path)?;
    let conn_native = db_native.connect()?;
    if need_load {
        eprintln!("Loading ClickBench 100 Parquet shards into native .duckdb...");
        let t_load = Instant::now();
        conn_native.query(&format!(
            "CREATE TABLE hits AS SELECT * FROM read_parquet('{}/hits_*.parquet');",
            pq_dir.display()
        ))?;
        conn_native.query("CHECKPOINT;")?;
        eprintln!(
            "Loaded ClickBench .duckdb in {:.1}s",
            t_load.elapsed().as_secs_f64()
        );
    }

    let db_pq = Database::open_in_memory()?;
    let conn_pq = db_pq.connect()?;
    conn_pq.query(&format!(
        "CREATE VIEW hits AS SELECT * FROM read_parquet('{}/hits_*.parquet');",
        pq_dir.display()
    ))?;

    scandal_duckdb::set_scan_mode(scandal_duckdb::ScanEngineMode::V3Opt);
    let db_vx = Database::open_in_memory()?;
    scandal_duckdb::initialize(&db_vx)?;
    let conn_vx = db_vx.connect()?;
    conn_vx.query(&format!(
        "CREATE VIEW hits AS SELECT * FROM read_vortex('{}/hits_*.vortex');",
        vx_dir.display()
    ))?;

    println!("\n=== DuckDB v2.0 ClickBench (43q, NVMe, iters={iters}, med ms) ===");
    println!(
        "{:<5} | {:>10} | {:>10} | {:>10} | {:>8} | {:>8}",
        "query", "dk-db ms", "dk-pq ms", "sc-vx ms", "vx/pq", "vx/db"
    );
    println!("{}", "-".repeat(66));

    let (mut s_db, mut s_pq, mut s_vx) = (0.0, 0.0, 0.0);
    let (mut l_db, mut l_pq, mut l_vx) = (0.0, 0.0, 0.0);
    let mut wins_vs_pq = 0usize;
    for (q, sql) in &queries {
        let (m_db, r_db) = bench_query(&conn_native, sql, iters)?;
        let (m_pq, r_pq) = bench_query(&conn_pq, sql, iters)?;
        let (m_vx, r_vx) = bench_query(&conn_vx, sql, iters)?;
        assert_eq!(r_db, r_pq, "CB Q{q} row mismatch db vs pq");
        assert_eq!(r_db, r_vx, "CB Q{q} row mismatch db vs vx");
        s_db += m_db;
        s_pq += m_pq;
        s_vx += m_vx;
        l_db += m_db.max(0.001).ln();
        l_pq += m_pq.max(0.001).ln();
        l_vx += m_vx.max(0.001).ln();
        if m_vx < m_pq {
            wins_vs_pq += 1;
        }
        println!(
            "Q{q:<4} | {:>10.2} | {:>10.2} | {:>10.2} | {:>7.2}x | {:>7.2}x",
            m_db,
            m_pq,
            m_vx,
            m_pq / m_vx,
            m_db / m_vx,
        );
    }
    let n = queries.len() as f64;
    let (g_db, g_pq, g_vx) = ((l_db / n).exp(), (l_pq / n).exp(), (l_vx / n).exp());
    println!("{}", "-".repeat(66));
    println!(
        "SUM   | {:>10.2} | {:>10.2} | {:>10.2} | {:>7.2}x | {:>7.2}x",
        s_db,
        s_pq,
        s_vx,
        s_pq / s_vx,
        s_db / s_vx,
    );
    println!(
        "GM    | {:>10.2} | {:>10.2} | {:>10.2} | {:>7.2}x | {:>7.2}x (wins vs pq={wins_vs_pq}/43)",
        g_db,
        g_pq,
        g_vx,
        g_pq / g_vx,
        g_db / g_vx,
    );
    Ok(())
}

fn main() -> VortexResult<()> {
    let suite = std::env::args().nth(1).unwrap_or_else(|| "all".into());
    let iters: usize = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(3);
    let root = bench_root()?;
    if suite == "all" || suite == "tpch" {
        run_tpch(&root, iters)?;
    }
    if suite == "all" || suite == "clickbench" {
        run_clickbench(&root, iters)?;
    }
    Ok(())
}
