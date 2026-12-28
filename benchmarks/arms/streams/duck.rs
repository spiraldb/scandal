//! One database, one connection per issuing client. DuckDB drives the workers.
use super::*;
use scandal_duckdb::Connection;
use std::sync::Barrier;

pub(super) fn streams(args: &[String]) -> VortexResult<()> {
    let [engine, format, base, n] = args else {
        vortex_bail!("expected reader format root clients")
    };
    let n: usize = n
        .parse()
        .map_err(|e| vortex_err!("invalid client count {e}"))?;
    let db = Database::open_in_memory()?;
    scandal_duckdb::set_scan_mode(ScanEngineMode::V1);
    scandal_duckdb::initialize(&db)?;
    let admin = db.connect()?;
    admin.query("SET threads=8")?;
    let remote = base.starts_with("http:");
    if remote {
        admin.query("LOAD httpfs")?;
        admin.query("SET GLOBAL enable_external_file_cache=false")?;
    }
    let sql = std::fs::read_to_string("queries")?;
    let queries: Vec<_> = sql
        .split("-- ")
        .skip(1)
        .map(|s| s.trim().split_once('\n').unwrap())
        .collect();
    let start = Barrier::new(n);
    let db: &scandal_duckdb::DatabaseRef = &db;
    let hits = || {
        IO.first_store
            .get()
            .and_then(|w| w.upgrade())
            .map_or(0, |s| s.hits())
    };
    std::thread::scope(|threads| {
        for id in 0..n {
            let queries = &queries;
            let start = &start;
            threads.spawn(move || {
                let conn=Connection::connect(db).unwrap();
                let path=if remote {format!("{base}/{id}")} else {base.clone()};
                for table in ["lineitem","orders","part","partsupp","supplier","customer","nation","hits"] {
                    let view=format!("CREATE TEMP VIEW {table} AS FROM {engine}_{format}('{path}/{table}.{format}')");
                    conn.query(&view).unwrap();
                }
                start.wait();
                if id==0 {println!("begin,{},{}",cpu_us(),hits());}
                start.wait();
                for j in 0..queries.len() {
                    let (q,sql)=queries[(id+j*(1+id/queries.len()))%queries.len()];
                    let started=Instant::now();
                    let answer=Answer::collect(conn.query(sql).unwrap(),q,engine).unwrap();
                    println!("query,{id},{q},{},{}",started.elapsed().as_micros(),answer.rows);
                    save(&answer,true,format!("{id}-{q}.out").into()).unwrap();
                }
                start.wait();
                if id==0 {println!("end,{},{}",cpu_us(),hits());}
            });
        }
    });
    Ok(())
}
