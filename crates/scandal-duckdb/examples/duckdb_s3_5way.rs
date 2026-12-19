//! 5-Way DuckDB v2.0 Cloud S3 (`30 ms` TTFB, `100 MiB/s`) Head-to-Head Benchmark (`6M`-row `tpch_sf1`):
//! All 5 engines read over the EXACT SAME in-process throttled HTTP/1.1 Range server:
//! 1. `duckdb-db`: Native DuckDB `ATTACH 'http://.../tpch_sf1.duckdb' (READ_ONLY)` (built-in `httpfs`)
//! 2. `duckdb-pq`: Native DuckDB `read_parquet('http://.../lineitem.parquet')` (built-in `httpfs`)
//! 3. `scandal-db`: DuckDB + Scandal `scandal_duckdb('http://.../tpch_sf1.duckdb', 'lineitem', ...)`
//! 4. `scandal-pq`: DuckDB + Scandal `scandal_parquet('http://.../lineitem.parquet', ...)`
//! 5. `scandal-vx`: DuckDB + Scandal `scandal_vortex('http://.../lineitem.vortex', ...)`

#![allow(
    clippy::cast_possible_truncation,
    clippy::cognitive_complexity,
    clippy::many_single_char_names,
    reason = "benchmark harness with an in-process HTTP range server"
)]

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use scandal_duckdb::{ConnectionRef, Database, ExtractedValue};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

const S3_TTFB: Duration = Duration::from_millis(30);
const S3_BYTES_PER_SEC: u64 = 100 * 1024 * 1024; // 100 MiB/s
const S3_BDP_BYTES: u64 = 3 * 1024 * 1024; // 3 MiB token cap

struct TokenBucket {
    tokens: f64,
    capacity: f64,
    bytes_per_sec: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(bytes_per_sec: u64) -> Self {
        Self {
            tokens: 0.0,
            capacity: S3_BDP_BYTES as f64,
            bytes_per_sec: bytes_per_sec as f64,
            last_refill: Instant::now(),
        }
    }

    fn reset(&mut self) {
        self.tokens = 0.0;
        self.last_refill = Instant::now();
    }

    fn take(&mut self, bytes: u64) -> Duration {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.bytes_per_sec).min(self.capacity);
        self.last_refill = now;
        self.tokens -= bytes as f64;
        if self.tokens >= 0.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64((-self.tokens) / self.bytes_per_sec)
        }
    }
}

struct ServerState {
    files: FxHashMap<String, Bytes>,
    throttled: AtomicBool,
    gets: AtomicU64,
    bytes: AtomicU64,
    bucket: Mutex<TokenBucket>,
}

impl ServerState {
    fn reset_metrics(&self, throttled: bool) {
        self.throttled.store(throttled, Ordering::SeqCst);
        self.gets.store(0, Ordering::SeqCst);
        self.bytes.store(0, Ordering::SeqCst);
        self.bucket.lock().reset();
    }

    fn snapshot(&self) -> (u64, u64) {
        (
            self.gets.load(Ordering::SeqCst),
            self.bytes.load(Ordering::SeqCst),
        )
    }
}

async fn handle_conn(mut stream: TcpStream, state: Arc<ServerState>) {
    let mut buf = vec![0u8; 8192];
    loop {
        let mut req_bytes = Vec::new();
        let header_end = loop {
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    req_bytes.extend_from_slice(&buf[..n]);
                    if let Some(pos) = req_bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos;
                    }
                    if req_bytes.len() > 65536 {
                        return;
                    }
                }
            }
        };
        let header_str = match std::str::from_utf8(&req_bytes[..header_end]) {
            Ok(s) => s,
            Err(_) => return,
        };
        let mut lines = header_str.split("\r\n");
        let Some(first) = lines.next() else { return };
        let mut parts = first.split_whitespace();
        let method = parts.next().unwrap_or("");
        let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");
        let mut range_hdr: Option<String> = None;
        let mut close_conn = false;
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                let kl = k.trim().to_ascii_lowercase();
                if kl == "range" {
                    range_hdr = Some(v.trim().to_owned());
                } else if kl == "connection" && v.trim().eq_ignore_ascii_case("close") {
                    close_conn = true;
                }
            }
        }
        let Some(data) = state.files.get(path) else {
            let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            drop(stream.write_all(resp.as_bytes()).await);
            return;
        };
        let total = data.len() as u64;
        let conn_hdr = if close_conn { "close" } else { "keep-alive" };

        if method == "HEAD" {
            let resp = format!(
                "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: {total}\r\nETag: \"v1\"\r\nLast-Modified: Mon, 01 Jan 2025 00:00:00 GMT\r\nConnection: {conn_hdr}\r\n\r\n"
            );
            if stream.write_all(resp.as_bytes()).await.is_err() {
                return;
            }
            if close_conn {
                return;
            }
            continue;
        }

        let (start, end_excl, is_partial) = if let Some(rh) = range_hdr {
            if let Some(spec) = rh.strip_prefix("bytes=") {
                if let Some((s_str, e_str)) = spec.split_once('-') {
                    if s_str.is_empty() {
                        let suffix: u64 = e_str.parse().unwrap_or(0);
                        (total.saturating_sub(suffix), total, true)
                    } else {
                        let s: u64 = s_str.parse().unwrap_or(0);
                        let e_incl: u64 = if e_str.is_empty() {
                            total.saturating_sub(1)
                        } else {
                            e_str.parse().unwrap_or_else(|_| total.saturating_sub(1))
                        };
                        (s.min(total), (e_incl + 1).min(total), true)
                    }
                } else {
                    (0, total, false)
                }
            } else {
                (0, total, false)
            }
        } else {
            (0, total, false)
        };

        let slice = &data[start as usize..end_excl as usize];
        let len = slice.len() as u64;
        state.gets.fetch_add(1, Ordering::Relaxed);
        state.bytes.fetch_add(len, Ordering::Relaxed);

        if state.throttled.load(Ordering::Relaxed) {
            tokio::time::sleep(S3_TTFB).await;
            let bw_wait = state.bucket.lock().take(len);
            if !bw_wait.is_zero() {
                tokio::time::sleep(bw_wait).await;
            }
        }

        let hdr = if is_partial {
            let end_incl = end_excl.saturating_sub(1);
            format!(
                "HTTP/1.1 206 Partial Content\r\nAccept-Ranges: bytes\r\nContent-Range: bytes {start}-{end_incl}/{total}\r\nContent-Length: {len}\r\nETag: \"v1\"\r\nConnection: {conn_hdr}\r\n\r\n"
            )
        } else {
            format!(
                "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: {len}\r\nETag: \"v1\"\r\nConnection: {conn_hdr}\r\n\r\n"
            )
        };
        if stream.write_all(hdr.as_bytes()).await.is_err() {
            return;
        }
        if stream.write_all(slice).await.is_err() {
            return;
        }
        if close_conn {
            return;
        }
    }
}

fn query_i64(conn: &ConnectionRef, sql: &str) -> VortexResult<i64> {
    let result = conn.query(sql)?;
    for chunk in result {
        let len = chunk.len();
        if len > 0 {
            let val = chunk
                .get_vector(0)
                .get_value(0, len)
                .ok_or_else(|| vortex_err!("missing scalar result for: {sql}"))?
                .extract();
            return match val {
                ExtractedValue::BigInt(v) => Ok(v),
                ExtractedValue::Integer(v) => Ok(i64::from(v)),
                ExtractedValue::HugeInt(v) => {
                    i64::try_from(v).map_err(|_| vortex_err!("hugeint {v} overflows i64"))
                }
                other => vortex_bail!("expected BIGINT result, got {other:?}"),
            };
        }
    }
    vortex_bail!("empty query result for: {sql}")
}

struct Metrics {
    ms: f64,
    gets: u64,
    mib: f64,
    val: i64,
}

fn run_one<T, S, F>(
    state: &ServerState,
    mut setup_and_warm: S,
    mut run_query: F,
    iters: usize,
) -> VortexResult<Metrics>
where
    S: FnMut() -> VortexResult<T>,
    F: FnMut(&T) -> VortexResult<i64>,
{
    let mut times = Vec::with_capacity(iters);
    let mut last_gets = 0;
    let mut last_bytes = 0;
    let mut expected = 0;
    for i in 0..iters {
        state.reset_metrics(false);
        let ctx = setup_and_warm()?;
        state.reset_metrics(true);
        let t0 = Instant::now();
        let v = run_query(&ctx)?;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        let (g, b) = state.snapshot();
        if i == 0 {
            expected = v;
        } else {
            assert_eq!(v, expected, "non-deterministic output");
        }
        times.push(ms);
        last_gets = g;
        last_bytes = b;
    }
    times.sort_by(f64::total_cmp);
    Ok(Metrics {
        ms: times[times.len() / 2],
        gets: last_gets,
        mib: (last_bytes as f64) / (1024.0 * 1024.0),
        val: expected,
    })
}

fn main() -> VortexResult<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .ok_or_else(|| vortex_err!("missing parent"))?
        .parent()
        .ok_or_else(|| vortex_err!("missing workspace root"))?;
    let pq_li = root.join("target/bench-data/tpch_sf1/parquet/lineitem.parquet");
    let vx_li = root.join("target/bench-data/tpch_sf1/vortex/lineitem.vortex");
    let pq_part = root.join("target/bench-data/tpch_sf1/parquet/part.parquet");
    let vx_part = root.join("target/bench-data/tpch_sf1/vortex/part.vortex");
    let duckdb_file = root.join("target/bench-data/tpch_sf1/tpch_sf1.duckdb");

    let mut files = FxHashMap::default();
    for (name, path) in [
        ("/tpch_sf1.duckdb", &duckdb_file),
        ("/lineitem.parquet", &pq_li),
        ("/part.parquet", &pq_part),
        ("/lineitem.vortex", &vx_li),
        ("/part.vortex", &vx_part),
    ] {
        let data = std::fs::read(path).map_err(|e| vortex_err!("read {}: {e}", path.display()))?;
        files.insert(name.to_owned(), Bytes::from(data));
    }

    let state = Arc::new(ServerState {
        files,
        throttled: AtomicBool::new(false),
        gets: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
        bucket: Mutex::new(TokenBucket::new(S3_BYTES_PER_SEC)),
    });

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .map_err(|e| vortex_err!("tokio rt: {e}"))?;

    let port = rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| vortex_err!("bind: {e}"))?;
        let port = listener
            .local_addr()
            .map_err(|e| vortex_err!("local_addr: {e}"))?
            .port();
        let st = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                drop(stream.set_nodelay(true));
                let s = Arc::clone(&st);
                tokio::spawn(async move { handle_conn(stream, s).await });
            }
        });
        VortexResult::Ok(port)
    })?;

    let base = format!("http://127.0.0.1:{port}");
    let url_db = format!("{base}/tpch_sf1.duckdb");
    let url_pq_li = format!("{base}/lineitem.parquet");
    let url_pq_part = format!("{base}/part.parquet");
    let url_vx_li = format!("{base}/lineitem.vortex");
    let url_vx_part = format!("{base}/part.vortex");

    let q1_wrap = |src: &str, where_clause: &str| {
        format!(
            "SELECT CAST(SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS BIGINT) \
             FROM (SELECT l_returnflag, l_linestatus, SUM(l_quantity), SUM(l_extendedprice), \
                          SUM(l_extendedprice * (1 - l_discount)) AS l_extendedprice, \
                          AVG(l_discount) AS l_discount, AVG(l_tax) AS l_tax, COUNT(*) \
                   FROM {src} {where_clause} \
                   GROUP BY l_returnflag, l_linestatus)"
        )
    };
    let q6_filter = "l_shipdate >= 8766 AND l_shipdate < 9131 AND l_discount >= 0.05 AND l_discount <= 0.07 AND l_quantity < 24";

    struct Q {
        name: &'static str,
        dk_db: String,
        dk_pq: String,
        sc_db: String,
        sc_pq: String,
        sc_vx: String,
    }

    let queries = vec![
        Q {
            name: "Q1 (7-col agg)",
            dk_db: q1_wrap("s3db.lineitem", "WHERE l_shipdate <= 10471"),
            dk_pq: q1_wrap(&format!("read_parquet('{url_pq_li}')"), "WHERE l_shipdate <= 10471"),
            sc_db: q1_wrap(&format!("(SELECT * FROM scandal_duckdb('{url_db}', 'lineitem') WHERE l_shipdate <= 10471)"), ""),
            sc_pq: q1_wrap(&format!("(SELECT * FROM scandal_parquet('{url_pq_li}') WHERE l_shipdate <= 10471)"), ""),
            sc_vx: q1_wrap(&format!("(SELECT * FROM scandal_vortex('{url_vx_li}') WHERE l_shipdate <= 10471)"), ""),
        },
        Q {
            name: "Q6 (1.9% filter)",
            dk_db: format!("SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM s3db.lineitem WHERE {q6_filter}"),
            dk_pq: format!("SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM read_parquet('{url_pq_li}') WHERE {q6_filter}"),
            sc_db: format!("SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM (SELECT * FROM scandal_duckdb('{url_db}', 'lineitem') WHERE {q6_filter})"),
            sc_pq: format!("SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM (SELECT * FROM scandal_parquet('{url_pq_li}') WHERE {q6_filter})"),
            sc_vx: format!("SELECT CAST(SUM(l_extendedprice * l_discount) AS BIGINT) FROM (SELECT * FROM scandal_vortex('{url_vx_li}') WHERE {q6_filter})"),
        },
        Q {
            name: "Range (orderkey)",
            dk_db: "SELECT COUNT(*) FROM s3db.lineitem WHERE l_orderkey BETWEEN 100000 AND 120000".into(),
            dk_pq: format!("SELECT COUNT(*) FROM read_parquet('{url_pq_li}') WHERE l_orderkey BETWEEN 100000 AND 120000"),
            sc_db: format!("SELECT COUNT(*) FROM (SELECT * FROM scandal_duckdb('{url_db}', 'lineitem') WHERE l_orderkey >= 100000 AND l_orderkey <= 120000)"),
            sc_pq: format!("SELECT COUNT(*) FROM (SELECT * FROM scandal_parquet('{url_pq_li}') WHERE l_orderkey >= 100000 AND l_orderkey <= 120000)"),
            sc_vx: format!("SELECT COUNT(*) FROM (SELECT * FROM scandal_vortex('{url_vx_li}') WHERE l_orderkey >= 100000 AND l_orderkey <= 120000)"),
        },
        Q {
            name: "Wide 2-col proj",
            dk_db: "SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM s3db.lineitem WHERE l_orderkey BETWEEN 100000 AND 120000".into(),
            dk_pq: format!("SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM read_parquet('{url_pq_li}') WHERE l_orderkey BETWEEN 100000 AND 120000"),
            sc_db: format!("SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM (SELECT * FROM scandal_duckdb('{url_db}', 'lineitem') WHERE l_orderkey >= 100000 AND l_orderkey <= 120000)"),
            sc_pq: format!("SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM (SELECT * FROM scandal_parquet('{url_pq_li}') WHERE l_orderkey >= 100000 AND l_orderkey <= 120000)"),
            sc_vx: format!("SELECT CAST(SUM(l_orderkey + l_partkey) AS BIGINT) FROM (SELECT * FROM scandal_vortex('{url_vx_li}') WHERE l_orderkey >= 100000 AND l_orderkey <= 120000)"),
        },
        Q {
            name: "Q14 (li ⋈ part)",
            dk_db: "SELECT COUNT(*) FROM s3db.lineitem l JOIN s3db.part p ON l.l_partkey = p.p_partkey WHERE l.l_shipdate >= 9009 AND l.l_shipdate < 9039".into(),
            dk_pq: format!("SELECT COUNT(*) FROM read_parquet('{url_pq_li}') l JOIN read_parquet('{url_pq_part}') p ON l.l_partkey = p.p_partkey WHERE l.l_shipdate >= 9009 AND l.l_shipdate < 9039"),
            sc_db: format!("SELECT COUNT(*) FROM (SELECT * FROM scandal_duckdb('{url_db}', 'lineitem') WHERE l_shipdate >= 9009 AND l_shipdate < 9039) l JOIN scandal_duckdb('{url_db}', 'part') p ON l.l_partkey = p.p_partkey"),
            sc_pq: format!("SELECT COUNT(*) FROM (SELECT * FROM scandal_parquet('{url_pq_li}') WHERE l_shipdate >= 9009 AND l_shipdate < 9039) l JOIN scandal_parquet('{url_pq_part}') p ON l.l_partkey = p.p_partkey"),
            sc_vx: format!("SELECT COUNT(*) FROM (SELECT * FROM scandal_vortex('{url_vx_li}') WHERE l_shipdate >= 9009 AND l_shipdate < 9039) l JOIN scandal_vortex('{url_vx_part}') p ON l.l_partkey = p.p_partkey"),
        },
    ];

    let iters = 3usize;
    println!(
        "\n=== DuckDB v2.0 5-Way Cloud S3 Benchmark (30 ms TTFB, 100 MiB/s, iters={iters}, cold data / warm catalog) ==="
    );
    println!(
        "{:<16} | {:>16} | {:>16} | {:>16} | {:>16} | {:>16}",
        "Query", "duckdb-db", "duckdb-pq", "scandal-db", "scandal-pq", "scandal-vx"
    );
    println!("{}", "-".repeat(110));

    let (mut t_dkdb, mut t_dkpq, mut t_scdb, mut t_scpq, mut t_scvx) = (0.0, 0.0, 0.0, 0.0, 0.0);
    let (mut g_dkdb, mut g_dkpq, mut g_scdb, mut g_scpq, mut g_scvx) = (0u64, 0, 0, 0, 0);

    for q in &queries {
        // 1. Native DuckDB (.duckdb) over HTTP: fresh DB + ATTACH unthrottled so catalog is warm & data blocks are cold!
        let m_dkdb = run_one(
            &state,
            || {
                let db = Database::open_in_memory()?;
                let c = db.connect()?;
                c.query("PRAGMA threads=16;")?;
                c.query(&format!("ATTACH '{url_db}' AS s3db (READ_ONLY);"))?;
                Ok((db, c))
            },
            |(_, c)| query_i64(c, &q.dk_db),
            iters,
        )?;

        // 2. Native DuckDB (read_parquet) over HTTP: fresh DB with HTTP metadata cache warmed on LIMIT 0
        let m_dkpq = run_one(
            &state,
            || {
                let db = Database::open_in_memory()?;
                let c = db.connect()?;
                c.query("PRAGMA threads=16;")?;
                c.query("SET enable_http_metadata_cache=true;")?;
                drop(c.query(&format!(
                    "SELECT * FROM read_parquet('{url_pq_li}') LIMIT 0;"
                ))?);
                drop(c.query(&format!(
                    "SELECT * FROM read_parquet('{url_pq_part}') LIMIT 0;"
                ))?);
                Ok((db, c))
            },
            |(_, c)| query_i64(c, &q.dk_pq),
            iters,
        )?;

        // 3-5. Scandal (.duckdb / .parquet / .vortex) over HTTP: fresh DB + LIMIT 0 catalog warm,
        // matching the exact cold-data / warm-catalog conditions of native DuckDB above.
        let m_scdb = run_one(
            &state,
            || {
                let db = Database::open_in_memory()?;
                let c = db.connect()?;
                c.query("PRAGMA threads=16;")?;
                scandal_duckdb::initialize(&db)?;
                drop(c.query(&format!(
                    "SELECT * FROM scandal_duckdb('{url_db}', 'lineitem') LIMIT 0;"
                ))?);
                drop(c.query(&format!(
                    "SELECT * FROM scandal_duckdb('{url_db}', 'part') LIMIT 0;"
                ))?);
                Ok((db, c))
            },
            |(_, c)| query_i64(c, &q.sc_db),
            iters,
        )?;
        let m_scpq = run_one(
            &state,
            || {
                let db = Database::open_in_memory()?;
                let c = db.connect()?;
                c.query("PRAGMA threads=16;")?;
                scandal_duckdb::initialize(&db)?;
                drop(c.query(&format!(
                    "SELECT * FROM scandal_parquet('{url_pq_li}') LIMIT 0;"
                ))?);
                drop(c.query(&format!(
                    "SELECT * FROM scandal_parquet('{url_pq_part}') LIMIT 0;"
                ))?);
                Ok((db, c))
            },
            |(_, c)| query_i64(c, &q.sc_pq),
            iters,
        )?;
        let m_scvx = run_one(
            &state,
            || {
                let db = Database::open_in_memory()?;
                let c = db.connect()?;
                c.query("PRAGMA threads=16;")?;
                scandal_duckdb::initialize(&db)?;
                drop(c.query(&format!(
                    "SELECT * FROM scandal_vortex('{url_vx_li}') LIMIT 0;"
                ))?);
                drop(c.query(&format!(
                    "SELECT * FROM scandal_vortex('{url_vx_part}') LIMIT 0;"
                ))?);
                Ok((db, c))
            },
            |(_, c)| query_i64(c, &q.sc_vx),
            iters,
        )?;

        assert_eq!(m_dkdb.val, m_dkpq.val, "{} dk_pq mismatch", q.name);
        assert_eq!(m_dkdb.val, m_scdb.val, "{} sc_db mismatch", q.name);
        assert_eq!(m_dkdb.val, m_scpq.val, "{} sc_pq mismatch", q.name);
        assert_eq!(m_dkdb.val, m_scvx.val, "{} sc_vx mismatch", q.name);

        t_dkdb += m_dkdb.ms;
        t_dkpq += m_dkpq.ms;
        t_scdb += m_scdb.ms;
        t_scpq += m_scpq.ms;
        t_scvx += m_scvx.ms;
        g_dkdb += m_dkdb.gets;
        g_dkpq += m_dkpq.gets;
        g_scdb += m_scdb.gets;
        g_scpq += m_scpq.gets;
        g_scvx += m_scvx.gets;

        println!(
            "{:<16} | {:>7.1}ms ({:>3}G) | {:>7.1}ms ({:>3}G) | {:>7.1}ms ({:>3}G) | {:>7.1}ms ({:>3}G) | {:>7.1}ms ({:>3}G)",
            q.name,
            m_dkdb.ms,
            m_dkdb.gets,
            m_dkpq.ms,
            m_dkpq.gets,
            m_scdb.ms,
            m_scdb.gets,
            m_scpq.ms,
            m_scpq.gets,
            m_scvx.ms,
            m_scvx.gets,
        );
        let _ = (m_dkdb.mib, m_dkpq.mib, m_scdb.mib, m_scpq.mib, m_scvx.mib);
    }

    println!("{}", "-".repeat(110));
    println!(
        "{:<16} | {:>7.1}ms ({:>3}G) | {:>7.1}ms ({:>3}G) | {:>7.1}ms ({:>3}G) | {:>7.1}ms ({:>3}G) | {:>7.1}ms ({:>3}G)",
        "TOTAL (med)",
        t_dkdb,
        g_dkdb,
        t_dkpq,
        g_dkpq,
        t_scdb,
        g_scdb,
        t_scpq,
        g_scpq,
        t_scvx,
        g_scvx
    );
    Ok(())
}
