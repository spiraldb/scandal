//! Rung-2 HTTP/1.1 `Range:` Server, Fault/Latency Injection Proxy, and `ObjectStore` Client (`S8`).
//!
//! Replaces external `toxiproxy` + MinIO dependencies with a fast, deterministic, zero-external-dep
//! loopback TCP/HTTP/1.1 harness supporting:
//! - `GET` (`200 OK` full & `206 Partial Content` `Range: bytes=start-end` / `bytes=-suffix`)
//! - `HEAD` (`Content-Length`, `Accept-Ranges: bytes`)
//! - Configurable toxics: `ttfb_ms`, deterministic `jitter_ms`, token-bucket `bytes_per_sec`,
//!   `reset_peer_every_n` (abrupt TCP close mid-request / mid-body to exercise retry recovery),
//!   and `timeout_every_n` (stalls response past client read timeout).
//! - `HttpRangeObjectStore`: `object_store::ObjectStore` implementation speaking real HTTP/1.1
//!   over loopback `TcpStream`s with bounded exponential-backoff retry on `reset_peer` / timeout,
//!   so `scandal`, `parquet-rs`, and `vortex-file` race over identical real TCP sockets!

use std::fmt;
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, FuturesUnordered, StreamExt};
use object_store::path::Path;
use object_store::{
    Attributes, CopyOptions, Error as StoreError, Extensions, GetOptions, GetRange, GetResult,
    GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, Result as StoreResult,
};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

/// Fault and latency injection configuration for the Rung-2 HTTP Range proxy (`S8`).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ToxicConfig {
    /// Base time-to-first-byte latency injected per HTTP request (`ms`).
    pub ttfb_ms: u64,
    /// Deterministic pseudo-random jitter `[0 ..= jitter_ms]` added to TTFB (`ms`).
    pub jitter_ms: u64,
    /// Bandwidth limit in bytes/sec (`0` = unlimited).
    pub bytes_per_sec: u64,
    /// If `> 0`, every `N`-th request abruptly drops/resets the TCP socket (`reset_peer` toxic).
    pub reset_peer_every_n: u64,
    /// If `> 0`, every `N`-th request stalls for `stall_duration_ms` (`timeout` toxic).
    pub timeout_every_n: u64,
    /// Duration to stall when `timeout_every_n` triggers (`ms`).
    pub stall_duration_ms: u64,
}

impl ToxicConfig {
    /// Clean S3-like latency preset (`35ms` TTFB, `10ms` jitter, `100 MB/s`, zero faults).
    #[must_use]
    pub const fn s3_latency_only() -> Self {
        Self {
            ttfb_ms: 35,
            jitter_ms: 10,
            bytes_per_sec: 100 * 1024 * 1024,
            reset_peer_every_n: 0,
            timeout_every_n: 0,
            stall_duration_ms: 0,
        }
    }

    /// Adversarial `S8` chaos preset (`20ms` TTFB, `5ms` jitter, `reset_peer` every 5th request).
    #[must_use]
    pub const fn s8_chaos() -> Self {
        Self {
            ttfb_ms: 20,
            jitter_ms: 5,
            bytes_per_sec: 100 * 1024 * 1024,
            reset_peer_every_n: 5,
            timeout_every_n: 0,
            stall_duration_ms: 0,
        }
    }
}

/// Telemetry counters recorded by `HttpRangeProxyServer` and `HttpRangeObjectStore`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ProxyMetrics {
    pub requests_total: u64,
    pub get_requests: u64,
    pub head_requests: u64,
    pub bytes_served: u64,
    pub injected_resets: u64,
    pub injected_timeouts: u64,
}

#[derive(Debug)]
struct BandwidthLimiter {
    tokens: f64,
    capacity: f64,
    rate: f64,
    last_refill: Instant,
}

impl BandwidthLimiter {
    fn new(bytes_per_sec: u64) -> Self {
        let rate = (bytes_per_sec.max(1)) as f64;
        Self {
            tokens: rate,
            capacity: rate,
            rate,
            last_refill: Instant::now(),
        }
    }

    fn reserve(&mut self, bytes: u64, configured_bps: u64) -> Duration {
        if configured_bps == 0 || bytes == 0 {
            return Duration::ZERO;
        }
        let rate = configured_bps as f64;
        if (self.rate - rate).abs() > f64::EPSILON {
            self.rate = rate;
            self.capacity = rate;
            self.tokens = self.tokens.min(rate);
        }
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.rate).min(self.capacity);
        self.last_refill = now;
        self.tokens -= bytes as f64;
        if self.tokens >= 0.0 {
            Duration::ZERO
        } else {
            Duration::from_secs_f64((-self.tokens) / self.rate)
        }
    }
}

struct ServerState {
    backing: Arc<dyn ObjectStore>,
    toxics: Mutex<ToxicConfig>,
    limiter: Mutex<BandwidthLimiter>,
    requests_total: AtomicU64,
    get_requests: AtomicU64,
    head_requests: AtomicU64,
    bytes_served: AtomicU64,
    injected_resets: AtomicU64,
    injected_timeouts: AtomicU64,
    shutdown: AtomicBool,
    shutdown_notify: Notify,
}

/// Running local HTTP/1.1 Range + Fault Proxy server bound on `127.0.0.1:<port>`.
pub struct HttpRangeProxyServer {
    addr: SocketAddr,
    state: Arc<ServerState>,
    accept_task: Option<JoinHandle<()>>,
}

impl fmt::Debug for HttpRangeProxyServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpRangeProxyServer")
            .field("addr", &self.addr)
            .field("metrics", &self.metrics())
            .finish()
    }
}

impl HttpRangeProxyServer {
    /// Starts an HTTP/1.1 Range + Fault proxy server on `bind_addr` (pass `127.0.0.1:0` for an
    /// OS-assigned ephemeral port) serving objects from `backing`.
    pub async fn start(
        backing: Arc<dyn ObjectStore>,
        bind_addr: SocketAddr,
        toxics: ToxicConfig,
    ) -> std::io::Result<Self> {
        let listener = TcpListener::bind(bind_addr).await?;
        let local_addr = listener.local_addr()?;
        let state = Arc::new(ServerState {
            backing,
            toxics: Mutex::new(toxics),
            limiter: Mutex::new(BandwidthLimiter::new(toxics.bytes_per_sec)),
            requests_total: AtomicU64::new(0),
            get_requests: AtomicU64::new(0),
            head_requests: AtomicU64::new(0),
            bytes_served: AtomicU64::new(0),
            injected_resets: AtomicU64::new(0),
            injected_timeouts: AtomicU64::new(0),
            shutdown: AtomicBool::new(false),
            shutdown_notify: Notify::new(),
        });

        let srv_state = Arc::clone(&state);
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    () = srv_state.shutdown_notify.notified() => break,
                    accepted = listener.accept() => {
                        let Ok((socket, _peer)) = accepted else {
                            if srv_state.shutdown.load(Ordering::Acquire) {
                                break;
                            }
                            continue;
                        };
                        let _ = socket.set_nodelay(true);
                        let conn_state = Arc::clone(&srv_state);
                        tokio::spawn(async move {
                            Self::serve_connection(socket, conn_state).await;
                        });
                    }
                }
            }
        });

        Ok(Self {
            addr: local_addr,
            state,
            accept_task: Some(accept_task),
        })
    }

    /// Bound socket address (`127.0.0.1:<port>`).
    #[must_use]
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Updates the active [`ToxicConfig`] dynamically at runtime.
    pub fn set_toxics(&self, toxics: ToxicConfig) {
        *self.state.toxics.lock() = toxics;
    }

    /// Snapshot of server-side request, byte, and injected-fault counters.
    #[must_use]
    pub fn metrics(&self) -> ProxyMetrics {
        ProxyMetrics {
            requests_total: self.state.requests_total.load(Ordering::Relaxed),
            get_requests: self.state.get_requests.load(Ordering::Relaxed),
            head_requests: self.state.head_requests.load(Ordering::Relaxed),
            bytes_served: self.state.bytes_served.load(Ordering::Relaxed),
            injected_resets: self.state.injected_resets.load(Ordering::Relaxed),
            injected_timeouts: self.state.injected_timeouts.load(Ordering::Relaxed),
        }
    }

    /// Resets server-side metrics counters to zero.
    pub fn reset_metrics(&self) {
        self.state.requests_total.store(0, Ordering::Relaxed);
        self.state.get_requests.store(0, Ordering::Relaxed);
        self.state.head_requests.store(0, Ordering::Relaxed);
        self.state.bytes_served.store(0, Ordering::Relaxed);
        self.state.injected_resets.store(0, Ordering::Relaxed);
        self.state.injected_timeouts.store(0, Ordering::Relaxed);
    }

    /// Creates an [`HttpRangeObjectStore`] client connected to this proxy server.
    #[must_use]
    pub fn client(&self, request_timeout: Duration, max_retries: u32) -> HttpRangeObjectStore {
        HttpRangeObjectStore::new(self.addr, request_timeout, max_retries)
    }

    async fn serve_connection(mut socket: TcpStream, state: Arc<ServerState>) {
        let mut buf = Vec::with_capacity(2048);
        let mut tmp = [0u8; 1024];

        // Support HTTP/1.1 keep-alive across sequential requests on the same socket,
        // or single-request connections cleanly.
        loop {
            let header_end = loop {
                if let Some(pos) = Self::find_header_end(&buf) {
                    break Some(pos);
                }
                if buf.len() > 32 * 1024 {
                    return;
                }
                match socket.read(&mut tmp).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                }
            };
            let Some(hdr_end) = header_end else {
                return;
            };
            let req_bytes = buf.drain(..hdr_end).collect::<Vec<u8>>();
            let Ok(req_str) = std::str::from_utf8(&req_bytes) else {
                return;
            };

            let seq = state.requests_total.fetch_add(1, Ordering::Relaxed) + 1;
            let toxics = *state.toxics.lock();

            // 1. Check `timeout` toxic first.
            if toxics.timeout_every_n > 0 && seq.is_multiple_of(toxics.timeout_every_n) {
                state.injected_timeouts.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(toxics.stall_duration_ms.max(1))).await;
                return;
            }

            // 2. Inject TTFB + deterministic jitter.
            let jitter = if toxics.jitter_ms > 0 {
                (seq.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 48) % (toxics.jitter_ms + 1)
            } else {
                0
            };
            let ttfb = Duration::from_millis(toxics.ttfb_ms.saturating_add(jitter));
            if !ttfb.is_zero() {
                tokio::time::sleep(ttfb).await;
            }

            let mut lines = req_str.lines();
            let Some(request_line) = lines.next() else {
                return;
            };
            let mut parts = request_line.split_whitespace();
            let (Some(method), Some(raw_uri)) = (parts.next(), parts.next()) else {
                return;
            };

            // 3. Check `reset_peer` toxic: drop socket mid-stream (for GET requests, half the time
            //    after sending a partial 206 header + 7 bytes to test truncated-body fault handling!).
            if toxics.reset_peer_every_n > 0 && seq.is_multiple_of(toxics.reset_peer_every_n) {
                state.injected_resets.fetch_add(1, Ordering::Relaxed);
                if method.eq_ignore_ascii_case("GET") && seq.is_multiple_of(2) {
                    let _ = socket
                        .write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 134217728\r\n\r\npartial")
                        .await;
                }
                // Drop `socket` abruptly to close/FIN/RST the stream before body completes!
                return;
            }

            let mut range_header: Option<&str> = None;
            let mut close_conn = false;
            for line in lines {
                if let Some((k, v)) = line.split_once(':') {
                    if k.eq_ignore_ascii_case("range") {
                        range_header = Some(v.trim());
                    } else if k.eq_ignore_ascii_case("connection")
                        && v.trim().eq_ignore_ascii_case("close")
                    {
                        close_conn = true;
                    }
                }
            }

            let path_trimmed = raw_uri.trim_start_matches('/');
            let Ok(obj_path) = Path::parse(path_trimmed) else {
                let _ = socket
                    .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                    .await;
                return;
            };

            if method.eq_ignore_ascii_case("HEAD") {
                state.head_requests.fetch_add(1, Ordering::Relaxed);
                match state
                    .backing
                    .get_opts(&obj_path, GetOptions::new().with_head(true))
                    .await
                {
                    Ok(res) => {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\n\r\n",
                            res.meta.size
                        );
                        if socket.write_all(hdr.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                    Err(_) => {
                        let _ = socket
                            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                            .await;
                    }
                }
            } else if method.eq_ignore_ascii_case("GET") {
                state.get_requests.fetch_add(1, Ordering::Relaxed);
                let parsed_range = range_header.and_then(Self::parse_http_range);
                let opts = match parsed_range {
                    Some(r) => GetOptions::new().with_range(Some(r)),
                    None => GetOptions::new(),
                };
                match state.backing.get_opts(&obj_path, opts).await {
                    Ok(get_res) => {
                        let total_size = get_res.meta.size;
                        let actual_range = get_res.range.clone();
                        let Ok(body) = get_res.bytes().await else {
                            let _ = socket
                                .write_all(
                                    b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n",
                                )
                                .await;
                            return;
                        };
                        let body_len = u64::try_from(body.len()).unwrap_or(0);
                        let bw_delay = state
                            .limiter
                            .lock()
                            .reserve(body_len, toxics.bytes_per_sec);
                        if !bw_delay.is_zero() {
                            tokio::time::sleep(bw_delay).await;
                        }
                        state.bytes_served.fetch_add(body_len, Ordering::Relaxed);

                        let header = if range_header.is_some() {
                            let end_incl = actual_range.end.saturating_sub(1);
                            format!(
                                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{}\r\nAccept-Ranges: bytes\r\n\r\n",
                                body.len(),
                                actual_range.start,
                                end_incl,
                                total_size
                            )
                        } else {
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\n\r\n",
                                body.len()
                            )
                        };
                        if socket.write_all(header.as_bytes()).await.is_err() {
                            return;
                        }
                        if socket.write_all(&body).await.is_err() {
                            return;
                        }
                    }
                    Err(_) => {
                        let _ = socket
                            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                            .await;
                    }
                }
            } else {
                let _ = socket
                    .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n")
                    .await;
                return;
            }

            if close_conn {
                return;
            }
        }
    }

    fn find_header_end(buf: &[u8]) -> Option<usize> {
        buf.windows(4)
            .position(|w| w == b"\r\n\r\n")
            .map(|p| p + 4)
    }

    fn parse_http_range(val: &str) -> Option<GetRange> {
        let rest = val.strip_prefix("bytes=")?;
        let (start_s, end_s) = rest.split_once('-')?;
        if start_s.is_empty() {
            let suffix: u64 = end_s.parse().ok()?;
            Some(GetRange::Suffix(suffix))
        } else if end_s.is_empty() {
            let offset: u64 = start_s.parse().ok()?;
            Some(GetRange::Offset(offset))
        } else {
            let start: u64 = start_s.parse().ok()?;
            let end_incl: u64 = end_s.parse().ok()?;
            if end_incl < start {
                return None;
            }
            Some(GetRange::Bounded(start..end_incl.saturating_add(1)))
        }
    }
}

impl Drop for HttpRangeProxyServer {
    fn drop(&mut self) {
        self.state.shutdown.store(true, Ordering::Release);
        self.state.shutdown_notify.notify_waiters();
        if let Some(handle) = self.accept_task.take() {
            handle.abort();
        }
    }
}

/// Client-side telemetry for [`HttpRangeObjectStore`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientMetrics {
    pub gets: u64,
    pub bytes: u64,
    pub retries: u64,
    pub max_in_flight: u64,
}

/// `object_store::ObjectStore` client speaking real HTTP/1.1 `Range:` over TCP sockets to
/// [`HttpRangeProxyServer`], with automatic retry on `reset_peer` / truncated body / timeout (`S8`).
pub struct HttpRangeObjectStore {
    addr: SocketAddr,
    request_timeout: Duration,
    max_retries: u32,
    pool: Mutex<Vec<TcpStream>>,
    gets: AtomicU64,
    bytes: AtomicU64,
    retries: AtomicU64,
    in_flight: AtomicU64,
    max_in_flight: AtomicU64,
}

impl fmt::Debug for HttpRangeObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpRangeObjectStore")
            .field("addr", &self.addr)
            .field("metrics", &self.metrics())
            .finish()
    }
}

impl fmt::Display for HttpRangeObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HttpRangeObjectStore(http://{})", self.addr)
    }
}

struct ClientInFlightGuard<'a> {
    in_flight: &'a AtomicU64,
}

impl Drop for ClientInFlightGuard<'_> {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

impl HttpRangeObjectStore {
    /// Creates a new `HttpRangeObjectStore` targeting `addr` with per-attempt `request_timeout`
    /// and `max_retries` on transient TCP/timeout faults.
    #[must_use]
    pub fn new(addr: SocketAddr, request_timeout: Duration, max_retries: u32) -> Self {
        Self {
            addr,
            request_timeout,
            max_retries,
            pool: Mutex::new(Vec::with_capacity(64)),
            gets: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            retries: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            max_in_flight: AtomicU64::new(0),
        }
    }

    /// Snapshot of client-side GETs, bytes received, retries, and peak concurrency.
    #[must_use]
    pub fn metrics(&self) -> ClientMetrics {
        ClientMetrics {
            gets: self.gets.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            retries: self.retries.load(Ordering::Relaxed),
            max_in_flight: self.max_in_flight.load(Ordering::Relaxed),
        }
    }

    /// Resets client-side telemetry counters.
    pub fn reset_metrics(&self) {
        self.gets.store(0, Ordering::Relaxed);
        self.bytes.store(0, Ordering::Relaxed);
        self.retries.store(0, Ordering::Relaxed);
        self.max_in_flight.store(0, Ordering::Relaxed);
    }

    fn enter_in_flight(&self) -> ClientInFlightGuard<'_> {
        let cur = self.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        let _ = self.max_in_flight.fetch_max(cur, Ordering::Relaxed);
        ClientInFlightGuard {
            in_flight: &self.in_flight,
        }
    }

    async fn checkout_stream(&self) -> std::io::Result<TcpStream> {
        let pooled = self.pool.lock().pop();
        if let Some(stream) = pooled {
            return Ok(stream);
        }
        let stream = TcpStream::connect(self.addr).await?;
        let _ = stream.set_nodelay(true);
        Ok(stream)
    }

    fn return_stream(&self, stream: TcpStream) {
        let mut pool = self.pool.lock();
        if pool.len() < 128 {
            pool.push(stream);
        }
    }

    async fn execute_http_once(
        &self,
        method: &str,
        location: &Path,
        range_hdr: Option<&str>,
        expect_body: bool,
    ) -> std::result::Result<(u16, u64, Range<u64>, Bytes), std::io::Error> {
        let mut stream = self.checkout_stream().await?;
        let req = match range_hdr {
            Some(r) => format!(
                "{method} /{} HTTP/1.1\r\nHost: {}\r\nRange: {r}\r\nConnection: keep-alive\r\n\r\n",
                location.as_ref(),
                self.addr
            ),
            None => format!(
                "{method} /{} HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n\r\n",
                location.as_ref(),
                self.addr
            ),
        };
        stream.write_all(req.as_bytes()).await?;

        let mut buf = Vec::with_capacity(4096);
        let mut tmp = [0u8; 4096];
        let hdr_end = loop {
            if let Some(pos) = HttpRangeProxyServer::find_header_end(&buf) {
                break pos;
            }
            let n = stream.read(&mut tmp).await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "EOF before HTTP response headers completed",
                ));
            }
            buf.extend_from_slice(&tmp[..n]);
        };

        let hdr_str = std::str::from_utf8(&buf[..hdr_end]).map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, format!("invalid utf8: {e}"))
        })?;
        let mut lines = hdr_str.lines();
        let status_line = lines.next().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "missing HTTP status line")
        })?;
        let status_code: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "bad status code")
            })?;

        let mut content_len: usize = 0;
        let mut content_range: Option<(u64, u64, u64)> = None;
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                if k.eq_ignore_ascii_case("content-length") {
                    content_len = v.trim().parse().unwrap_or(0);
                } else if k.eq_ignore_ascii_case("content-range") {
                    content_range = Self::parse_content_range(v.trim());
                }
            }
        }

        if status_code == 404 {
            return Ok((404, 0, 0..0, Bytes::new()));
        }
        if (!expect_body && status_code != 200) || (status_code != 200 && status_code != 206) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                format!("unexpected HTTP status {status_code}"),
            ));
        }

        let body_bytes = if expect_body && content_len > 0 {
            let already = buf.len() - hdr_end;
            let mut body = Vec::with_capacity(content_len);
            let take_initial = already.min(content_len);
            body.extend_from_slice(&buf[hdr_end..hdr_end + take_initial]);
            if body.len() < content_len {
                let rem = content_len - body.len();
                body.resize(content_len, 0);
                stream
                    .read_exact(&mut body[content_len - rem..])
                    .await?;
            }
            Bytes::from(body)
        } else {
            Bytes::new()
        };

        self.return_stream(stream);

        let (total_size, actual_range) = match content_range {
            Some((s, e_incl, total)) => (total, s..e_incl.saturating_add(1)),
            None => {
                let sz = u64::try_from(content_len).unwrap_or(0);
                (sz, 0..sz)
            }
        };
        Ok((status_code, total_size, actual_range, body_bytes))
    }

    async fn execute_with_retry(
        &self,
        method: &str,
        location: &Path,
        range_hdr: Option<&str>,
        expect_body: bool,
    ) -> StoreResult<(u64, Range<u64>, Bytes)> {
        let _guard = self.enter_in_flight();
        self.gets.fetch_add(1, Ordering::Relaxed);

        let mut attempt = 0u32;
        loop {
            let fut = self.execute_http_once(method, location, range_hdr, expect_body);
            let outcome = tokio::time::timeout(self.request_timeout, fut).await;
            match outcome {
                Ok(Ok((404, _, _, _))) => {
                    return Err(StoreError::NotFound {
                        path: location.to_string(),
                        source: "HTTP 404 Not Found".into(),
                    });
                }
                Ok(Ok((_, total_size, range, body))) => {
                    self.bytes.fetch_add(
                        u64::try_from(body.len()).unwrap_or(0),
                        Ordering::Relaxed,
                    );
                    return Ok((total_size, range, body));
                }
                Ok(Err(io_err)) => {
                    if attempt >= self.max_retries {
                        return Err(StoreError::Generic {
                            store: "HttpRangeObjectStore",
                            source: Box::new(io_err),
                        });
                    }
                }
                Err(timeout_err) => {
                    if attempt >= self.max_retries {
                        return Err(StoreError::Generic {
                            store: "HttpRangeObjectStore",
                            source: Box::new(timeout_err),
                        });
                    }
                }
            }
            attempt += 1;
            self.retries.fetch_add(1, Ordering::Relaxed);
            // Brief deterministic backoff (`1ms * attempt`) before reconnecting on fresh socket.
            tokio::time::sleep(Duration::from_millis(u64::from(attempt.min(8)))).await;
        }
    }

    fn format_range_header(range: &GetRange) -> Option<String> {
        match range {
            GetRange::Bounded(r) => {
                if r.start >= r.end {
                    None
                } else {
                    Some(format!("bytes={}-{}", r.start, r.end - 1))
                }
            }
            GetRange::Offset(off) => Some(format!("bytes={off}-")),
            GetRange::Suffix(len) => Some(format!("bytes=-{len}")),
        }
    }

    fn parse_content_range(val: &str) -> Option<(u64, u64, u64)> {
        let rest = val.strip_prefix("bytes ")?;
        let (span, total_s) = rest.split_once('/')?;
        let (start_s, end_s) = span.split_once('-')?;
        Some((
            start_s.parse().ok()?,
            end_s.parse().ok()?,
            total_s.parse().ok()?,
        ))
    }
}

#[async_trait]
impl ObjectStore for HttpRangeObjectStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _opts: PutOptions,
    ) -> StoreResult<PutResult> {
        Err(StoreError::NotImplemented {
            operation: "put_opts".to_string(),
            implementer: "HttpRangeObjectStore".to_string(),
        })
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        Err(StoreError::NotImplemented {
            operation: "put_multipart_opts".to_string(),
            implementer: "HttpRangeObjectStore".to_string(),
        })
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> StoreResult<GetResult> {
        if options.head {
            let (size, _, _) = self
                .execute_with_retry("HEAD", location, None, false)
                .await?;
            let meta = ObjectMeta {
                location: location.clone(),
                last_modified: Default::default(),
                size,
                e_tag: None,
                version: None,
            };
            return Ok(GetResult {
                payload: GetResultPayload::Stream(stream::empty().boxed()),
                meta,
                range: 0..0,
                attributes: Attributes::default(),
                extensions: Extensions::default(),
            });
        }

        let range_hdr = options
            .range
            .as_ref()
            .and_then(Self::format_range_header);
        let (total_size, actual_range, body) = self
            .execute_with_retry("GET", location, range_hdr.as_deref(), true)
            .await?;
        let meta = ObjectMeta {
            location: location.clone(),
            last_modified: Default::default(),
            size: total_size,
            e_tag: None,
            version: None,
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(body) }).boxed()),
            meta,
            range: actual_range,
            attributes: Attributes::default(),
            extensions: Extensions::default(),
        })
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> StoreResult<Vec<Bytes>> {
        if ranges.is_empty() {
            return Ok(Vec::new());
        }
        // Issue concurrent HTTP Range GETs across pooled loopback TCP connections (matching real
        // `object_store` HTTP/S3 behavior!).
        let mut futs = FuturesUnordered::new();
        for (idx, r) in ranges.iter().cloned().enumerate() {
            let loc = location.clone();
            futs.push(async move {
                if r.start >= r.end {
                    return Ok::<(usize, Bytes), StoreError>((idx, Bytes::new()));
                }
                let hdr = format!("bytes={}-{}", r.start, r.end - 1);
                let (_, _, body) = self.execute_with_retry("GET", &loc, Some(&hdr), true).await?;
                Ok((idx, body))
            });
        }
        let mut out = vec![Bytes::new(); ranges.len()];
        while let Some(res) = futs.next().await {
            let (idx, bytes) = res?;
            out[idx] = bytes;
        }
        Ok(out)
    }

    fn list(&self, _prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        stream::once(async {
            Err(StoreError::NotImplemented {
                operation: "list".to_string(),
                implementer: "HttpRangeObjectStore".to_string(),
            })
        })
        .boxed()
    }

    async fn list_with_delimiter(&self, _prefix: Option<&Path>) -> StoreResult<ListResult> {
        Err(StoreError::NotImplemented {
            operation: "list_with_delimiter".to_string(),
            implementer: "HttpRangeObjectStore".to_string(),
        })
    }

    fn delete_stream(
        &self,
        _locations: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        stream::once(async {
            Err(StoreError::NotImplemented {
                operation: "delete_stream".to_string(),
                implementer: "HttpRangeObjectStore".to_string(),
            })
        })
        .boxed()
    }

    async fn copy_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: CopyOptions,
    ) -> StoreResult<()> {
        Err(StoreError::NotImplemented {
            operation: "copy_opts".to_string(),
            implementer: "HttpRangeObjectStore".to_string(),
        })
    }
}
