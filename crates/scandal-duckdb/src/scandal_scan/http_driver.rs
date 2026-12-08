//! Minimal HTTP/1.1 Range [`HostIoDriver`] for reading remote `.duckdb`, `.parquet`, and
//! `.vortex` files over `http://` URLs with `CoalesceConfig::object_store()`.

use std::fmt;
use std::process::abort;
use std::str;
use std::sync::{Arc, LazyLock};

use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use scandal::host::HostIoDriver;
use scandal::io::{ByteRead, IoScheduler, ObjectId, PhysicalRead, ReadResult};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::{Builder as RuntimeBuilder, Runtime};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{SharedVortexResult, VortexResult, vortex_bail, vortex_err};

static HTTP_RT: LazyLock<Runtime> = LazyLock::new(|| {
    RuntimeBuilder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap_or_else(|e| {
            eprintln!("http runtime init: {e}");
            abort()
        })
});

pub(crate) fn is_http_url(path: &str) -> bool {
    path.starts_with("http://")
}

#[derive(Clone, Debug)]
struct ParsedHttpUrl {
    host_port: String,
    req_path: String,
}

fn parse_http_url(url: &str) -> VortexResult<ParsedHttpUrl> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| vortex_err!("expected http:// URL, got '{url}'"))?;
    let (host_port, req_path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    Ok(ParsedHttpUrl {
        host_port: host_port.to_owned(),
        req_path: req_path.to_owned(),
    })
}

async fn read_http_response(
    stream: &mut TcpStream,
) -> VortexResult<(u16, Vec<(String, String)>, Vec<u8>)> {
    let mut raw = Vec::with_capacity(512);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream
            .read(&mut tmp)
            .await
            .map_err(|e| vortex_err!("http read header: {e}"))?;
        if n == 0 {
            vortex_bail!("unexpected EOF reading HTTP response header");
        }
        raw.extend_from_slice(&tmp[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };
    let header_str = str::from_utf8(&raw[..header_end])
        .map_err(|e| vortex_err!("invalid UTF-8 in HTTP header: {e}"))?;
    let mut lines = header_str.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| vortex_err!("missing HTTP status line"))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| vortex_err!("invalid HTTP status line: {status_line}"))?;
    let mut headers = Vec::new();
    let mut content_len: Option<usize> = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let vt = v.trim().to_owned();
            if kl == "content-length" {
                content_len = vt.parse().ok();
            }
            headers.push((kl, vt));
        }
    }
    let body_start = header_end + 4;
    let mut body = raw[body_start..].to_vec();
    if let Some(expected) = content_len {
        while body.len() < expected {
            let n = stream
                .read(&mut tmp)
                .await
                .map_err(|e| vortex_err!("http read body: {e}"))?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(expected);
    }
    Ok((status, headers, body))
}

async fn http_head_len_async(url: &str) -> VortexResult<u64> {
    let parsed = parse_http_url(url)?;
    let mut stream = TcpStream::connect(&parsed.host_port)
        .await
        .map_err(|e| vortex_err!("http connect {}: {e}", parsed.host_port))?;
    let req = format!(
        "HEAD {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        parsed.req_path, parsed.host_port
    );
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| vortex_err!("http HEAD write: {e}"))?;
    let (status, headers, _) = read_http_response(&mut stream).await?;
    if !(200..300).contains(&status) {
        vortex_bail!("HTTP HEAD {url} failed with status {status}");
    }
    headers
        .iter()
        .find(|(k, _)| k == "content-length")
        .and_then(|(_, v)| v.parse::<u64>().ok())
        .ok_or_else(|| vortex_err!("HTTP HEAD {url} missing Content-Length"))
}

async fn http_get_range_async(url: &str, start: u64, end: u64) -> VortexResult<ByteBuffer> {
    if end <= start {
        return Ok(ByteBuffer::empty());
    }
    let parsed = parse_http_url(url)?;
    let mut stream = TcpStream::connect(&parsed.host_port)
        .await
        .map_err(|e| vortex_err!("http connect {}: {e}", parsed.host_port))?;
    let end_incl = end - 1;
    let req = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nRange: bytes={}-{}\r\nConnection: close\r\n\r\n",
        parsed.req_path, parsed.host_port, start, end_incl
    );
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| vortex_err!("http GET write: {e}"))?;
    let (status, _, body) = read_http_response(&mut stream).await?;
    if status != 200 && status != 206 {
        vortex_bail!("HTTP GET {url} [{start}..{end}) failed with status {status}");
    }
    Ok(ByteBuffer::from(body))
}

pub(crate) fn http_head_len_sync(url: &str) -> VortexResult<u64> {
    HTTP_RT.block_on(http_head_len_async(url))
}

pub(crate) fn http_get_range_sync(url: &str, start: u64, end: u64) -> VortexResult<ByteBuffer> {
    HTTP_RT.block_on(http_get_range_async(url, start, end))
}

#[derive(Clone, Default)]
pub(crate) struct HttpRangeDriver {
    urls: Arc<RwLock<FxHashMap<ObjectId, (String, u64)>>>,
}

impl fmt::Debug for HttpRangeDriver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpRangeDriver").finish_non_exhaustive()
    }
}

impl HttpRangeDriver {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn insert(&self, id: ObjectId, url: String, file_len: u64) {
        self.urls.write().insert(id, (url, file_len));
    }
}

impl HostIoDriver for HttpRangeDriver {
    fn execute_read<'a>(
        &'a self,
        pr: PhysicalRead,
    ) -> BoxFuture<'a, SharedVortexResult<ReadResult>> {
        Box::pin(async move {
            let entry = self.urls.read().get(&pr.object).cloned();
            let Some((url, file_len)) = entry else {
                return Err(Arc::new(vortex_err!(
                    "HttpRangeDriver missing object {:?}",
                    pr.object
                )));
            };
            let (start, end) = match pr.read {
                ByteRead::Range { offset, len, .. } => (offset, offset.saturating_add(len as u64)),
                ByteRead::Suffix { len, .. } => {
                    let s = file_len.saturating_sub(len as u64);
                    (s, file_len)
                }
            };
            let buf = http_get_range_async(&url, start, end)
                .await
                .map_err(Arc::new)?;
            Ok(ReadResult::new(BufferHandle::new_host(buf), Some(file_len)))
        })
    }

    fn drive_sync(&self, scheduler: &IoScheduler, max_batch: usize) -> usize {
        HTTP_RT.block_on(async {
            let mut reads = Vec::new();
            scheduler.take_reads(max_batch, &mut reads);
            let count = reads.len();
            if count == 0 {
                return 0;
            }
            let mut futs: FuturesUnordered<_> = reads
                .into_iter()
                .map(|pr| {
                    let id = pr.id;
                    async move { (id, self.execute_read(pr).await) }
                })
                .collect();
            while let Some((id, res)) = futs.next().await {
                scheduler.complete(id, res);
            }
            count
        })
    }
}
