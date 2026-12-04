//! Standalone Rung-2 HTTP/1.1 `Range:` + Fault/Latency Proxy CLI (`scripts/toxiproxy.sh`).
//!
//! Serves a local directory over loopback HTTP/1.1 with configurable TTFB, jitter, bandwidth cap,
//! `reset_peer`, and `timeout` toxics so external tools or benchmarks can point HTTP Range readers
//! at `http://127.0.0.1:<port>/`.

use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use object_store::local::LocalFileSystem;
use scandal_bench::{HttpRangeProxyServer, ToxicConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut root_dir = PathBuf::from(".");
    let mut bind_addr: SocketAddr = "127.0.0.1:18080".parse()?;
    let mut toxics = ToxicConfig::s3_latency_only();

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" => {
                if let Some(v) = args.next() {
                    root_dir = PathBuf::from(v);
                }
            }
            "--bind" => {
                if let Some(v) = args.next() {
                    bind_addr = v.parse()?;
                }
            }
            "--ttfb-ms" => {
                if let Some(v) = args.next() {
                    toxics.ttfb_ms = v.parse()?;
                }
            }
            "--jitter-ms" => {
                if let Some(v) = args.next() {
                    toxics.jitter_ms = v.parse()?;
                }
            }
            "--bw-mbps" => {
                if let Some(v) = args.next() {
                    let mbps: u64 = v.parse()?;
                    toxics.bytes_per_sec = mbps.saturating_mul(1024 * 1024);
                }
            }
            "--reset-every" => {
                if let Some(v) = args.next() {
                    toxics.reset_peer_every_n = v.parse()?;
                }
            }
            "--timeout-every" => {
                if let Some(v) = args.next() {
                    toxics.timeout_every_n = v.parse()?;
                }
            }
            "--stall-ms" => {
                if let Some(v) = args.next() {
                    toxics.stall_duration_ms = v.parse()?;
                }
            }
            _ => {}
        }
    }

    std::fs::create_dir_all(&root_dir)?;
    let store = Arc::new(LocalFileSystem::new_with_prefix(&root_dir)?);
    let server = HttpRangeProxyServer::start(store, bind_addr, toxics).await?;
    println!(
        "Rung-2 HTTP Range + Fault Proxy listening on http://{} (dir={}, toxics={:?})",
        server.addr(),
        root_dir.display(),
        toxics
    );

    tokio::signal::ctrl_c().await?;
    let m = server.metrics();
    println!(
        "Shutting down Rung-2 proxy: reqs={}, gets={}, heads={}, bytes={}, resets={}, timeouts={}",
        m.requests_total,
        m.get_requests,
        m.head_requests,
        m.bytes_served,
        m.injected_resets,
        m.injected_timeouts
    );
    Ok(())
}
