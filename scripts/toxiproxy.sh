#!/usr/bin/env bash
# Rung-2 HTTP/1.1 Range + Fault/Latency Proxy Harness (`docs/DESIGN.md` §7.3, `S8`).
#
# Replaces external `toxiproxy` + MinIO binaries with `scandal-bench`'s self-contained async Rust
# HTTP/1.1 Range server & TCP fault injector (`r2_proxy` + `sim_cloud`).
#
# Usage:
#   ./scripts/toxiproxy.sh check                  # Run full Rung-1 + Rung-2 S8 fault & latency bench/assertions
#   ./scripts/toxiproxy.sh serve [args...]        # Start standalone Rung-2 HTTP Range + Fault Proxy daemon
#                                                 # e.g. ./scripts/toxiproxy.sh serve --dir target/bench-data --bind 127.0.0.1:18080 --ttfb-ms 40 --jitter-ms 10 --reset-every 5

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_ROOT}"

MODE="${1:-check}"
if [[ $# -gt 0 ]]; then
    shift
fi

case "${MODE}" in
    check)
        exec cargo bench --offline -p scandal-bench --bench sim_cloud -- "$@"
        ;;
    serve)
        exec cargo run --offline --release -p scandal-bench --bin r2_proxy -- "$@"
        ;;
    *)
        echo "Usage: $0 {check|serve} [options...]" >&2
        exit 1
        ;;
esac
