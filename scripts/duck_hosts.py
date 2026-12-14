"""Run the ignored DuckDB hosts::qualify test against resident loopback files.

SCANDAL_HITS=target/bench-data/clickbench_sql SCANDAL_THREADS=4 \
    python3 scripts/duck_hosts.py --duck <duckdb_vtab_e2e> --store s3_30ms

Use http_zero for the identical transport without injected delay or bandwidth
limits. Run the test directly for local files. SCANDAL_QUERIES=H-MIXED,H-LIMIT,
SCANDAL_READERS=read_vortex,scandal_vortex and SCANDAL_WARM_ITERS=10 work for
all three paths. Omit them for the usual four queries, four readers and one
warm repetition. Set SCANDAL_REVERSE=1 to reverse reader order.

Only SQL runs are throttled. GET bytes count requested ranges, including
abandoned responses. Peak counts simultaneous requests, including HEAD.
active_at_end counts handlers admitted when the end marker reaches the server.
It excludes queued connections. Each SQL starts with 3 MiB of credit. Like DataFusion,
the two readers may differ in metadata caching and request granularity.
"""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import re
import subprocess
import threading
import time


RATE = 100 * 1024**2
BURST = 3 * 1024**2


class Sample:
    def __init__(self, store):
        self.store = store
        self.tokens = BURST
        self.last = time.monotonic()
        self.gets = self.heads = self.bytes = self.peak = 0

    def request(self, head, size, active):
        self.peak = max(active, self.peak)
        if head:
            self.heads += 1
        else:
            self.gets += 1
            self.bytes += size
        if self.store == "http_zero":
            return 0
        if head:
            return 0.030
        now = time.monotonic()
        self.tokens = min(BURST, self.tokens + RATE * (now - self.last)) - size
        self.last = now
        return 0.030 + max(0, -self.tokens / RATE)

    def report(self):
        return (f"store={self.store} gets={self.gets} heads={self.heads} "
                f"bytes={self.bytes} peak={self.peak}")


class Server(ThreadingHTTPServer):
    request_queue_size = 128

    def __init__(self, root, store):
        self.files = {f"/{ext}/hits.{ext}": memoryview((root / ext / f"hits.{ext}").read_bytes())
                      for ext in ("parquet", "vortex")}
        self.store = store
        self.lock = threading.Condition()
        self.active = 0
        self.current = None
        self.samples = 0
        super().__init__(("127.0.0.1", 0), Handler)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    # Headers and body are separate writes. Avoid a delayed ACK stall on
    # small ranges, particularly when clients reuse an HTTP/1.1 connection.
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path in ("/begin", "/end"):
            with self.server.lock:
                if self.path == "/begin" and self.server.current is None:
                    if not self.server.lock.wait_for(lambda: self.server.active == 0, timeout=10):
                        return self.send_error(504, "outstanding binding requests")
                    self.server.current = Sample(self.server.store)
                    body = b""
                elif self.path == "/end" and self.server.current is not None:
                    # Keep charging the old sample while responses drain.
                    # This fence runs after duckdb_query and outside the clock.
                    pending = self.server.active
                    if not self.server.lock.wait_for(lambda: self.server.active == 0, timeout=10):
                        return self.send_error(504, "outstanding query requests")
                    body = f"{self.server.current.report()} active_at_end={pending}".encode()
                    self.server.current = None
                    self.server.samples += 1
                else:
                    return self.send_error(409)
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
            return
        self.read_file(False)

    def do_HEAD(self):
        self.read_file(True)

    def read_file(self, head):
        data = self.server.files.get(self.path)
        if data is None:
            return self.send_error(404)
        start, end = 0, len(data)
        span = self.headers.get("Range")
        if span:
            match = re.fullmatch(r"bytes=(\d*)-(\d*)", span)
            if not match or span == "bytes=-":
                return self.send_error(416)
            left, right = match.groups()
            if left:
                start = int(left)
                if right:
                    end = min(end, int(right) + 1)
            else:
                start = max(0, end - int(right))
            if start >= end:
                return self.send_error(416)
        with self.server.lock:
            self.server.active += 1
            sample = self.server.current
            delay = sample.request(head, end - start, self.server.active) if sample else 0
        try:
            if delay:
                time.sleep(delay)
            self.send_response(206 if span else 200)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Content-Length", str(end - start))
            self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            self.send_header("ETag", f'"hits-{len(data)}"')
            if span:
                self.send_header("Content-Range", f"bytes {start}-{end - 1}/{len(data)}")
            self.end_headers()
            if not head:
                self.wfile.write(data[start:end])
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        finally:
            with self.server.lock:
                self.server.active -= 1
                if self.server.active == 0:
                    self.server.lock.notify_all()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duck", type=Path, required=True)
    parser.add_argument("--store", choices=["http_zero", "s3_30ms"], required=True)
    args = parser.parse_args()
    with Server(Path(os.environ["SCANDAL_HITS"]), args.store) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        env = dict(os.environ, SCANDAL_HTTP_PORT=str(server.server_port),
                   VORTEX_SCAN="v1", ALLOW_HTTP="true",
                   no_proxy="127.0.0.1", NO_PROXY="127.0.0.1")
        try:
            result = subprocess.run([args.duck.resolve(), "--ignored", "--exact",
                                     "hosts::qualify", "--nocapture"], env=env, timeout=600)
        finally:
            server.shutdown()
        if result.returncode:
            raise SystemExit(result.returncode)
        if not server.samples or server.current:
            raise SystemExit("missing HTTP samples, check the test binary supports SCANDAL_HTTP_PORT")


if __name__ == "__main__":
    main()
