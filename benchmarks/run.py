"""Alternate whole queries in fresh Linux processes and verify every answer."""
import argparse
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
from statistics import geometric_mean, median
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import time
from urllib.parse import parse_qs, unquote, urlsplit
from datetime import datetime, timezone
from xml.sax.saxutils import escape

HERE = Path(__file__).resolve().parent
SQL = HERE / "sql"


def clickbench(i, sql):
    # Break ties before LIMIT, including the query with no ORDER BY.
    if i == 7:
        return sql + ", 1"
    if i in (25, 26, 42):
        return sql
    key = {18: "1,2,3", 23: '"WatchID"', 34: "2", 39: "1,2,3,4,5"}.get(i, "1")
    if i in (11, 14, 16, 17, 30, 31, 32, 40, 41):
        key = "1,2"
    prefix = " ORDER BY " if i == 17 else ", "
    return sql.replace(" LIMIT ", prefix + key + " LIMIT ")


def queries(a, work):
    if a.suite == "clickbench" or (a.suite == "iceberg" and a.dataset.startswith("hits")):
        raw = (SQL / "clickbench_queries.sql").read_text()
        return {f"C{i}": clickbench(i, q.split(";")[0])
                for i, q in enumerate(filter(str.strip, raw.splitlines()))}
    if a.suite == "tpcds":
        rows = map(json.loads, (a.data / "queries.jsonl").read_text().splitlines())
        sql = {f"Q{r['query_nr']}": re.sub("--.*", "", r["query"]).strip() for r in rows}
        if set(sql) != {f"Q{i}" for i in range(1, 100)}:
            raise ValueError("expected DuckDB TPC-DS queries 1 through 99")
    else:
        sql = {"Q" + k[1:]: v for k, v in json.loads((SQL / "tpch.json").read_text()).items()}
    if a.host == "duckdb":
        folder = work / "sql" / a.suite
        folder.mkdir(parents=True)
        for q, text in sql.items():
            (folder / f"{q.lower()}.sql").write_text(text)
    return sql


@contextmanager
def storage(a):
    if not a.simulated:
        yield {}, []
        return

    requests = []

    class Object(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def list_objects(self, root, prefix):
            # Single-page S3 ListObjectsV2 for small mirror fixtures.
            chunks = []
            for path in sorted(root.rglob("*")):
                key = path.relative_to(root).as_posix()
                if not key.startswith(prefix) or not path.resolve().is_relative_to(root) or not path.is_file():
                    continue
                stat = path.stat()
                modified = datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()
                chunks.append(f"<Contents><Key>{escape(key)}</Key><Size>{stat.st_size}</Size>"
                              f'<ETag>"{stat.st_size:x}"</ETag><LastModified>{modified}</LastModified></Contents>')
            body = ("<ListBucketResult><IsTruncated>false</IsTruncated>"
                    + "".join(chunks) + "</ListBucketResult>").encode()
            time.sleep(0.030)
            requests.append(len(body))
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = (a.data / unquote(urlsplit(self.path).path.lstrip("/"))).resolve()
            query = parse_qs(urlsplit(self.path).query)
            if path == a.data / "bench" and query.get("list-type") == ["2"]:
                return self.list_objects(path, query.get("prefix", [""])[0])
            if not path.is_relative_to(a.data / "bench") or not path.is_file():
                return self.send_error(404)
            time.sleep(0.030)
            size = path.stat().st_size
            start, end = 0, size
            span = self.headers.get("Range")
            if span:
                lo, hi = span.removeprefix("bytes=").split("-")
                start = int(lo) if lo else max(0, size - int(hi))
                if lo and hi:
                    end = min(size, int(hi) + 1)
                if start >= end:
                    return self.send_error(416)
            requests.append(end - start if self.command == "GET" else None)
            self.send_response(206 if span else 200)
            if span:
                self.send_header("Content-Range", f"bytes {start}-{end-1}/{size}")
            self.send_header("Content-Length", str(end - start))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", f'"{size:x}"')
            self.send_header("Last-Modified", self.date_time_string(path.stat().st_mtime))
            self.end_headers()
            if self.command == "GET":
                with path.open("rb") as f:
                    f.seek(start)
                    now = time.monotonic()
                    while f.tell() < end:
                        chunk = f.read(min(256 << 10, end - f.tell()))
                        due = now + (f.tell() - start) / (100 << 20)
                        time.sleep(max(0, due - time.monotonic()))
                        self.wfile.write(chunk)

        do_HEAD = do_GET

    class Server(ThreadingHTTPServer):
        request_queue_size = 128

    with Server(("127.0.0.1", 0), Object) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            yield {"SCANDAL_S3": f"http://127.0.0.1:{server.server_port}"}, requests
        finally:
            server.shutdown()


def tables(a, sql):
    fmt = a.format
    if a.suite == "iceberg":
        backend = "s3" if a.simulated else "local"
        manifest = json.loads((a.data / f"{a.dataset}-{backend}.json").read_text())
        return None, {n: v["meta"] for n, v in manifest.items() if n in sql}
    root = a.data / fmt if (a.data / fmt).is_dir() else a.data
    if a.suite == "clickbench":
        stem = root / ("hits" if fmt == "lance" else "hits_*")
        files = sorted(root.glob(f"{stem.name}.{fmt}"))
        return stem, {"hits": ",".join(map(str, files))} if files else {}
    pattern = "" if fmt == "lance" else "*/"
    files = {}
    for p in sorted(root.glob(f"{pattern}*.{fmt}")):
        if re.search(rf"\b{re.escape(p.stem)}\b", sql, re.I):
            files.setdefault(p.stem, []).append(str(p))
    return root / pattern, {n: ",".join(paths) for n, paths in files.items()}


def sample(a, work, endpoint, q, sql, reader):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("SCANDAL_", "VORTEX_", "MALLOC_", "AWS_"))
           and k not in ("COMPARE_EMIT", "DISABLE_OPTIMIZERS", "MODES", "TABLES")}
    workers = str(a.workers)
    answer = work / "answer"
    answer.unlink(missing_ok=True)
    env.update(endpoint, SCANDAL_ANSWER=str(answer), TOKIO_WORKER_THREADS=workers,
               RAYON_NUM_THREADS=workers, MALLOC_MMAP_THRESHOLD_="1000000000",
               MALLOC_TRIM_THRESHOLD_="100000000000")
    fmt = a.format
    stem, inputs = tables(a, sql)
    if not inputs:
        raise ValueError(f"no {fmt} inputs for {q} under {a.data}")
    if a.host == "duckdb":
        if a.suite == "nested":
            # The single-table driver numbers statements from zero.
            suite, stem, number = fmt, stem / "order_lines", str(int(q[1:]) - 1)
        else:
            suite = fmt if q.startswith("C") else a.suite + {"parquet": "", "lance": "l", "vortex": "v"}[fmt]
            number = q[1:]
        binary = "duckdb_native_suites"
        if reader in ("v1", "v2"):
            binary = "vortex_native_suites"
            env["VORTEX_SCAN_V2"] = str(int(reader == "v2"))
        env.update(MODES="scandal" if reader == "scandal" else "read", TABLES=",".join(inputs),
                   VORTEX_BENCH_DIR=str(HERE if q.startswith("C") else work))
        cmd = [a.bin / binary, suite, workers, "0", stem, number]
    else:
        query = work / "query.sql"
        query.write_text(f"-- {q}\n{sql.rstrip(';')};\n")
        args = [query, *(f"{n}={paths}" for n, paths in inputs.items())]
        if reader in ("iceberg", "lance"):
            cmd = [a.bin / f"{reader}_native", *args]
        else:
            mode = reader if reader in ("scandal", "v2") else "df"
            cmd = [a.bin / "compare", *args, "--partitions", workers, "--engines", mode]
    memory = {}
    if a.suite == "nested":
        cmd = ["/usr/bin/time", "-o", work / "rss", "-f", "%M", *cmd]
    p = subprocess.run(cmd, cwd=work, env=env, capture_output=True, text=True)
    lines = [line for line in p.stdout.splitlines() if line.startswith("sample,")]
    if p.returncode or len(lines) != 1 or not answer.exists():
        raise ValueError(f"exit {p.returncode}, expected one sample and answer: {(p.stdout+p.stderr)[-1200:]}")
    _, wall, cpu, *counts = lines[0].split(",")
    if min(int(wall), int(cpu)) <= 0:
        raise ValueError("nonpositive sample time")
    if a.suite == "nested":
        memory["peak_kib"] = int((work / "rss").read_text())
    data = answer.read_bytes()
    if a.suite == "tpcds":
        # Tied rows may be returned in any order. Preserve multiplicities and framing.
        if a.host == "duckdb":
            data = b"".join(sorted(data.splitlines(keepends=True)))
        else:
            rows = []
            i = 0
            while i < len(data):
                end = i + 8 + int.from_bytes(data[i:i+8], "little")
                if end > len(data):
                    raise ValueError("truncated row")
                rows.append(data[i:end])
                i = end
            data = b"".join(sorted(rows))
    return dict(wall_ms=int(wall)/1e6, cpu_ms=int(cpu)/1e6, answer=hashlib.sha256(data).hexdigest(), **memory,
                **{k: int(v) for k, v in zip(("reads", "bytes", "rows"), counts) if v})


def measure(a, work, sql, readers):
    config = dict(suite=a.suite, host=a.host, format=a.format, workers=a.workers,
                  cores=sorted(os.sched_getaffinity(0)), data=str(a.data), bin=str(a.bin),
                  dataset=a.dataset, simulated=a.simulated)
    done = {}
    answers = {}
    if a.baselines:
        # The other readers keep their files and versions, not our build.
        kept = {k: v for k, v in config.items() if k != "bin"}
        for row in map(json.loads, a.baselines.read_text().splitlines()):
            if row["reader"] != "scandal" and "error" not in row:
                if any(row[k] != v for k, v in kept.items()):
                    raise ValueError("the baselines were measured under a different configuration")
                done[row["query"], row["rep"], row["reader"]] = row
    with a.output.open("a+b") as log, storage(a) as (endpoint, requests):
        log.seek(0)
        while line := log.readline():
            if not line.endswith(b"\n"):
                log.truncate(log.tell() - len(line))
                break
            row = json.loads(line)
            if any(row[k] != v for k, v in config.items()):
                raise ValueError("different configuration, choose a new output file")
            if "error" not in row:
                done[row["query"], row["rep"], row["reader"]] = row
        for rep in range(a.reps):
            for i, (q, text) in enumerate(sql.items()):
                offset = (i + rep) % len(readers)
                for reader in readers[offset:] + readers[:offset]:
                    key = q, rep, reader
                    if key not in done:
                        row = dict(config, query=q, reader=reader, rep=rep)
                        requests.clear()
                        try:
                            row.update(sample(a, work, endpoint, q, text, reader))
                            if a.simulated:
                                heads = requests.count(None)
                                row.update(heads=heads, gets=len(requests)-heads,
                                           transferred_bytes=sum(n for n in requests if n))
                                if not requests:
                                    raise ValueError("no requests to simulated S3")
                        except (OSError, ValueError) as e:
                            row["error"] = str(e)
                        log.write(json.dumps(row).encode() + b"\n")
                        log.flush()
                        if "error" in row:
                            raise ValueError(f"{q} {reader}: {row['error']}")
                        done[key] = row
                    if answers.setdefault(q, done[key]["answer"]) != done[key]["answer"]:
                        raise ValueError(f"{q} answer mismatch at repetition {rep+1} ({reader})")
    return done


def report(a, sql, readers, done):
    host = {"duckdb": "DuckDB", "datafusion": "DataFusion"}[a.host]
    suite = {"tpch": "tpch-sf10", "tpcds": "tpcds-sf10", "clickbench": "clickbench",
             "iceberg": "iceberg-object-store" if a.simulated else "iceberg-local"}[a.suite]
    fmt = "Iceberg" if a.suite == "iceberg" else a.format.title()
    records = []
    for baseline in readers[1:]:
        ratios = []
        label = {"v1": "Vortex V1", "v2": "Vortex V2", "iceberg": "Apache Iceberg Rust",
                 "lance": "Lance " + host, "parquet": host + " Parquet"}[baseline]
        print(f"ScanDAL {fmt} on {host} vs {label}    median ms (baseline / ScanDAL)")
        for q in sql:
            row = dict(suite=suite, host=host, format=fmt, query=q, runs=a.reps, baseline=label)
            if a.suite == "iceberg":
                row["group"] = a.dataset
                if a.simulated:
                    row["note"] = "Simulated S3, 30 ms latency and 100 MiB/s per request"
            for reader in (baseline, "scandal"):
                for metric in ("wall_ms", "cpu_ms"):
                    name = "baseline" if reader == baseline else "scandal"
                    row[f"{name}_{metric}"] = median(done[q, r, reader][metric] for r in range(a.reps))
            w, s = row["baseline_wall_ms"], row["scandal_wall_ms"]
            c, t = row["baseline_cpu_ms"], row["scandal_cpu_ms"]
            print(f"{q:4} wall {w:.2f}/{s:.2f} {w/s:.2f}x   CPU {c:.2f}/{t:.2f} {c/t:.2f}x")
            ratios.append((w/s, c/t, q))
            if baseline == readers[-1]:
                records.append(row)
        wall, cpu, _ = zip(*ratios)
        worst, best = min(ratios), max(ratios)
        print(f"geometric mean wall {geometric_mean(wall):.2f}x CPU {geometric_mean(cpu):.2f}x"
              f"   worst {worst[2]} {worst[0]:.2f}x   best {best[2]} {best[0]:.2f}x")
    if a.records:
        result = dict(schema_version=1, run=dict(workers=a.workers), records=records)
        a.records.write_text(json.dumps(result, indent=2) + "\n")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--suite", choices=["tpch", "tpcds", "clickbench", "iceberg"], required=True)
    p.add_argument("--host", choices=["datafusion", "duckdb"], required=True)
    p.add_argument("--format", choices=["parquet", "vortex", "lance"], required=True)
    p.add_argument("--data", type=Path, required=True)
    p.add_argument("--bin", type=Path, default=HERE.parent / "target/release/examples")
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--baselines", type=Path, help="reuse the other readers' samples of an earlier run")
    p.add_argument("--records", type=Path, help="write results JSON (V2 for Vortex)")
    p.add_argument("--queries", help="comma-separated, e.g. Q1,Q6 or C0,C20 (default all)")
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--cores", help="Linux CPU list, e.g. 0-3,8")
    p.add_argument("--simulated", action="store_true", help="simulate S3 for Iceberg")
    p.add_argument("--dataset", default="tpch10", help="Iceberg manifest prefix")
    a = p.parse_args()
    if a.cores:
        cores = set()
        for span in a.cores.split(","):
            ends = list(map(int, span.split("-")))
            cores.update(range(ends[0], ends[-1]+1))
        if not cores or not cores <= os.sched_getaffinity(0):
            p.error("requested cores must be available to the process")
        os.sched_setaffinity(0, cores)
    if not 1 <= a.workers <= len(os.sched_getaffinity(0)) or a.reps < 1:
        p.error("use positive repetitions and at most one worker per available CPU")
    a.data, a.bin = a.data.resolve(), a.bin.resolve()
    if a.records and a.records.resolve() == a.output.resolve():
        p.error("records and samples need different files")
    readers = ["scandal", a.format]
    if a.suite == "iceberg":
        if (a.host, a.format) != ("datafusion", "parquet"):
            p.error("Iceberg requires DataFusion and Parquet")
        readers = ["scandal", "iceberg"]
    elif a.simulated:
        p.error("--simulated requires Iceberg")
    elif a.format == "vortex":
        readers = ["scandal", "v1", "v2"]
    with TemporaryDirectory() as temp:
        work = Path(temp)
        sql = queries(a, work)
        if a.queries:
            prefix = next(iter(sql))[0]
            keys = [prefix + str(int(q.strip().upper().removeprefix(prefix))) for q in a.queries.split(",")]
            sql = {k: sql[k] for k in keys}
        done = measure(a, work, sql, readers)
        report(a, sql, readers, done)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError) as error:
        sys.exit(f"benchmark failed: {error}")
