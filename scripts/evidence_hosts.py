"""Qualify both SQL adapters against native readers on the same local hits files.

Run from the workspace that built the binaries. Each trial includes one fresh
session and one warm query per reader. Even trials reverse the reader order.
DataFusion's s3_30ms backend is a local, bandwidth-limited simulator.
Use --duck-http-trials 4 to add DuckDB loopback runs with and without delay.
This requires an installed DuckDB httpfs extension.
"""

import argparse
import csv
import hashlib
import json
import math
import os
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

from paired import binary, measure


QUERIES = [line.split("\t")[0] for line in Path(__file__).with_suffix(".tsv").read_text().splitlines()]
READERS = {
    "df": {"parquet": ("df-parquet", "scandal-df-pq+opt"),
           "vortex": ("vortex-datafusion", "scandal-df-vx+opt")},
    "duck": {"parquet": ("read_parquet", "scandal_parquet"),
             "vortex": ("read_vortex", "scandal_vortex")},
}
KEYS = ("host", "store", "workers", "query", "format", "state")
METRICS = ("plan_ms", "first_ms", "final_ms", "gets", "heads", "bytes", "peak", "active_at_end")


def engines(host, trial):
    order = [e for side in zip(*READERS[host].values(), strict=True) for e in side]
    return order if trial % 2 else order[::-1]


def samples(path, host, workers, store, trial):
    expected = [(q, e, s) for q in QUERIES for e in engines(host, trial) for s in ("fresh-session", "warm")]
    http = host == "duck" and store != "local"
    observed = {}
    for line in path.read_text().splitlines():
        if not line.startswith("latency "):
            continue
        row = dict(field.split("=", 1) for field in line.split()[1:])
        key = row["query"], row["engine"], row["state"]
        if key in observed or row["store"] != store or int(row["rows"]) < 1:
            raise ValueError(f"{path}: invalid sample {line}")
        for metric in ("final_ms", "first_ms") if host == "df" else ("final_ms",):
            if not 0 < float(row[metric]) < math.inf:
                raise ValueError(f"{path}: invalid {metric}")
        if http:
            gets, heads, size, peak, active = (
                int(row[name]) for name in ("gets", "heads", "bytes", "peak", "active_at_end")
            )
            if min(gets, heads, size) < 0 or not 0 <= active <= peak <= gets + heads:
                raise ValueError(f"{path}: invalid HTTP counters {line}")
        observed[key] = row
    if list(observed) != expected:
        raise ValueError(f"{path}: missing, extra or out-of-order reader samples")
    if http and not any(int(row["peak"]) for row in observed.values()):
        raise ValueError(f"{path}: no measured HTTP requests")
    for query in QUERIES:
        for fmt, (native, scandal) in READERS[host].items():
            for state in ("fresh-session", "warm"):
                a, b = (observed[query, e, state] for e in (native, scandal))
                if a["rows"] != b["rows"]:
                    raise ValueError(f"{path}: reader mismatch")
                pair = dict(host=host, store="local" if store == "NVMe" else store, workers=workers,
                            query=query, format=fmt, state=state, trial=trial, rows=a["rows"])
                for reader, data in (("native", a), ("scandal", b)):
                    for metric in METRICS:
                        pair[f"{reader}_{metric}"] = data.get(metric, "")
                for metric in ("published", "scan_rows", "dynamic_zones"):
                    pair[metric] = b[metric] if host == "df" and query == "H-TOPK" else ""
                yield pair


def summarize(pairs):
    groups = defaultdict(list)
    for pair in pairs:
        groups[tuple(pair[k] for k in KEYS)].append(pair)
    for key, group in groups.items():
        summary = dict(zip(KEYS, key, strict=True))
        summary.update(trials=len(group), rows=group[0]["rows"])
        for reader in ("native", "scandal"):
            first = [float(p[f"{reader}_first_ms"]) for p in group if p[f"{reader}_first_ms"]]
            final = sorted(float(p[f"{reader}_final_ms"]) for p in group)
            summary[f"{reader}_first_p50_ms"] = round(median(first), 4) if first else ""
            summary[f"{reader}_p50_ms"] = round(median(final), 4)
            summary[f"{reader}_p95_ms"] = final[math.ceil(0.95 * len(final)) - 1]
        ratios = [float(p["scandal_final_ms"]) / float(p["native_final_ms"]) for p in group]
        summary.update(ratio=round(median(ratios), 3), low=round(min(ratios), 3),
                       high=round(max(ratios), 3))
        yield summary


def write_csv(path, rows):
    with path.open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--df", type=Path, required=True, help="datafusion_tpch_clickbench")
    parser.add_argument("--duck", type=Path, required=True, help="duckdb_vtab_e2e test binary")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--trials", type=int, default=6)
    parser.add_argument("--duck-http-trials", type=int, default=0)
    parser.add_argument("--workers", type=int, choices=[1, 2, 4, 8], nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--rows", type=int, choices=[100_000, 1_000_000], default=1_000_000)
    opts = parser.parse_args()
    if opts.trials < 2 or opts.trials % 2 or len(set(opts.workers)) != len(opts.workers):
        parser.error("use positive even trials and distinct worker counts")
    if opts.duck_http_trials < 0 or opts.duck_http_trials % 2:
        parser.error("use an even number of DuckDB HTTP trials or zero")
    opts.output.mkdir(parents=True, mode=0o700)
    fixture = Path("target/bench-data/clickbench_sql" + ("" if opts.rows == 1_000_000 else "_100000"))
    bins = {name: binary(getattr(opts, name), None, []) for name in READERS}
    env = os.environ.copy()
    for var in ("SCANDAL_BENCH_PHASES", "SCANDAL_REVERSE", "SCANDAL_READERS", "SCANDAL_QUERIES",
                "SCANDAL_WARM_ITERS", "SCANDAL_HTTP_PORT"):
        env.pop(var, None)
    pairs, processes = [], []

    def run(host, store, workers, trial):
        diagnostic = trial == 0
        local = env.copy()
        if diagnostic:
            local["SCANDAL_BENCH_PHASES"] = "1"
        stem = opts.output / f"{host}-{store}-w{workers}-t{trial}"
        command = bins[host]["argv"]
        if host == "df":
            args = ["--sf", "0.1", "--cb-rows", str(opts.rows), "--partitions", str(workers),
                    "--iters", "1", "--only", "hosts", "--first-batch", "--engine", ",".join(engines(host, trial)),
                    "--df-pushdown-filters", "true", "--store", store.lower()]
        else:
            local.update(SCANDAL_HITS=str(fixture.resolve(strict=True)), SCANDAL_THREADS=str(workers),
                         VORTEX_SCAN="v1")
            if trial % 2 == 0:
                local["SCANDAL_REVERSE"] = "1"
            args = ["--ignored", "--exact", "hosts::qualify", "--nocapture"]
            if store != "local":
                command = [sys.executable, "-B", str(Path(__file__).with_name("duck_hosts.py"))]
                args = ["--duck", str(opts.duck), "--store", store]
        result = measure(["timeout", "180", *command, *args], local, stem)
        if result["exit_code"]:
            raise RuntimeError(f"{stem} failed, see raw logs")
        rows = list(samples(stem.with_suffix(".stdout"), host, workers, store, trial))
        if not diagnostic:
            pairs.extend(rows)
            processes.append(dict(run=stem.name, **result))

    # Setup and plan inspection are excluded from timing, including DuckDB EXPLAIN ANALYZE.
    run("df", "NVMe", opts.workers[0], 0)
    for workers in opts.workers:
        run("duck", "local", workers, 0)
    files = {}
    for ext in READERS["df"]:
        with (fixture / ext / f"hits.{ext}").open("rb") as stream:
            files[ext] = hashlib.file_digest(stream, "sha256").hexdigest()
    manifest = dict(binaries=bins, files=files, readers=READERS, cpus=sorted(os.sched_getaffinity(0)),
                    rows=opts.rows, trials=opts.trials, workers=opts.workers, duck_http_trials=opts.duck_http_trials)
    (opts.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    for trial in range(1, opts.trials + 1):
        for workers in opts.workers if trial % 2 else reversed(opts.workers):
            run("df", "NVMe", workers, trial)
            run("duck", "local", workers, trial)
            run("df", "s3_30ms", workers, trial)
    for trial in range(1, opts.duck_http_trials + 1):
        for workers in opts.workers if trial % 2 else reversed(opts.workers):
            run("duck", "http_zero", workers, trial)
            run("duck", "s3_30ms", workers, trial)
    write_csv(opts.output / "pairs.csv", pairs)
    write_csv(opts.output / "summary.csv", list(summarize(pairs)))
    write_csv(opts.output / "processes.csv", processes)


if __name__ == "__main__":
    main()
