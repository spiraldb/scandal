#!/usr/bin/env python3
"""Compare warm query scaling across paired DataFusion and DuckDB runs."""
import argparse
import json
import re
from collections import defaultdict
from math import isfinite
from pathlib import Path
from statistics import geometric_mean, median

from latency_report import read_samples

DF = ("df-parquet", "scandal-df-pq+opt", "vortex-datafusion", "scandal-df-vx+opt")
DUCK = ("duckdb-pq", "scandal-pq+opt", "vortex-v1", "scandal-vx+opt")


def duck_medians(stream, rounds, threads):
    groups = defaultdict(dict)
    expected = 0
    for line in stream:
        if line.startswith("=== DuckDB"):
            header = re.search(r"\((\d+)q\) \(threads=(\d+), iters=(\d+),", line)
            if (not header or tuple(map(int, header.groups()[1:])) != (threads, rounds)
                    or not ("TPC-H SF=1 (" in line or "ClickBench 10M (" in line)):
                raise ValueError(f"inconsistent DuckDB settings in {line}")
            expected += int(header[1])
        if "samples_ms=" not in line:
            continue
        key, raw = line.split("samples_ms=")
        query, engine = key.split()
        values = json.loads(raw)
        if (engine in groups[query] or not isinstance(values, list) or len(values) != rounds
                or any(type(t) not in (float, int) or not isfinite(t) or t <= 0 for t in values)):
            raise ValueError(f"duplicate or invalid DuckDB samples in {line}")
        groups[query][engine] = median(values)
    if not groups or len(groups) != expected:
        raise ValueError(f"expected {expected} DuckDB queries, found {len(groups)}")
    for query, engines in groups.items():
        if set(engines) != {*DUCK, "scandal-pq", "scandal-vx"}:
            raise ValueError(f"incomplete DuckDB group {query}")
    return groups


def duck_summary(groups):
    """Per-suite native comparisons for the full, single-setting DuckDB run."""
    print("DuckDB warm medians (ms) and Scandal V3Opt / native ratios. Smaller is better.\n")
    print("| Query | Native PQ | Scandal PQ | Vortex v1 | Scandal VX | PQ ratio | VX ratio |")
    print("|---|---:|---:|---:|---:|---:|---:|")
    suites = defaultdict(list)
    for query, engines in groups.items():
        pq, sc_pq, vx, sc_vx = values = [engines[e] for e in DUCK]
        ratios = sc_pq / pq, sc_vx / vx
        suites["ClickBench" if query.startswith("CB-") else "TPC-H"].append(ratios)
        print("| " + query + " | " + " | ".join(f"{v:.3f}" for v in (*values, *ratios)) + " |")
    print()
    for suite, results in suites.items():
        for fmt, ratios in zip(("Parquet", "Vortex"), zip(*results)):
            losses = sum(r > 1 for r in ratios)
            print(f"- {suite} {fmt} geometric mean {geometric_mean(ratios):.3f} ({losses}/{len(results)} slower)")


def load(args, threads):
    results = {}
    for n in threads:
        with (args.directory / f"df-scale-{n}.txt").open() as stream:
            suites = set()
            for line in stream:
                if line.startswith("=== ") and " Suite (" in line:
                    config = f"SF=1.0, cb_rows=10000000, backend=NVMe, partitions={n}, iters={args.rounds}"
                    if config not in line or line.split()[1] in suites:
                        raise ValueError(f"inconsistent DataFusion settings in {line}")
                    suites.add(line.split()[1])
            stream.seek(0)
            groups = read_samples(stream, args.rounds)
        if ({store for store, _ in groups} != {"NVMe"}
                or {"ClickBench" if q.startswith("CB-") else "TPC-H" for _, q in groups} != suites):
            raise ValueError("expected one local DataFusion header per measured suite")
        with (args.directory / f"{args.duck_prefix}-{n}.txt").open() as stream:
            duck = duck_medians(stream, args.rounds, n)
        if duck.keys() != {query for _, query in groups} or (results and groups.keys() != results[1].keys()):
            raise ValueError(f"unpaired queries or stores at {n} threads")
        results[n] = {
            key: {engine: median(t for i, t in engines[engine].items() if i) for engine in DF}
            | {engine: duck[key[1]][engine] for engine in DUCK}
            for key, engines in groups.items()
        }
    return results


def render(results):
    base = results[1]
    print(f"Warm median time (ms). DataFusion store is {next(iter(base))[0]}.\n")
    print("| Query | Engine | " + " | ".join(f"{n} thread(s)" for n in results) + " |")
    print("|---|---|" + "---:|" * len(results))
    for key, engines in base.items():
        for engine in engines:
            times = " | ".join(f"{run[key][engine]:.3f}" for run in results.values())
            print(f"| {key[1]} | {engine} | {times} |")
    print(f"\nGeometric mean of T1/Tn across {len(base)} paired queries. Efficiency divides speedup by n.\n")
    print("| Engine | Threads | Speedup | Efficiency |\n|---|---:|---:|---:|")
    for engine in DF + DUCK:
        for n, run in results.items():
            speed = geometric_mean(base[key][engine] / run[key][engine] for key in base)
            print(f"| {engine} | {n} | {speed:.2f}× | {speed/n:.1%} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--threads", default="1,4,8,18")
    parser.add_argument("--duck-prefix", default="duck-after")
    parser.add_argument("--duck-summary", type=int, metavar="N", help="summarize duck-N.txt at N threads instead")
    args = parser.parse_args()
    try:
        if args.duck_summary is not None:
            with (args.directory / f"duck-{args.duck_summary}.txt").open() as stream:
                duck_summary(duck_medians(stream, args.rounds, args.duck_summary))
            raise SystemExit
        threads = sorted(map(int, args.threads.split(",")))
        if threads[0] != 1 or len(set(threads)) != len(threads):
            parser.error("threads must be unique positive counts including 1")
        render(load(args, threads))
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))
