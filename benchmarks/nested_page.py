"""Validate and summarize paired runs from nested_run.py for the nested scans page."""
from collections import defaultdict
from itertools import product
import json
import math
from pathlib import Path
import re
from statistics import median


FOLDER = Path(__file__).resolve().parent
SAMPLES = FOLDER / "nested-sf10.jsonl"
HOSTS = {"datafusion": "DataFusion", "duckdb": "DuckDB"}
BASELINES = {"parquet": "parquet", "vortex": "v2"}
QUERIES = ("N1", "N2", "N3")


def pairs(samples):
    """Require full coverage and equal answers across formats within a host."""
    grouped = defaultdict(dict)
    answers = {}
    for row in samples:
        host, fmt, q, reader, rep = (row.get(k) for k in ("host", "format", "query", "reader", "round"))
        if (host not in HOSTS or fmt not in BASELINES or q not in QUERIES
                or reader not in ("scandal", BASELINES[fmt])):
            raise ValueError(f"unexpected nested sample {host} {fmt} {q} {reader}")
        if row.get("workers") != 8 or row.get("files") != 16:
            raise ValueError("nested SF10 requires 16 files and 8 workers")
        if type(rep) is not int or rep < 1:
            raise ValueError("invalid nested round")
        for metric in ("wall_ms", "cpu_ms", "peak_kib", "reads", "bytes"):
            value = row.get(metric)
            if type(value) not in (float, int) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"invalid {metric} for {host} {fmt} {q}")
        answer = row.get("answer", "")
        if (not isinstance(answer, str) or not re.fullmatch("[0-9a-f]{64}", answer)
                or answers.setdefault((host, q), answer) != answer):
            raise ValueError(f"nested answer mismatch for {host} {q}")
        key = host, fmt, q, reader
        if rep in grouped[key]:
            raise ValueError(f"duplicate nested round for {key}")
        grouped[key][rep] = row

    for host, fmt, q in product(HOSTS, BASELINES, QUERIES):
        baseline = grouped[host, fmt, q, BASELINES[fmt]]
        scan = grouped[host, fmt, q, "scandal"]
        if len(scan) < 5 or scan.keys() != baseline.keys() or max(scan) != len(scan):
            raise ValueError(f"incomplete nested pairs for {host} {fmt} {q}")
        yield HOSTS[host], fmt.title(), q, [baseline, scan]


def render(table, samples=SAMPLES):
    timing, work, variation = [], [], []
    for host, fmt, q, arms in pairs(map(json.loads, samples.read_text().splitlines())):
        def values(metric, scale=1):
            return [median(row[metric] for row in arm.values()) / scale for arm in arms]

        def both(metric, scale=1, digits=0):
            return " / ".join(f"{v:,.{digits}f}" for v in values(metric, scale))

        base, scan = values("wall_ms")
        speedup = base / scan
        ratio = "tie" if abs(speedup - 1) < 0.03 else f"{speedup:.2f}×"
        if len(arms[0]) >= 10:
            ratios = [arms[0][i]["wall_ms"] / arms[1][i]["wall_ms"] for i in sorted(arms[0])]
            blocks = [median(ratios[i:i + 5]) for i in range(0, len(ratios) - 4, 5)]
            if max(blocks) / min(blocks) > 1.10:
                changes = ", ".join(f"{v:.2f}×" for v in blocks)
                variation.append(f"{host} {fmt} {q} ({changes})")
        key = [host, fmt, q]
        timing.append([*key, len(arms[0]), both("wall_ms", digits=1), ratio, both("peak_kib", 1024)])
        work.append([*key, both("cpu_ms", digits=1), both("reads", digits=1), both("bytes", 1e6, 2)])

    return (FOLDER / "nested.md").read_text().format(
        variation=("Median paired speedups varied by more than 10% across consecutive blocks of "
                   "five pairs for " + " and ".join(variation) + "." if variation else ""),
        timing=table(["Host", "Format", "Query", "Pairs", "Wall (ms)", "Speedup", "Peak RSS (MiB)"],
                     timing, range(3, 7)),
        work=table(["Host", "Format", "Query", "CPU (ms)", "Read calls", "Bytes read (MB)"],
                   work, range(3, 6)),
    )
