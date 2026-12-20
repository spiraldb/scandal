"""Decode harness output once for publication, comparisons and local runs."""
import csv
import math
import re
import sys
from argparse import Namespace
from collections import defaultdict
from itertools import product
from pathlib import Path
from statistics import geometric_mean, median

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
sys.path.insert(0, str(ROOT / "crates/scandal-bench"))
import latency_report
import scaling_report
import taxi_report

HOSTS = {"df": "DataFusion", "duck": "DuckDB"}
FORMATS = {"pq": "Parquet", "vx": "Vortex"}
READERS = {"df": scaling_report.DF, "duck": scaling_report.DUCK_CURRENT}
SUITES = {
    "TPC-H SF1": [f"Q{n}" for n in range(1, 23)],
    "ClickBench 10M": [f"CB-Q{n}" for n in (0, 1, 2, 6, 20, 23, 24, 29, 33)],
}
QUERIES = sum(SUITES.values(), [])
STORAGE = {"Q6": "pq", "CB-Q2": "pq", "CB-Q24": "vx"}
WORKLOADS = ("dense", "selective", "limit")
PAGES = (65536, 8192)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def positive(x):
    if not math.isfinite(x) or x <= 0:
        raise ValueError(f"expected positive finite measurement, got {x}")
    return x


def matched(actual, expected, label):
    difference = set(actual) ^ set(expected)
    require(not difference, f"{label} mismatch: {difference}")


def xeon(path, rounds):
    """Verify the historical summary columns, then use the raw sample medians."""
    pairs = {}
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            key = row["host"], row["format"], row["query"]
            require(key not in pairs, f"duplicate pair {key}")
            pair = []
            for reader in ("native", "scandal"):
                value = median(positive(float(row[f"{reader}_{i}_ms"])) for i in range(1, rounds + 1))
                require(value == float(row[f"{reader}_median_ms"]), f"stale median for {key}")
                pair.append(value)
            pairs[key] = pair
    matched(pairs, product(HOSTS.values(), FORMATS.values(), QUERIES), "SQL pairs")
    return {h: {q: sum((pairs[name, f, q] for f in FORMATS.values()), []) for q in QUERIES}
            for h, name in HOSTS.items()}


def sql_samples(source, workers, rounds, hosts, queries):
    runs = {}
    for host in hosts:
        with (source / f"{host}-{workers}.txt").open() as stream:
            if host == "duck":
                groups = scaling_report.duck_samples(stream, rounds, workers, current=True)
            else:
                groups = {}
                for (_, query), engines in latency_report.checked_samples(stream, workers, rounds).items():
                    groups[query] = {e: [v for i, v in times.items() if i]
                                     for e, times in engines.items()}
        matched(groups, queries, host)
        runs[host] = {q: [groups[q][reader] for reader in READERS[host]] for q in queries}
    return runs


def clickbench(directory, relative):
    queries = [f"CB-Q{n}" for n in range(43)]
    engines = {
        "df": ("df-parquet", "scandal-df-pq", "vortex-datafusion", "scandal-df-vx"),
        "duck": ("duckdb-parquet", "scandal-duck-pq", "vortex-v1", "scandal-duck-vx"),
    }
    raw = {"df": defaultdict(dict), "duck": defaultdict(dict)}
    rows = {}
    for host, fname in (("df", "clickbench_43q_df.txt"), ("duck", "clickbench_43q_duck.txt")):
        for line in (directory / fname).read_text().splitlines():
            require(not line.startswith("cb43_err"), f"failed ClickBench case {line}")
            if line.startswith("=== ") and "ClickBench 4-Way" in line:
                setting = "partitions" if host == "df" else "threads"
                require(f"{setting}=8, iters=3)" in line, f"unexpected ClickBench settings for {host}")
            if not line.startswith("cb43 "):
                continue
            tok = dict(token.split("=", 1) for token in line.split()[1:])
            q = tok["query"]
            eng = tok["engine"]
            require(tok["host"] == host and q in queries and eng not in raw[host][q],
                    f"unexpected or repeated ClickBench entry {host} {q} {eng}")
            require(rows.get((host, q), int(tok["rows"])) == int(tok["rows"]), "ClickBench row count mismatch")
            rows[host, q] = int(tok["rows"])
            raw[host][q][eng] = positive(float(tok["warm_ms"]))
            if host == "df":
                positive(float(tok["first_ms"]))
    data = {"df": {}, "duck": {}}
    for q in queries:
        for host in ("df", "duck"):
            require(set(raw[host][q]) == set(engines[host]), f"missing engines for {host} {q}")
            data[host][q] = [round(raw[host][q][e], 3) for e in engines[host]]
    return {
        "workers": 8,
        "rounds": 3,
        "sources": {
            "df": f"{relative}/clickbench_43q_df.txt",
            "duck": f"{relative}/clickbench_43q_duck.txt",
        },
        "data": data,
    }


def summary(local):
    """Ratios always divide Scandal elapsed time by baseline elapsed time."""
    result = {}
    for suite, queries in SUITES.items():
        cells = {}
        for host, samples in local.items():
            for offset, fmt in enumerate(FORMATS):
                ratios = [samples[q][offset*2+1] / samples[q][offset*2]
                          for q in queries if q in samples]
                if ratios:
                    cells[f"{host}-{fmt}"] = dict(ratio=round(geometric_mean(ratios), 12),
                                                  slower=sum(r > 1 for r in ratios), count=len(ratios))
        if cells:
            result[suite] = cells
    return result


def taxi(source, rounds):
    samples, checks, links, first = {}, {}, {}, {}
    for path in sorted(source.glob("taxi-*.csv")):
        setup_us = {}
        key, runs = taxi_report.read(path, checks, rounds, setup_us=setup_us)
        require(key not in samples, f"duplicate taxi file {key}")
        samples[key] = {engine: [v / 1000 for v in values[1:]] for engine, values in runs.items()}
        first[key] = {engine: (setup_us[engine] + values[0]) / 1000 for engine, values in runs.items()}
        links["/".join(key)] = path.name
    matched(samples, product(("local", "s3"), WORKLOADS, ("DF", "DuckDB")), "taxi groups")
    pairs, trials, startup = {}, {}, {}
    for host, readers in (("df", taxi_report.DF), ("duck", taxi_report.DUCK)):
        for i, fmt in enumerate(FORMATS):
            native, scan = readers[i*2:i*2+2]
            data, groups, opened = {}, {}, {}
            for store in ("local", "s3"):
                keys = [(store, q, "DF" if host == "df" else "DuckDB") for q in WORKLOADS]
                rows = [samples[k] for k in keys]
                opened[store] = [[first[k].get(native), first[k][scan]] for k in keys]
                groups[store] = [[row.get(native), row[scan]] for row in rows]
                data[store] = [[median(a) if a else None, median(b)] for a, b in groups[store]]
            pairs[f"{host}-{fmt}"] = data
            trials[f"{host}-{fmt}"] = groups
            startup[f"{host}-{fmt}"] = opened
    return {"pairs": pairs, "samples": trials, "startup": startup, "files": links, "checks": checks}


def pinned_cores(path):
    """The pinned-core study has different hosts and coverage from the worker suite."""
    times = {}
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            key = row["host"], row["format"], row["query"], int(row["cores"]), row["reader"]
            require(key not in times, f"duplicate pinned-core sample {key}")
            times[key] = median(positive(float(row[f"sample_{i}_ms"])) for i in (1, 2, 3))

    counts = [1, 2, 4, 6, 8, 12, 16]
    tpch = ["Q1", "Q6", "Q12"]
    data = {}
    series = ("scandal", "native")
    for fmt in FORMATS:
        panel = data[f"duck-{fmt}"] = {}
        for query in [*tpch, "CB-Q2", "CB-SUM", "CB-AVG", "CB-Q23"]:
            panel[query] = {"cores": counts}
            for reader in series:
                values = [times.pop(("duck", fmt, query, n, reader), None) for n in counts]
                require(None not in values, f"missing pinned-core sample for duck {fmt} {query} {reader}")
                panel[query][reader] = values
        panel["SF10"] = {"cores": counts}
        for reader in series:
            panel["SF10"][reader] = [round(sum(group), 6) for group in
                                     zip(*(panel[q][reader] for q in tpch), strict=True)]
    require(not times, f"unexpected pinned-core samples: {list(times)}")
    return data


def scaling(source, workers, rounds, historical):
    # Reuse the harness validation for both engines, settings and query coverage.
    runs = scaling_report.load(Namespace(directory=source, rounds=rounds, duck_prefix="duck-after"),
                               workers, current=not historical)
    matched(runs[1], (("NVMe", q) for q in ("CB-Q2", "CB-SUM", "CB-AVG")), "scaling")
    duck = scaling_report.DUCK if historical else scaling_report.DUCK_CURRENT
    pairs = {}
    for host, readers in (("df", scaling_report.DF), ("duck", duck)):
        for i, fmt in enumerate(FORMATS):
            pairs[f"{host}-{fmt}"] = [
                [run["NVMe", "CB-Q2"][reader] for reader in readers[i*2:i*2+2]]
                for run in runs.values()
            ]
    return pairs


def storage(source, workers, rounds, historical):
    """Select a real median-time execution so I/O counters stay paired with latency."""
    cases = defaultdict(list)
    store = "s3_50ms" if historical else "s3_30ms"
    for name in (["original.txt", "q2.txt"] if historical else ["storage.txt"]):
        path = source / name
        with path.open() as stream:
            latency_report.checked_samples(stream, workers, rounds, store)
        for line in path.read_text().splitlines():
            if not line.startswith("latency "):
                continue
            row = dict(token.split("=", 1) for token in line.split()[1:])
            query = row["query"]
            if query not in STORAGE or row["state"] != "warm":
                continue
            if historical and (query == "CB-Q2") != (name == "q2.txt"):
                continue
            require(row["cached_head"] == "false", "unexpected cached HEAD")
            counters = [int(row[field]) for field in ("heads", "gets", "bytes", "peak")]
            require(min(counters) >= 0, "negative storage counter")
            cases[query, row["engine"]].append([float(row["final_ms"]), *counters])
    result = {}
    for query, fmt in STORAGE.items():
        readers = READERS["df"][:2] if fmt == "pq" else READERS["df"][2:]
        result[query] = {"format": FORMATS[fmt]}
        for side, reader in zip(("baseline", "scandal"), readers):
            rows = cases[query, reader]
            require(len(rows) == rounds, f"missing samples for {query} {reader}")
            result[query][side] = sorted(rows, key=lambda r: r[0])[rounds // 2]
    return result


def probes(path):
    groups = {}
    for line in path.read_text().splitlines():
        parts = [s.strip() for s in line.split("|")]
        if len(parts) == 9 and parts[2] in {"Probe + S3Fifo + Pinned", "Probe Uncached (0 MiB)"}:
            key = parts[0], parts[2].startswith("Probe +")
            require(parts[1] == "s3_30ms" and key not in groups, f"unexpected probe row {line}")
            groups[key] = positive(float(parts[4].removesuffix("ms"))), float(parts[6].removesuffix("%"))
    matched(groups, product(FORMATS.values(), (True, False)), "probes")
    result = {}
    for fmt in FORMATS.values():
        cached, hit = groups[fmt, True]
        require(0 <= hit <= 100, f"invalid cache hit rate {hit}")
        result[fmt] = dict(p50_ms=cached, hit_pct=hit, speedup=groups[fmt, False][0] / cached)
    return result


def merge(source, rounds):
    results = []
    for page in PAGES:
        first, totals = defaultdict(dict), {}
        for line in (source / f"merge-{page}.txt").read_text().splitlines():
            m = re.match(r"merge sample (\d+) KeepAll simulated=(true|false) first_batch_ms=Some\(([^)]+)\)", line)
            if m:
                samples = first["s3_30ms" if m[2] == "true" else "nvme"]
                require(int(m[1]) not in samples, "duplicate merge sample")
                samples[int(m[1])] = positive(float(m[3]))
            if line.startswith("scandal_keepall "):
                _, store, total, rows, gets, _, _ = (x.strip() for x in line.split("|"))
                require(int(rows) == 1048576 and store not in totals, f"invalid merge row {line}")
                totals[store] = positive(float(total)), int(gets)
        matched(totals, ("nvme", "s3_30ms"), "merge stores")
        for store, (elapsed, gets) in totals.items():
            matched(first[store], range(1, rounds+1), "merge samples")
            results.append(dict(store="local" if store == "nvme" else store, page_rows=page,
                                first_ms=median(first[store].values()), total_ms=elapsed,
                                gets=gets if store != "nvme" else None))
    return sorted(results, key=lambda r: r["store"])


def read(suite, source, meta, *, publishing=False):
    rounds = meta.get("rounds")
    if "results" in meta:
        return meta["results"]
    require(type(rounds) is int and rounds > 0, "invalid round count")
    if suite == "sql":
        samples = {}
        if "recorded_in" in meta:
            local = xeon(source / "warm.csv", rounds)
        else:
            if publishing:
                matched(meta["queries"], QUERIES, "publication query list")
                require(meta["hosts"] == list(HOSTS), "publication requires both SQL hosts")
            samples = sql_samples(source, meta["workers"], rounds, meta["hosts"], meta["queries"])
            local = {h: {q: list(map(median, readers)) for q, readers in groups.items()}
                     for h, groups in samples.items()}
        return {"local": local, "summary": summary(local), "samples": samples}
    if suite == "scaling":
        return scaling(source, meta["workers"], rounds, "recorded_in" in meta)
    if suite == "taxi":
        require(rounds >= 2, "taxi needs a warm sample")
        return taxi(source, rounds)
    if suite == "storage":
        return storage(source, meta["workers"], rounds, "recorded_in" in meta)
    if suite == "probes":
        return probes(source / "probes.txt")
    if suite == "merge":
        return merge(source, rounds)
    raise ValueError(f"unknown suite {suite}")
