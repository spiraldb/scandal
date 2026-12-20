#!/usr/bin/env python3
"""Validate one taxi CSV per backend, workload and host. Print Markdown."""
import argparse
import csv
from collections import defaultdict
from itertools import product
from math import ceil
from statistics import median

HEADER = "backend,workload,round,position,engine,setup_us,first_us,total_us,trips,tip_checksum".split(",")
DF = ("df-parquet", "scandal-df-parquet+opt", "vortex-datafusion-v1", "scandal-df-vortex+opt")
DUCK = ("duckdb-parquet", "scandal-duckdb-parquet", "vortex-duckdb-v1", "scandal-duckdb-vortex")
BASE = {DF[1]: DF[0], DF[3]: DF[2], DUCK[1]: DUCK[0], DUCK[3]: DUCK[2]}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def read(path, checks, count, *, setup_us=None):
    """Optionally collect each engine's one-time setup cost, repeated in every CSV round."""
    times = defaultdict(dict)
    positions = defaultdict(set)
    key = None
    with open(path, newline="") as stream:
        reader = csv.reader(stream)
        check(next(reader, None) == HEADER, "unexpected CSV header")
        for b, w, r, p, e, setup, first, total, trips, tip in reader:
            check(e in DF or e in DUCK, f"unexpected engine {e} at line {reader.line_num}")
            host = "DF" if e in DF else "DuckDB"
            key = key or (b, w, host)
            check(key == (b, w, host) and b and w, "mixed or empty group")
            r, p, setup, first, total, trips, tip = map(int, (r, p, setup, first, total, trips, tip))
            check(min(setup, first, trips) >= 0 and first <= total and total > 0, f"invalid measurements at line {reader.line_num}")
            check(e not in times[r], f"duplicate engine {e} in round {r}")
            if setup_us is not None:
                check(setup_us.setdefault(e, setup) == setup, f"inconsistent setup for {e}")
            times[r][e] = total
            positions[r].add(p)
            expected = checks.setdefault(w, (trips, tip))
            check(expected == (trips, tip), f"{w} {e} round {r} {(trips, tip)} differs from {expected}")
    check(key, "no rounds")
    engines = DF if host == "DF" else tuple(e for e in DUCK if b == "local" or e != DUCK[2])
    check(sorted(times) == list(range(1, (count or len(times)) + 1)), f"unexpected rounds {sorted(times)}")
    for r in times:
        check(set(times[r]) == set(engines), f"round {r} missing or unexpected engines {set(times[r]) ^ set(engines)}")
        check(positions[r] == set(range(1, len(engines) + 1)), f"round {r} invalid positions")
    return key, {e: [times[r][e] for r in sorted(times)] for e in engines}


def stats(values, divisor):
    if not values:
        return ["—", "—"]
    return [f"{v/divisor:.3f}" for v in (median(values), sorted(values)[ceil(.95 * len(values)) - 1])]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+")
    parser.add_argument("--rounds", type=int, help="expected rounds per input, including the first")
    parser.add_argument("--full", action="store_true", help="require local and s3 × selective, dense and limit × both hosts")
    args = parser.parse_args()
    groups, checks = {}, {}
    for path in args.files:
        try:
            key, data = read(path, checks, args.rounds)
            check(key not in groups, f"duplicate group {key}")
            groups[key] = data
        except (OSError, ValueError, csv.Error) as err:
            parser.error(f"{path} — {err}")
    workloads = {"selective", "dense", "limit"}
    matrix = set(product(("local", "s3"), workloads, ("DF", "DuckDB")))
    if any(k[0] == "s3-no-file-cache" for k in groups):
        matrix.update(("s3-no-file-cache", w, "DuckDB") for w in workloads)
    if args.full and groups.keys() - matrix:
        parser.error(f"Unexpected groups {sorted(groups.keys() - matrix)}")
    missing = sorted(matrix - groups.keys())
    if missing:
        msg = "Missing groups — " + ", ".join("/".join(k) for k in missing)
        if args.full:
            parser.error(msg)
        print(msg, end="\n\n")
    print("Total elapsed time in ms. Warm excludes round 1. Ratios divide warm Scandal times by same-round native Parquet or Vortex v1 times. P95 uses nearest rank. Remote DuckDB Vortex has no native pair.\n")
    print("| Backend | Workload | Engine | Rounds | Round 1 total | All median | Warm median | Warm p95 | Baseline | Median ratio | p95 ratio |")
    print("|---|---|---|---:|---:|---:|---:|---:|---|---:|---:|")
    for (b, w, host), data in sorted(groups.items()):
        for e, values in data.items():
            base = BASE.get(e, "—")
            ratios = [x/y for x, y in zip(values[1:], data.get(base, [])[1:])]
            row = [b, w, e, str(len(values)), f"{values[0]/1000:.3f}", f"{median(values)/1000:.3f}", *stats(values[1:], 1000), base if base in data else "—", *stats(ratios, 1)]
            print("| " + " | ".join(row) + " |")
    print("\nValidated (trips, tip_checksum) — " + ", ".join(f"{w} {v}" for w, v in sorted(checks.items())))


if __name__ == "__main__":
    main()
