#!/usr/bin/env python3
"""Check --first-batch samples and summarize paired native comparisons."""
import argparse
from collections import defaultdict
from math import isfinite
from statistics import geometric_mean, median

PAIRS = {
    "scandal-df-pq": "df-parquet",
    "scandal-df-pq+opt": "df-parquet",
    "scandal-df-vx": "vortex-datafusion",
    "scandal-df-vx+opt": "vortex-datafusion",
}
ENGINES = set(PAIRS) | set(PAIRS.values())


def read_samples(stream, rounds):
    groups = defaultdict(lambda: defaultdict(dict))
    counts = {}
    for line in stream:
        if not line.startswith("latency "):
            continue
        record = dict(token.split("=", 1) for token in line.split()[1:])
        store = record["store"]
        if "scandal_cache_bytes" in record:
            store += f'_cache{record["scandal_cache_bytes"]}_block{record["scandal_block_bytes"]}'
        key = store, record["query"]
        engine = record["engine"]
        iteration, rows = int(record["iter"]), int(record["rows"])
        plan, final = float(record["plan_ms"]), float(record["final_ms"])
        # The small-scale TPC-H generator can produce an empty Q18.
        empty = rows == 0 and key[1] == "Q18" and record["first_ms"] == "NA"
        first = None if empty else float(record["first_ms"])
        if (not isfinite(final) or not 0 <= plan <= final or final <= 0
                or (not empty and (rows <= 0 or not plan <= first <= final))
                or rows != counts.setdefault(key[1], rows)):
            raise ValueError(f"invalid latency or inconsistent row count in {line}")
        samples = groups[key][engine]
        if iteration in samples or record["state"] != ("warm" if iteration else "fresh-session"):
            raise ValueError(f"duplicate or mislabeled sample in {line}")
        samples[iteration] = final
    if not groups or rounds < 1:
        raise ValueError("no warm samples")
    for key, engines in groups.items():
        if set(engines) != ENGINES or any(set(s) != set(range(rounds + 1)) for s in engines.values()):
            raise ValueError(f"incomplete group {key}")
    return groups


def checked_samples(stream, workers, rounds, store="NVMe"):
    """Require matching dataset and worker settings for each measured suite."""
    settings = f"SF=1.0, cb_rows=10000000, backend={store}, partitions={workers}, iters={rounds}"
    headers = []
    for line in stream:
        if line.startswith("=== ") and " Suite (" in line:
            if settings not in line:
                raise ValueError(f"inconsistent DataFusion settings in {line}")
            headers.append(line.split()[1])
    stream.seek(0)
    groups = read_samples(stream, rounds)
    expected = {"ClickBench" if q.startswith("CB-") else "TPC-H" for _, q in groups}
    if sorted(headers) != sorted(expected) or {s for s, _ in groups} != {store}:
        raise ValueError(f"expected one {store} DataFusion header per measured suite")
    return groups


def render(groups):
    print("Median warm final time in milliseconds. Ratios divide Scandal by the corresponding native median. Smaller is better.\n")
    print("| Store | Query | Native PQ | Scandal PQ | PQ + rules | Vortex | Scandal VX | VX + rules | PQ ratio with rules | VX ratio with rules |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    ratios = defaultdict(list)
    suites = defaultdict(list)
    for (store, query), engines in groups.items():
        med = {e: median(t for i, t in s.items() if i) for e, s in engines.items()}
        for engine, baseline in PAIRS.items():
            ratio = med[engine] / med[baseline]
            ratios[store, engine].append(ratio)
            suite = "ClickBench" if query.startswith("CB-") else "TPC-H"
            suites[store, suite, engine].append(ratio)
        cells = [store, query]
        for suffix in ("pq", "vx"):
            engine = f"scandal-df-{suffix}"
            cells.extend(f"{med[e]:.3f}" for e in (PAIRS[engine], engine, engine + "+opt"))
        cells.extend(f"{ratios[store, e][-1]:.3f}" for e in PAIRS if e.endswith("+opt"))
        print("| " + " | ".join(cells) + " |")
    print("\nEach query has equal weight in the geometric mean.\n")
    for (store, engine), values in ratios.items():
        print(f"- {store} {engine} / {PAIRS[engine]} across {len(values)} queries = {geometric_mean(values):.3f}")
    print("\nBy suite, with the number of slower queries in parentheses.\n")
    for (store, suite, engine), values in suites.items():
        slower = sum(v > 1 for v in values)
        print(f"- {store} {suite} {engine} / {PAIRS[engine]} = {geometric_mean(values):.3f} ({slower}/{len(values)} slower)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=argparse.FileType("r"))
    parser.add_argument("--rounds", type=int, required=True, help="warm iterations per query")
    args = parser.parse_args()
    render(read_samples(args.file, args.rounds))
