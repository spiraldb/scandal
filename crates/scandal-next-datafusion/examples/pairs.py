"""Run from any directory with the two release examples built in target/release/examples.

python3 pairs.py count results.csv
python3 pairs.py time results.csv    # one quiet session, repeat to resume
python3 pairs.py confirm results.csv # one longer pair per remaining outlier
python3 pairs.py report results.csv
Append e.g. --queries C19 T1 --workers 8 --hosts df to each command for a subset.
Keep a separate CSV per build. Timing commands invoke quiet.sh from bench/suite.
A timeout (124) leaves only completed queries. Repeat the same command to resume.
Each timing starts with one warm-up and one screening triple. Only differences
over 5% between candidate and present on CPU or wall trigger four blocks of
alternating pairs. The CSV gives medians of block means in ns. Rounds counts
measured triples, excluding the discarded screen on a repeat. Confirmation
replaces the entire timing triple in reports and preserves both rows on disk.

Counts are Linux syscr and rchar less the counter read, and host result batches.
Both hosts check results before emitting a row. DataFusion checks visible scan
queues and DuckDB checks the file count. Blank recipe and release counters mean
unobservable, and make the report exit nonzero even with matching results.
"""
import argparse
import csv
import itertools
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[3]
BIN = ROOT / "target/release/examples"
SN = Path("/mnt/nvme/sn")
SUITE = SN / "bench/suite"
STEM = SN / "tmp/dq10"
SF = Path("/mnt/nvme/scandal-sprint.i49MJvUK/tpchgen_sf1")
HOSTS = {"du": "DuckDB", "df": "DataFusion"}
FORMATS = ("parquet", "vortex")
WORKERS = (1, 8, 32)
QUERIES = [f"C{i}" for i in range(43)] + [f"T{i}" for i in range(1, 23)]
ARMS = ("native", "present", "candidate")
METRICS = ("reads", "bytes", "batches", "cpu", "wall")
AUDIT = ("recipes", "held", "out")
FIELDS = ["phase", "host", "format", "workers", "query", "rows", "rounds"] + [
    f"{a}_{m}" for a in ARMS for m in METRICS + AUDIT]


def matrix():
    return itertools.product(HOSTS, FORMATS, WORKERS, QUERIES)


def pending(keys, data, phase):
    if phase != "count" and any(("count", k) not in data for k in keys):
        raise ValueError("finish counts for the selection before timing")
    if phase == "confirm":
        if any(("time", k) not in data for k in keys):
            raise ValueError("complete initial timing before confirmation")
        keys = [k for k in keys if outlier(data["time", k])]
    return [k for k in keys if (phase, k) not in data]


def validate(row, expected):
    if row["rows"] != expected:
        raise ValueError(f"expected {expected} rows, got {row['rows']}")
    for m in ("held", "out"):
        if row.get(m) not in (None, 0):
            raise ValueError(f"unclean end: {m}={row[m]}")
    for m in ("reads", "bytes", "batches", "recipes"):
        if row.get(m) is not None and row[m] < 0:
            raise ValueError(f"negative {m}")


def check(row, expected):
    for a in ARMS:
        values = {m: int(row[f"{a}_{m}"]) if row[f"{a}_{m}"] else None for m in METRICS + AUDIT}
        validate(dict(values, rows=int(row["rows"])), expected)
        if any(values[m] is None for m in METRICS):
            raise ValueError("incomplete record")
        for m in ("cpu", "wall"):
            if (values[m] <= 0 if row["phase"] != "count" else values[m] != 0):
                raise ValueError(f"invalid {m}")


def outside(x, y):
    return abs(x - y) * 20 > x


def outlier(row):
    return any(outside(int(row[f"present_{m}"]), int(row[f"candidate_{m}"]))
               for m in ("cpu", "wall"))


def summary(pairs):
    x, y = zip(*pairs)
    return (statistics.geometric_mean(b/a for a, b in pairs), sum(x), sum(y),
            sum(b < a and outside(a, b) for a, b in pairs),
            sum(b > a and outside(a, b) for a, b in pairs))


def worst(items):
    return sorted(items, reverse=True)[:10]


def report(keys, data):
    differences = []
    noisy = 0
    missing = 0
    for group, subset in itertools.groupby(keys, lambda k: k[:3]):
        subset = list(subset)
        counts = [data["count", k] for k in subset if ("count", k) in data]
        timed = [data.get(("confirm", k), data["time", k]) for k in subset if ("time", k) in data]
        missing += sum(("count", k) not in data or ("time", k) not in data for k in subset)
        print(*group, f"counts {len(counts)}/{len(subset)} timed {len(timed)}/{len(subset)}")
        for a in ARMS:
            totals = []
            for m in ("reads", "bytes", "batches", "recipes", "held", "out"):
                v = [r[f"{a}_{m}"] for r in counts]
                totals.append(f"{m}={sum(map(int, v)) if v and all(v) else 'NA'}")
            print(" ", a, *totals)
        if not timed:
            continue
        for baseline, arm in itertools.combinations(ARMS, 2):
            for metric in ("cpu", "wall"):
                pairs = [(int(r[f"{baseline}_{metric}"]), int(r[f"{arm}_{metric}"])) for r in timed]
                gm, x, y, wins, losses = summary(pairs)
                print(f"  {arm}/{baseline} {metric} gm={gm:.4f} totals_ns={y}/{x} wins={wins} losses={losses}")
        for r in timed:
            delta = [int(r[f"candidate_{m}"])/int(r[f"present_{m}"])-1 for m in ("cpu", "wall")]
            noisy += outlier(r)
            differences.append((max(map(abs, delta)), *group, r["query"], *delta))
    confirmed = sum(("confirm", k) in data for k in keys)
    print(f"present vs candidate outside 5%: {noisy}, missing: {missing}, confirmations: {confirmed}")
    for _, h, f, w, q, cpu, wall in worst(differences):
        print(h, f, w, q, f"cpu {cpu:+.2%} wall {wall:+.2%}")
    unaudited = any(not data["count", k][f"{a}_{m}"] for k in keys if ("count", k) in data
                    for a in ARMS[1:] for m in AUDIT)
    if unaudited:
        print("Incomplete audit: hosts do not expose all recipe and release counters")
    return int(bool(noisy or missing or unaudited))


def run_group(group, queries, phase, output, expected):
    host, fmt, workers, suite = group
    env = dict(os.environ, TOKIO_WORKER_THREADS=str(workers), SCANDAL_PAIRS=phase,
               MALLOC_MMAP_THRESHOLD_="134217728", MALLOC_TRIM_THRESHOLD_="-1",
               VORTEX_BENCH_DIR=str(next(Path.home().glob(".cargo/git/checkouts/vortex-*/f76caba/vortex-bench"))))
    directory = SF / fmt
    with tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp:
        if host == "du":
            name = fmt if suite == "C" else ("tpchv" if fmt == "vortex" else "tpch")
            cmd = [BIN / "duckdb_native_suites", name, str(workers), "0",
                   STEM if suite == "C" else directory, *(q[1:] for q in queries)]
        else:
            sql = (SUITE / f"count-df-{fmt}-{suite}.sql").read_text()
            sql = sql.replace("ORDER BY COUNT(*) DESC;", "ORDER BY COUNT(*) DESC, 1;")
            path = Path(tmp) / "queries.sql"
            path.write_text("".join("-- " + part for part in sql.split("-- ")[1:]
                                    if part.splitlines()[0] in queries))
            files = ([f"hits={STEM}.{fmt}"] if suite == "C" else
                     [f"{p.stem}={p}" for p in sorted(directory.glob(f"*.{fmt}"))])
            cmd = [BIN / "compare", path, *files, "--partitions", str(workers)]
        remaining = set(queries)
        with subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, text=True) as proc:
            for line in proc.stdout:
                if not line.endswith("\n"):
                    break
                q, rows, rounds, *values = line.strip().split(",")
                remaining.remove(q)
                record = dict(phase=phase, host=host, format=fmt, workers=workers,
                              query=q, rows=rows, rounds=rounds)
                record.update(zip((f"{a}_{m}" for a in ARMS for m in METRICS), values, strict=True))
                record = {k: record.get(k, "") for k in FIELDS}
                check(record, expected[HOSTS[host], fmt.title(), q])
                csv.DictWriter(output, FIELDS).writerow(record)
                output.flush()
            if proc.wait() or remaining:
                raise RuntimeError(f"{group} unfinished: {sorted(remaining)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["count", "time", "confirm", "report"])
    parser.add_argument("csv", type=Path)
    for name, options in (("hosts", list(HOSTS)), ("formats", FORMATS), ("workers", WORKERS), ("queries", QUERIES)):
        parser.add_argument("--"+name, nargs="+", type=type(options[0]), choices=options, default=options)
    args = parser.parse_args()
    keys = [k for k in matrix() if k[0] in args.hosts and k[1] in args.formats
            and k[2] in args.workers and k[3] in args.queries]
    path = args.csv.resolve()
    with (SUITE / "suite.csv").open() as source:
        expected = {(r["host"], r["format"], r["query"]): int(r["rows"]) for r in csv.DictReader(source)}
    data = {}
    if path.exists():
        with path.open() as source:
            for row in csv.DictReader(source):
                key = row["host"], row["format"], int(row["workers"]), row["query"]
                check(row, expected[HOSTS[key[0]], key[1].title(), key[3]])
                if (row["phase"], key) in data:
                    raise ValueError(f"duplicate {key}")
                data[row["phase"], key] = row
    if args.phase == "report":
        return report(keys, data)
    todo = pending(keys, data, args.phase)
    if not todo:
        print("selection complete")
        return 0
    if args.phase != "count" and not os.getenv("SCANDAL_QUIET_CHILD"):
        cmd = [SN / "quiet.sh", "timeout", "-k", "2", "110", sys.executable,
               Path(__file__).resolve(), args.phase, path, *sys.argv[3:]]
        return subprocess.call(cmd, cwd=SUITE, env=dict(os.environ, SCANDAL_QUIET_CHILD="1", ALL=""))
    with path.open("a") as output:
        if not output.tell():
            csv.DictWriter(output, FIELDS).writeheader()
        for group, subset in itertools.groupby(todo, lambda k: (*k[:3], k[3][0])):
            run_group(group, [k[3] for k in subset], args.phase, output, expected)
    return 0


if __name__ == "__main__":
    sys.exit(main())
