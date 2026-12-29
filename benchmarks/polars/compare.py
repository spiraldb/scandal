"""Alternate readers in one pinned Polars process, checking actual frames outside timing."""

import argparse
import gc
import json
import os
import sys
import time
from pathlib import Path

import polars as pl
import queries
import scandal
from polars.testing import assert_frame_equal


def selective(t):
    return (
        t["lineitem"]
        .filter(pl.col("l_orderkey") < 60000)
        .select("l_orderkey", "l_partkey", "l_extendedprice", "l_comment")
    )


def wide(t):
    return t["lineitem"].select(pl.all())


def string(t):
    return (
        t["lineitem"]
        .filter(pl.col("l_comment").str.contains("packages", literal=True))
        .select("l_orderkey", "l_comment")
    )


def top(t):
    return (
        t["lineitem"]
        .sort("l_extendedprice", "l_orderkey", "l_linenumber", descending=[True, False, False])
        .head(100)
    )


def count(t):
    return t["lineitem"].select(pl.len())


QUERIES = {f"q{i}": getattr(queries, f"q{i}") for i in range(1, 23)}
QUERIES.update({q.__name__: q for q in (selective, wide, string, top, count)})


class Tables(dict):
    def __init__(self, root, reader):
        super().__init__()
        self.root = root
        self.reader = reader

    def __missing__(self, table):
        fmt = "parquet" if self.reader == "native" else self.reader
        path = self.root / fmt / "*" / f"{table}.{fmt}"
        if fmt == "lance":
            path = self.root / fmt / f"{table}.lance"
        elif not any(path.parent.parent.glob(f"*/{path.name}")):
            path = path.parent.parent / path.name
        scan = pl.scan_parquet if self.reader == "native" else getattr(scandal, f"scan_{fmt}")
        self[table] = scan(path)
        return self[table]


def check_cores(args):
    if args.cores_file:
        line = next(
            line for line in args.cores_file.read_text().splitlines()
            if line.startswith(("polarscan ", "polars "))
        )
        allowed = set()
        for span in line.split()[1].split(","):
            ends = list(map(int, span.split("-")))
            allowed.update(range(ends[0], ends[-1] + 1))
        if not os.sched_getaffinity(0) <= allowed:
            sys.exit("CPU allocation changed, repin before continuing")
    if len(os.sched_getaffinity(0)) != pl.thread_pool_size():
        sys.exit("pin one CPU per Polars worker")


def measure(args, q, engine, reader):
    check_cores(args)
    gc.collect()
    cpu = time.process_time_ns()
    start = time.perf_counter_ns()
    lf = QUERIES[q](Tables(args.root, reader))
    planned = time.perf_counter_ns()
    frame = lf.collect(engine=engine)
    end = time.perf_counter_ns()
    return frame, {
        "wall": (end - start) / 1e6,
        "cpu": (time.process_time_ns() - cpu) / 1e6,
        "plan": (planned - start) / 1e6,
        "rows": frame.height,
    }


def equal(q, a, b):
    # A scan preserves file order. SQL group results can have ties.
    assert_frame_equal(
        a,
        b,
        check_row_order=not q.startswith("q"),
        check_exact=not q.startswith("q"),
        rel_tol=1e-9,
        abs_tol=1e-9,
    )


def repeat_orders(paths):
    """Reverse the observed order for pairs over 10% apart in the first round."""
    pairs = {}
    for path in paths:
        for line in path.read_text().splitlines():
            row = json.loads(line)
            if "q" in row:
                pairs.setdefault((row["q"], row["engine"]), {})[row["reader"]] = row["wall"]
    for (q, engine), arms in pairs.items():
        readers = [
            name
            for name in reversed(arms)
            if name == "native" or abs(arms[name] / arms["native"] - 1) > 0.10
        ]
        if len(readers) > 1:
            yield 1, q, engine, readers


def orders(args):
    if args.repeat_from:
        yield from repeat_orders(args.repeat_from)
        return
    readers = args.readers.split(",")
    for r in range(args.offset, args.offset + args.rounds):
        for i, q in enumerate(args.queries.split(",")):
            for j, engine in enumerate(args.engines.split(",")):
                yield r, q, engine, readers[::-1] if (i + j + r) % 2 else readers


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--cores-file", type=Path)
    parser.add_argument("--queries", default=",".join(QUERIES))
    parser.add_argument("--readers", default="native,parquet,vortex,lance")
    parser.add_argument("--engines", default="streaming,in-memory")
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--repeat-from", type=Path, nargs="+")
    args = parser.parse_args()
    print(
        json.dumps(
            {
                "polars": pl.__version__,
                "workers": pl.thread_pool_size(),
                "cores": sorted(os.sched_getaffinity(0)),
            }
        ),
        flush=True,
    )
    failed = False
    for r, q, engine, order in orders(args):
        results = {}
        for reader in order:
            row = {"q": q, "engine": engine, "reader": reader, "round": r}
            try:
                frame, metrics = measure(args, q, engine, reader)
                row.update(metrics)
                if results:
                    equal(q, next(iter(results.values())), frame)
                else:
                    results[reader] = frame
                del frame
            except (
                pl.exceptions.PolarsError,
                AssertionError,
                ValueError,
                RuntimeError,
                OSError,
            ) as exc:
                failed = True
                row["error"] = str(exc)[:500]
            print(json.dumps(row), flush=True)
        results.clear()
    sys.exit(int(failed))


if __name__ == "__main__":
    main()
