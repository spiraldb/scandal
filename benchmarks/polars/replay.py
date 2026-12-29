"""Record source requests, then measure each side of the Polars IO boundary.

The replays run outside the timed comparison. Keep only one query's inputs.
"""

import argparse
import json
import time
from collections import defaultdict
from pathlib import Path
from unittest.mock import patch

import polars as pl
import scandal
from compare import QUERIES, Tables, check_cores, equal
from polars.io.plugins import register_io_source


def timed(fn):
    start = time.process_time_ns()
    wall = time.perf_counter_ns()
    value = fn()
    return value, {
        "cpu": (time.process_time_ns() - start) / 1e6,
        "wall": (time.perf_counter_ns() - wall) / 1e6,
    }


def experiment(args, q):
    requests = defaultdict(list)
    bindings = []
    scans = []
    replay = False
    actual = []
    original = scandal._native.bind

    class Imports:
        elapsed = 0

        def __getattr__(self, name):
            return getattr(pl, name)

        def DataFrame(self, *args, **kwargs):
            start = time.thread_time_ns()
            df = pl.DataFrame(*args, **kwargs)
            self.elapsed += time.thread_time_ns() - start
            return df

    imports = Imports()
    filter_time = 0
    original_filter = pl.DataFrame.filter

    def residual(frame, *args, **kwargs):
        nonlocal filter_time
        start = time.perf_counter_ns()
        result = original_filter(frame, *args, **kwargs)
        filter_time += time.perf_counter_ns() - start
        return result

    class Observe:
        def __init__(self, *params):
            self.table = original(*params)
            self.name = Path(params[1][0]).stem
            bindings.append(self.name)

        def __arrow_c_schema__(self):
            return self.table.__arrow_c_schema__()

        def scan(self, *params):
            stream = self.table.scan(*params)
            metrics = {
                "table": self.name,
                "columns": params[0],
                "prefix": params[2],
                "pushed": len(params[1]) - len(stream.residual),
                "residual": len(stream.residual),
            }
            actual.append(metrics)
            return MeasureReads(stream, metrics)

    class MeasureReads:
        def __init__(self, stream, metrics):
            self.stream = stream
            self.metrics = metrics
            self.residual = stream.residual

        def __iter__(self):
            try:
                yield from self.stream
            finally:
                self.metrics["stats"] = self.stream.stats()

    def record(fn, **kwargs):
        name = bindings[-1]
        height = next(iter(kwargs["schema"]))

        def source(columns, predicate, n, b):
            key = (fn, tuple(columns or ()), str(predicate), n, b)
            if replay:
                yield from requests[key].pop()
            else:
                physical = None if columns is None else [c for c in columns if c != height]
                scans.append((name, physical, predicate, n, b))
                frames = []
                for frame in fn(columns, predicate, n, b):
                    frames.append(frame)
                    yield frame
                requests[key].append(frames)

        return register_io_source(source, **kwargs)

    check_cores(args)
    with (
        patch.object(scandal, "pl", imports),
        patch.object(scandal, "register_io_source", record),
        patch.object(scandal._native, "bind", Observe),
    ):
        lf = QUERIES[q](Tables(args.root, args.reader))
        with patch.object(pl.DataFrame, "filter", residual):
            expected, recording = timed(lambda: lf.collect(engine=args.engine))
        rows = sum(f.height for copies in requests.values() for frames in copies for f in frames)
        batches = sum(len(frames) for copies in requests.values() for frames in copies)
        replay = True
        check_cores(args)
        result, consumer = timed(lambda: lf.collect(engine=args.engine))
        equal(q, expected, result)
        if any(requests.values()):
            raise AssertionError("replay skipped a source request")
    # Repeat only the source requests on native Parquet, including predicate
    # input columns. The sum of process CPU is comparable across overlapping
    # scans. The sum of serial wall times is not a query latency.
    del result, expected
    native_cpu = 0
    for name, columns, predicate, n, _ in scans:
        if args.reader != "parquet":
            native_cpu = None
            break
        check_cores(args)
        query = Tables(args.root, "native")[name]
        if n is not None:
            query = query.head(n)
        if predicate is not None:
            query = query.filter(predicate)
        if columns is not None:
            query = query.select(columns or pl.len())
        frame, runtime = timed(lambda query=query: query.collect(engine=args.engine))
        native_cpu += runtime["cpu"]
        del frame
    return {
        "q": q,
        "reader": args.reader,
        "engine": args.engine,
        "recording": recording,
        "consumer": consumer,
        "import_cpu": imports.elapsed / 1e6,
        "residual_wall": filter_time / 1e6,
        "inputs": actual,
        "rows": rows,
        "batches": batches,
        "native_scan_cpu": native_cpu,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("queries")
    parser.add_argument("--cores-file", type=Path)
    parser.add_argument("--reader", default="parquet")
    parser.add_argument("--engine", default="streaming")
    args = parser.parse_args()
    for q in args.queries.split(","):
        print(json.dumps(experiment(args, q)), flush=True)


if __name__ == "__main__":
    main()
