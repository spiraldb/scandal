"""Record source requests, then measure each side of the Polars IO boundary.

The replays run outside the timed comparison. Keep only one query's inputs.
"""

import argparse
import json
import time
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
    requests = {}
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

    class Observe:
        def __init__(self, *params):
            self.table = original(*params)
            self.name = Path(params[1][0]).stem

        def __arrow_c_schema__(self):
            return self.table.__arrow_c_schema__()

        def scan(self, *params):
            stream = self.table.scan(*params)
            metrics = {
                "table": self.name,
                "pushed": stream.pushed,
                "filtered": params[1] is not None,
            }
            actual.append(metrics)
            return MeasureReads(stream, metrics)

    class MeasureReads:
        def __init__(self, stream, metrics):
            self.stream = stream
            self.metrics = metrics
            self.pushed = stream.pushed

        def __iter__(self):
            try:
                yield from self.stream
            finally:
                self.metrics["stats"] = self.stream.stats()

    def record(fn, **kwargs):

        def source(columns, predicate, n, b):
            key = (fn, tuple(columns or ()), str(predicate), n, b)
            if replay:
                yield from requests[key]
            else:
                frames = []
                for frame in fn(columns, predicate, n, b):
                    frames.append(frame)
                    yield frame
                requests[key] = frames

        return register_io_source(source, **kwargs)

    check_cores(args)
    with (
        patch.object(scandal, "pl", imports),
        patch.object(scandal, "register_io_source", record),
        patch.object(scandal._native, "bind", Observe),
    ):
        lf = QUERIES[q](Tables(args.root, args.reader))
        expected = lf.collect(engine=args.engine)
        replay = True
        check_cores(args)
        result, consumer = timed(lambda: lf.collect(engine=args.engine))
        equal(q, expected, result)
    return {
        "q": q,
        "reader": args.reader,
        "engine": args.engine,
        "consumer": consumer,
        "import_cpu": imports.elapsed / 1e6,
        "inputs": actual,
        "rows": sum(f.height for frames in requests.values() for f in frames),
        "batches": sum(map(len, requests.values())),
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
