"""Compare nested TPC-H readers in alternating pairs on a warm Linux page cache."""
import argparse
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory

import run


def queries(work):
    # The DuckDB single-table driver reads semicolon-separated SQL here.
    sql = (run.SQL / "nested.sql").read_text()
    statements = {k: v.strip() for k, v in re.findall(r"^-- (N\d+)\s+(.*?);", sql, re.M | re.S)
                  if "FROM order_lines" in v}
    if list(statements) != ["N1", "N2", "N3"]:
        raise ValueError("expected the three order_lines queries in order")
    (work / "sql").mkdir()
    (work / "sql/clickbench_queries.sql").write_text(";\n".join(statements.values()) + ";\n")
    return statements


def compare(args, work):
    sql = queries(work)
    readers = ["scandal", "v2" if args.format == "vortex" else "parquet"]
    # Read every shard even if the queries might skip a column.
    _, tables = run.tables(args, sql["N1"])
    paths = tables.get("order_lines", "").split(",")
    if len(paths) < 2:
        raise ValueError("expected multiple shards under */order_lines." + args.format)
    buf = bytearray(8 << 20)
    for path in paths:
        with open(path, "rb", buffering=0) as file:
            while file.readinto(buf):
                pass
    answers = {}
    for i, (q, text) in enumerate(sql.items()):
        if args.query and q != args.query:
            continue
        for rep in range(args.after - 1, args.after + args.reps):
            for reader in readers[::(-1 if (i + rep) % 2 else 1)]:
                sample = run.sample(args, work, {}, q, text, reader)
                if answers.setdefault(q, sample["answer"]) != sample["answer"]:
                    raise ValueError(f"{q} answer mismatch for {reader} in round {rep + 1}")
                if rep >= args.after:
                    yield dict(host=args.host, format=args.format, query=q, reader=reader,
                               workers=args.workers, files=len(paths), round=rep + 1, **sample)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    target = Path(os.environ.get("CARGO_TARGET_DIR", run.HERE.parent / "target"))
    parser.add_argument("--bin", type=Path, default=target / "release/examples")
    parser.add_argument("--host", choices=["datafusion", "duckdb"], required=True)
    parser.add_argument("--format", choices=["parquet", "vortex"], required=True)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--query", choices=["N1", "N2", "N3"], help="repeat just this query")
    parser.add_argument("--after", type=int, default=0, help="number of pairs already recorded")
    parser.set_defaults(suite="nested")
    args = parser.parse_args()
    if args.after < 0:
        parser.error("--after must be nonnegative")
    if args.reps < 5 or not 1 <= args.workers <= len(os.sched_getaffinity(0)):
        parser.error("use at least five pairs and at most one worker per available CPU")
    args.bin, args.data = args.bin.resolve(), args.data.resolve()
    with TemporaryDirectory() as tmp:
        for sample in compare(args, Path(tmp)):
            print(json.dumps(sample), flush=True)


if __name__ == "__main__":
    main()
