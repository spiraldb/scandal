"""Compare three local Iceberg providers. Run instructions in iceberg.md."""

import argparse
import json
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path
from time import perf_counter_ns
from urllib.parse import unquote, urlparse

import datafusion
import duckdb
import fastavro
import numpy as np
import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.table import StaticTable


def fixture(root, files):
    # PyIceberg 0.12 writes v2. Retain its compatible manifests, but supply
    # the v3 manifest-list field (520) and row lineage for this single append.
    catalog = load_catalog("bench", type="in-memory", warehouse=root.as_uri())
    catalog.create_namespace("db")
    ids = np.arange(files * 262144, dtype=np.int64)
    amount = (ids * 7919 + 23) % 100003
    data = pa.table({"id": ids, "amount": amount, "bucket_id": ids % 1000})
    table = catalog.create_table(
        "db.events",
        schema=data.schema,
        properties={"write.target-file-size-bytes": str(262144 * 24)},
    )
    table.append(data)
    metadata = json.loads(
        Path(unquote(urlparse(table.metadata_location).path)).read_text()
    )
    (snapshot,) = metadata["snapshots"]
    manifest_list = Path(unquote(urlparse(snapshot["manifest-list"]).path))
    with manifest_list.open("rb") as source:
        reader = fastavro.reader(source)
        schema = reader.writer_schema
        records = list(reader)
        attrs = {k: v for k, v in reader.metadata.items() if not k.startswith("avro.")}
    schema["fields"].append(
        {
            "name": "first_row_id",
            "type": ["null", "long"],
            "default": None,
            "field-id": 520,
        }
    )
    offset = 0
    for record in records:
        record["first_row_id"] = offset
        offset += record["added_rows_count"]
    if offset != len(ids):
        raise ValueError("manifest row counts disagree")
    attrs["format-version"] = "3"
    path = manifest_list.with_name("v3-list.avro")
    with path.open("wb") as target:
        fastavro.writer(target, schema, records, metadata=attrs)
    metadata.update({"format-version": 3, "next-row-id": offset})
    snapshot.update(
        {"first-row-id": 0, "added-rows": offset, "manifest-list": path.as_uri()}
    )
    output = path.with_name("v3.metadata.json")
    output.write_text(json.dumps(metadata))
    print(
        f"{offset} rows, {snapshot['summary']['total-data-files']} files, "
        f"{snapshot['summary']['total-files-size']} Parquet bytes",
        file=sys.stderr,
    )
    queries = {}
    for name, where, values in [
        ("full", "", amount),
        ("range", " WHERE id BETWEEN 100000 AND 101023", amount[100000:101024]),
        ("sparse", " WHERE bucket_id = 7", amount[7::1000]),
    ]:
        sql = "SELECT count(*), sum(amount) FROM events" + where
        queries[name] = sql, (len(values), int(values.sum()))
    return output, queries


def reads(pid):
    for line in Path(f"/proc/{pid}/io").read_text().splitlines():
        if line.startswith("rchar:"):
            return int(line.split()[1])
    raise RuntimeError("Linux /proc I/O counters required")


def compare(args, path, queries, worker):
    def scandal(sql):
        worker.stdin.write(sql + "\n")
        worker.stdin.flush()
        elapsed, count, total = map(int, worker.stdout.readline().split())
        return elapsed, [(count, total)]

    def native(sql):
        start = perf_counter_ns()
        batches = ctx.sql(sql).collect()
        elapsed = perf_counter_ns() - start
        return elapsed, [
            tuple(row.values()) for batch in batches for row in batch.to_pylist()
        ]

    def duck(sql):
        start = perf_counter_ns()
        rows = db.execute(sql).fetchall()
        return perf_counter_ns() - start, rows

    registration = {"scandal": int(worker.stdout.readline())}
    ctx = datafusion.SessionContext(
        datafusion.SessionConfig().with_target_partitions(4)
    )
    start = perf_counter_ns()
    ctx.register_table("events", StaticTable.from_metadata(path.as_uri()))
    registration["iceberg-df"] = perf_counter_ns() - start
    db = duckdb.connect(config={"threads": 4})
    if args.extensions:
        for extension in ("httpfs", "avro", "iceberg"):
            library = args.extensions.resolve() / f"{extension}.duckdb_extension"
            db.execute("LOAD '" + str(library).replace("'", "''") + "'")
    else:
        db.execute("LOAD iceberg")
    start = perf_counter_ns()
    db.execute(
        "CREATE VIEW events AS FROM iceberg_scan('"
        + str(path).replace("'", "''")
        + "')"
    )
    registration["duckdb"] = perf_counter_ns() - start
    for name, nanos in registration.items():
        print(f"{name} registration {nanos / 1e6:.3f} ms", file=sys.stderr)

    engines = [
        ("scandal", scandal, worker.pid),
        ("iceberg-df", native, "self"),
        ("duckdb", duck, "self"),
    ]
    print("query,engine,iteration,ms,rchar,count,sum")
    for case, (sql, expected) in queries.items():
        samples = {name: [] for name, _, _ in engines}
        for iteration in range(args.repeats + 1):
            for name, run, pid in engines:
                before = reads(pid)
                elapsed, rows = run(sql)
                volume = reads(pid) - before
                if rows != [expected]:
                    raise ValueError(f"{case} {name}: {rows} != {[expected]}")
                ms = elapsed / 1e6
                print(
                    f"{case},{name},{iteration},{ms:.3f},{volume},{expected[0]},{expected[1]}"
                )
                if iteration:
                    samples[name].append((ms, volume))
            engines.append(engines.pop(0))
        for name, pairs in samples.items():
            time, volume = map(statistics.median, zip(*pairs))
            print(
                f"{case},{name},median,{time:.3f},{volume},{expected[0]},{expected[1]}"
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--worker", type=Path, default=Path("target/debug/examples/iceberg_bench")
    )
    parser.add_argument(
        "--extensions", type=Path, help="directory of local DuckDB extensions"
    )
    parser.add_argument("--files", type=int, default=16)
    parser.add_argument("--repeats", type=int, default=9)
    args = parser.parse_args()
    if args.files < 1 or args.repeats < 1:
        parser.error("--files and --repeats must be positive")
    with tempfile.TemporaryDirectory() as tmp:
        path, queries = fixture(Path(tmp).resolve(), args.files)
        with subprocess.Popen(
            [args.worker, path],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        ) as worker:
            compare(args, path, queries, worker)
        if worker.returncode:
            raise RuntimeError(f"worker exited with {worker.returncode}")


if __name__ == "__main__":
    main()
