# Reproduce a comparison

Run from the repository root on Linux with Python 3.11 or newer. The runner uses
only the standard library. Build with the [repository prerequisites](../docs/reference/contributing.md#clone-build-and-test),
including Git, a C++20 compiler, libclang, CMake, Ninja and protoc.

```sh
python3 benchmarks/build.py
python3 benchmarks/run.py --suite tpch --host datafusion --format parquet \
  --data data/tpch --queries Q1,Q6,Q3 --reps 1 --workers 4 --cores 0-3 \
  --output samples.jsonl --records comparison.json
python3 benchmarks/bench.py validate --data comparison.json
```

Choose CPUs available to your process. Without `--cores` the runner inherits
its affinity. The defaults are one worker, three repetitions and all queries.
Use `--bin DIR` to point at a different directory of executables. The build
script uses `target/release/examples` or `$CARGO_TARGET_DIR/release/examples`.

## Readers

The build uses the same release settings across workspaces, with LTO off
and 16 codegen units unless overridden. By default Cargo fetches DuckDB.
For a local DuckDB build, set `DUCKDB_VERSION=v2.0.0`, `DUCKDB_SOURCE_DIR`
(the source tree) and `DUCKDB_LIB_DIR` (the directory containing `libduckdb.so`).

The base build produces `compare` and `duckdb_native_suites`. For all readers run
`python3 benchmarks/build.py upstream lance iceberg`. Each argument is optional.

| Format | DataFusion baseline | DuckDB baseline |
| --- | --- | --- |
| Parquet | DataFusion Parquet | read_parquet |
| Vortex | Vortex V1 and V2 | V1 and V2 via `upstream` |
| Lance | `lance` builds Lance 15 with DataFusion 55 | DuckDB lance extension |
| Iceberg over Parquet | `iceberg` builds Apache Iceberg Rust with DataFusion 54 | unavailable |

ScanDAL uses DataFusion 56 or DuckDB 2.0.0. Install the signed Lance extension
with `INSTALL lance` in the matching DuckDB CLI or set `LANCE_EXTENSION` to the
full filename of the extension. DuckDB 2.0.0's Lance extension can truncate decimal averages to six places
on TPC-H Q1. Treat a mismatch as a failed comparison and omit it from
published results.

The upstream build copies the pinned Vortex
DuckDB sources from Cargo's checkout into `target/upstream` for header generation.
For Vortex, `run.py` compares answers across processes. The same suite arguments
and CSV columns apply to `vortex_native_suites` (`read`, with `VORTEX_SCAN_V2=0`
or `1`) and `duckdb_native_suites` (`scandal`). For a paired CPU measurement,
pass those two commands to `ab.py` with distinct `SCANDAL_ANSWER` paths.
The native DataFusion examples have their own lock files because their providers
use different versions of DataFusion.

## Input directories

Use a separate root per suite. Each table has the same name in every shard.
Keep the row order and schema identical across conversions. For instance,

```text
data/tpch/parquet/00/lineitem.parquet
data/tpch/parquet/01/lineitem.parquet
data/tpch/vortex/00/lineitem.vortex
data/tpch/lance/lineitem.lance/
data/tpcds/queries.jsonl
data/tpcds/parquet/00/store_sales.parquet
data/clickbench/parquet/hits_0.parquet
data/clickbench/parquet/hits_1.parquet
data/clickbench/lance/hits.lance/
```

The format subdirectory is optional. A Lance table is one dataset directory
containing its fragments. Keep commas out of paths. For TPC-DS, export the
99 queries with the data. TPC-H and ClickBench SQL live in [sql](sql).

### Generate TPC-H and TPC-DS

With the public DuckDB Python package installed, run this in a fresh directory.
Set `suite` to `"tpcds"` for the second dataset. The example splits large tables
into 16 contiguous parts and leaves tiny dimensions intact.

```python
from pathlib import Path
import duckdb

suite = "tpch"
root = Path("data") / suite
root.mkdir(parents=True)
db = duckdb.connect(str(root / "source.db"))
db.execute(f"INSTALL {suite}")
db.execute(f"LOAD {suite}")
db.execute("CALL dbgen(sf=10)" if suite == "tpch" else "CALL dsdgen(sf=10)")
if suite == "tpcds":
    db.execute(f"COPY (FROM tpcds_queries()) TO '{root}/queries.jsonl' (FORMAT JSON)")
for (name,) in db.execute("SHOW TABLES").fetchall():
    n = db.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
    parts = 16 if n >= 16 * 122880 else 1
    for i in range(parts):
        folder = root / "parquet" / f"{i:02}"
        folder.mkdir(parents=True, exist_ok=True)
        lo, hi = n*i//parts, n*(i+1)//parts
        db.execute(f"COPY (FROM {name} WHERE rowid >= {lo} AND rowid < {hi}) "
                   f"TO '{folder}/{name}.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")
```

For ClickBench follow the Parquet download instructions in the
[ClickBench DuckDB benchmark](https://github.com/ClickHouse/ClickBench/tree/main/duckdb).
Use the full dataset. Keep the 100 parts as `hits_0.parquet` through
`hits_99.parquet`. If starting with a single Parquet file, split it with
DuckDB using the loop above with `parts = 100` and `file_row_number` from
`read_parquet('hits.parquet', file_row_number=true)` in place of `rowid`.
Exclude that extra column from the output.

### Long and nested lists

[lists.sql](sql/lists.sql) is a standalone development suite. Generate both
tables with [Vortex Bench](https://github.com/vortex-data/vortex/tree/7b5dc3a/vortex-bench)
and register the same files with each reader. Use the DuckDB SQL dialect
in DataFusion for the list lambdas.

| Queries | Table | Input |
| --- | --- | --- |
| S0–S10 | `statpopgen` | Vortex contributors’ [StatPopGen queries](https://github.com/vortex-data/vortex/blob/7b5dc3a/vortex-bench/sql/statpopgen.sql) on the first 100,000 gnomAD chr21 variants |
| U1–U5 | `statpopgen` | The same variants, including nullable `GT` and `DP` lists |
| U6 | `stacktraces` | PolarSignals SF1, one million samples with `locations[].lines[]` |

Compare unordered rows with multiplicity, preserving list order and null
positions. U1 and U5 each return 415,100,000 rows. The DuckDB checker used by
`run.py` rejects list cells, so use a consumer that handles nested results.

### Short lists, unequal lengths and nested events

[nested.sql](sql/nested.sql) is a standalone suite. Build the
inputs with [nested.py](nested.py) and Python DuckDB. The example uses the
flat SF10 Parquet shards from above and four hours of public
[GH Archive](https://www.gharchive.org/) events.

```sh
mkdir -p data/nested/raw
for hour in 0 1 2 3; do
  file="2024-10-01-$hour.json.gz"
  curl -fsSL "https://data.gharchive.org/$file" -o "data/nested/raw/$file"
done
python3 benchmarks/nested.py data/nested --tpch data/tpch/parquet \
  --events data/nested/raw/2024-10-01-[0-3].json.gz
```

Register each file in `data/nested/parquet` under its stem in each reader.
Compare all rows, including nulls, in any order. Omit either input option
to skip its table. The generator always writes `ragged`.

| Queries | Table | Question |
| --- | --- | --- |
| N1–N3 | `order_lines` | How much does reading lengths, one leaf, or several leaves of the same repeated struct cost? |
| N4–N5 | `ragged` | Do reductions distinguish null, empty and all-null lists? Does side-by-side expansion pad the shorter list with nulls? |
| N6–N7 | `events` | Can a filter on a nested field or an expansion of pull request labels skip the sibling commit records? |

Each order contains its one to seven lines in line number order. The default
`--max-orderkey 3750000` selects a development subset by key across all shards.

Generate the full SF10 inputs for N1–N3 in a fresh directory.

```sh
python3 benchmarks/nested.py data/nested-sf10 --tpch data/tpch/parquet --full-tpch
```

Register all `data/nested-sf10/parquet/*/order_lines.parquet` files together
as `order_lines`. The generator writes one file per input `orders` shard,
joining by key across all `lineitem` files. With the SF10 inputs above this
gives 16 files of 937,500 orders each. Follow [the conversion steps](#convert-the-same-files)
with `data/nested-sf10` in place of `data/tpch` for Vortex.

Check N1 and N2 against the count and total quantity in flat `lineitem`,
applying the same order key bound for a subset. For the full dataset, check N3
against [TPC-H Q12](sql/tpch.json) (entry `T12`) on the flat tables.

| Query | Expected SF10 rows in SELECT order |
| --- | --- |
| N1 | 59986052 |
| N2 | 1529738036 |
| N3 | MAIL, 62071, 93045 |
| N3 | SHIP, 62426, 93261 |

Run the full nested comparison with GNU time (`/usr/bin/time`) on Linux.
Build the readers with `python3 benchmarks/build.py upstream` first. To match
the DataFusion build with scan counters, also run the command below. Pick
eight physical cores and use a fresh file for the samples.

```sh
CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
  cargo build --release --locked -p scandal-datafusion --example compare --features counts
for host in duckdb datafusion; do
  for fmt in parquet vortex; do
    taskset -c 0-7 python3 benchmarks/nested_run.py --data data/nested-sf10 \
      --host "$host" --format "$fmt" --workers 8 --reps 10 || exit 1
  done
done > nested-sf10.jsonl
```

The runner warms the files, checks a warm-up pair, then alternates both
readers on each query. Each JSON line contains one measured run. To extend a
comparison by five pairs, append the output from the same command with
`--query N1 --after 10 --reps 5` for the chosen query and host. Verify the
scale, revision and machine before replacing `benchmarks/nested-sf10.jsonl`.
Update [the method](nested.md) and run `python3 benchmarks/bench.py render`.
The page checks for missing pairs and agreement across formats within each
host. It keeps these measurements separate from the flat benchmark totals.

In `ragged`, one parent in 1,024 has 4,096 samples. The others have at most
three. N4 has separate rows for null lengths and zero lengths, each with
262,144 parents. N5 emits six groups covering 5,765,120 positions. Its
weighted sum checks the pairing of values around a null element.

The four archives contain 748,701 events. N6 counts 258,817 pushes to
`main`. N7 counts 38,458 label occurrences on pull request events, including
repeated observations of the same pull request. Neither query needs commit hashes.
Check both formats against the archive totals. Agreement between readers
of the same file can miss a conversion error.

| Query | Group | Expected result in SELECT order |
| --- | --- | --- |
| N6 | All | 258817, 90850, 43299 |
| N7 | Unmerged | false, 28385, 10724 |
| N7 | Merged | true, 10073, 6252 |

For a smaller conversion check, use a nullable Boolean column with no true
values. Run this in DuckDB from the repository root.

```sql
COPY (
    SELECT CASE WHEN i % 3 = 0 THEN NULL ELSE false END AS b
    FROM range(8209) AS t(i)
) TO 'flags.parquet' (FORMAT PARQUET, COMPRESSION ZSTD);
```

To check the upstream writer, build `upstream` and run the following command.
Use a fresh destination for each attempt. The upstream conversion can
intermittently turn false values into true values.

```sh
MODES=read VORTEX_SCAN_V2=0 target/release/examples/vortex_native_suites copy 1 0 flags
```

With each file registered as `flags`, the following query must
return `8209, 5472, 0`.

```sql
SELECT count(*), count(b), count(*) FILTER (WHERE b) FROM flags;
```

### Convert the same files

Build `upstream` for Vortex conversion. Keep the Parquet and Vortex files side by side under the same
shard directory or move the converted files to the matching Vortex tree.
For example, from the repository root run

```sh
for file in data/tpch/parquet/*/*.parquet; do
  stem=${file%.parquet}
  target/release/examples/vortex_native_suites copy 4 0 "$stem"
  dest=data/tpch/vortex/$(basename "$(dirname "$stem")")
  mkdir -p "$dest"
  mv "$stem.vortex" "$dest/"
done
```

For Lance install `pylance` and `pyarrow`. Repeat for each table, using
`hits_*.parquet` for ClickBench. Choose a writer compatible with Lance 2.2.

```python
from pathlib import Path
import lance
import pyarrow.dataset as ds

root = Path("data/tpch")
(root / "lance").mkdir(exist_ok=True)
for part in (root / "parquet/00").glob("*.parquet"):
    files = sorted((root / "parquet").glob(f"*/{part.name}"))
    table = ds.dataset([str(f) for f in files], format="parquet")
    lance.write_dataset(table.scanner().to_reader(), str(root / "lance" / f"{part.stem}.lance"),
                        data_storage_version="2.2")
```

### Iceberg

Use `--suite iceberg --host datafusion --format parquet --data data/iceberg`.
The runner reads `tpch10-local.json`, or `tpch10-s3.json` with `--simulated`.
Each maps table names to current metadata locations, for example
`{"lineitem":{"meta":"s3://bench/tpch10/lineitem/metadata/current.metadata.json"}}`.
Set `--dataset` to change the prefix. Names beginning with `hits` use ClickBench SQL.

Create local tables with `pyiceberg[sql-sqlite,pyarrow]` and the Parquet inputs above.

```python
from pathlib import Path
import json
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog

root = Path("data/iceberg").resolve()
root.mkdir(parents=True)
catalog = SqlCatalog("local", uri=f"sqlite:///{root}/catalog.db",
                     warehouse=(root / "local").as_uri())
catalog.create_namespace("tpch10")
locations = {}
for part in Path("data/tpch/parquet/00").glob("*.parquet"):
    name = part.stem
    for i, file in enumerate(sorted(part.parents[1].glob(f"*/{part.name}"))):
        rows = pq.read_table(file)
        if i == 0:
            table = catalog.create_table(f"tpch10.{name}", rows.schema,
                properties={"format-version": "2", "write.target-file-size-bytes": str(128 << 20)})
        table.append(rows)
    locations[name] = {"meta": table.metadata_location}
(root / "tpch10-local.json").write_text(json.dumps(locations))
```

For simulated S3 create a separate catalog with a fresh SQLite database,
warehouse `s3://bench` and a local S3-compatible service such as MinIO. Set
PyIceberg's `s3.endpoint`, `s3.access-key-id` and `s3.secret-access-key` to that
service's settings. Create bucket `bench`, repeat the writes and save locations
as `tpch10-s3.json`. Mirror the bucket into `data/iceberg/bench` with
`mc mirror local/bench data/iceberg/bench` using your configured alias.
The metadata and manifests must retain their S3 URIs. The runner serves
the mirror on loopback with 30 ms latency and 100 MiB/s per request.
The service is only needed for preparation.

## Timing and answer checks

Each reader runs in a fresh process per query and repetition, rotating start
order, with CPU affinity, worker counts, and glibc trim thresholds set.
DataFusion times table registration through collection; DuckDB creates views
before timing the query. Both exclude answer serialization and report process
read counts and bytes (simulated S3 adds `heads`, `gets`, and
`transferred_bytes`).

Examples write answers to `SCANDAL_ANSWER` with 10 significant digits for
doubles (6 for DuckDB floats) and sort rows when SQL omits `ORDER BY`.
ClickBench uses `C0`–`C42` with tie-breakers before `LIMIT`, and TPC-DS sorts
serialized rows preserving duplicates. `run.py` compares SHA-256 digests across
readers and repetitions and exits nonzero on any failure or mismatch.

## Resume and publish

Repeat the same command with the same output to resume. Keep inputs and
binaries unchanged. Use a new log after rebuilding or correcting an answer.
An interrupted final line is discarded. Failed processes are logged and
retried on resume. Mismatches stop publication and remain visible on resume.

`--baselines FILE` takes the other readers' samples from the log of an earlier
run and measures only ScanDAL, still comparing the answers. The baselines stay
valid until their version, the data or the machine changes. Measure one suite
with both sides again to see how far the machine has drifted, and name the date
of the baselines in [summary.md](summary.md).

`--records FILE` writes a standalone results document, replacing FILE.
It also works on a completed log without rerunning queries. Vortex prints
both comparisons and exports V2 because the site accepts one baseline per
query. Copy verified records into [results.json](results.json), fill in the
run details, and update the method text in [summary.md](summary.md). Publish only SF10 TPC suites and the full 100M ClickBench set,
with several files per large table. The runner trusts the input scale.

Each record names `suite`, `host`, `format`, `query`, `baseline_wall_ms`,
`scandal_wall_ms`, `baseline_cpu_ms`, `scandal_cpu_ms` and `runs`. Optional
fields are `baseline`, `group` and `note`. Simulated S3 records carry both
the `iceberg-object-store` suite and an explicit simulation note.

```sh
python3 benchmarks/bench.py validate
python3 benchmarks/bench.py render
python3 benchmarks/bench.py render --check
python3 -m unittest discover -s benchmarks
```

See [Measuring performance](../docs/reference/contributing.md#measuring-performance) for profiling, `ab.py`, and glibc allocator settings.
