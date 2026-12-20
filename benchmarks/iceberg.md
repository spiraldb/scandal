# Local Iceberg v3 comparison

[iceberg.py](iceberg.py) runs identical queries on a single snapshot through
three readers. Both DataFusion readers execute SQL in persistent Rust processes
using the [same query loop](../crates/scandal-datafusion/examples/iceberg/worker.rs).
Python generates data, drives the comparison and runs DuckDB.

* [Scandal](../crates/scandal-datafusion/examples/iceberg_bench.rs) registers
  the current snapshot via `try_from_iceberg_metadata` on DataFusion 56.
* [Apache Iceberg](iceberg-native/src/main.rs) opens the same metadata JSON
  through OpenDAL's local filesystem and registers `IcebergStaticTableProvider`
  directly in Rust. The read-only provider pins the snapshot. The standalone
  crate pins `iceberg-datafusion` 0.11 and DataFusion 54.2 in its own lockfile
  because this Iceberg release requires DataFusion 54.
* DuckDB 2.0.1 uses its Iceberg extension through a view over `iceberg_scan`.

## Reproduce

Run from the repository root on Linux with Python 3.12 and Ohm. Both local
Rust builds use the same optimizations and target directory.

```sh
python3 -m venv /tmp/iceberg-env
. /tmp/iceberg-env/bin/activate
python -m pip install 'pyiceberg[sql-sqlite,pyarrow]==0.12.0' \
  duckdb==2.0.1 numpy==2.5.5 pyarrow==26.0.1 fastavro==1.14.0
python -c "import duckdb; duckdb.execute('INSTALL httpfs; INSTALL avro; INSTALL iceberg')"
(
  set -e
  export CARGO_PROFILE_DEV_OPT_LEVEL=3
  export CARGO_PROFILE_DEV_DEBUG=0
  export CARGO_PROFILE_DEV_DEBUG_ASSERTIONS=false
  export CARGO_PROFILE_DEV_OVERFLOW_CHECKS=false
  export CARGO_PROFILE_DEV_CODEGEN_UNITS=16
  export CARGO_PROFILE_DEV_INCREMENTAL=false
  cargo +ohm -Zohm-defaults=no build --locked --target-dir target \
    --manifest-path benchmarks/iceberg-native/Cargo.toml
  cargo +ohm -Zohm-defaults=no build --locked -p scandal-datafusion \
    --features iceberg --example iceberg_bench
)
taskset -c 0-3 python benchmarks/iceberg.py --plans > iceberg.csv 2> plans.txt
```

Select four available physical cores. A smaller smoke run can use
`--files 2 --rows-per-file 262144 --repeats 1`. For offline execution,
skip INSTALL and pass `--extensions DIR` containing matching DuckDB httpfs,
avro and iceberg `.duckdb_extension` files. Pass `--worker PATH` for Scandal
and `--native PATH` for the Apache Iceberg binary when using a custom target.

## What is measured

PyIceberg 0.12 writes a single unpartitioned v2 append. The generator retains
its compatible data manifests and writes a v3 manifest list with field 520
and a new metadata JSON with snapshot and table row lineage. The fixture has
no deletes or schema changes. Each file holds 2,097,152 consecutive IDs in two
row groups, a deterministic modular amount and a bucket cycling through 1,000
values. Each query returns a count and sum checked against NumPy.

* **Full** reads all amounts.
* **Range** selects 1,024 consecutive IDs inside one row group of one file.
* **Sparse** selects bucket 7, scattered across every row group.

Each engine registers its table once. The CSV separates that step from
queries since engines can defer different amounts of work to planning.
Each query includes SQL planning through collection of the single result
row. Rust worker IPC is outside the timer. DuckDB converts the result to
Python inside the timer. Both DataFusion sessions target four partitions
and use four Tokio workers. DuckDB uses four threads with default settings
otherwise. The engine order rotates after each iteration. Iteration 0 is the
first execution of each query. Only Full runs immediately after registration.
The filesystem cache is already warm from fixture generation. Provider caches
persist across queries. Median rows summarize iterations 1 through 9. The
optional plan capture runs after all timed queries.

Linux `/proc/PID/io` supplies `rchar`, the bytes returned by read-like calls,
including cached reads, repeated reads and small bookkeeping or pipe reads.
Each reader runs in a separate process. Memory-mapped accesses may bypass
these counters. Use them to compare read volume, without inferring device
traffic or unique file bytes.

The current Scandal worker installs the standard Scandal optimizer rules, including
aggregate pushdown. See the [new study](../docs/benchmark-iceberg.html) for this
configuration and the [capture instructions](scan-study.md) for its build profile.

## Reading the earlier plans

The [physical plans](iceberg-plans.txt) show projection and filter pushdown
for all three readers. Scandal's scan projects `amount` and takes two filters
for Range and one for Sparse. DuckDB shows both predicates directly on
`ICEBERG_SCAN` in their respective queries. Apache Iceberg's Rust scan projects
`[id,amount]` for Range and `[amount,bucket_id]` for Sparse. Its `predicate`
field contains the corresponding comparison in each plan. The residual
`FilterExec` is expected because the provider declares inexact pushdown.

The Scandal scan exposes four DataFusion partitions. Apache Iceberg 0.11
exposes one output partition before DataFusion repartitions for aggregation.
The Iceberg reader still allows concurrent file reads. Its default data file
and manifest concurrency follow the available CPU count, and row group
filtering is enabled. The harness leaves those defaults intact.

## Earlier run without the additional optimizer rules

[Raw samples](iceberg.csv) cover 33,554,432 rows, 16 files and 131,793,990
Parquet bytes on an Intel Xeon 2.80 GHz, pinned to CPUs 0–3. All 90 count
and sum pairs matched the generator. This run used the Iceberg stack on top of
`develop` at `34114af0`. A separate build was running on the shared host at
the start of the comparison. Small timing differences may reflect contention.

Times are milliseconds. The first execution of each query is listed separately
from its warm median. Read volume is the warm median in decimal MB.

| Phase | Scandal | Apache Iceberg on DataFusion | DuckDB |
| --- | ---: | ---: | ---: |
| Registration (ms) | 14.39 | 3.63 | 1.27 |
| Full first (ms) | 130.36 | 383.05 | 103.46 |
| Full warm (ms) | 93.45 | 363.75 | 87.83 |
| Full read (MB) | 76.27 | 84.66 | 76.54 |
| Range first (ms) | 26.34 | 33.90 | 29.00 |
| Range warm (ms) | 23.99 | 27.84 | 27.38 |
| Range read (MB) | 4.03 | 4.55 | 4.14 |
| Sparse first (ms) | 79.17 | 525.58 | 97.95 |
| Sparse warm (ms) | 84.81 | 490.56 | 98.28 |
| Sparse read (MB) | 79.20 | 87.59 | 79.46 |
| Registration + first full (ms) | 144.75 | 386.68 | 104.73 |

### Registration follow-up

A separate diagnostic timed Scandal registration in 11 fresh worker processes
per case on the same four CPUs. The median was 7.70 ms for an empty table
without a snapshot, 11.81 ms for one file and 12.07 ms for 16 files. Populated
tables used 110,000 rows per file. These measurements include provider setup
and registration in an existing DataFusion context.

Scandal reads the manifest list and decodes manifests during registration.
Apache Iceberg defers this work until the scan. The default Scandal path also
creates a Vortex session three times for a populated table and twice for an
empty one. This experiment did not isolate the cost of session creation.
