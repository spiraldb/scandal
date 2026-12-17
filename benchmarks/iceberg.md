# Local Iceberg v3 comparison

Run [iceberg.py](iceberg.py) from the repository root on Linux. All three engines
query the same immutable metadata JSON, Avro manifest list, manifests and
Parquet files. The comparison uses three reader paths.

* Scandal registers the current snapshot via `try_from_iceberg_metadata` in
  DataFusion 56 in a persistent [Rust worker](../crates/scandal-datafusion/examples/iceberg_bench.rs).
* PyIceberg registers its native Rust Iceberg provider through the DataFusion
  TableProvider FFI. PyIceberg Core 0.11 requires DataFusion 54 for ABI
  compatibility. No table is materialized into Python before querying.
* DuckDB 2.0.1 uses its Iceberg extension through a view over `iceberg_scan`.

## Reproduce

Use an isolated Python 3.12 environment. The Rust command uses the repository's
Ohm toolchain with optimized dev code and debug assertions enabled.

```sh
python3 -m venv /tmp/iceberg-env
. /tmp/iceberg-env/bin/activate
python -m pip install 'pyiceberg[sql-sqlite,pyarrow]==0.12.0' pyiceberg-core==0.11.0 \
  datafusion==54.0.0 duckdb==2.0.1 numpy==2.5.5 pyarrow==26.0.1 fastavro==1.14.0
python -c "import duckdb; duckdb.execute('INSTALL httpfs; INSTALL avro; INSTALL iceberg')"
CARGO_PROFILE_DEV_OPT_LEVEL=3 CARGO_PROFILE_DEV_DEBUG=0 \
  cargo +ohm -Zohm-defaults=no build --locked -p scandal-datafusion \
  --features iceberg --example iceberg_bench
taskset -c 0-3 python benchmarks/iceberg.py --files 16 --repeats 9 > iceberg.csv
```

Select four available physical cores on your machine. For offline execution
with predownloaded DuckDB libraries, skip INSTALL and pass `--extensions DIR`
containing matching httpfs, avro and iceberg `.duckdb_extension` files.
Pass `--worker PATH` for a custom target directory.

## What is measured

PyIceberg 0.12 writes a single unpartitioned v2 append. The generator retains
its compatible data manifests and writes a v3 manifest list with field 520
and a new metadata JSON with snapshot and table row lineage. The fixture has
no deletes or schema changes. Each file holds 262,144 consecutive IDs,
a deterministic modular amount and a bucket cycling through 1,000 values.
Each query returns a count and sum checked against the original NumPy values.

* **full** reads all amounts.
* **range** selects 1,024 consecutive IDs inside one file.
* **sparse** selects bucket 7, scattered across all files.

One registration per engine is timed separately on stderr. The engines may
defer different amounts of work to planning. Each query timing includes SQL
planning through collection of the single result row, excluding Rust worker
IPC. The Python bindings add call overhead and DuckDB converts its row to
Python inside the timer. Both DataFusion sessions target four partitions,
the worker uses four Tokio workers and DuckDB uses four threads.
Iteration 0 warms each case. The order rotates after each iteration.
The CSV reports raw values and independent warm medians. Filesystem and
provider caches stay warm across cases.

Linux `/proc/PID/io` supplies `rchar`, the bytes returned by read-like calls,
including cached reads, repeated reads and small bookkeeping or pipe reads.
Scandal has its own process. The native engines run serially in the Python
process. Memory-mapped accesses may bypass these counters. Use them to
compare read volume, without inferring device traffic or unique file bytes.

## Example run

[All samples](iceberg.csv) were captured on a Xeon 2.80 GHz with CPU affinity
0–3, 4,194,304 rows in 16 Parquet files totaling 25,802,421 bytes.
Cells show median **ms / decimal MB read** across nine warm queries.

| Query | Scandal | Iceberg on DataFusion | DuckDB |
| --- | ---: | ---: | ---: |
| Full | 20.66 / 12.60 | 144.62 / 20.99 | 22.05 / 12.86 |
| Range | 12.18 / 1.59 | 309.03 / 33.78 | 13.46 / 1.63 |
| Sparse | 21.30 / 13.00 | 195.57 / 21.39 | 24.21 / 13.26 |

Registration took 12.91, 9.12 and 1.32 ms respectively. All 90 query results
matched. The optimized DataFusion 54 plans projected only the required columns.
Both filtered plans kept a FilterExec above a single input partition from
`FFI_ExecutionPlan: IcebergTableScan`. Neither logical scan showed a pushed
filter. The range query read substantially more through that provider, so
these timings describe this particular FFI integration and version. A direct
Rust integration or a provider that pushes those filters may differ.
