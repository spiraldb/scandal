# Benchmarks

2026-12-31 · 8 cores of a 16-core Intel Xeon 2.80 GHz virtual machine, local NVMe · 8 workers · revision `a484c4e8ea381e13176bbf2837a7b976ea059c41`

The date above is the ScanDAL measurement date, because some baselines are from 29 December. Simulated Polars used four workers.

Each comparison runs the same queries in the same [host](glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") on the same files, comparing ScanDAL with the format's existing reader. We time the whole query.

Speedup is baseline time divided by ScanDAL time, so values above `1.00×` favour ScanDAL. Each cell in the speedup tables is the geometric mean of the per-query speedups for one suite and layout. A dash in those tables marks a combination that was not measured.

## Wall time speedup

Iceberg, Lance and `delta-rs` baselines run on older DataFusion versions than ScanDAL's 56.0.0, listed under [Baselines](#baselines).

| Engine and format | TPC-H SF10 | ClickBench (100M rows) | TPC-DS SF10 | TPC-H SF10 (simulated) | Iceberg (local) | Iceberg (simulated) | Delta (local) | Delta (simulated) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| DataFusion Parquet | 1.31× | 1.67× | 1.76× | — | — | — | — | — |
| DataFusion Vortex | 1.39× | 1.79× | 1.42× | — | — | — | — | — |
| DataFusion Lance | 3.59× | — | — | — | — | — | — | — |
| DuckDB Parquet | 1.11× | 1.62× | 1.18× | — | — | — | — | — |
| DuckDB Vortex | 1.52× | 1.48× | 1.57× | — | — | — | — | — |
| DuckDB Lance | 1.96× | — | — | — | — | — | — | — |
| Polars Parquet | 0.90× | — | — | 1.10× | — | — | — | — |
| DataFusion Iceberg · ClickBench, 100M rows | — | — | — | — | 6.85× | 4.36× | — | — |
| DataFusion Iceberg · TPC-H SF10 | — | — | — | — | 11.03× | 4.80× | — | — |
| DataFusion Iceberg · TPC-H SF10, partitioned by month | — | — | — | — | 8.86× | 3.84× | — | — |
| DataFusion Delta · TPC-H SF10 | — | — | — | — | — | — | 2.90× | 4.65× |

## Where ScanDAL loses

**Ten lowest wall-time speedups.** Other losses appear in the per-query pages. A dash in `Reason` means no diagnosis is recorded.

| Suite | Engine | Format | Query | Wall speedup | Reason |
| --- | --- | --- | --- | ---: | --- |
| TPC-DS SF10 | DuckDB | Parquet | Q72 | 0.41× | DuckDB chooses a worse join order with ScanDAL’s estimates. |
| TPC-DS SF10 | DuckDB | Vortex | Q72 | 0.42× | — |
| TPC-DS SF10 | DuckDB | Vortex | Q88 | 0.48× | — |
| TPC-DS SF10 | DuckDB | Parquet | Q17 | 0.55× | DuckDB chooses a worse join order with ScanDAL’s estimates. |
| TPC-DS SF10 | DuckDB | Parquet | Q25 | 0.57× | DuckDB chooses a worse join order with ScanDAL’s estimates. |
| TPC-DS SF10 | DuckDB | Parquet | Q29 | 0.64× | DuckDB chooses a worse join order with ScanDAL’s estimates. |
| TPC-H SF10 | Polars | Parquet | Q11 | 0.69× | — |
| TPC-H SF10 | Polars | Parquet | Q9 | 0.77× | — |
| TPC-H SF10 | Polars | Parquet | Q22 | 0.78× | — |
| TPC-H SF10 | Polars | Parquet | Q16 | 0.82× | — |

On the four diagnosed TPC-DS Parquet queries, DuckDB picks a slower join order even when it plans with measured counts. Compare plans against `read_parquet` as described in [When a query gets slower](../engines/duckdb.md#when-a-query-gets-slower).

Against Polars on local TPC-H, ScanDAL's wall-time speedup is `0.90×`. Against Polars on simulated object storage, ScanDAL reaches `1.10×` in wall time at `0.88×` CPU speedup.

## Query counts

Each count tallies individual query comparisons across engines, formats and layouts, so the same query contributes once per combination. Wall-time speedups from `0.97×` through `1.03×` count as within 3%. Classification uses unrounded ratios rather than the two-decimal figures shown in the tables.

| Suite | Faster by more than 3% | Within 3% | Slower by more than 3% |
| --- | ---: | ---: | ---: |
| TPC-H SF10 | 123 | 8 | 22 |
| ClickBench (100M rows) | 163 | 3 | 2 |
| TPC-DS SF10 | 363 | 12 | 21 |
| TPC-H SF10 (simulated) | 15 | 1 | 6 |
| Iceberg (local) | 85 | 0 | 0 |
| Iceberg (simulated) | 85 | 0 | 0 |
| Delta (local) | 22 | 0 | 0 |
| Delta (simulated) | 22 | 0 | 0 |
| Total | 878 | 24 | 51 |

## CPU time speedup

CPU time is process CPU time summed across all threads.

| Engine and format | TPC-H SF10 | ClickBench (100M rows) | TPC-DS SF10 | TPC-H SF10 (simulated) | Iceberg (local) | Iceberg (simulated) | Delta (local) | Delta (simulated) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| DataFusion Parquet | 1.34× | 1.59× | 1.64× | — | — | — | — | — |
| DataFusion Vortex | 1.36× | 1.69× | 1.25× | — | — | — | — | — |
| DataFusion Lance | 1.96× | — | — | — | — | — | — | — |
| DuckDB Parquet | 1.11× | 1.70× | 1.19× | — | — | — | — | — |
| DuckDB Vortex | 1.40× | 1.47× | 1.69× | — | — | — | — | — |
| DuckDB Lance | 1.87× | — | — | — | — | — | — | — |
| Polars Parquet | 0.92× | — | — | 0.88× | — | — | — | — |
| DataFusion Iceberg · ClickBench, 100M rows | — | — | — | — | 2.42× | 2.30× | — | — |
| DataFusion Iceberg · TPC-H SF10 | — | — | — | — | 2.70× | 2.50× | — | — |
| DataFusion Iceberg · TPC-H SF10, partitioned by month | — | — | — | — | 2.60× | 2.44× | — | — |
| DataFusion Delta · TPC-H SF10 | — | — | — | — | — | — | 2.82× | 2.65× |

## Method

### Machine and data

Times are medians of three runs per query and reader. Files were resident in the page cache. Each query ran in a fresh process, except local Polars queries, which shared a process per round.

DataFusion times table registration through collection. DuckDB creates views before timing. Both exclude answer serialization. Every answer was compared with its baseline, and all reported answers matched.

### Baselines

ScanDAL ran on DataFusion 56.0.0, DuckDB 2.0.0 and Polars.

| Baseline | Reader | Engine |
| --- | --- | --- |
| DataFusion Parquet | built-in | DataFusion 56.0.0 |
| DuckDB Parquet | built-in | DuckDB 2.0.0 |
| Polars Parquet | built-in | Polars |
| Vortex DataFusion | V2, rev `f76cabae` | DataFusion 56.0.0 |
| Vortex DuckDB | V2, rev `f76cabae` | DuckDB 2.0.0 |
| Lance DataFusion | Lance 15.0.0 | DataFusion 55.3.0 |
| Lance DuckDB | DuckDB extension | DuckDB 2.0.0 |
| Apache Iceberg Rust | 0.11.0 | DataFusion 54.2.0 |
| `delta-rs` | `delta-rs` | DataFusion 55.3 |

The run did not record release numbers for `delta-rs`, the DuckDB Lance extension or Polars.

ScanDAL and the DataFusion and DuckDB Parquet baselines were measured on 31 December 2026. The other baselines were measured on 29 December on the same machine and files. Baselines measured on both days differed by 2 to 5% per suite.

### Object storage

Object storage was simulated locally with 30 ms to the first byte and 100 MiB/s per request. Polars used its streaming engine on both local and simulated runs, with four workers on simulated storage.

### Queries left out

The exclusions below apply to the published tables. By default, `benchmarks/run.py` includes ClickBench C17 with an added `ORDER BY`, Iceberg C0 and DuckDB Lance Q1, so pass `--queries` to select the published subset. Any answer mismatch stops the run.

DuckDB's Lance extension truncates decimal averages, so TPC-H Q1 is omitted for that reader.

ClickBench queries with a `LIMIT` add sort keys to break ties for answer comparison. C17 has no order of its own and adding one turns it into a different, much easier query, so it is omitted.

Iceberg omits ClickBench C0 because ScanDAL counts rows from manifests while the baseline scans the table.

## Reproducing a comparison

Building and running the suite requires Linux, Python 3.11 or newer, Rust, Git, a C++20 compiler, `libclang`, CMake, Ninja and `protoc`.

Follow [`benchmarks/README.md`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md) to generate datasets, convert formats, build optional baselines and set up simulated S3. For TPC-H Parquet, place shards one directory down under the data root, such as `data/tpch/parquet/00/lineitem.parquet`.

`benchmarks/build.py` builds the base DataFusion and DuckDB executables only. The commands below run a three-query smoke test from the repository root with one repetition and four workers:

```sh
python3 benchmarks/build.py
python3 benchmarks/run.py --suite tpch --host datafusion --format parquet \
  --data data/tpch --queries Q1,Q6,Q3 --reps 1 --workers 4 \
  --output samples.jsonl --records comparison.json
python3 benchmarks/bench.py validate --data comparison.json
```

By default, `benchmarks/run.py` runs all queries for three repetitions with one worker on the process's current CPU affinity. Pass `--cores` to pin available CPUs, because the runner rejects unavailable IDs. To match the published settings, use three repetitions and `--workers 8` on eight allowed CPUs. Omit `--queries` for full suites, or pass `--queries` to select the published subset.

`benchmarks/run.py` checks answers against the baseline and stops on any mismatch. `benchmarks/bench.py validate` checks the schema and values of the results file.

Passing an existing `--output` log resumes completed samples under the same configuration. Use a fresh `--output` file after rebuilding so you measure the new code. To reuse earlier baseline timings while still checking answers, pass the earlier `samples.jsonl` log to `--baselines` with a matching configuration, not `comparison.json`.

`benchmarks/run.py` runs DataFusion and DuckDB on TPC-H, TPC-DS and ClickBench. For `--suite iceberg`, it requires `--host datafusion --format parquet`. Only `--suite iceberg` accepts `--simulated`. Local Polars comparisons use [`benchmarks/polars/compare.py`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/polars/compare.py).

## Per-query results

- [TPC-H SF10](benchmarks/tpch-sf10.md)
- [ClickBench (100M rows)](benchmarks/clickbench.md)
- [TPC-DS SF10](benchmarks/tpcds-sf10.md)
- [TPC-H SF10 (simulated)](benchmarks/tpch-object-store.md)
- [Iceberg (local)](benchmarks/iceberg-local.md)
- [Iceberg (simulated)](benchmarks/iceberg-object-store.md)
- [Delta (local)](benchmarks/delta-local.md)
- [Delta (simulated)](benchmarks/delta-object-store.md)
