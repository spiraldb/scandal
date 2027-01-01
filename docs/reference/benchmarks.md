# Benchmarks

2026-12-31 · 8 cores of a 16-core Intel Xeon 2.80 GHz virtual machine, local NVMe · 8 workers · revision `a484c4e8ea381e13176bbf2837a7b976ea059c41`

ScanDAL and the DataFusion and DuckDB Parquet baselines ran on 31 December 2026 with eight workers. All other baselines ran on 29 December on the same machine and files, and simulated Polars used four workers.

Each comparison runs the same SQL or DataFrame queries on the same files and times the whole query. Parquet and Vortex run in the same [host](glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") version as ScanDAL, while Lance DataFusion, Apache Iceberg Rust, and `delta-rs` run on older DataFusion releases than ScanDAL's 56.0.0, so those speedups include engine differences.

Speedup is baseline time divided by ScanDAL time, so values above `1.00×` favour ScanDAL. Each cell is the geometric mean of per-query speedups for one suite, host, format, and layout, with `—` marking unmeasured combinations. Of the 19 local cells across 15 file-format combinations, three Iceberg layouts including TPC-H SF10 partitioned by month, and one Delta layout, 18 favour ScanDAL and local Polars Parquet on TPC-H is `0.90×`.

The [nested scans benchmark](benchmarks/nested.md) reports a separate SF10 run with orders and their line items stored together. It includes peak memory and read counts and is excluded from the totals below.

## Wall time speedup

See [Baselines](#baselines) for each baseline's engine version, measurement date, and worker count.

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

**Ten lowest wall-time speedups.** Other losses appear in the per-query pages, and `—` means no diagnosis is recorded.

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

On the four diagnosed TPC-DS Parquet queries, DuckDB picks a slower join order even with measured counts. Compare plans against `read_parquet` in [When a query gets slower](../engines/duckdb.md#when-a-query-gets-slower).

## Query counts

Each count tallies individual query comparisons across engines, formats, and layouts. Speedups from `0.97×` through `1.03×` count as within 3% by convention from unrounded ratios, while baselines measured on both 29 and 31 December drifted by 2% to 5% per suite. Of the 51 slower queries, 18 ran against same-day Parquet baselines and 33 against 29 December baselines, comprising 24 on Polars and 9 on Vortex.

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

### Timing and answer checks

Times are medians of three runs per query and reader with files in page cache. Each SQL query ran in a fresh process. DataFusion times table registration through collection, and DuckDB creates views before timing. Both exclude serialization, write answers to `SCANDAL_ANSWER` with 10 significant digits for doubles and 6 for DuckDB floats, and compare SHA-256 digests across readers and runs as described in [`benchmarks/README.md`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md#timing-and-answer-checks). Unordered TPC-H and ClickBench queries sort rows while keeping duplicates. For TPC-DS, the harness sorts every serialized result in full before hashing, so matching digests confirm identical rows and multiplicities without checking result order.

Local Polars queries shared one process per round and timed `LazyFrame` construction through collection. Outside timing, [`benchmarks/polars/compare.py`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/polars/compare.py) checks frames with `assert_frame_equal`, preserving duplicates and ignoring row order on TPC-H with `1e-9` float tolerances. All reported answers matched.

### Baselines

ScanDAL ran on DataFusion 56.0.0, DuckDB 2.0.0, and Polars.

| Baseline | Reader | Engine | Measured | Workers |
| --- | --- | --- | --- | --- |
| DataFusion Parquet | built-in | DataFusion 56.0.0 | 2026-12-31 | 8 |
| DuckDB Parquet | built-in | DuckDB 2.0.0 | 2026-12-31 | 8 |
| Polars Parquet | built-in (unrecorded) | Polars (unrecorded), streaming | 2026-12-29 | 8 local, 4 sim. |
| Vortex DataFusion | V2, rev `f76cabae` | DataFusion 56.0.0 | 2026-12-29 | 8 |
| Vortex DuckDB | V2, rev `f76cabae` | DuckDB 2.0.0 | 2026-12-29 | 8 |
| Lance DataFusion | Lance 15.0.0 | DataFusion 55.3.0 | 2026-12-29 | 8 |
| Lance DuckDB | DuckDB extension (unrecorded) | DuckDB 2.0.0 | 2026-12-29 | 8 |
| Apache Iceberg Rust | 0.11.0 | DataFusion 54.2.0 | 2026-12-29 | 8 |
| `delta-rs` | `delta-rs` (unrecorded) | DataFusion 55.3 | 2026-12-29 | 8 |

### Object storage and exclusions

Simulated object storage served local files over loopback with 30 ms to the first byte and 100 MiB/s per request.

Three exclusions apply to the published tables, whereas `benchmarks/run.py` runs them unless filtered with `--queries`:

- DuckDB Lance omits TPC-H Q1 because its extension truncates decimal averages.
- ClickBench omits C17 because adding an `ORDER BY` to break `LIMIT` ties changes the query.
- Iceberg omits ClickBench C0 because ScanDAL counts rows from manifests while the baseline scans the table.

## Reproducing a comparison

Follow [`benchmarks/README.md`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md) for prerequisites, sharded dataset generation, format conversion, and simulated S3 mirroring.

| Result family | Driver and invocation |
| --- | --- |
| Local DataFusion and DuckDB | `benchmarks/build.py` plus optional `upstream lance`, then `benchmarks/run.py` |
| Local and simulated Iceberg | `benchmarks/build.py iceberg`, then `benchmarks/run.py --suite iceberg --host datafusion --format parquet` with `--simulated` for S3 |
| Local Polars TPC-H Parquet | [`benchmarks/polars/compare.py`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/polars/compare.py) with `POLARS_MAX_THREADS=8` |
| Delta and simulated Polars | No checked-in driver. Recorded with one-off harnesses and not replayable through `run.py` |

Smoke test on three queries with one repetition and four workers:

```sh
python3 benchmarks/build.py
python3 benchmarks/run.py --suite tpch --host datafusion --format parquet \
  --data data/tpch --queries Q1,Q6,Q3 --reps 1 --workers 4 \
  --output samples.jsonl --records comparison.json
python3 benchmarks/bench.py validate --data comparison.json
```

Pass `--workers 8` and `--cores` for eight CPUs to match published runs. Start a fresh `--output` log after rebuilding, or pass an earlier `samples.jsonl` to `--baselines` to reuse baseline timings while rechecking answers.

## Per-query results

- [TPC-H SF10](benchmarks/tpch-sf10.md)
- [ClickBench (100M rows)](benchmarks/clickbench.md)
- [TPC-DS SF10](benchmarks/tpcds-sf10.md)
- [TPC-H SF10 (simulated)](benchmarks/tpch-object-store.md)
- [Iceberg (local)](benchmarks/iceberg-local.md)
- [Iceberg (simulated)](benchmarks/iceberg-object-store.md)
- [Delta (local)](benchmarks/delta-local.md)
- [Delta (simulated)](benchmarks/delta-object-store.md)
