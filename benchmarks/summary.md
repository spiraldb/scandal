# Benchmarks

{measurement}

ScanDAL, the DataFusion baselines on Parquet and Vortex and the DuckDB baseline on Parquet ran on 1 January 2027 with eight workers. All other baselines ran on 29 December 2026 on the same machine and files, and simulated Polars used four workers.

Each comparison runs the same SQL or DataFrame queries on the same files and times the whole query. Parquet and Vortex run in the same [host](glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") version as ScanDAL, while Lance DataFusion, Apache Iceberg Rust, and `delta-rs` run on older DataFusion releases than ScanDAL's 56.1.0, so those speedups include engine differences.

Speedup is baseline time divided by ScanDAL time, so values above `1.00×` favour ScanDAL. Each cell is the geometric mean of per-query speedups for one suite, host, format, and layout, with `—` marking unmeasured combinations. Of the 19 local cells across 15 file-format combinations, three Iceberg layouts including TPC-H SF10 partitioned by month, and one Delta layout, 18 favour ScanDAL and local Polars Parquet on TPC-H is `0.94×`.

The [nested scans benchmark](benchmarks/nested.md) reports a separate SF10 run with orders and their line items stored together. It includes peak memory and read counts and is excluded from the totals below.

## Wall time speedup

See [Baselines](#baselines) for each baseline's engine version, measurement date, and worker count.

{wall}

## Where ScanDAL loses

**Ten lowest wall-time speedups.** Other losses appear in the per-query pages, and `—` means no diagnosis is recorded.

{slow}

On the four diagnosed TPC-DS Parquet queries, DuckDB picks a slower join order even with measured counts. Compare plans against `read_parquet` in [When a query gets slower](../engines/duckdb.md#when-a-query-gets-slower).

## Query counts

Each count tallies individual query comparisons across engines, formats, and layouts. Speedups from `0.97×` through `1.03×` count as within 3% by convention from unrounded ratios, while baselines measured again on 1 January moved by up to 5% per suite. Of the 48 slower queries, 20 ran against same-day baselines and 28 against 29 December baselines, comprising 18 on Polars and 10 on Vortex in DuckDB.

{counts}

## CPU time speedup

CPU time is process CPU time summed across all threads.

{cpu}

## Method

### Timing and answer checks

Times are medians of three runs per query and reader with files in page cache. Each SQL query ran in a fresh process. DataFusion times table registration through collection, and DuckDB creates views before timing. Both exclude serialization, write answers to `SCANDAL_ANSWER` with 10 significant digits for doubles and 6 for DuckDB floats, and compare SHA-256 digests across readers and runs as described in [`benchmarks/README.md`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md#timing-and-answer-checks). Unordered TPC-H and ClickBench queries sort rows while keeping duplicates. For TPC-DS, the harness sorts every serialized result in full before hashing, so matching digests confirm identical rows and multiplicities without checking result order.

Local Polars queries shared one process per round and timed `LazyFrame` construction through collection. Outside timing, [`benchmarks/polars/compare.py`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/polars/compare.py) checks frames with `assert_frame_equal`, preserving duplicates and ignoring row order on TPC-H with `1e-9` float tolerances. All reported answers matched.

### Baselines

ScanDAL ran on DataFusion 56.1.0, DuckDB 2.0.0, and Polars.

| Baseline | Reader | Engine | Measured | Workers |
| --- | --- | --- | --- | --- |
| DataFusion Parquet | built-in | DataFusion 56.1.0 | 2027-01-01 | 8 |
| DuckDB Parquet | built-in | DuckDB 2.0.0 | 2027-01-01 | 8 |
| Polars Parquet | built-in (unrecorded) | Polars (unrecorded), streaming | 2026-12-29 | 8 local, 4 sim. |
| Vortex DataFusion | V2, rev `f76cabae` | DataFusion 56.1.0 | 2027-01-01 | 8 |
| Vortex DuckDB | V2, rev `f76cabae` | DuckDB 2.0.0 | 2026-12-29 | 8 |
| Lance DataFusion | Lance 15.0.0 | DataFusion 55.3.0 | 2026-12-29 | 8 |
| Lance DuckDB | DuckDB extension (unrecorded) | DuckDB 2.0.0 | 2026-12-29 | 8 |
| Apache Iceberg Rust | 0.11.0 | DataFusion 54.2.0 | 2026-12-29 | 8 |
| `delta-rs` | `delta-rs` (unrecorded) | DataFusion 55.3 | 2026-12-29 | 8 |

TPC-DS Q78 takes six to seven times as long on DataFusion 56.1.0 as on 56.0.0, with ScanDAL and with the existing readers. The newer release underestimates the rows left by its outer joins and builds a hash table on the larger side.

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

{links}
