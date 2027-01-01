# Benchmarks

{measurement}

The date above is the ScanDAL measurement date, because some baselines are from 29 December. Simulated Polars used four workers.

Each comparison runs the same queries in the same [host](glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") on the same files, comparing ScanDAL with the format's existing reader. We time the whole query.

Speedup is baseline time divided by ScanDAL time, so values above `1.00×` favour ScanDAL. Each cell in the speedup tables is the geometric mean of the per-query speedups for one suite and layout. A dash in those tables marks a combination that was not measured.

## Wall time speedup

Iceberg, Lance and `delta-rs` baselines run on older DataFusion versions than ScanDAL's 56.0.0, listed under [Baselines](#baselines).

{wall}

## Where ScanDAL loses

**Ten lowest wall-time speedups.** Other losses appear in the per-query pages. A dash in `Reason` means no diagnosis is recorded.

{slow}

On the four diagnosed TPC-DS Parquet queries, DuckDB picks a slower join order even when it plans with measured counts. Compare plans against `read_parquet` as described in [When a query gets slower](../engines/duckdb.md#when-a-query-gets-slower).

Against Polars on local TPC-H, ScanDAL's wall-time speedup is `0.90×`. Against Polars on simulated object storage, ScanDAL reaches `1.10×` in wall time at `0.88×` CPU speedup.

## Query counts

Each count tallies individual query comparisons across engines, formats and layouts, so the same query contributes once per combination. Wall-time speedups from `0.97×` through `1.03×` count as within 3%. Classification uses unrounded ratios rather than the two-decimal figures shown in the tables.

{counts}

## CPU time speedup

CPU time is process CPU time summed across all threads.

{cpu}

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

{links}
