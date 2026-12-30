# Benchmarks

2026-12-29 · 8 cores of a 16-core Intel Xeon 2.80 GHz virtual machine, local NVMe · 8 workers · revision `531bfa81daa5b8f13cbe8375040456b9a0e95097`

Speedup is the baseline time divided by the ScanDAL time. Each cell is the
geometric mean of the query speedups for one suite and layout. A dash means
there was no measurement.

## Wall time speedup

| Engine and format | TPC-H SF10 | ClickBench (100M rows) | TPC-DS SF10 | TPC-H SF10 (simulated) | Iceberg (local) | Iceberg (simulated) | Delta (local) | Delta (simulated) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| DataFusion Parquet | 1.29× | 1.45× | 1.69× | — | — | — | — | — |
| DataFusion Vortex | 1.37× | 1.71× | 1.40× | — | — | — | — | — |
| DataFusion Lance | 3.44× | — | — | — | — | — | — | — |
| DuckDB Parquet | 1.09× | 1.31× | 1.17× | — | — | — | — | — |
| DuckDB Vortex | 1.48× | 1.41× | 1.51× | — | — | — | — | — |
| DuckDB Lance | 1.65× | — | — | — | — | — | — | — |
| Polars Parquet | 0.76× | — | — | 0.98× | — | — | — | — |
| DataFusion Iceberg · ClickBench, 100M rows | — | — | — | — | 6.73× | 4.10× | — | — |
| DataFusion Iceberg · TPC-H SF10 | — | — | — | — | 10.31× | 4.35× | — | — |
| DataFusion Iceberg · TPC-H SF10, partitioned by month | — | — | — | — | 8.18× | 3.53× | — | — |
| DataFusion Delta · TPC-H SF10 | — | — | — | — | — | — | 2.92× | 4.62× |

## CPU time speedup

| Engine and format | TPC-H SF10 | ClickBench (100M rows) | TPC-DS SF10 | TPC-H SF10 (simulated) | Iceberg (local) | Iceberg (simulated) | Delta (local) | Delta (simulated) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| DataFusion Parquet | 1.32× | 1.35× | 1.58× | — | — | — | — | — |
| DataFusion Vortex | 1.34× | 1.62× | 1.26× | — | — | — | — | — |
| DataFusion Lance | 1.91× | — | — | — | — | — | — | — |
| DuckDB Parquet | 1.10× | 1.34× | 1.18× | — | — | — | — | — |
| DuckDB Vortex | 1.38× | 1.40× | 1.65× | — | — | — | — | — |
| DuckDB Lance | 1.59× | — | — | — | — | — | — | — |
| Polars Parquet | 0.80× | — | — | 0.79× | — | — | — | — |
| DataFusion Iceberg · ClickBench, 100M rows | — | — | — | — | 2.34× | 2.17× | — | — |
| DataFusion Iceberg · TPC-H SF10 | — | — | — | — | 2.57× | 2.29× | — | — |
| DataFusion Iceberg · TPC-H SF10, partitioned by month | — | — | — | — | 2.44× | 2.23× | — | — |
| DataFusion Delta · TPC-H SF10 | — | — | — | — | — | — | 2.90× | 2.65× |

## Query counts

Wall time speedups from 0.97× through 1.03× count as within 3%.

| Suite | Faster by more than 3% | Within 3% | Slower by more than 3% |
| --- | ---: | ---: | ---: |
| TPC-H SF10 | 118 | 7 | 28 |
| ClickBench (100M rows) | 157 | 11 | 4 |
| TPC-DS SF10 | 353 | 20 | 23 |
| TPC-H SF10 (simulated) | 7 | 4 | 11 |
| Iceberg (local) | 86 | 0 | 0 |
| Iceberg (simulated) | 86 | 0 | 0 |
| Delta (local) | 22 | 0 | 0 |
| Delta (simulated) | 22 | 0 | 0 |
| Total | 851 | 42 | 66 |

## Ten lowest wall time speedups

| Suite | Engine | Format | Query | Wall speedup | Reason |
| --- | --- | --- | --- | ---: | --- |
| TPC-DS SF10 | DuckDB | Parquet | Q72 | 0.41× | DuckDB chooses a worse join order with ScanDAL’s estimates. |
| TPC-DS SF10 | DuckDB | Vortex | Q72 | 0.41× | — |
| TPC-DS SF10 | DuckDB | Vortex | Q88 | 0.46× | — |
| TPC-DS SF10 | DuckDB | Parquet | Q17 | 0.52× | DuckDB chooses a worse join order with ScanDAL’s estimates. |
| TPC-DS SF10 | DuckDB | Parquet | Q25 | 0.58× | DuckDB chooses a worse join order with ScanDAL’s estimates. |
| TPC-H SF10 | Polars | Parquet | Q3 | 0.62× | — |
| TPC-H SF10 | Polars | Parquet | Q5 | 0.62× | — |
| TPC-H SF10 | Polars | Parquet | Q11 | 0.63× | — |
| TPC-H SF10 | Polars | Parquet | Q9 | 0.65× | — |
| TPC-DS SF10 | DuckDB | Parquet | Q29 | 0.66× | DuckDB chooses a worse join order with ScanDAL’s estimates. |

## Method

Each answer was compared with the baseline. All reported answers matched. DuckDB’s Lance extension truncates decimal averages, so TPC-H Q1 is omitted for that reader.

Times are medians of three runs per query and reader. Readers alternated. Files were in the page cache. Each query ran in a fresh process except for local Polars queries, which shared a process per round.

Object storage was simulated locally with 30 ms to the first byte and 100 MiB/s per request. Polars used its streaming engine and ran with four workers on simulated storage.

DataFusion 56.0.0 and DuckDB 2.0.0 used their own Parquet readers. Both used Vortex V2 at revision f76cabae. The Lance baselines were Lance 15.0.0 on DataFusion 55.3.0 and the DuckDB Lance extension.

Apache Iceberg Rust 0.11.0 used DataFusion 54.2.0. The delta-rs baseline used DataFusion 55.3. The run did not record release numbers for delta-rs, the DuckDB Lance extension or Polars.

Iceberg excludes ClickBench C0. ScanDAL counts rows from manifests and the baseline scans the table.

[Reproduce a comparison](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md)

## Per-query results

- [TPC-H SF10](benchmarks/tpch-sf10.md)
- [ClickBench (100M rows)](benchmarks/clickbench.md)
- [TPC-DS SF10](benchmarks/tpcds-sf10.md)
- [TPC-H SF10 (simulated)](benchmarks/tpch-object-store.md)
- [Iceberg (local)](benchmarks/iceberg-local.md)
- [Iceberg (simulated)](benchmarks/iceberg-object-store.md)
- [Delta (local)](benchmarks/delta-local.md)
- [Delta (simulated)](benchmarks/delta-object-store.md)
