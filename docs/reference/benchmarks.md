# Benchmarks

2026-12-31 · 8 cores of a 16-core Intel Xeon 2.80 GHz virtual machine, local NVMe · 8 workers · revision `a484c4e8ea381e13176bbf2837a7b976ea059c41`

Speedup is the baseline time divided by the ScanDAL time. Each cell is the
geometric mean of the query speedups for one suite and layout. A dash means
there was no measurement.

## Wall time speedup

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

## CPU time speedup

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

## Query counts

Wall time speedups from 0.97× through 1.03× count as within 3%.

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

## Ten lowest wall time speedups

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

## Method

Each answer was compared with the baseline. All reported answers matched. DuckDB’s Lance extension truncates decimal averages, so TPC-H Q1 is omitted for that reader.

ScanDAL and the Parquet readers of DataFusion and DuckDB were measured on 31 December 2026. The other baselines were measured on 29 December, on the same machine and files. Baselines measured on both days differed by 2 to 5% per suite.

Times are medians of three runs per query and reader. Files were in the page cache. Each query ran in a fresh process except for local Polars queries, which shared a process per round.

Object storage was simulated locally with 30 ms to the first byte and 100 MiB/s per request. Polars used its streaming engine and ran with four workers on simulated storage.

DataFusion 56.0.0 and DuckDB 2.0.0 used their own Parquet readers. Both used Vortex V2 at revision f76cabae. The Lance baselines were Lance 15.0.0 on DataFusion 55.3.0 and the DuckDB Lance extension.

Apache Iceberg Rust 0.11.0 used DataFusion 54.2.0. The delta-rs baseline used DataFusion 55.3. The run did not record release numbers for delta-rs, the DuckDB Lance extension or Polars.

ClickBench queries with a LIMIT have extra sort keys that break ties, so that answers can be compared. C17 has no order of its own and would become a different, much easier query, so it is omitted.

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
