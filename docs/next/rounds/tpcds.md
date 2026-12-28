# TPC-DS SF1 at eight workers

## Wrong or missing answers

None across 1,188 runs. DuckDB and DataFusion 56 each executed all 99 queries
on Parquet and Vortex. All three arms agreed within each host and format,
including row order where the SQL contains ORDER BY. Other rows are sorted
with duplicates retained. The comparison harness rounds doubles to ten
significant digits and DuckDB floats to six. Native here means read_parquet
or read_vortex in DuckDB and the corresponding DataFusion reader.

## Confirmed losses

Next divided by the named control. Of 792 comparisons, 253 crossed 1.10 on
one pass. The 25 largest by max(CPU, wall) went to ab.py -w 8. All 25
remained over 1.10 by median on at least one measure. Single-run results
use the merged baseline b90644117. D is DuckDB, F is DataFusion.

| Host | File | Q | Control | CPU | Wall |
|---|---|---:|---|---:|---:|
| D | V | 58 | native | 10.02 | 6.11 |
| D | P | 58 | native | 7.63 | 2.57 |
| D | V | 83 | native | 3.42 | 1.33 |
| D | P | 17 | native | 3.25 | 0.90 |
| D | P | 37 | native | 3.06 | 1.78 |
| D | P | 83 | native | 3.04 | 1.72 |
| F | P | 2 | native | 2.69 | 1.27 |
| D | P | 37 | current | 2.68 | 1.17 |
| D | P | 82 | current | 2.44 | 1.22 |
| D | P | 82 | native | 2.44 | 1.84 |
| D | P | 99 | native | 2.30 | 1.70 |
| F | P | 58 | native | 2.29 | 1.39 |
| D | P | 93 | native | 2.16 | 1.76 |
| D | V | 82 | current | 2.16 | 1.81 |
| D | V | 17 | native | 2.11 | 1.43 |
| D | P | 16 | native | 2.08 | 1.34 |
| D | P | 62 | native | 2.00 | 1.96 |
| D | P | 99 | current | 2.00 | 1.41 |
| D | P | 50 | native | 1.99 | 1.26 |
| D | V | 37 | current | 1.92 | 1.11 |
| D | P | 16 | current | 1.92 | 1.07 |
| D | V | 88 | native | 1.87 | 1.32 |
| D | P | 15 | native | 1.83 | 1.40 |
| D | P | 45 | native | 1.73 | 1.20 |
| D | V | 50 | native | 1.33 | 1.31 |

## Geometric mean of 99 query ratios

| Host | File | CPU / native | Wall / native | CPU / current | Wall / current |
|---|---|---:|---:|---:|---:|
| D | P | 1.274 | 1.036 | 1.234 | 1.028 |
| D | V | 0.983 | 0.948 | 1.027 | 1.022 |
| F | P | 0.812 | 0.774 | 0.822 | 0.683 |
| F | V | 0.495 | 0.568 | 0.689 | 0.721 |

DuckDB 1.5.2 tpcds_queries() and dsdgen, Zstd default Parquet groups, then
COPY FORMAT vortex. SF1 kept 1,188 sequential fresh processes inside the
40-minute budget. The sweep took about five minutes. DuckDB times the query
after binding views. DataFusion includes registration. Compare within a host.
Data, SQL, harness patch, answers, logs and pairs live in
`/mnt/nvme/sn/bench/tpcds`. Run `python3 -B run.py fd` there with the
compare and patched duckdb_native_suites (db) release examples.

## DuckDB Q58 and Q83

The plans with the large losses each show three EXPORT_STATE aggregates
below the date joins. Store sales alone contains 2,493,783 date/item pairs in
2,880,404 rows. Of 2,651 Vortex Q58 SIGPROF samples, 380 were in DuckDB's
CollectionWithinCollectionComputeHeapSizes and 358 in FindOrCreateGroupsInternal.
Withholding all estimated distinct counts removes all three aggregates, but
would also lose useful eager grouping by a single repeated key.

ColumnFacts supplies an integer domain estimate when its inclusive range can
fit in the non-null population. It leaves wider ranges unknown. The estimate
cannot establish uniqueness or prune rows. The DuckDB adapter shares this
path between Scandal scans. A cutoff at half the row count hid both dimension
domains (73,049 dates and 18,000 items) while exposing the fact key estimates.
The complete estimates let DuckDB join on date before aggregating. No selection
or grouping rule changes. The single-key eager grouping test still passes.

Paired DuckDB Vortex CPU and wall ratios for the repair against b90644117,
using ab.py -w 8. The isolated branch is the store_sales subquery of Q58.

| Work | CPU | Wall | Rows handed over, baseline | Rows handed over, repair |
|---|---:|---:|---:|---:|
| Store branch | 0.084 | 0.253 | 2,898,419 | 38,078 |
| Q58 | 0.098 | 0.416 | 5,095,379 | 87,419 |
| Q83 | 0.329 | 0.677 | 557,633 | 41,358 |

Both formats agree for every host and arm in the sweep. Q58 and Q83 match
the native answers on both formats with the repair. The other losses in the
table have no post-repair measurements.
