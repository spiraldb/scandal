# Join domains

A scan has an input population and an output population. The same distinction
applies to non-null keys. A distinct count covering the column is a measurement.
Scandal adds measured counts across zones only when bounds prove that
their domains are disjoint. Deletes can remove the last copy of a key,
so physical counts on a snapshot with deletes are estimates.
A discrete range narrow enough to fit in the non-null population suggests a
dense domain. A wider range supplies no estimate of distinct keys. Even a
range that fits may contain gaps. The estimate proves neither uniqueness nor
the presence of any particular key.

Scandal opens both listing endpoints together through the store. The
scan uses both plans. A single file needs only one open. Catalog-backed
Iceberg and Lance tables use their own record counts and evidence.
The listing estimate is the mean endpoint population times the file
count. Both endpoints contribute to the observed range, whether their
domains recur or grow. Neither endpoint proves whole-table extrema,
null counts or uniqueness. A sample cannot prune.

Whole-column counts and per-zone dictionary hints travel separately.
Counts add when bounds prove disjointness. Overlap suggests a recurring
domain, estimated by the larger count. Across disjoint sampled files,
the mean key count scales with the listing length. The shared estimator
rejects inferred populations larger than the available rows.

For equality and IN, count distinct selected keys in the normalized
predicate. With explicit key counts, estimate a uniform share for each
key and independent draws across fields. Predicates on the same field
intersect before pricing. Other conditions retain the tightest marginal.
Only surviving non-null values contribute keys. Output rows and LIMIT
cap their count.

DataFusion directory and glob schemas cover the union of the endpoints.
A scanned middle file with an additional column raises a schema error.
Explicit paths use the first schema. DuckDB's explicit union by name
requires every schema regardless of sampling.

## Host interfaces

DuckDB needs the input domain beside the filtered row estimate. In
[1.5.2](https://github.com/duckdb/duckdb/blob/v1.5.2/src/optimizer/join_order/relation_statistics_helper.cpp)
an absent count falls back to the scan population. The
[2.0.0 scan estimator](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/relation_statistics/relation_statistics_scan.cpp)
also infers a range width capped at that population. An absorbed predicate
has already reduced the population. The statistics callback therefore exports
the input key count independently. DuckDB classifies positive counts as HLL
estimates and takes their maximum within an equality class. It cannot carry
a separate confidence label. Zero means unknown.

DataFusion takes the output key count in ColumnStatistics. Inference carries
Inexact precision. On an inner equality join the denominator is the larger
key count, with the non-null population as fallback. The build decision
compares bytes when both sides have them, then rows. A severe underestimate
of a join can put the full join on the build side of a semi join.

## Footer evidence

Vortex dictionary layouts give the length of the values child. Add lengths
only when all chunks use dictionaries. A known null consumes an entry
when codes cannot be null. Unused entries and duplicates across chunks
can overstate the population.

Parquet reports some counts directly. For strings without counts, the
space occupied by dictionary indexes suggests a packed width. Long RLE
runs can shrink the stream and make the inferred dictionary too small.
Headers, levels and fallback pages can inflate it. Scandal checks the
compressed payload and dictionary size for consistency and uses the
midpoint of the population interval for the inferred width. It declines
ambiguous cases. Lance exposes no count in the resident catalog used here.

### Calibration against distinct values

The sample covers the first and last files of each SF10 TPC-H and
TPC-DS table and partitions 0 and 99 of the 100-million-row ClickBench
dataset. Each observation compares a footer value with a non-null
`count(distinct column)` on the corresponding source rows. The unit is
one Parquet column chunk or one Vortex file column. The error factor
is the larger of estimate / count and count / estimate. A match describes
this sample only.

| Source | Dataset | Columns | Matches / observations | Median factor | Worst factor |
|---|---|---:|---:|---:|---:|
| Parquet packed width | TPC-H | 6 | 0 / 32 | 1.20 | 1.28 |
| Parquet declared | TPC-DS | 241 | 3,539 / 3,539 | 1 | 1 |
| Parquet declared | ClickBench | 28 | 504 / 504 | 1 | 1 |
| Vortex dictionary | TPC-H | 14 | 26 / 26 | 1 | 1 |
| Vortex dictionary | TPC-DS | 146 | 149 / 157 | 1 | 1.15 |
| Vortex dictionary | ClickBench | 50 | 58 / 74 | 1 | 1.57 |

The three Parquet samples contain 1,259, 5,567 and 1,890 column chunks
respectively. The table includes all that supplied counts. Treating the
raw bits per value as a packed width gives errors as large as 400× on
TPC-DS strings. The guarded estimate gives 24 brands for 25 and 48
containers for 40 on TPC-H. Each Vortex single dictionary matched.
ClickBench Title has 115,955 entries across 12 dictionaries for 73,970
distinct titles. The estimator has no evidence of how many entries
repeat across dictionaries.

## SF10 plan checks

DataFusion's initial physical plans expose the estimates that feed build
selection. In TPC-DS Vortex Q62 and Q99 a missing warehouse key population
makes the warehouse join look like ten rows. Ten distinct warehouse keys
give 6.85M and 13.42M rows respectively, so the dimensions build. In Q64
the store and customer joins no longer collapse to 102 rows. In Q72 the
warehouse join retains the large inventory and sales intermediate. The
small inputs build, although the inventory join still produces substantial
work. In TPC-H Q18 the order customer population keeps the grouped
624-key input on the build side. In Q17 the brand and container counts
give 1,737 parts on Parquet and 2,000 on Vortex. A direct count gives
2,044. Without either population the estimate is 400,000.

A range can still hide holes. Both endpoint files of TPC-H Vortex
lineitem have enough rows to cover their order key spans. The resulting
60M-key estimate is four times the real population. The orders range
fails the population check. Neither sample provides an order key count.

### Planning cost per table

These medians use a fresh store and 16 explicit SF10 orders paths on
cores 8–15. DataFusion measures table open over eight samples after
warmup. DuckDB measures EXPLAIN over five fresh processes. Remote
storage is simulated with 30 ms per request, using an in-memory
object store for DataFusion and local HTTP for DuckDB.

| Host | Format | Requests before → after | Local ms | Simulated ms |
|---|---|---|---|---|
| DataFusion | Parquet | 1 → 2 | 0.179 → 0.205 | 31.73 → 31.70 |
| DataFusion | Vortex | 1 → 2 | 0.166 → 0.183 | 31.81 → 31.71 |
| DuckDB | Parquet | 2 → 4 | 2.57 → 2.58 | 64.81 → 64.60 |
| DuckDB | Vortex | 2 → 4 | 2.38 → 2.58 | 64.82 → 64.54 |

Each GET reads 65,535 bytes here. DuckDB issues a HEAD before each GET.
Both endpoints run concurrently in each phase. Disabling DuckDB async
workers serializes the opens. Both plans are available for scanning.
If pruning skips the last file, its open is extra work. A footer larger
than the initial read can require more than one GET per file.

### Query comparison

One local run per query, host and format on cores 8–15. Before uses the
accepted domain run at `3fe008d8c`, before the feature merge. After
includes the merge. Single timings across runs also reflect machine
load. Each loss compares Scandal with the native reader in the same run.
All 550 completed pairs agree after the change. All 546 completed pairs
agree in the baseline. DuckDB Lance has no native comparison.

| DataFusion | Format | Scandal seconds before → after | Native seconds after |
|---|---|---:|---:|
| TPC-DS 62 | Vortex | >120 → 0.104 | 0.186 |
| TPC-DS 64 | Vortex | >120 → 0.746 | 3.411 |
| TPC-DS 72 | Vortex | >120 → 2.383 | 83.294 |
| TPC-DS 99 | Vortex | >120 → 0.147 | 0.242 |
| TPC-H 17 | Parquet | 7.286 → 1.024 | 1.178 |
| TPC-H 17 | Vortex | 1.112 → 0.320 | 0.481 (V2) |
| TPC-H 18 | Vortex | 11.298 → 1.293 | 1.417 (V2) |

The table lists every slower run with a different physical join order,
including swaps. It compares ordered input trees by projected table
prefix, ignoring file paths, CTE identifiers and exchanges. Repeated
aliases of the same table can be indistinguishable. Ignoring paths
corrects the baseline classification of DataFusion Vortex Q51. A dagger
marks a 120 s timeout. Both sides timed out on baseline DataFusion
Vortex Q72, so there is no relative result for that pair. The ≈ sign
marks differences under 3%. DataFusion Lance has no losses.

| Suite | Host | Native reader | Before | After |
|---|---|---|---|---|
| TPC-DS | DataFusion | Parquet | 30, 84 | — |
| TPC-DS | DataFusion | Vortex | 21, 39, 40, 48, 50, 61, 62†, 64†, 65, 66, 70, 78, 86, 87, 99† | 87≈ |
| TPC-DS | DuckDB | Parquet | 4, 7, 11, 14, 16, 26, 27, 34, 37, 38, 48, 53, 54, 63, 65, 66, 68, 71, 73, 74, 79≈, 80, 83, 84, 86, 87, 88, 91, 94, 95 | 4, 11, 14, 17, 25, 29, 38, 50≈, 74, 84≈, 87 |
| TPC-DS | DuckDB | Vortex | 4, 7, 11, 26, 27, 30, 31, 38, 59, 65, 74, 81, 86, 87, 88, 90, 94≈ | 4, 11, 17, 29, 38, 59, 65, 67, 74, 78, 81, 84≈, 87, 88, 90 |
| TPC-H | DataFusion | Parquet | 7, 14≈, 17 | 14 |
| TPC-H | DataFusion | Vortex V1 | 10, 14≈, 18, 21 | 10, 14, 15 |
| TPC-H | DataFusion | Vortex V2 | 10, 14, 18, 21 | 14, 15 |
| TPC-H | DuckDB | Parquet | 2, 7, 8, 15 | 2, 7, 15, 17 |
| TPC-H | DuckDB | Vortex V1 | 11 | — |
| TPC-H | DuckDB | Vortex V2 | 11 | — |

Different orders occur in 250 → 210 pairs. Of those, 81 → 37 are
slower and 58 → 22 are over 10% slower, including one-sided timeouts.

### Remaining losses over 10%

These are estimate discrepancies in the plans. A different join order
alone does not establish the cause of the wall time. P and V stand for
Parquet and Vortex. Ratios use Scandal wall time divided by reader wall
time, in the format order shown. The first two queries use DataFusion
on TPC-H. The rest use DuckDB on TPC-DS. The 73,049-row calendar spans
roughly 200 years. Sales cover about five. A count of selected dates
does not describe the fraction of sales on those dates.

| Query | Format | Ratio | Missing or inaccurate fact |
|---|---|---|---|
| H14 | V1, V2 | 1.29, 1.26 | Ship date selectivity is missing. September yields 749K lineitems against 12.01M estimated, so the 2M parts build. |
| H15 | V1, V2 | 1.29, 1.25 | The projected supplier key loses its distinct count. The grouped revenue input has no row estimate. The actual one-row build is small. |
| DS4 | P, V | 1.52, 1.76 | The 2001–02 date join estimates 278K store sales against 10.98M, shrinking the three-channel CTE estimate. |
| DS11 | P, V | 1.78, 1.67 | The 2001–02 date join estimates 68K web sales against 2.87M before grouping. |
| DS17 | P | 2.10 | The first quarter of 2001 yields 804K store sales against 35K estimated. |
| DS25 | P | 1.81 | April 2001 yields 263K store sales against 12K estimated before joining returns. |
| DS29 | P, V | 1.80, 1.14 | September 1999 yields 590K store sales against 12K estimated. The model misses seasonality. |
| DS38 | P, V | 1.42, 1.40 | Months 1200–1211 yield 5.52M store sales against 140K estimated before INTERSECT. |
| DS65 | V | 1.36 | Months 1176–1187 yield 5.44M store sales against 140K estimated in both aggregates. |
| DS74 | P, V | 1.30, 1.53 | The two-year date join estimates 278K store sales against 10.98M before the customer self joins. |
| DS81 | V | 1.24 | Calendar year 2000 yields 288K catalog returns against 7,181 estimated before grouping. |
| DS87 | P, V | 1.25, 1.31 | Months 1200–1211 yield 5.52M store sales against 140K estimated before EXCEPT. |
| DS88 | V | 1.45 | Hour and minute together pick 1,800 time keys per half hour. The estimate retains 3,600. |
| DS90 | V | 1.36 | Page length picks 3 pages against 7 estimated. The evening time join retains 15% of matching sales against 8% estimated. |

### Checks

The estimator tests count selected keys and rows by enumeration. Host
tests cover overlapping requests, reuse, an unseen middle file and plan
estimates. The core execution, Iceberg snapshot, DataFusion stream,
aggregate and join-count generators pass at 2,000 cases each. The
DuckDB aggregate generator at 2,000 cases reports 37 decimal differences
in 108,000 comparisons, with identical case IDs and messages in the
baseline. Thirty-three involve native HUGEINT addition overflow.
