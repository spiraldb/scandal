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
Counts add when bounds prove disjointness. For intersecting discrete intervals,
the number of shared keys cannot exceed the smaller population or the
width of the intersection. Subtract that maximum overlap from the sum
to estimate the union. For example, two groups with 27 and 28 keys
whose intervals meet at a single coordinate contain at least 54 keys.
Where there is no discrete interval, assume the smaller set recurs. Across disjoint sampled files,
the mean key count scales with the listing length. The shared estimator
rejects inferred populations larger than the available rows.

For equality and IN, count distinct selected keys in the normalized
predicate. With explicit key counts, estimate a uniform share for each
key and independent draws across fields. Predicates on the same field
intersect before pricing. Other conditions retain the tightest marginal.
Only surviving non-null values contribute keys. Output rows and LIMIT
cap their count.

DataFusion directories and globs take the union of every file's columns.
Explicit lists bind the first schema and sample both endpoints. DuckDB's
explicit union by name requires every schema regardless of sampling.

## Host interfaces

An absorbed predicate is part of the table function. Both callbacks
describe its output. A key on a filtered scan can have at most as many
distinct values as the surviving rows. A filter on the key itself can
reduce this further. A filter on a different column does not tell us
which keys survive. DuckDB receives the same scan estimate for rows
and keys. Static bounds and nullability still require proof over all
files. Execution-time filters play no part in the estimate.

DuckDB 2.0.0's [scan estimator](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/relation_statistics/relation_statistics_scan.cpp)
classifies positive counts as HLL estimates. Zero means unknown.
Its [join estimator](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/join_order/cardinality_estimator.cpp)
uses the largest such count in an equality class. This assumes the
smaller set is contained in the larger. If the other side has no
count, a filtered dimension alone can make every fact row appear
to match. The callback cannot express overlap between two filtered
sets, a joint distribution over several keys or a confidence label.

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

## SF10 measurements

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

### DuckDB 2.0.0 and the SF10 sales joins

The figures below compare builds of the same branch with the native
reader. Baseline is `dc42d9aa9`. Actual counts come from isolated
subqueries with the same joins and predicates. In a complete query,
dynamic filters from later joins can eliminate rows before these
operators. An EXPLAIN ANALYZE count in that plan can therefore be lower.

The first estimate that materially changes the work is the number of
store sales left by the dimension join. P and V are Parquet and Vortex.
The selected calendar rows are shown separately because an accurate
scan does not guarantee an accurate join.

| Query | Calendar scan, Scandal / native P / actual | Store join baseline | Native P / V | Scandal P / V | Actual |
|---|---:|---:|---:|---:|---:|
| 17 | 92 / 14,609 / 91 | 35,140 | 5,504,722 / 5,505,099 | 1,432,452 / 1,408,093 | 803,793 |
| 25 | 31 / 364 / 30 | 11,840 | 137,156 / 5,505,099 | 482,674 / 474,466 | 262,523 |
| 29 | 31 / 364 / 30 | 11,840 | 137,156 / 5,505,099 | 482,674 / 474,466 | 590,381 |
| 4, 11 | 727 / 14,609 / 730 | 277,683 | 5,504,722 / 5,505,099 | 11,319,490 / 11,127,003 | 10,975,382 |
| 74 | 727 / 2,921 / 730 | 277,683 | 1,100,643 / 5,505,099 | 11,319,490 / 11,127,003 | 10,975,382 |
| 38, 87 | 366 / 14,609 / 366 | 139,796 | 5,504,722 / 5,505,099 | 5,698,670 / 5,601,765 | 5,519,337 |

The native Vortex estimate is 14,610 calendar rows throughout. Native
Parquet Q74 has a residual filter. The store key occurs on 1,823 of
73,049 possible days. The baseline divides by the full calendar size
after absorbing its filter. With surviving counts, the larger of the
two estimates now usually comes from sales. For Parquet Q11 the
calculation is 27,901,688 × 727 / 1,792. Bounds from the endpoint
files alone would be unsafe as filters. No cross-table bounds or
synthetic predicates are installed.

As a control, a separate calendar file restricted to the combined
observed fact key range preserves all possible matches in these data.
With that file the baseline restores early grouping in 4, 11 and 74
and reverses the customer build in 38 and 87. It still joins store
sales to returns first in 17, 25 and 29.

#### Three fact tables

The competing first fact joins give very different amounts of work.
These are Parquet estimates for each candidate with its calendar filters.

| Query | Sales channel joined to returns | Baseline | Native | Scandal | Actual |
|---|---|---:|---:|---:|---:|
| 17 | Store | 131 | 1,100,884 | 196,049 | 58,680 |
| 17 | Catalog | 188 | 530,783 | 268,770 | 21 |
| 25 | Store | 59 | 683 | 87,758 | 19,370 |
| 25 | Catalog | 333 | 329 | 474,332 | 14 |
| 29 | Store | 59 | 683 | 87,758 | 25,280 |
| 29 | Catalog | 998 | 13,225 | 1,421,695 | 37 |

Catalog sales match a return by item and customer. Store sales also
match the ticket. Even without calendar filters, DuckDB estimates
13,416,846 catalog matches with Scandal and 13,271,040 with native
Parquet. There are 962. For store the figures are 27,901,688,
27,525,120 and 2,094,527. DuckDB's composite equality heuristic
uses the smaller input population as a denominator in these cases.
It has no statistic for the overlap of the two sets of tuples.
The tiny native catalog build feeds a highly selective dynamic
filter into store sales. In Q17 the native scan emits about 54K rows.
Scandal starts with store sales and processes about 800K.

The calendar estimate alone cannot fix this ranking. Q17 has closer
estimates than native for both candidate joins and DuckDB selects the
worse plan. Q25 and Q29 still have substantial estimation errors,
including a uniformity assumption for seasonal sales. No per-column
fact available here establishes which tuples match.

#### Yearly totals

In 4, 11 and 74 the expensive decision precedes the customer self joins.
The baseline builds on filtered sales and joins customers before
grouping. DuckDB can now aggregate by customer key and year first.
This cuts the store input to the customer join from 10,975,382 to
616,190 rows. In Q11 the web branch also shrinks from 2,871,708 to
212,810. The native Parquet Q74 plan builds on customers but omits
that early grouping.

#### Customer sets

In 38 and 87 the first change is the build side of the customer
join feeding DISTINCT. DuckDB builds on the 500,000 customers
instead of about 5.52M store rows. The INTERSECT and EXCEPT operate
downstream. The catalog branch also needs an adequate distinct count
from adjacent groups. In Q38 treating every overlap as containment
estimates 13,416,846 catalog matches with surviving scan counts.
Accounting for the width of the intersections gives 2,623,165.
The isolated count is 2,867,350.

#### Other work

* Vortex Q65 reads and groups the sales branch twice. Native reuses
  one common result with 2,311,093 groups. Scandal estimates 5,601,765
  rows before grouping, native 5,505,099 and the actual count is 5,442,712.
* Vortex Q88 has eight sales scans. Native shares a single sales and
  demographics join through a CTE. The half-hour selection estimates
  3,600 time keys with Scandal and 17,280 with native, against 1,800
  actual. Key estimates cannot express whether scans can be shared.
* Vortex Q81 estimates 250,767 catalog returns for the year, native
  288,248 and actual 287,935. The state predicate still estimates 4,754
  addresses for 12,087 matches.
* Parquet Q15 joins customer and address first on both sides. Both
  estimate 500,000 rows and produce 500,000. There is no join order
  discrepancy to repair there.

### Paired SF10 query times

Each query ran locally on cores 16–23 with eight threads. The baseline
and final Scandal binaries alternate order by query with the native
reader in the same pass. The times below are sums of individual runs.
They include all 99 TPC-DS queries and all 22 TPC-H queries per listed
host and format. Every baseline and final answer matched. Wall time
changes within 3% are grouped together. Single observations include
machine noise and do not establish a change in execution strategy.

| Suite | Host | Format | Wall s, base → final | CPU s, base → final | Faster | Slower | Within 3% |
|---|---|---|---:|---:|---:|---:|---:|
| TPC-DS | DuckDB | Parquet | 35.56 → 33.37 | 236.01 → 224.06 | 46 | 20 | 33 |
| TPC-DS | DuckDB | Vortex | 24.61 → 24.05 | 152.44 → 150.19 | 31 | 29 | 39 |
| TPC-DS | DataFusion | Parquet | 63.44 → 63.47 | 408.31 → 407.42 | 24 | 33 | 42 |
| TPC-DS | DataFusion | Vortex | 57.65 → 57.70 | 349.46 → 349.12 | 22 | 31 | 46 |
| TPC-H | DuckDB | Parquet | 12.79 → 12.67 | 94.80 → 93.70 | 5 | 4 | 13 |
| TPC-H | DuckDB | Vortex | 7.54 → 7.50 | 52.00 → 51.67 | 9 | 5 | 8 |
| TPC-H | DuckDB | Lance | 14.78 → 14.37 | 100.21 → 96.24 | 5 | 7 | 10 |
| TPC-H | DataFusion | Parquet | 22.93 → 22.87 | 160.17 → 160.52 | 3 | 3 | 16 |
| TPC-H | DataFusion | Vortex | 13.11 → 13.00 | 84.40 → 85.05 | 5 | 3 | 14 |
| TPC-H | DataFusion | Lance | 24.84 → 25.54 | 155.29 → 159.21 | 6 | 7 | 9 |

#### Group totals for DuckDB

| Queries | Format | Baseline ms | Scandal ms | Native ms | CPU ms, baseline → Scandal |
|---|---|---:|---:|---:|---:|
| 17, 25, 29 | Parquet | 952 | 960 | 581 | 5,806 → 5,938 |
| 17, 25, 29 | Vortex | 554 | 536 | 532 | 2,910 → 2,837 |
| 4, 11, 74 | Parquet | 3,857 | 2,396 | 2,407 | 25,393 → 15,224 |
| 4, 11, 74 | Vortex | 2,760 | 2,070 | 1,661 | 19,261 → 11,975 |
| 38, 87 | Parquet | 840 | 702 | 688 | 5,781 → 4,175 |
| 38, 87 | Vortex | 892 | 605 | 664 | 4,908 → 3,313 |

#### Every query by direction of wall time change

| SF10 | Faster | Slower | Within 3% |
|---|---|---|---|
| DS DuckDB Parquet | 3, 4, 6, 7, 8, 9, 11, 13, 14, 15, 17, 18, 22, 26, 27, 28, 29, 31, 35, 38, 43, 45, 46, 48, 56, 60, 61, 62, 63, 65, 66, 67, 73, 74, 75, 78, 79, 80, 81, 84, 86, 87, 88, 91, 96, 97 | 1, 2, 12, 16, 20, 25, 30, 41, 42, 55, 57, 58, 68, 72, 76, 89, 90, 94, 95, 99 | 5, 10, 19, 21, 23, 24, 32, 33, 34, 36, 37, 39, 40, 44, 47, 49, 50, 51, 52, 53, 54, 59, 64, 69, 70, 71, 77, 82, 83, 85, 92, 93, 98 |
| DS DuckDB Vortex | 3, 4, 7, 8, 9, 11, 13, 14, 18, 29, 33, 36, 38, 41, 44, 48, 50, 56, 60, 65, 66, 74, 75, 78, 80, 83, 86, 87, 91, 94, 99 | 5, 12, 15, 20, 21, 26, 27, 30, 31, 32, 37, 39, 40, 43, 45, 49, 52, 54, 57, 62, 64, 68, 72, 81, 84, 85, 88, 92, 98 | 1, 2, 6, 10, 16, 17, 19, 22, 23, 24, 25, 28, 34, 35, 42, 46, 47, 51, 53, 55, 58, 59, 61, 63, 67, 69, 70, 71, 73, 76, 77, 79, 82, 89, 90, 93, 95, 96, 97 |
| DS DataFusion Parquet | 3, 4, 13, 16, 19, 31, 32, 46, 47, 51, 57, 58, 60, 63, 75, 83, 86, 87, 89, 90, 92, 94, 95, 97 | 2, 8, 9, 10, 12, 15, 18, 20, 21, 22, 23, 24, 33, 39, 40, 41, 50, 52, 53, 54, 59, 62, 66, 74, 77, 80, 81, 84, 85, 88, 91, 93, 96 | 1, 5, 6, 7, 11, 14, 17, 25, 26, 27, 28, 29, 30, 34, 35, 36, 37, 38, 42, 43, 44, 45, 48, 49, 55, 56, 61, 64, 65, 67, 68, 69, 70, 71, 72, 73, 76, 78, 79, 82, 98, 99 |
| DS DataFusion Vortex | 2, 3, 5, 17, 27, 28, 33, 34, 35, 48, 50, 54, 58, 60, 64, 70, 82, 83, 86, 88, 89, 99 | 1, 4, 7, 8, 11, 15, 19, 20, 26, 31, 32, 36, 38, 39, 40, 43, 45, 49, 53, 68, 71, 78, 81, 84, 87, 90, 92, 93, 94, 96, 97 | 6, 9, 10, 12, 13, 14, 16, 18, 21, 22, 23, 24, 25, 29, 30, 37, 41, 42, 44, 46, 47, 51, 52, 55, 56, 57, 59, 61, 62, 63, 65, 66, 67, 69, 72, 73, 74, 75, 76, 77, 79, 80, 85, 91, 95, 98 |
| H DuckDB Parquet | 4, 7, 11, 17, 21 | 10, 12, 16, 19 | 1, 2, 3, 5, 6, 8, 9, 13, 14, 15, 18, 20, 22 |
| H DuckDB Vortex | 2, 3, 4, 5, 8, 11, 12, 19, 21 | 1, 10, 15, 18, 20 | 6, 7, 9, 13, 14, 16, 17, 22 |
| H DuckDB Lance | 1, 3, 7, 9, 21 | 2, 4, 10, 12, 18, 20, 22 | 5, 6, 8, 11, 13, 14, 15, 16, 17, 19 |
| H DataFusion Parquet | 6, 7, 17 | 11, 16, 20 | 1, 2, 3, 4, 5, 8, 9, 10, 12, 13, 14, 15, 18, 19, 21, 22 |
| H DataFusion Vortex | 5, 7, 11, 16, 21 | 3, 12, 15 | 1, 2, 4, 6, 8, 9, 10, 13, 14, 17, 18, 19, 20, 22 |
| H DataFusion Lance | 2, 11, 13, 15, 16, 19 | 1, 5, 6, 7, 8, 10, 18 | 3, 4, 9, 12, 14, 17, 20, 21, 22 |

### Confirmed regression on Q72

DuckDB joins inventory to two calendars early, then probes a large
intermediate with catalog predicates. The baseline and native plans
first reduce catalog sales by the calendar and demographics, expanding
93,700 rows to 655,900 calendar matches before joining inventory.
The following isolated Parquet joins explain the choice.

| Candidate | Baseline | Native | Scandal | Actual |
|---|---:|---:|---:|---:|
| Catalog sales in 1999 | 66,855 | 66,129 | 2,608,831 | 2,851,062 |
| Calendar pair on week | 2,547 | 2,547 | 2,547 | 2,555 |
| Inventory joined to that pair | 4,639,572 | 4,645,984 | 4,639,572 | 186,150,000 |

The more accurate catalog estimate exposes a roughly 40-fold error on
the competing branch. DuckDB uses the entire second calendar domain
even though the first calendar has restricted the matching weeks.
The estimated inventory join is unchanged. The worse plan also appears
with only the DuckDB callback change. One table's column statistics
cannot describe the key population of an intermediate join of two
other tables. This is a DuckDB cost model loss. Inflating or shrinking
an input count to steer the search would misstate the scan.

Three smaller regressions persisted in the median. Parquet Q1 retains
the same join order and improves the returns estimate from 14,338 to
523,187 against 557,705 actual. The measured extra time is unexplained.
Vortex Q54 joins store sales to the calendar before customer restrictions,
producing 825,127 rows against 867 estimated. Q68 builds the customer
and address join on 500,000 rows before matching grouped sales, where
the baseline builds on 6,957 grouped rows.

### Repeat checks

Medians of the full pass and two repeats, milliseconds on DuckDB.
Each cell gives baseline / Scandal / native. The repeat checks confirm
the gains for yearly totals and customer sets. The single-pass Q25
slowdown on Parquet does not reproduce in the median.

| Format | Query | Wall ms | CPU ms |
|---|---:|---:|---:|
| Parquet | 1 | 107 / 133 / 122 | 498 / 591 / 605 |
| Parquet | 4 | 1880 / 1493 / 1377 | 13529 / 9351 / 8654 |
| Parquet | 11 | 1460 / 917 / 732 | 8158 / 5558 / 4850 |
| Parquet | 25 | 414 / 403 / 226 | 2470 / 2395 / 973 |
| Parquet | 29 | 539 / 479 / 300 | 3347 / 2904 / 1553 |
| Parquet | 38 | 557 / 470 / 449 | 3755 / 2751 / 2954 |
| Parquet | 72 | 603 / 1615 / 634 | 2058 / 11711 / 2315 |
| Parquet | 74 | 1093 / 605 / 734 | 6754 / 4081 / 5342 |
| Parquet | 87 | 578 / 515 / 489 | 4075 / 3063 / 3319 |
| Vortex | 4 | 1683 / 1315 / 1170 | 12616 / 8065 / 7797 |
| Vortex | 11 | 975 / 788 / 609 | 7088 / 4565 / 4147 |
| Vortex | 38 | 626 / 399 / 429 | 3179 / 2200 / 2867 |
| Vortex | 54 | 123 / 152 / 281 | 490 / 774 / 1442 |
| Vortex | 68 | 172 / 204 / 346 | 885 / 1237 / 1852 |
| Vortex | 72 | 567 / 1570 / 647 | 1580 / 10367 / 2006 |
| Vortex | 74 | 792 / 460 / 523 | 4993 / 2887 / 3532 |
| Vortex | 87 | 660 / 467 / 511 | 3613 / 2640 / 3413 |

### Verification

All 550 comparisons with a native reader agree. DuckDB Lance has no
native comparison. Native DataFusion Vortex Q72 exceeded 120 seconds
in the full pass. A separate retry took 119.38 seconds and matched
both Scandal answers.

The engine and host suites ran on cores 16–23. Nextest passed 1,552
engine tests, 440 DuckDB tests and 114 DataFusion tests. The generators
ran 2,000 cases each, including the separately sharded host aggregate
and DataFusion join-count tests. Both workspaces passed all-target
Clippy and formatting. Ignored tests, doctests, Loom, remote storage
and the rest of the workspace test matrix were outside this run.
