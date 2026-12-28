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

For a lazy directory the schema file samples the table. Add the distances
between the endpoints of its row groups. If that sum exceeds the distance
between the outermost endpoints, some group ranges overlap in their interior.
Scandal estimates a recurring domain from the envelope, subject to the table
population check. Runs that only meet at their boundaries contribute no
overlap. For a varying range without that overlap, Scandal extrapolates
the span across files only if the groups can populate it. Each group can
supply at most its width or its non-null row count, whichever is smaller.
Scandal declines the sample if a group starts beyond a gap in the range
seen so far. A single group cannot distinguish the two patterns.

The sample supplies no table extrema or null counts and cannot prune.
Recurring ranges can drift across files and ordered runs may repeat.
Both effects limit the estimate. Planning requests no additional metadata.

The scan normalizes its predicates once. On the key itself, disjoint selected
intervals restrict the domain, including unions of equalities. Null membership
adds rows but no keys. Other predicates and LIMIT cap the number of keys by
the output population.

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

## Evidence from SF10

On TPC-DS Q72 the date, household and customer demographic scans report
364, 1,440 and 384,160 rows. Their inferred input key counts are 73,049,
7,200 and 1,920,800. The DuckDB benchmark library identifies itself as
2.0.0. Both formats join catalog sales to the filtered date first. The
successive estimates are 13,271,040 → 66,129 → 13,225 → 2,645. Without
the input domains the filtered dimensions each appear to keep all sales.

On TPC-H Q18, giving DataFusion 56 exact row counts alone or zero null
counts alone leaves the full join as the semi-join build. Without a
domain for orders.o_custkey, DataFusion uses 15 million distinct keys,
so joining orders to customers appears to produce 1.5 million rows.
An inexact 1,499,999 keys alone raises that estimate to 15 million.
That crosses the estimated 12 million rows on the grouped side.
The actual build has 624 keys and uses 532 KB. Building on 59.99 million
rows used 7.9 GB. With the small build, dynamic filters leave 624 orders
and about 4,370 line items on the probe path.

The eight row groups in the schema Parquet file repeatedly span nearly
the same customer keys. The order key spans 3,749,988 values in 937,500
rows. Extending that sparse span across the directory would assign
roughly 60 million keys to 15 million orders.

Q17 exposes a remaining selectivity error. The two string equalities on
part leave about 2,040 rows against an estimate of 400,000. Given the
line-item part domain, DataFusion builds the entire two-million-group
aggregate and loses early filtering. A domain estimate cannot supply
the joint distribution of brand and container.

## Local comparison

One pass of all 99 TPC-DS queries and all 22 TPC-H queries on multiple
files per table, cores 8–15. Each cell below is Scandal / native wall
seconds. DuckDB ran EXPLAIN before timing each reader. DataFusion
reported the executed plan. Machine load varied between passes.
The final column gives the Scandal CPU ratio from two alternating
rounds with `benchmarks/ab.py` on the same cores, after divided by before.

| Host and query | Format | Before | After | Paired CPU ratio |
|---|---|---:|---:|---:|
| DuckDB TPC-DS Q72 | Parquet | 38.21 / 1.11 | 0.61 / 0.52 | 0.018 |
| DuckDB TPC-DS Q72 | Vortex | 37.63 / 1.24 | 0.53 / 0.66 | 0.018 |
| DataFusion TPC-H Q18 | Parquet | 6.89 / 1.36 | 5.31 / 4.81 | 0.291 |
| DataFusion TPC-H Q17 | Parquet | 0.95 / 0.89 | 7.29 / 3.31 | 2.034 |

Scandal read 150 → 76 MB and 201 → 122 MB on Q72 in Parquet and
Vortex respectively. Q18 read 367 → 205 MB, with 2,483 → 4,443 reads.
The smaller build cuts probe work even though more reads issue.

### Slower queries with a different join order

Rows list every positive wall gap. ≈ marks a gap below 3%, treated as
noise. † marks a Scandal timeout at 120 seconds with a completed native
run. Both DataFusion Vortex readers timed out on TPC-DS Q72 in both
passes, so its relative speed is unknown. DataFusion Lance had no
qualifying losses. The DuckDB Lance runner has no native arm.

| Suite | Host | Native reader | Before | After |
|---|---|---|---|---|
| TPC-DS | DataFusion | Parquet | 4, 21, 39, 40, 50, 54, 59, 61, 62†, 64†, 65, 66, 70, 72†, 78, 99† | 30, 84 |
| TPC-DS | DataFusion | Vortex | 21, 38, 39, 40, 48, 50, 51≈, 59, 61, 62†, 64†, 66, 70, 78, 86, 87, 99† | 21, 39, 40, 48, 50, 51≈, 61, 62†, 64†, 65, 66, 70, 78, 86, 87, 99† |
| TPC-DS | DuckDB | Parquet | 1≈, 10, 11, 14, 17, 19, 40, 47, 50, 57, 59, 64†, 66, 67, 72, 77, 78≈, 80, 82, 83, 84, 88, 89, 90, 91, 95, 96, 99 | 4, 7, 11, 14, 16, 26, 27, 34, 37, 38, 48, 53, 54, 63, 65, 66, 68, 71, 73, 74, 79≈, 80, 83, 84, 86, 87, 88, 91, 94, 95 |
| TPC-DS | DuckDB | Vortex | 2, 19, 25, 44≈, 46, 47, 50, 57, 64†, 65, 67, 72, 88, 90, 95 | 4, 7, 11, 26, 27, 30, 31, 38, 59, 65, 74, 81, 86, 87, 88, 90, 94≈ |
| TPC-H | DataFusion | Parquet | 7, 10, 18, 21 | 7, 14≈, 17 |
| TPC-H | DataFusion | Vortex V1 | 10, 14, 18, 21 | 10, 14≈, 18, 21 |
| TPC-H | DataFusion | Vortex V2 | 7, 10≈, 14, 18, 21 | 10, 14, 18, 21 |
| TPC-H | DuckDB | Parquet | 2, 20, 21 | 2, 7, 8, 15 |
| TPC-H | DuckDB | Vortex V1 | 11, 21 | 11 |
| TPC-H | DuckDB | Vortex V2 | 11, 21 | 11 |

The comparison uses ordered physical join inputs, including build-side
swaps. It identifies leaves by table column prefixes, ignores literal
lists and does not distinguish aliases of the same table or CTE. A
different order and a slower time together do not establish causation.
Of 550 comparisons per pass, 326 → 266 differed in order and 96 → 82
also ran slower. Five gaps in each pass were below 3%. All 540 and 546
completed pairs respectively agreed on results.

## Vortex footer trade-off

Vortex presents one whole-file zone in the schema footer. On DataFusion
TPC-H Q18 the first two orders files each have 937,500 rows. Their
customer keys span 1–1,499,999 and 2–1,499,999. Together they provide
the same overlap evidence as the row groups in the first Parquet file.

Opening the second file independently took one 65,535-byte suffix read,
0.31 ms on warm local disk and 31.8 ms on a simulated object store.
Medians across the 15 siblings were 0.23 and 31.8 ms. A dependent open
would add one wait to planning. The scan opened all 16 orders files.
Reusing the same snapshot and store could move a read forward without
adding a request over the whole query.

A separate experiment supplied only an inexact 1,499,999 distinct
customer keys to the orders scan. The table below excludes the cost
of opening the extra file. The simulated store used memory with 30 ms
per request and no bandwidth limit. Each arm ran once with eight workers.
All four results agreed.

| Storage | Supplied key count | Wall seconds | Reads | MB |
|---|---|---:|---:|---:|
| Local | Unknown | 9.01 | 651 | 449 |
| Local | Inferred | 1.92 | 640 | 421 |
| Simulated | Unknown | 7.87 | 469 | 451 |
| Simulated | Inferred | 2.55 | 613 | 425 |

The inferred count changes the semi-join build in both runs. The benefit
on this query depends on avoiding the large build. Other queries can pay
a planning wait without changing the plan, and a pruned file might never
have been opened. The planner does not request an additional footer.
