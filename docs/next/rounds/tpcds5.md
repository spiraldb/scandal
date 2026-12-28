# TPC-DS SF10, eight workers

## DuckDB common subplans

DuckDB serializes each logical subtree. Tracing Q88 across EXPLAIN and
execution counted 64 BinarySerializer calls and zero bind Equals calls.
There is no separate hash callback to supply. Replayable scans serialize
the function's files in order, arguments, input types and names, and
the pushed predicates, projections, unnest and reductions. The bind payload
includes the observed revision. Independent opens without a trusted version
(including lazy directories) get separate identities. Replay still rebinds.
Top-N and limit hints attach after common-subplan optimization.

On Vortex Q88 the reader shares the join to household demographics.
Next joins time first, so each candidate subtree has a different time
predicate. Making the eight windows identical reduces 32 scans to four.
The real query still reads 432 MB against 58 MB. The identity check gives
1.012 CPU and .993 wall in ab.py. DuckDB's Parquet reader also repeats
the scans. EXPLAIN finds common subplans in Q44, 58, 61, 65, 83,
90 and TPC-H T2 and T11 on both formats. These are existing uses of sharing.

## Equality and join estimates

DuckDB's adapter reserved simple integer equalities for DuckDB's own
selectivity estimate. The scan needs them to bound distinct counts on
other keys. It takes ordinary equalities and leaves contradictions visible
so DuckDB can eliminate an entire subtree even across 288 row groups.

Parquet Q7 and Q27 estimate 364 date rows. The sales join now estimates
millions of rows and builds on demographics. Q7 hands over about 210K
rows against 5.5M. Q15 retains the customer and address joins before date.
Paired CPU ratios are .568, .591 and .941 respectively. Q15 gave 1.016
in a second comparison without the contradiction check. T4, T9, T20 and
C21 give .890, .982, .985 and .989.

## DataFusion build sides

JoinSelection compares total Arrow bytes when both sides supply them,
otherwise rows. Both scans estimate pushed filters and fixed-width output
bytes. Current withholds nullable extrema. Next supplies them. DataFusion
uses the largest single key domain to estimate a multi-key join.

* Q29 on both formats estimates 34.53M returns joined to store sales,
  so builds on 14.40M catalog rows. Current guesses 2.88M and builds on
  the join. The real join is selective on the combination of three keys.
* Parquet Q67 estimates 5.77M filtered sales (5.39M actual), building on
  102K items. Current estimates 102 rows after the store join. Building
  on sales happens to give the rollup item order.
* Vortex Q87 estimates 5.77M, 2.87M and 1.44M sales, building on 500K
  customers. Current estimates 366 rows in each branch and builds on sales.

Supplying per-column primitive bytes and inexact integer domain sizes
capped by filtered rows changed none of those estimates or build sides.
No adapter change. A joint distribution cannot be inferred from these bounds.

## DuckDB Vortex inventory

The price uses observed hits, rejects and CPU by condition, column,
kind and generation. A miss reduces the next bid. Each map here is
one purchase covering 16,249 zones across 133,110,000 rows. There is
no second purchase to learn on. Two item predicates can share the map.

On Q37 and Q82 date eliminates 128,506,096 rows. Quantity rejects none,
item rejects 2,359,296 and 212,992 respectively. The incoming proof
materializes domains only between the first and last undecided rows
(562 zones after date). It retains original zone counts at the edges
and still visits holes inside the span. On Q21 item comes first and
rejects nothing, date leaves 4,595,712 rows and warehouse rejects none.

SIGPROF proof samples including startup, with batched proofs in both
arms. Eleven paired runs each. All timing intervals include parity.

| Query | Full map | Undecided span | CPU ratio | Wall ratio |
|---|---:|---:|---:|---:|
| Q21 | 103/1227 | 78/1329 | .988 | .959 |
| Q37 | 138/910 | 48/1045 | .890 | .908 |
| Q82 | 153/1395 | 49/1436 | 1.016 | .947 |

T4, T9, T20 and C21 CPU ratios are 1.010, .997, .973 and 1.006.
