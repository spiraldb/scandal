# Scan cardinality for host optimizers

Scandal estimates the live rows a scan returns before execution. This is separate
from observed pass rates during execution. Estimates cannot eliminate rows,
justify metadata-only aggregates or act as maximum cardinalities.

## Who estimates which filters?

* The scan owns static predicates that the host hands over completely. DuckDB
  continues to cost ordinary table filters. DataFusion continues to cost
  residuals above the scan. Dynamic filters receive no advance discount.
* `scandal::operator::scan::Cardinality` combines exact live counts and
  estimates. A row hint, extrapolation from one of several files or overflow
  loses exactness. An unknown extent does not establish an empty relation.
* For integer, date and decimal comparisons and `BETWEEN`, the core
  estimates the fraction of the covered interval. Dates must use the same
  storage unit. Decimals must match precision and scale and have coefficients
  that fit in i128. Wider arithmetic protects exclusive endpoints and row
  weights from overflow. Other units and unsupported casts receive no range
  estimate. A uniform interval can still be misleading on skewed or sparse keys.
* Null counts are independent of extrema. A proven null-free column gets
  no discount for `IS NOT NULL`. Negating a comparison does not select nulls.
  Known nulls are removed before applying a comparison or pattern estimate.
  For example, when 200 of 1,000 strings are null, the fallback for a negated
  pattern estimates 640 matches among the remaining 800. Adding `OR x IS NULL`
  brings the estimate to 840.
* Constraints on the same field intersect for `AND` and merge overlapping
  intervals for `OR`. Each field retains up to 64 disjoint intervals per
  group. Overflow discards the set and uses a fallback. Without joint
  statistics the estimator assumes complete correlation across fields,
  using the smallest marginal for conjunctions and largest for disjunctions.
  Unknown predicates default to 20%. A filtered estimate has a floor of one
  unless the input is known empty.
* `Cardinality::filtered` now receives a `ColumnFacts` lookup. DuckDB uses
  budgeted, resident bounds and exact null counts for a reusable file.
  DataFusion collects facts from registered metadata and attaches them via
  `ScandalExec::with_column_facts`. Combining files requires complete coverage
  for each fact. Conservative bounds cannot become exact extrema, and only
  the original unfiltered relation can supply exact column statistics.

In the [DuckDB experiment](duckdb-statistics.md), `k < 10` on 100,000 dense
keys costed 20,000 rows. It now costs 10. The same holds for
`k >= 100 AND k < 110`. Both return 10 rows. A separate DataFusion test
covers a projected-away key on 1,000 rows. The estimate is 10 for scan-owned
filters and 1,000 before DataFusion costs the residual.

## Initial paired local sweep

The baseline is `6fa79a67` with DuckDB column statistics. Each entry sums the
[per-query medians](scan-cardinality.csv) in milliseconds. Lower is faster.
Runs used local storage, TPC-H SF1 (22 queries), ClickBench 10M (9 queries)
and eight threads or partitions. Each build ran on CPUs 0–7 and 8–15, swapping
sets between paired runs with three warm samples per query per set. DuckDB
times materialization and DataFusion measures through the last batch including
planning. Each harness checks results against its native Parquet reader.

| Scandal reader | TPC-H baseline | Shared | Change | ClickBench baseline | Shared | Change |
|---|---:|---:|---:|---:|---:|---:|
| DuckDB Parquet | 1798.9 | 1794.0 | −0.3% | 801.2 | 798.0 | −0.4% |
| DuckDB Vortex | 1019.1 | 1016.8 | −0.2% | 605.3 | 612.5 | +1.2% |
| DataFusion Parquet | 2083.8 | 2119.0 | +1.7% | 955.3 | 994.7 | +4.1% |
| DataFusion Vortex | 1258.0 | 1270.9 | +1.0% | 767.8 | 775.5 | +1.0% |

The largest ClickBench difference came from DataFusion Parquet Q33, which
groups URLs without a filter. We repeated Q33 and TPC-H Q21 in isolation on
CPUs 0–7 in baseline, shared, shared, baseline order with seven warm samples
per block. Q33 reversed from a slowdown to 635.72 → 626.77 ms. Q21 still
slowed from 210.72 to 216.67 ms (+2.8%), alongside 169.42 → 172.40 ms
(+1.8%) for native DataFusion Parquet. The cause of the remaining difference
is unresolved. These measurements do not establish a general speedup.

### Reproduction

Use the same cached inputs and optimized `samply` profile for each checkout
(16 codegen units, debug info off). Run the following targets with
`VORTEX_SCAN=v1` and the CPU affinity above.

* DuckDB example `duckdb_tpch_clickbench` with
  `--suite all --threads 8 --iters 3`.
* Scandal bench `datafusion_tpch_clickbench` with
  `--sf 1.0 --cb-rows 10000000 --partitions 8 --iters 3 --first-batch --engine df-parquet,vortex-datafusion,scandal-df-pq+opt,scandal-df-vx+opt --df-pushdown-filters true --store nvme`.
  For the repeat use `--engine df-parquet,scandal-df-pq+opt --query Q21,CB-Q33 --iters 7`.

## Nulls, typed ranges and compound predicates

The [follow-up sweep](scan-selectivity.csv) uses the same method and the
shared integer estimator from #216 as baseline. Its rebased commit
`083490c1` has the same tree as the measured `44fddcc9`. All times below
are sums of per-query medians in milliseconds.

| Scandal reader | TPC-H #216 | Updated | Change | ClickBench #216 | Updated | Change |
|---|---:|---:|---:|---:|---:|---:|
| DuckDB Parquet | 1805.5 | 1781.3 | −1.3% | 819.5 | 800.8 | −2.3% |
| DuckDB Vortex | 1029.0 | 999.8 | −2.8% | 612.6 | 624.7 | +2.0% |
| DataFusion Parquet | 2065.4 | 2079.5 | +0.7% | 966.6 | 967.4 | +0.1% |
| DataFusion Vortex | 1251.4 | 1257.8 | +0.5% | 785.5 | 809.5 | +3.1% |

A change in estimated rows can alter a plan, but suite totals also move
with host load. The DuckDB Vortex V1 TPC-H total moved −3.5% and
its ClickBench total moved +1.6%. V1 shares the adapter cardinality callback,
so its Q13 and Q21 plans changed too. Native DuckDB Parquet plans were unchanged. The corresponding DataFusion Vortex
controls moved +0.4% and −1.1%.

The DuckDB physical EXPLAIN text including estimates changed for 15 of 22
Parquet queries and two Vortex queries. Two changes affected both readers.

* Q21 estimated 1,200,243 rows for the alias of lineitem with only two
  null checks. Both columns are null-free. The new estimate of 6,001,215
  matches the full input. DuckDB executes the anti join before the semi join.
* Q13 raised the estimate for the orders comment exclusion from 300,000
  to 1,200,000 rows. The actual count is 1,483,918. The Vortex plan now
  groups orders by key before joining customers. The Parquet plan retains
  the direct join.

We repeated DuckDB Q13 and Q21 together and DataFusion ClickBench Q29
separately on CPUs 0–7 in baseline, updated, updated, baseline order with
seven warm samples per block. The table reports the median of 14 per build.

| Query and reader | #216 (ms) | Updated (ms) | Change |
|---|---:|---:|---:|
| DuckDB Q13 Scandal Parquet | 95.85 | 95.65 | −0.2% |
| DuckDB Q13 Scandal Vortex | 66.42 | 50.26 | −24.3% |
| DuckDB Q21 Scandal Parquet | 133.35 | 124.21 | −6.9% |
| DuckDB Q21 native Parquet | 116.02 | 115.33 | −0.6% |
| DuckDB Q21 Scandal Vortex | 111.53 | 113.60 | +1.9% |
| DataFusion Q29 Scandal Vortex | 106.73 | 107.64 | +0.9% |

The 7.9% DuckDB Vortex Q21 improvement in the full sweep did not reproduce.
The DataFusion Vortex Q29 slowdown shrank from 14.7% to 0.9%. Q29 groups
user IDs without a filter. The measurements do not establish a broad
DataFusion improvement or a cause for its ClickBench variation.
