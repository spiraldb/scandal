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
* For direct integer comparisons and `BETWEEN`, the core intersects constraints
  on each input column before applying a uniform range estimate. It asks for
  resident bounds once per constrained column, using the full input schema
  even if the host projected the key away. This adds no I/O.
* The smallest estimated count across columns wins. Opaque predicates together
  contribute one fallback of 20% of the input. This avoids compounding
  discounts when a host splits conjunctions or columns are correlated.
  Without histograms, sparse domains, nulls, skew and correlations can still
  produce large errors. A filtered estimate has a floor of one unless the
  input is known empty.

In the [DuckDB experiment](duckdb-statistics.md), `k < 10` on 100,000 dense
keys costed 20,000 rows. It now costs 10. The same holds for
`k >= 100 AND k < 110`. Both return 10 rows. A separate DataFusion test
covers a projected-away key on 1,000 rows. The estimate is 10 for scan-owned
filters and 1,000 before DataFusion costs the residual.

## Paired local sweep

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
