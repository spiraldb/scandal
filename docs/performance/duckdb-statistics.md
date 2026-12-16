# DuckDB scan statistics and filter visibility

DuckDB chooses join order before the scan starts. Scandal learns predicate
pass rates while scanning and uses them to order work and decide when to
read payloads. An observed rate can depend on filters already applied, row
group pruning and dynamic predicates. It cannot stand in for a base-table
estimate during planning.

The adapter used to expose a row estimate but no column statistics.
In the version measured here, the adapter discounted the row estimate
to 20% once for complex predicates accepted by the scan. Those
predicates disappear from DuckDB's logical filter list. The scan
can still display them in EXPLAIN. Unsupported predicates stay with DuckDB.

## What DuckDB can now see

* For a single file with reusable metadata the adapter supplies conservative
  integer bounds representable as signed 64-bit values and proven absence
  of nulls for supported scalar columns. DuckDB's request for an integer
  domain reads all resident summaries for that column. Repeated selectivity
  estimates and other fields retain the 256-summary budget per fact.
  An incomplete directory, arbitrary plan, aggregate
  output or unnest gets no column proof. A query uses the same metadata in
  planning and execution. Prepared statements rebind because DuckDB may
  have eliminated the entire scan.
* [DuckDB 2.0's scan estimator](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/relation_statistics/relation_statistics_scan.cpp#L101-L111)
  distinguishes a measured distinct count from one inferred from the
  integer range. A range may have gaps. Supplying its width as a measured
  count made Q21 slower in exploratory runs. The adapter supplies bounds
  and leaves distinct-count inference to DuckDB.
* DuckDB can use those bounds to put a checked BIGINT-to-INTEGER cast
  inside a prefix range join filter. The adapter verifies the built-in cast
  and asks DuckDB to convert the keys or both range endpoints. Conversion
  failure leaves every candidate for the hash join. When the filter keeps
  nulls, the scan also needs proof that the group contains no nulls before
  it can use a disjoint range to skip the group.
* Groups of plain integer column-to-literal equalities can go through
  [ordinary table filters](https://github.com/duckdb/duckdb/blob/v2.0.0/src/optimizer/pushdown/pushdown_get.cpp#L125-L166).
  DuckDB sees them during estimation and Scandal executes them. A direct
  table function returns just the projected columns, including when the
  key is used only for filtering. Mixed groups and scans with existing
  table filters keep their previous handling.

For a 100,000-row Parquet file with integer columns `k = i` and
`bucket = i % 100` for consecutive integers starting at zero, the
following estimates came from EXPLAIN for `SELECT k`. The middle two
columns isolate the effect of keeping the predicate visible.

| Predicate | Actual rows | Bounds only | Bounds and table filters | Native Parquet |
|---|---:|---:|---:|---:|
| `k = 100` | 1 | 20,000 | 1 | 1 |
| `bucket = 33` | 1,000 | 20,000 | 1,000 | 1,000 |
| `k = 133 AND bucket = 33` | 1 | 20,000 | 1 | 1 |
| `k < 10` | 10 | 20,000 | 20,000 | 20,000 |

These dense keys are favorable to range inference. The subsequent
[shared estimator](scan-cardinality.md) changes the scan estimate for
`k < 10` to 10. Skew, sparse keys and correlation remain limitations.

## Matched local measurements

A high join in Q9 changed from an estimated 120,024,300 rows to 300,060.
Q21 changed join order and the estimate feeding its group-by fell from
48,009 to 2,400. The join trees differ, so these are estimates for the
chosen plans. The bounds-only experiment already produced these changes.
Q1 had no corresponding join-order opportunity.

| Query | Baseline (ms) | Statistics (ms) | Change | Native (ms) |
|---|---:|---:|---:|---:|
| Q1 | 134.4 | 127.6 | -5.0% | 72.1 |
| Q5 | 106.2 | 92.0 | -13.4% | 71.8 |
| Q9 | 205.9 | 162.0 | -21.3% | 130.2 |
| Q11 | 26.2 | 21.3 | -18.7% | 18.2 |
| Q15 | 48.7 | 53.0 | +8.7% | 42.7 |
| Q21 | 249.3 | 136.5 | -45.2% | 115.7 |
| TPC-H SF1 | 2031.6 | 1797.7 | -11.5% | 1527.0 |
| ClickBench 10M | 845.1 | 783.2 | -7.3% | 776.7 |

Q15 regressed in both CPU sets. A separate nine-iteration run on CPUs
0–7 also moved from 48.45 to 51.01 ms. The group-by estimate changed
from 758,698 to 10,000 rows and the join tree changed. A more realistic
group count alone does not guarantee a faster plan. Q1 remains well behind
native. The results also include the benefit of reusing the bound file
metadata for execution. They do not isolate each change in the adapter.

The Scandal Vortex control moved from 1,008.1 to 1,020.7 ms on TPC-H
and 629.4 to 615.6 ms on ClickBench. Its TPC-H Q3 and Q5 increased
13.1% and 12.6% in this sweep. These use a different table function and
the cause of the variation is unresolved.

### Method

Compare `4c1a2498` with this change using the DuckDB workspace's
`duckdb_tpch_clickbench` example, optimized `samply` profile with 16
codegen units and debug info disabled. Use the same local TPC-H SF1 and
ClickBench 10M inputs. Run one build on CPUs 0–7 and the other on 8–15
concurrently, then swap. Each run uses `--suite all --threads 8 --iters 3`.
The harness warms each reader and checks every materialized result against
native DuckDB Parquet. The [2,232 timed executions](duckdb-statistics.csv)
cover 31 queries, six reader modes, two builds, two CPU sets and three
iterations. Each reported query time is a median across the six samples
per build. Suite totals sum those medians. Native controls in the query
table come from the candidate runs. Small shifts can reflect host noise.

Use `SCANDAL_BENCH_PHASES=1` and `--query Q1,Q9,Q21` in a separate run
to inspect plans. The Vortex controls use `read_vortex` and exercise a
different adapter path. The new column callback runs on the generic
table function used by `scandal_parquet`.
