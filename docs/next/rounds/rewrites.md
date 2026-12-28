# Join and aggregate rewrites

The six DataFusion rules are opt-ins in the benchmark at
`scandal-bench/benches/datafusion_tpch_clickbench.rs:1125–1136`.
The default Scandal installer registers physical rules separately.

One rule at a time on Next, local Parquet SF1, eight partitions. Trial
registration accepted the benchmark's fixed file tables in the source
guards. Compared optimized logical plans on 22 TPC-H, 43 ClickBench
and 99 TPC-DS queries. All 17 changed plans below had byte-identical
answer files. No ClickBench changes. ShareExistenceChecks needs a
separate Filter and an unfiltered scan. T21 already has the comparison
in the scan. Three ab.py pairs, six repetitions, median on/off ratios.
The last column repeats selected pairs on DataFusion's own Parquet
provider registered directly, with the same trial rules.

| Query | Rule | Next CPU | Next wall | Native CPU / wall |
|---|---|---:|---:|---:|
|T13|PreaggregateJoinCounts|0.809|0.956|1.043/1.006|
|T15|ShareGroupedAggregates|0.658|0.602|0.532/0.704|
|T17|ShareFilteredAggregates|0.693|0.832|0.541/0.643|
|T18|ReuseGroupedSums|0.892|0.920|0.884/0.943|
|T21|PushDownFilteredDimensions|1.106|1.013||
|D7|PushDownFilteredDimensions|0.950|1.023||
|D16|PushDownFilteredDimensions|1.002|1.014||
|D18|PushDownFilteredDimensions|1.009|1.011||
|D26|PushDownFilteredDimensions|1.001|0.980||
|D27|PushDownFilteredDimensions|0.993|0.990||
|D33|PushDownFilteredDimensions|1.046|1.048||
|D34|PushDownFilteredDimensions|1.032|1.036||
|D56|PushDownFilteredDimensions|1.027|1.040||
|D60|PushDownFilteredDimensions|0.973|1.039||
|D88|PushDownFilteredDimensions|1.008|1.140||
|D94|PushDownFilteredDimensions|0.978|1.033||
|D95|PushDownFilteredDimensions|1.028|1.080||

## Physical plan differences

Changed subtrees, omitting exchanges and projections.

```text
T13  COUNT by customer (LEFT JOIN(customer, orders))
  →  SUM by customer (LEFT JOIN(customer, Finalize(NextExec orders COUNT by key)))

T15  JOIN(supplier, revenue) + scalar MAX(revenue)
     revenue = Finalize(NextExec lineitem SUM by supplier), twice
  →  MaterializedCteExec(revenue) → JOIN and scalar MAX

T17  SEMI(JOIN(part, lineitem), Finalize(NextExec lineitem AVG by part))
  →  MaterializedCteExec(rows = RIGHT SEMI(part, lineitem))
     SEMI(JOIN(part, rows), AVG by part(rows))

T18  SUM after JOIN(qualified orders, lineitem)
  →  SUM of grouped sums after JOIN(customer orders, qualified grouped sums)
```

* T13 left hash join on customer key emitted 1.53M rows before COUNT.
  Next now emits partial grouped counts on orders. Final aggregation
  supplies 100k keys to the join, which emits 150k rows. SUM preserves
  duplicate customers and COALESCE gives unmatched customers zero.
  COUNT(column) ignores NULLs. Reads fell from 43 to 30 and bytes from
  30.89 to 26.71 MB. The non-null order key needs no value column.
* T15 two lineitem grouped sums feeding the supplier join and scalar
  MAX become one scan feeding a 10k-row MaterializedCteExec. About
  91 to 56 MB. T17 replaces separate lineitem AVG and detail scans
  with a materialized 6,088-row selection and a second part lookup,
  79 to 63 MB. T18 reuses the grouped sum for the join and removes
  the second lineitem scan, 34 to 31 MB. All three are general host
  optimizations, as the native pairs confirm.
* T21 moves the nation join next to supplier before lineitem and
  orders. Both plans read about 101 MB. Choosing a join order based
  on dimension selectivity belongs to the host.

Only the grouped count changes what the scan computes for a join.
`register_rules` enables it. Use
`register_rules_with_join_counts(builder, false)` to keep other reductions, or install `join_counts()` alone as
a logical rule. The scan must be a NextTable without skip or fetch.
Current Scandal uses the same implementation with its own provider.

## DuckDB

Code inspection of cpp/vortex_duckdb.cpp:78–100 and cpp/rules found
no missing pass. Next uses the table-scan route for LIMIT, ungrouped
and grouped aggregates, DISTINCT, UNNEST and Top-N. Binding remap
supports the rewrites. The aggregate setting controls both passes.
The zone-order-only branch of topk.cpp is for current Scandal. Next
accepts a complete ordering with a bound when legal. No separate
join or CTE rules there. No DuckDB changes or timing pairs.

## Checks

2,000 generated join counts against DataFusion MemTable without the
rule checked matching and results, including empty inputs, duplicate
and NULL keys, nullable measures, FULL and INNER joins and DISTINCT.
The aggregate generator passed 2,000 comparisons (40 seeds × 50).
