# Planner estimates

Before a scan runs, the host's optimizer asks two questions that shape the plan: how many rows the scan will return, and how many distinct values each column holds. Those numbers decide join order and aggregation strategy. ScanDAL answers from metadata already in memory, without extra I/O, and distinguishes what is exact from what is estimated.

## Planning without extra I/O

Planning sits on the critical path before execution begins. Opening every file in a table or fetching optional structures such as page indexes and dictionaries would add round trips on object storage and turn optimization into a scan. We therefore read only facts already resident in the [plan](plans.md) tree: opened footers, manifest summaries, partition constants, and resident delete masks.

Two common sources hold only partial metadata at plan time. On a sampled directory of *f* files, opening every footer upfront would make planning scale with file count. Binding opens only the first and last files together and extrapolates the row count as `max(1, ceil((first + last) · f / 2))`. We clear their column bounds before publishing facts, so two endpoints never lead the planner to prune unseen middle files.

The second is a deferred table snapshot, such as an Iceberg table whose manifest list has not yet been read. When the snapshot summary gives a record count, ScanDAL subtracts the reported position deletes, flooring the result at zero. Because summary deletes can repeat or name stale files, that count is always an estimate.

## Exact counts and estimates

An optimizer relies on an exact count in ways it cannot rely on an estimate. An exact live row count also serves as an upper bound: the host can answer `COUNT(*)` from metadata alone, size a hash table, or drop a join when one side is empty. Every row count and distinct count ScanDAL reports is therefore marked as exact, estimated, or unknown.

A scan's row count stays exact only while every live row is accounted for. Each plan node bounds the physical row count and gives lower and upper bounds on surviving rows. When the live bounds meet, the count is exact, even for an unread delete mask of known size on a dense file. Unresolved overlap can leave the count estimated or unknown. Column statistics are stricter. Because footers describe physical row groups before deletes apply, any delete that lowers the live bound below physical rows turns distinct counts into estimates and drops non-zero null counts. Only a zero null count survives, since deleting rows cannot create nulls.

Extrapolating a sampled directory or pricing a pushed filter on a nonempty input also turns an exact count into an estimate. However small an estimate becomes, it never authorizes skipping files or pages. Pruning requires a proof that no row can match, which belongs to the [evidence lattice](evidence.md).

## Correlation across columns

When a query pushes a static filter into the scan, we estimate surviving rows from per-column footer facts. Conditions on one column combine first so overlapping predicates are not discounted twice. For a counted equality or `IN` lookup, *k* is the number of distinct in-range keys, capped at the recorded distinct count *d*. We take *k*/*d* of the non-null rows, rounded up. We interpolate ranges uniformly across known integer, date, timestamp or decimal bounds.

Combining filters across columns is harder because footers carry per-column statistics and no joint histograms. Multiplying selectivities assumes independence and severely underestimates correlated filters such as a date and a fiscal quarter. Taking the smallest marginal assumes complete correlation and overestimates independent filters. For ranges and general Boolean expressions we keep the conservative choice: the smallest marginal for `AND` and the largest for `OR`.

For the counted equality or `IN` lookups in a top-level conjunction, we split the difference. Let *I* be the row count from multiplying their selectivities independently and rounding up at each step, and let *C* be the smallest marginal among those lookups. We take their geometric mean, capped by any tighter remaining predicate.

```text
lookup rows = floor(sqrt(I · C))
```

Before rounding, the geometric mean sits halfway between positive estimates of independence and full correlation on a multiplicative scale. Table 1 evaluates it on a 1,000,000-row `orders` row group with no nulls, recorded distinct counts of 100 for `day`, 5 for `status` and 1,000 for `customer`, and integer `amount` spanning `[0, 999]`.

| Predicate on `orders` | *I* | *C* | Estimate |
| --- | ---: | ---: | ---: |
| `day = DATE '2026-03-14' AND status = 'refunded'` | 2,000 | 10,000 | 4,472 |
| `day = DATE '2026-03-14' AND customer = 42` | 10 | 1,000 | 100 |
| `day = DATE '2026-03-14' AND amount >= 995` | 10,000 | 10,000 | 5,000 |

*Table 1. Conjunction estimates on 1,000,000 rows. In the third row, only `day` contributes to *I* and *C*.*

On `day` and `customer`, independence predicts 10 rows and full correlation predicts 1,000, so either extreme can be off by a factor of a hundred; the geometric mean is a factor of ten from each prediction. In the third row, `amount >= 995` is a range, so the estimate keeps the tightest marginal.

## Pricing each filter once

Pushing filters into ScanDAL splits a query's predicates between the scan and the host. If ScanDAL lowers its estimate for a predicate that the host also costs, the filter is discounted twice; if ScanDAL removes a predicate from the host's plan without adjusting its estimate, downstream joins see the full table. Every filter must therefore be priced on one side alone: ScanDAL prices only predicates removed from the host's plan, and the host prices everything it retains.

Each adapter enforces that boundary through its own hooks. In DataFusion, ScanDAL prices only pushed predicates that leave no residual expression above the scan, and marks a known row count inexact when a residual or a [runtime filter](runtime-filters.md) remains, except on an exactly empty input. DuckDB costs ordinary table filters itself, while ScanDAL prices only predicates removed from DuckDB's tree during pushdown.

When ScanDAL prices an absorbed filter, it also applies known key restrictions to distinct counts and caps them at the surviving rows. DataFusion also caps distinct counts at any pushed `LIMIT`. A selective filter on a dimension table can thus shrink both its row count and its advertised join key domain.

## When better estimates hurt

More accurate base-table estimates do not always yield a faster plan. Leis et al. [1] studied relational optimizers on multi-way joins and showed how assumptions of uniformity and independence distort cardinality estimates for intermediate results. When errors in base-table estimates and join-selectivity formulas cancel out, sharpening one base estimate can undo that cancellation and push the optimizer onto a slower join order.

On TPC-DS at scale factor 10 on local Parquet, DuckDB takes longer with ScanDAL on Q17, Q25, Q29 and Q72. On Q72, median wall time rises from 428 ms to 1,043 ms, or 2.4 times as long; [Benchmarks](../reference/benchmarks.md) records every query in the suite.

## Limitations

Keeping planning free of extra I/O leaves two blind spots. Without histograms, equality lookups assume keys are distributed uniformly across the *d* distinct values, underestimating hot keys and overestimating rare ones. Sampling only the first and last files underestimates a directory whose middle files have more rows on average. Estimates also reach only hosts that accept them: Polars 2.2 has no row-estimate hook on its Python source and assigns unknown statistics to external file readers.

---

[1] V. Leis, A. Gubichev, A. Mirchev, P. Boncz, A. Kemper, T. Neumann. [How Good Are Query Optimizers, Really?](https://doi.org/10.14778/2850583.2850594). PVLDB 9(3), 2015.

Source: [`count.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs), [`cardinality`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/cardinality/mod.rs), [`estimate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/estimate.rs), [`stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/stats.rs).
