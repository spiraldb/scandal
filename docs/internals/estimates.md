# Planner estimates

Before a scan runs, the optimizer in the *host* (the query engine or program ScanDAL runs inside) asks two questions that shape the query plan: how many rows the scan will return, and how many distinct values each column holds. Those numbers decide join order and aggregation strategy. ScanDAL answers from metadata already in memory, without extra I/O, and marks what is exact versus estimated.

## Planning without extra I/O

Planning sits on the critical path before execution. Opening every file or fetching optional structures such as page indexes and dictionaries would add round trips on object storage and turn optimization into a scan. We read only *facts* (known properties of stored values) already in memory in ScanDAL's [plan](plans.md) tree, the description of a file or table built by its format reader: opened footers, manifest summaries, partition constants, and loaded delete masks.

Two common sources hold only partial metadata at plan time. When sampling a directory of *f* files, opening every footer would make planning scale with file count. Instead, ScanDAL opens only the first and last files together and extrapolates the row count as `max(1, ceil((first + last) · f / 2))`. We clear their column bounds before reporting statistics so two endpoints never lead the optimizer to prune unseen middle files.

The second is a deferred table snapshot, such as an Iceberg table whose manifest list has not yet been read. When the snapshot summary gives a record count, ScanDAL subtracts reported position deletes, flooring at zero. Because summary deletes can repeat or name stale files, that count is always an estimate.

## Exact counts and estimates

An optimizer relies on an exact count in ways it cannot rely on an estimate. An exact surviving row count also bounds output from above: the host can answer `COUNT(*)` from metadata alone, size a hash table, or drop a join when one side is empty. Every row count and distinct count ScanDAL reports is marked exact, estimated, or unknown.

A scan's row count stays exact only while every surviving row is accounted for. Each node in ScanDAL's plan tree bounds physical rows and gives lower and upper bounds on surviving rows. When those surviving-row bounds meet, the count is exact, even for an unread delete mask of known size on a file with no row gaps of its own. Unresolved overlap between delete masks can leave the count estimated or unknown. Column statistics are stricter. Because footers describe physical row groups before deletes apply, any delete lowering the surviving-row bound below physical rows turns distinct counts into estimates and drops non-zero null counts. Only a zero null count survives, since deleting rows cannot create nulls.

Combining distinct counts across files or row groups adds them (staying exact) only when bounds prove the zones disjoint or one side has zero distinct values. On overlapping discrete bounds (integers, dates, timestamps or decimals), we subtract at most the overlap width, capped by the smaller count, as an estimate; otherwise we keep the larger count.

Extrapolating a directory from two files or estimating a pushed filter on a nonempty input also turns an exact count into an estimate. However small an estimate becomes, it never authorizes skipping files or pages. Pruning requires an `out` verdict (guaranteed not to match) in ScanDAL's [evidence lattice](evidence.md), which tracks whether each row is `in`, `out` or `maybe`.

## Correlation across columns

When a query pushes a plan-time filter into the scan, we estimate surviving rows from per-column footer facts. Filter *conditions* (parts joined by `AND`) on one column combine first so overlapping conditions are not discounted twice. For an equality or `IN` condition on a column with recorded distinct count *d*, let *k* be the distinct in-range keys, capped at *d*; we take *k*/*d* of non-null rows, rounded up. We interpolate ranges uniformly across known integer, date, timestamp or decimal bounds. When a condition lacks usable bounds or distinct counts, we fall back to a 20% prior (`ceil(rows / 5)`, or its complement when negated with known nulls).

Combining conditions across columns is harder because footers carry no joint histograms. Multiplying selectivities assumes independence and severely underestimates correlated filters such as date and fiscal quarter; taking the smallest single-column estimate assumes complete correlation and overestimates independent filters. For ranges and general Boolean expressions we keep the conservative choice: the smallest single-column estimate for `AND` and the largest for `OR`.

For top-level `AND`-ed equality and `IN` conditions with distinct counts, we split the difference. Let *I* be the row count from multiplying selectivities independently and rounding up at each step, and *C* the smallest single-column estimate among those lookups. We take their geometric mean, capped by any tighter remaining condition:

```text
lookup rows = floor(sqrt(I · C))
```

Before rounding, the geometric mean sits halfway between independence and full correlation on a multiplicative scale. Table 1 evaluates it on a 1,000,000-row group of a Parquet table `orders` with no nulls, distinct counts of 100 for `day`, 5 for `status` and 1,000 for `customer`, and integer `amount` in `[0, 999]`.

| Filter on `orders` | *I* | *C* | Estimate |
| --- | ---: | ---: | ---: |
| `day = DATE '2026-03-14' AND status = 'refunded'` | 2,000 | 10,000 | 4,472 |
| `day = DATE '2026-03-14' AND customer = 42` | 10 | 1,000 | 100 |
| `day = DATE '2026-03-14' AND amount >= 995` | 10,000 | 10,000 | 5,000 |

*Table 1. Filter estimates on 1,000,000 rows. In the third row, only `day` contributes to *I* and *C*.*

On `day` and `customer`, independence predicts 10 rows and full correlation predicts 1,000, so either extreme can be off by a factor of a hundred; the geometric mean is within a factor of ten of each. In the third row, `amount >= 995` is a range, so the estimate keeps the tightest single-column estimate.

## Pricing each filter once

Pushing filters splits a query's conditions between ScanDAL and the host. If ScanDAL lowers its estimate for a condition the host also estimates, the filter is discounted twice; if ScanDAL removes a condition from the host's query plan without adjusting its estimate, downstream joins see the full table. Every condition must be estimated on one side alone: ScanDAL estimates only conditions removed from the host's plan, and the host estimates everything it retains.

The DuckDB and DataFusion *adapters* (the code connecting ScanDAL to each host) enforce that boundary through each host's planning hooks. In DataFusion, ScanDAL estimates only pushed conditions leaving no residual filter above the scan. Unless the input is known to be empty, it marks a known row count inexact whenever a residual filter or a [runtime filter](runtime-filters.md) (fed in during the scan by a join or Top-N) remains. DuckDB estimates ordinary table filters itself, while ScanDAL estimates only conditions removed from DuckDB's query plan during pushdown.

When ScanDAL estimates a removed condition, it also narrows distinct counts using the keys allowed (for instance, capping distinct count to the values in an equality or `IN` list) and caps them at surviving rows. DataFusion also caps distinct counts at any pushed `LIMIT`. A selective filter on a dimension table can thus shrink both its row count and its advertised join key domain.

## When better estimates hurt

More accurate base-table estimates do not always yield a faster plan. Leis et al. [1] studied relational optimizers on multi-way joins and showed how assumptions of uniformity and independence distort cardinality estimates for intermediate results. When errors in base-table estimates and join-selectivity formulas cancel out, sharpening one base estimate can undo that cancellation and push the optimizer onto a slower join order.

On TPC-DS at scale factor 10 on local Parquet, DuckDB takes longer with ScanDAL on Q17, Q25, Q29 and Q72. On Q72, median wall time rises from 428 ms to 1,043 ms, or 2.4 times as long; [Benchmarks](../reference/benchmarks.md) records every query in the suite.

## Limitations

Keeping planning free of extra I/O leaves two blind spots. Without histograms, equality lookups assume keys are distributed uniformly across the *d* distinct values, underestimating hot keys and overestimating rare ones. Sampling only the first and last files underestimates a directory whose middle files have more rows on average. Estimates also reach only hosts that accept them: Polars 2.2 has no row-estimate hook on its Python source and assigns unknown statistics to external file readers.

---

[1] V. Leis, A. Gubichev, A. Mirchev, P. Boncz, A. Kemper, T. Neumann. [How Good Are Query Optimizers, Really?](https://doi.org/10.14778/2850583.2850594). PVLDB 9(3), 2015.

Source: [`count.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs), [`cardinality`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/cardinality/mod.rs), [`estimate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/estimate.rs), [`stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/stats.rs).
