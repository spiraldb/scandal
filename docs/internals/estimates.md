# Planner estimates

In a query engine with its own file reader, the optimizer sees every filter and estimates surviving rows and distinct column values, which decide join order. When ScanDAL pushes a filter into the scan, that filter leaves the host's plan. The optimizer can no longer estimate it, so ScanDAL must answer both questions itself.

## Answering without extra I/O

We inspect only [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") already in memory in the [plan](plans.md): opened footers, manifest summaries, partition constants, and resident delete masks. Reading unopened files, page indexes, or dictionaries before execution would add round trips on object storage and turn planning into a scan.

For a directory, we open only the first and last files together and extrapolate the row count from their average. Opening every footer would scale planning with file count. We clear the sampled column bounds so two endpoints never prune unseen middle files.

A deferred table snapshot, such as an Iceberg table with an unread manifest list, exposes only its summary record count minus reported position deletes, floored at zero. Because summary deletes can repeat or name stale files, that count is always an estimate.

## Exact counts and estimates

An exact count and an estimate make different promises, so we mark every count as exact, estimated, or unknown. An exact row count also bounds output from above: the host can answer `COUNT(*)` from metadata alone, size a hash table safely, or remove a join when one side is empty. An estimate only guides plan choice.

Each plan node carries lower and upper bounds on surviving rows, and the count is exact when they meet. Unresolved delete overlap separates those bounds. Directory sampling and pushed filters on a non-empty input also yield an estimate.

Any delete turns distinct counts into estimates and drops non-zero null counts. Deleted rows may have held the last copy of a value or a null, so only a zero null count survives.

However small an estimate becomes, it never authorizes skipping a file or page. An estimate of zero isn't proof: a stale summary can floor at zero while matching rows exist. Skipping data requires an `out` verdict in our [evidence](evidence.md) lattice, which tracks what stored facts prove.

## Combining conditions across columns

We merge [conditions](../reference/glossary.md#condition "One of the parts of a filter that are joined by AND.") on one column first so overlapping restrictions are not discounted twice. For equality or `IN` on a column with *d* distinct values and *k* in-range keys, capped at *d*, we take *k*/*d* of non-null rows. Ranges over integers, dates, timestamps, or decimals interpolate uniformly; everything else uses a 20% prior.

Footers hold no joint histograms. Multiplying single-column selectivities assumes independence and severely underestimates correlated columns such as date and fiscal quarter. Taking the smallest single-column estimate assumes full correlation and overestimates independent filters.

For top-level `AND`-ed equality and `IN` conditions with distinct counts, we take the geometric mean of both extremes. Let *I* be the row count from multiplying selectivities independently, rounded up at each step, and *C* the smallest single-column estimate among them:

```text
lookup rows = floor(sqrt(I · C))
```

The geometric mean sits halfway between *I* and *C* on a multiplicative scale, so its error is bounded by the same factor in both directions.

For ranges and other Boolean expressions we keep the smallest single-column estimate for `AND` and the largest for `OR`. Any tighter range caps the geometric mean.

Table 1 evaluates this on 1,000,000 non-null rows of `orders` with 100 distinct `day` values, 5 for `status`, 1,000 for `customer`, and integer `amount` in `[0, 999]`.

| Filter on `orders` | *I* | *C* | Estimate |
| --- | ---: | ---: | ---: |
| `day = DATE '2026-03-14' AND status = 'refunded'` | 2,000 | 10,000 | 4,472 |
| `day = DATE '2026-03-14' AND customer = 42` | 10 | 1,000 | 100 |
| `day = DATE '2026-03-14' AND amount >= 995` | 10,000 | 10,000 | 5,000 |

*Table 1. Estimates on 1,000,000 rows of `orders`.*

On `day` and `customer`, either extreme can err by a factor of 100, while the geometric mean stays within a factor of 10 of both. In the third row, the range `amount >= 995` stays outside *I* and *C* and caps the result at 5,000.

## Estimating each condition once

If both sides estimate a condition, it is discounted twice; if neither does, the joins above see the full table. ScanDAL estimates only conditions removed from the host's plan, and the host estimates the rest.

In DataFusion, the [adapter](../reference/glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter.") estimates only pushed conditions with no residual filter above the scan. Any remaining residual or [runtime filter](runtime-filters.md) on a non-empty input still marks the row count inexact. DuckDB estimates ordinary table filters itself, so its adapter estimates only conditions removed during pushdown.

Removed conditions narrow distinct counts too. Equality or `IN` caps distinct values to the matching keys. Every distinct count is capped at surviving rows, or at a pushed `LIMIT` in DataFusion.

## When better estimates hurt

[Leis et al. (PVLDB 2015)](https://doi.org/10.14778/2850583.2850594) showed how uniformity and independence assumptions distort intermediate estimates in multi-way joins. When errors in base estimates and join formulas cancel, sharpening one base estimate can undo that cancellation and pick a slower join order.

On TPC-DS at scale factor 10 on local Parquet, DuckDB takes longer with ScanDAL on Q17, Q25, Q29 and Q72. On Q72, median wall time rises from 434 ms to 1,064 ms, or 2.4 times as long; [Benchmarks](../reference/benchmarks.md) records every query in the suite.

## Limits

Without histograms, equality lookups assume uniform keys across the *d* distinct values, which underestimates hot keys and overestimates rare ones. Sampling only the first and last files of a directory misleads when middle files hold more or fewer rows on average than the ends.

Polars 2.2 has no row-estimate hook on its Python source and assigns unknown statistics to external file readers.

Source: [`count.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs), [`cardinality`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/cardinality/mod.rs), [`estimate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/estimate.rs), [`stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/stats.rs).
