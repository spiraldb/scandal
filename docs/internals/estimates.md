# Planner estimates

In an engine using its own reader, the optimizer sees every filter and estimates surviving rows and distinct values for join order. When ScanDAL pushes a filter into the scan, that filter leaves the host's plan, so ScanDAL must answer both questions itself.

## Answering without extra I/O

Predicate estimation issues no I/O, reading only [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") already in the [plan](plans.md): opened footers, manifest summaries, partition constants, and resident delete masks. Opening more files or indexes at planning would add round trips on object storage.

What sits in memory depends on how the table opened at bind. An ordinary directory listing opens only the first and last files for a schema and extrapolates row count from their average when no stronger count exists, clearing endpoint column bounds so two files never prune unseen middle files. Schema union, such as DuckDB's `union_by_name` and DataFusion's schema union, opens every file at bind to merge schemas and records per-file counts, superseding sampling.

A deferred snapshot, such as an Iceberg table with an unread manifest list, exposes only its summary record count minus reported position deletes, floored at zero. Because summary deletes can repeat or name stale files, that count is always an estimate.

## Exact counts and estimates

We mark every count as exact, estimated, or unknown. An exact row count lets the host answer `COUNT(*)` from metadata, size a hash table safely, or drop a join when one side is empty, whereas an estimate only guides plan choice.

Each plan node carries lower and upper bounds on surviving rows, exact when they meet. Unresolved delete overlap, directory sampling, and pushed filters on non-empty input separate them into an estimate.

Any delete makes distinct counts estimates and drops non-zero null counts, because deleted rows may have held the last copy of a value or null. Only a zero null count survives.

An estimate never authorizes skipping data, even at zero: a stale summary can floor at zero while matching rows exist. Skipping requires an `out` verdict in our [evidence](evidence.md) lattice.

## Combining conditions across columns

We merge [conditions](../reference/glossary.md#condition "One of the parts of a filter that are joined by AND.") on one column first so overlapping restrictions are not discounted twice. Equality or `IN` on a column with *d* distinct values and *k* in-range keys, capped at *d*, takes *k*/*d* of non-null rows. Ranges over integers, dates, timestamps, or decimals interpolate uniformly. Everything else uses a 20% prior.

Footers hold no joint histograms. Multiplying selectivities assumes independence and underestimates correlated columns such as date and fiscal quarter, while taking the smallest estimate assumes full correlation and overestimates independent filters.

For top-level `AND`-ed equality and `IN` conditions with distinct counts, we take the geometric mean of both extremes. Let *I* be the row count from multiplying selectivities independently, rounded up at each step, and *C* the smallest single-column estimate among them:

```text
lookup rows = floor(sqrt(I · C))
```

Before rounding, the geometric mean sits at equal multiplicative distance from the two positive model predictions *I* and *C*. Those two predictions need not bracket reality. If all 200,000 refunded rows fall outside the selected 10,000-row day, actual matches are zero even when `floor(sqrt(I · C))` predicts 4,472.

For ranges and other Boolean expressions we keep the smallest single-column estimate for `AND` and the largest for `OR`. Any tighter range caps the geometric mean.

Table 1 evaluates this on 1,000,000 non-null rows of `orders` with 100 distinct `day` values, 5 for `status`, 1,000 for `customer`, and integer `amount` in `[0, 999]`.

| Filter on `orders` | *I* | *C* | Estimate |
| --- | ---: | ---: | ---: |
| `day = DATE '2026-03-14' AND status = 'refunded'` | 2,000 | 10,000 | 4,472 |
| `day = DATE '2026-03-14' AND customer = 42` | 10 | 1,000 | 100 |
| `day = DATE '2026-03-14' AND amount >= 995` | 10,000 | 10,000 | 5,000 |

*Table 1. Estimates on 1,000,000 rows of `orders`.*

On `day` and `customer`, *I* and *C* differ by a factor of 100, and the geometric mean sits a factor of 10 from each. In the third row, `amount >= 995` stays outside *I* and *C* and caps the estimate at 5,000.

## Estimating each condition once

ScanDAL estimates only conditions removed from the host's plan, and the host estimates the rest, so no condition is skipped or counted twice.

In DataFusion, the [adapter](../reference/glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter.") estimates each pushed condition that leaves no residual above the scan. For `WHERE amount > 20 AND md5(status) < '8'`, ScanDAL estimates `amount > 20` inside `estimated_rows`, while `md5(status) < '8'` stays in a `FilterExec` above the scan for DataFusion to estimate. Any remaining residual or [runtime filter](runtime-filters.md) on a non-empty input marks the scan's row count inexact. DuckDB estimates ordinary table filters itself, so its adapter estimates only conditions removed during pushdown.

Removed conditions narrow distinct counts too. Equality or `IN` caps distinct values at matching keys, and every distinct count is capped at surviving rows or a pushed `LIMIT` in DataFusion.

## When better estimates hurt

[Leis et al.](https://doi.org/10.14778/2850583.2850594) showed how uniformity and independence assumptions distort intermediate estimates in multi-way joins. When errors in base estimates and join formulas cancel, sharpening one base estimate can undo that cancellation and pick a slower join order. A few TPC-DS multi-way joins regress for this reason. [Benchmarks](../reference/benchmarks.md) records the affected queries and timings.

## Limits

Without histograms, equality lookups assume uniform keys across the *d* distinct values, which underestimates hot keys and overestimates rare ones. Sampling only the first and last files of a directory misleads when middle files hold more or fewer rows on average than the ends.

Polars 2.2 has no row-estimate hook on its Python source and assigns unknown statistics to external file readers.

Source: [`count.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs), [`cardinality`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/cardinality/mod.rs), [`estimate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/estimate.rs), [`stats.rs`](https://github.com/spiraldb/scandal-datafusion/src/stats.rs).
