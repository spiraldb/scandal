# Planner estimates

Before a scan runs, the host's planner asks two questions that decide join order and aggregation strategy: how many rows the scan will return, and how many distinct values each column holds. Every answer comes from metadata already in memory, with zero extra I/O, and must agree with the filters the host has handed over. We separate what is measured from what is inferred or unknown, and combine predicates across columns without joint histograms.

## Resident facts and exactness

Planning reads only facts already resident in the [plan](plans.md) tree: opened footers, manifest summaries, partition constants, and resident delete masks. It never opens a file or fetches optional metadata. An opened file or resolved snapshot supplies physical row counts and whole-relation zone statistics. A deferred snapshot, such as Iceberg before its manifest list is read, subtracts `total-position-deletes` from `total-records` in the snapshot summary as an estimate, since delete records can repeat or name stale files. In our DuckDB test, a `v2.metadata.json` with 107 records and 7 deletes, and no manifest list on disk, plans at 100 rows.

For a lazy directory of *f* files, bind opens only the first and last files together, extrapolating total rows as `ceil((first + last) · f / 2)` and scaling their distinct union by *f*/2 when bounds are disjoint. Sampled endpoints never export bounds or authorize pruning: three Parquet files of 10, 1,000, and 30 rows plan at 60 rows, while `WHERE i = 501` still opens the middle file and finds the matching row.

Counts are exact, estimated, or unknown. Only a complete live count with no unresolved deletes is exact and acts as an upper bound. A delete mask of size `[min, max]` lowers the live lower bound by `max` and caps the upper bound at `physical - min`. When the lower bound falls below physical rows, row and distinct counts become estimates and non-zero null counts drop; only a zero null count survives arbitrary deletes. In our DataFusion test, a 5-row Parquet file with 2 resident deletes reports exact 3 unfiltered, exact 2 under `LIMIT 2`, and estimated 3 with a pushed filter, with zero reads after open.

## Distinct values from footers

When a format stores `distinct_count` on a dense input, we keep it exact; otherwise we use two footer-only estimates. For integers, dates, timestamps, and same-scale decimals, the span `hi - lo + 1` estimates distinctness whenever it does not exceed non-null rows. Wider spans stay unknown: clamping a sparse range such as 64-bit identifiers to the row count would falsely advertise uniqueness.

Dictionary encodings supply a second signal without reading dictionary pages. Vortex sums dictionary entry counts across chunks when every chunk uses a dictionary. For `RLE_DICTIONARY` Parquet strings, we infer code bit width *b* from chunk and dictionary byte sizes, report the midpoint of `2^(b-1) + 1` and `2^b`, and decline ambiguous cases. Any hint is capped by non-null rows and coordinate span.

Combining zones across row groups or files preserves disjointness. Zones with disjoint numeric or string bounds add directly, keeping exactness when both counts are exact. Overlapping zones with counts *a* and *b* and intersection width *w* share at most `min(a, b, w)` keys, giving an estimated union of `a + b - min(a, b, w)`.

## Filtering and correlation

For static predicates pushed into ScanDAL, we estimate surviving rows and distinct keys. Predicates on one column (comparisons, `BETWEEN`, `IN`, null tests, and boolean combinations) normalize into one union of half-open coordinate intervals, or interned string symbols for equality and `IN`, plus a null flag, so overlapping predicates intersect once before pricing. Equality and `IN` with *k* in-range keys over *d* distinct values select `ceil(non_null · k / d)` rows; ranges interpolate uniformly over `hi - lo + 1`.

Across columns we have only per-column facts. Multiplying selectivities assumes independence and underestimates correlated filters; taking the smallest marginal assumes complete correlation and overestimates independent ones. For ranges and general predicates we take the smallest marginal for `AND` and the largest for `OR`, propagating the narrowest conjunct's intervals so `(x = 1 AND y < 7) OR (x = 2 AND y < 7)` still counts disjoint arms separately. For a top-level conjunction of counted key lookups (`=` or `IN` on columns with distinct counts), we take the geometric mean of the independent product *I* and the tightest marginal *C*:

```text
rows = floor(sqrt(I · C))
```

This equalizes the worst-case multiplicative error against both extremes. Table 1 evaluates it on a 1,000,000-row `orders` row group where `day` spans 100 days, `status` has 5 dictionary entries, `customer` has 1,000 distinct values, and `amount` spans `[0, 999]`.

| Predicate on `orders` | *I* | *C* | Estimate |
| --- | ---: | ---: | ---: |
| `day = DATE '2026-03-14' AND status = 'refunded'` | 2,000 | 10,000 | 4,472 |
| `day = DATE '2026-03-14' AND customer = 42` | 10 | 1,000 | 100 |
| `day = DATE '2026-03-14' AND amount >= 995` | 50 | 5,000 | 5,000 |

*Table 1. Conjunction estimates on 1,000,000 rows. The range on `amount` is not a counted key set, so the third row keeps C.*

Surviving distinct counts narrow a filtered column through its interval set, while other filters and `LIMIT` cap the result at estimated output rows. Independently of population estimates, strict predicates rejecting nulls on every passing branch prove zero nulls, letting hosts simplify null-safe joins into equality joins.

## Host consistency and limitations

A filter pushed into ScanDAL and removed from the host's plan belongs to ScanDAL alone: pricing it on both sides double-discounts it, while absorbing it without updating statistics leaves the host seeing the full table. DataFusion prices only predicates with no host residual and marks counts inexact when a residual or [runtime filter](runtime-filters.md) is present. DuckDB costs filters it retains; ScanDAL prices those removed from DuckDB's tree and caches the result across join-order revisits. Absorbing `flag = 3` on a 100-row dimension table reports 10 rows and narrows its join key domain so a join against two 1,000-row fact files plans at 200 rows. Polars 2.2 has no row-estimate hook on its Python source and discards `row_estimate` in `file_reader.v1`.

Better base-table estimates do not always yield a better plan. As Leis et al. [1] show, optimizer cost models rely on uniformity and independence assumptions whose errors often cancel; sharpening one estimate can break that cancellation. On TPC-DS at scale factor 10 on Parquet in DuckDB, ScanDAL's estimates lead DuckDB to worse join orders for Q17, Q25, Q29, and Q72, raising Q72 wall time from 428 ms to 1,043 ms (2.4 times as long); see [Benchmarks](../reference/benchmarks.md).

Keeping planning I/O-free leaves two further limits: skewed columns are priced uniformly as `1 / d` without histograms, and lazy listings with large middle files understate volume until execution opens them. Neither affects correctness: estimates guide the host's planner and never authorize pruning, which belongs to the [evidence lattice](evidence.md).

---

[1] V. Leis, A. Gubichev, A. Mirchev, P. Boncz, A. Kemper, T. Neumann. [How Good Are Query Optimizers, Really?](https://doi.org/10.14778/2850583.2850594). PVLDB 9(3), 2015.

Source: [`cardinality`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/cardinality/mod.rs), [`estimate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/estimate.rs), [`count.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/count.rs), [`stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/stats.rs), [`statistics.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/statistics.rs).
