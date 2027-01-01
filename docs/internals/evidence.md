# The evidence lattice

Most query engines prune in fixed passes: partition values, then row-group statistics, then page indexes, then Bloom filters. Each pass waits for its metadata whether or not it will help. On object storage, an unhelpful index adds a round trip to the critical path.

In ScanDAL, we drop those passes so metadata counts whenever it arrives, in any order, or never. We split a `WHERE` filter into [conditions](../reference/glossary.md#condition "One of the parts of a filter that are joined by AND.") joined by `AND`. Statistics, dictionaries, Bloom filters and sort order are [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") about stored data, independent of any query.

Judging a condition against a fact gives [evidence](../reference/glossary.md#evidence "What we know about a row and a condition: it passes (in), it fails (out), or it has to be tested (maybe)."): a verdict of `in`, `out` or `maybe` on rows for that condition. An `in` row passes, an `out` row fails, and a `maybe` row must still be tested.

We combine those verdicts into one monotone lattice across asynchronous sources. Moerkotte [1] classified small materialized aggregates into qualifying, disqualifying and ambivalent to skip predicates and fold aggregates.

## One-way verdicts

Every row starts at `maybe` for each condition and moves only one way, to `in` or `out`. Whatever stays `maybe` is tested against its stored values.

One-way verdicts make optional facts safe to delay or omit. A late page index or Bloom filter still prunes work that has not started, and a fact we never fetch costs time at most, never the result. We fetch an optional fact only when our [cost model](cost.md) expects it to pay.

Sources that can only say `out` fit without a special rule. For equality or `IN` with non-null literals, a Parquet Bloom filter marks a row group `out` when every literal misses. A hit may be a false positive and leaves the verdict unchanged.

## Row sets and intersecting facts

Verdicts are stored per condition as two disjoint sets of rows: those proved `in` and those proved `out`. A row is `out` as soon as any condition rejects it, and `in` once every condition accepts it. Because verdicts are row sets, a partition constant, a row-group Bloom filter and a misaligned page index all narrow the same rows without lining up.

When several facts describe the same rows at once, we intersect them into one domain per column before judging a condition. A domain holds lower and upper bounds, any dictionary, and whether ordinary values, `NULL` or `NaN` remain possible. Intersecting first lets incomplete summaries decide rows neither could settle alone. Row-group statistics with zero nulls and wide bounds combine with a page index carrying tight bounds and no null counts, in either order.

Sort order is a layout fact and produces no evidence on its own. Knowing that rows are sorted by `day` says nothing about which days a file holds, so every row stays `maybe`.

## Proving rows `in`

Proving a condition `in` skips reading and decoding that filter column. When every condition is `in` across a file and every physical row belongs to the result, exact metadata can answer [aggregates](aggregates.md) such as `COUNT`, `MIN`, `MAX` and exact integer `SUM` without decoding a page.

Table 1 shows page-index verdicts for `WHERE day = DATE '2026-03-14' AND status = 'refunded'` on a 50-page row group of `orders` sorted by non-null `day`. Every row in pages 16–32 has that date, pages 15 and 33 mix dates, and the `status` index rules out `'refunded'` on pages 16–27.

| Pages | `day` | `status` | Combined | Remaining work |
| --- | --- | --- | --- | --- |
| 0–14, 34–49 | `out` | `maybe` | `out` | none |
| 16–27 | `in` | `out` | `out` | none |
| 28–32 | `in` | `maybe` | `maybe` | `status` only |
| 15, 33 | `maybe` | `maybe` | `maybe` | `day` and `status` |

*Table 1. Page-index verdicts for one 50-page row group of `orders`.*

On pages 28–32, `in` on `day` saves reading `day`, so we test only `status`. Together the indexes mark 43 pages `out`; only boundary pages 15 and 33 test both conditions.

## Why `in` asks for more proof

A `WHERE` clause drops both false and null, so `out` only rules out true whereas `in` must rule out both false and null. For `amount >= 100` without a null count, a maximum of 80 proves `out` because nulls would still be dropped. A minimum of 120 stays `maybe` until a zero null count or a non-nullable type excludes nulls. Inside compound expressions we keep true, false and null distinct, because `NOT (x = 5)` on a null stays null.

Floating-point bounds without a zero `NaN` count leave `NaN` possible, which blocks `in` or `out` depending on the host's float order.

Outward-rounded string bounds stay sound for range tests and for `out` on equality. They rarely prove `in` on equality, which needs the lower and upper bound to meet, and a rounded bound cannot answer `MAX`.

## Filters that tighten

A [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") from a join or Top-N changes while the scan runs, and each update may only tighten it ([Runtime filters](runtime-filters.md)). A row rejected by one version fails every stricter version, so `out` is final. An `in` verdict holds only for the version that produced it: under `amount >= 440`, a row of 600 is `in`, and once the cutoff reaches 950 it is `out`.

![Five pages judged against a cutoff of 440 and then of 950](../assets/tightening-cutoff-light.svg#only-light)
![Five pages judged against a cutoff of 440 and then of 950](../assets/tightening-cutoff-dark.svg#only-dark)

*Figure 1. Page verdicts from statistics before and after a cutoff tightens.*

We number versions and tag each `in` with its version, whether from statistics or row tests. A fixed condition has one version, so its `in` holds for good.

When the cutoff tightens, only rows marked `in` under an older version reopen. We judge them against statistics already on hand, which can move whole pages to `out` or back to `in`. Remaining `maybe` rows may be retested before we decode output columns, or left untested because the host checks every surviving row itself.

## Limits

Facts summarize one column at a time. Disjoint bounds can still decide a two-column comparison such as `a < b`, even across misaligned pages. Row-wise correlations are invisible: if `ship_date >= order_date` everywhere while both span one month, `ship_date < order_date` stays `maybe`. Arithmetic such as `a + b > 100` is unbounded.

Optional page-index or zone statistics fetched after a file opens are judged on arrival rather than re-intersected with earlier statistics for that column.

---

[1] G. Moerkotte. Small Materialized Aggregates: A Light Weight Index Structure for Data Warehousing. Proc. 24th VLDB, pp. 476–487, 1998.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`domain.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/domain.rs), [`truth.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/truth.rs), [`zones.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs).
