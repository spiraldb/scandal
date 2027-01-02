# The evidence lattice

Evaluating metadata in fixed passes forces scans to wait for indexes that may not help, adding round trips on object storage. In ScanDAL, metadata counts whenever it arrives, in any order, or never. We split `WHERE` into [conditions](../reference/glossary.md#condition "One of the parts of a filter that are joined by AND.") joined by `AND`. Statistics, dictionaries, Bloom filters, and sort order are query-independent [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") about stored values, and a [zone](../reference/glossary.md#zone "A run of rows that one statistic summarizes, such as a Parquet page or row group, or a Vortex zone spanning several pages.") is the run of rows one statistic summarizes.

Judging a condition against a fact yields [evidence](../reference/glossary.md#evidence "What we know about a row and a condition: it passes (in), it fails (out), or it has to be tested (maybe)."): `in` passes, `out` fails, and `maybe` still requires testing. Moerkotte [1] classified small materialized aggregates into qualifying, disqualifying, and ambivalent to skip predicates and fold aggregates.

## One-way verdicts

For one condition version, verdicts form an information order with `maybe` below the incomparable settled states `in` and `out`. Rows start at `maybe` and move only to `in` or `out`. A tightening cutoff starts a new version.

Multiple sources for one condition union their `in` sets and union their `out` sets. Sound facts never put a row in both, so a conflict breaks the format's soundness contract, and an empty intersected domain yields no proof at `WHERE`. Across `AND`-ed conditions, a row is `out` if any condition proves `out`, `in` only if every condition proves `in`, and `maybe` otherwise.

One-way verdicts make optional facts safe to delay or omit. A late index or Bloom filter still prunes unstarted work, and an unfetched fact costs time at most, never correctness. We fetch optional facts only when our [cost model](cost.md) expects a saving.

Sources that only prove `out` need no special rule. For equality or `IN` on non-null literals, a Parquet Bloom filter marks a row group `out` when every literal misses, while a hit leaves the verdict unchanged.

## Row sets and intersecting facts

Verdicts are stored per condition as disjoint `in` and `out` row sets, so a partition constant, a Bloom filter, and a misaligned page index narrow the same rows without lining up.

Facts resident together at open intersect into one domain per column holding bounds, any dictionary, and whether ordinary values, `NULL`, or `NaN` remain possible. Row-group statistics with zero nulls and wide bounds then combine with a resident page index carrying tight bounds and no null counts to prove rows `in` that neither settles alone.

Late single-column zone tables fetched after open are judged alone rather than re-intersected with earlier statistics for that column, while multi-column conditions pull earlier tables for their other columns. A late tight page index still unions its verdicts into the stretch and can still prove excluded pages `out`, though what is proved without testing can depend on arrival timing.

Sort order is a layout fact and yields no evidence alone: knowing rows are sorted by `day` leaves every row `maybe`.

## Proving rows `in`

Proving a condition `in` skips reading and decoding its column. When every condition is `in` across a file and every physical row survives, stored statistics can answer [aggregates](aggregates.md) such as `COUNT`, `MIN`, `MAX`, `SUM`, and `AVG` without decoding a page.

Table 1 assumes aligned pages across a 50-page row group of `orders` sorted by non-null `day`, evaluated for `WHERE day = DATE '2026-03-14' AND status = 'refunded'`.

| Pages | `day` | `status` | Combined | Remaining work |
| --- | --- | --- | --- | --- |
| 0–14, 34–49 | `out` | `maybe` | `out` | none |
| 16–27 | `in` | `out` | `out` | none |
| 28–32 | `in` | `maybe` | `maybe` | `status` only |
| 15, 33 | `maybe` | `maybe` | `maybe` | `day` and `status` |

*Table 1. Page-index verdicts for one 50-page row group of `orders`.*

Together the indexes mark 43 pages `out` and skip reading `day` on pages 28–32. Only boundary pages 15 and 33 test both conditions.

## Why `in` asks for more proof

Because `WHERE` drops false and null, `out` only rules out true while `in` must rule out both. For `amount >= 100` without a null count, a max of 80 proves `out`, while a min of 120 stays `maybe` until a zero null count or non-nullable type excludes nulls. Inside compound expressions we keep true, false, and null distinct because `NOT (x = 5)` on null stays null.

Floating-point bounds without a zero `NaN` count leave `NaN` possible, so proof depends on operator and float order. Under IEEE 754, non-null values all above 5 prove `x != 5` `in` because `NaN != 5` is true, while `x > 5` stays `maybe`.

We invert a widening decimal cast when it preserves every integer and fractional digit. With two stored fractional digits, `x < -1.221` becomes `x <= -1.23`. Equality at that threshold is false on every value and remains null on null input. We leave casts that can overflow in place so pruning cannot hide a conversion error.

A decimal-to-float cast is monotone even when adjacent decimals round to the same float. We cast the zone endpoints to bound the possible results, compare those bounds in the host's float order and evaluate the original comparison on undecided rows.

Outward-rounded string bounds stay sound for ranges and `out` on equality, rarely prove `in` on equality, and cannot answer `MAX`.

## Filters that tighten

A [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") from a join or Top-N may only tighten during a scan ([Runtime filters](runtime-filters.md)). Because a row rejected by one version fails every stricter version, `out` is final. An `in` verdict holds only for its version: under `amount >= 440`, 600 is `in`, and at 950 it is `out`.

![Five pages judged against a cutoff of 440 and then of 950](../assets/tightening-cutoff-light.svg#only-light)
![Five pages judged against a cutoff of 440 and then of 950](../assets/tightening-cutoff-dark.svg#only-dark)

*Figure 1. When a cutoff tightens, prior `out` verdicts stay final, undecided pages remain `maybe`, and prior `in` verdicts expire for re-evaluation.*

We tag each `in` verdict with its version, whether from facts or row tests. Fixed conditions have one version, so their `in` holds for good. When a cutoff tightens, only rows marked `in` under an older version reopen and are rejudged against resident statistics, moving whole pages to `out` or back to `in`. Remaining `maybe` rows may be retested before output decode or left to the host's recheck.

## Limits

Facts summarize one column at a time. Disjoint bounds can decide `a < b` across misaligned zones, while row-wise correlations such as `ship_date >= order_date` and arithmetic such as `a + b > 100` stay `maybe`.

---

[1] G. Moerkotte. Small Materialized Aggregates: A Light Weight Index Structure for Data Warehousing. Proc. 24th VLDB, pp. 476–487, 1998.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`domain.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/domain.rs), [`truth.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/truth.rs), [`zones.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs).
