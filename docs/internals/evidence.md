# The evidence lattice

A scan can learn *facts* about stored values from many sources: row-group statistics, page indexes, dictionaries and Bloom filters. These sources can arrive at different times and cover different ranges of rows. In ScanDAL (a scanning library embedded in a query engine or other *host*), *evidence* means one thing: a verdict on rows for one *condition* (one part of a `WHERE` filter joined by `AND`), taken from three values (`maybe`, `in` or `out`). Every row starts at `maybe`, and a source can move it to `in` or `out`.

## One-way verdicts

For a condition fixed when the scan opens, verdicts never reverse. Once a source marks a row as `in` or `out` for a condition, no later source can move it back to `maybe` or flip it to the other side. (If a filter tightens while the scan runs, only its `out` verdicts are kept for good, as described [below](#filters-that-tighten).) Because exact row evaluation decides any remaining `maybe` needed for the `WHERE` clause, optional facts can arrive in any order, arrive late while pages are already being read, or never be fetched at all without changing the result. ScanDAL therefore needs no fixed pipeline of pruning passes. It requests an optional fact only when its [cost model](cost.md) expects it to save time.

We split a pushed-down `WHERE` clause into conditions and track, for each condition, two disjoint sets of row positions: those marked `in` and those marked `out`. A row is `out` as soon as any condition rules it `out`, and it is `in` once every condition accepts it. Storing verdicts as row sets lets summaries at different granularities compose directly. A file-level partition constant, a row-group Bloom filter and a page index with misaligned boundaries all narrow the same sets of rows without forcing their row boundaries to line up.

## Facts are not evidence

Statistics, dictionaries, Bloom filters, partition constants and external sidecar indexes are facts about the stored data. They never enter the lattice themselves; judging a condition against them is what produces evidence. For summaries judged together, we intersect the facts for each column into one domain describing its lower bound, its upper bound, which value kinds remain possible (ordinary values, `NULL` and floating-point `NaN`) and any dictionary.

Intersecting facts before judging lets incomplete summaries decide rows that neither could rule on alone. Row-group metadata may report zero nulls without useful bounds while a page index gives tight bounds without null counts. Folding both into one domain decides pages that each summary left open, and the result is the same in either order.

Sort order is a layout fact about how rows are arranged, and never evidence. Knowing that a table is sorted by `day` proves nothing by itself about which dates a file holds, so it moves no row away from `maybe`. Its value is navigational: for direct `IN` or `NOT IN` conditions on sorted integer, string or binary columns, we can gallop across whole runs of sorted blocks of statistics (zones) between matching keys instead of inspecting every zone in the gap.

## The neglected value of `in`

Pruning usually targets `out`, because an eliminated page can spare the scan from reading its output columns. Proving rows `in` is the neglected half of the lattice. When a condition is proved `in` over a page, the scan needs no further read or decode of that column for that condition. When every condition is proved `in` across a whole file and every physical row belongs to the result, the scan can use exact metadata to answer [aggregates](aggregates.md) such as `COUNT`, `MIN`, `MAX` and exact integer `SUM` with zero decoded pages.

Moerkotte [1] classified buckets of small materialized aggregates in the same three ways (qualifying, disqualifying and ambivalent) to skip predicates and fold aggregates on qualifying buckets. We extend that idea into one monotone lattice across asynchronous sources and arbitrary row sets.

Consider one 1,000,000-row Parquet row group of an `orders` table (with columns `day`, `status`, `customer` and `amount`), split into 50 aligned *pages* (Parquet's term for the smallest independently decoded piece of a column; other formats use their own) of 20,000 rows per column and sorted by a non-null `day` column spanning `2026-03-13` through `2026-03-15`, under `WHERE day = DATE '2026-03-14' AND status = 'refunded'`. Suppose the `day` page index confines `2026-03-14` to pages 15–33, with both bounds equal to that date only on pages 16–32. The `status` page index gives bounds of `['cancelled', 'pending']` on pages 16–27 and leaves the other pages undecided.

| Pages | `day` | `status` | Combined | Remaining work |
| --- | --- | --- | --- | --- |
| 0–14, 34–49 | `out` | `maybe` | `out` | none |
| 16–27 | `in` | `out` | `out` | none |
| 28–32 | `in` | `maybe` | `maybe` | `status` only |
| 15, 33 | `maybe` | `maybe` | `maybe` | `status` and `day` |

*Table 1. Page-index verdicts for one 50-page row group of `orders`.*

Together the page indexes mark 43 of the 50 pages `out`. Just as important, `day` is proved `in` across all 17 interior pages of `2026-03-14` (340,000 rows), so on pages 28–32 only `status` needs evaluation. Only on the two boundary pages 15 and 33 do both conditions remain undecided. Across the seven pages that remain, the scan asks the decoders for `customer` and `amount` only for surviving rows.

## Why `in` demands more than `out`

Proving `in` is stricter than proving `out`, starting with SQL nulls. At a `WHERE` clause, SQL drops both false and null, so `out` only needs to rule out true whereas `in` must rule out both false and null. On an integer condition `amount >= 100` with no null count, a page maximum of `80` proves `out`, since a null row would still be dropped. A page minimum of `120` stays `maybe` until a zero null count or a non-nullable type clears nulls. Inside a compound expression we keep true, false and null distinct, because `NOT (x = 5)` on a null remains null.

Floats add a second hurdle: bounds alone leave `NaN` possible, and the host's float order decides which side an unknown `NaN` blocks. Under IEEE 754 order, `NaN` fails every ordered comparison. For a non-null column `x` tested against `x > 10.0`, a maximum of `5.0` still proves `out`, while a minimum of `20.0` stays `maybe` because a `NaN` row would fail. Under a canonical order that places `NaN` above every finite number, the asymmetry shifts: a maximum of `5.0` loses `out` on `x > 10.0` and loses `in` on `x <= 10.0`.

Outward-rounded bounds create a third asymmetry. Formats often truncate long string statistics and round the upper bound up so that every stored value stays at or below it. Range conditions remain sound against a rounded bound, and equality still proves `out` outside the widened interval. Proving `in` on equality from bounds requires the lower and upper bounds to meet at the target value, which a rounded-up maximum prevents. Aggregates are stricter still: because a rounded bound may never occur in the data, `MIN` and `MAX` can use it only if the facts confirm that a row actually holds that value.

## Sources that can only say `out`

Some sources can never prove a row `in`, and they fit the same lattice without special rules. For equality or `IN` with only non-null literals, a Parquet Bloom filter tests whether a row group can contain any of them. A miss on every literal marks the row group `out`, while a hit may be a false positive and leaves the verdict unchanged. An external sidecar index that may return false positives gives a covered set of rows and a subset of candidates. Covered rows outside the candidates become `out`, while the verdict for candidates stays unchanged. An exact index also marks candidates as `in`.

## Filters that tighten

A [runtime filter](runtime-filters.md) from a join or a Top-N operator changes while the scan runs, so its verdicts depend on which version of the filter produced them. Each update may only tighten the condition. A row rejected by one version is therefore rejected by all later ones, and `out` is final. A row that passes has only passed the version it was tested against: with a cutoff of `amount >= 440`, a row of 600 is in, and once the cutoff reaches 950 it is out.

We number the versions and store with each `in` the version it holds for. This applies to statistics as well as to tests of single rows. A page whose smallest `amount` is 600 is `in` while the cutoff is 440, and none of its rows need a test. A condition that is fixed when the scan opens is the simple case of the same rule: it has one version, so its `in` holds for good.

When the cutoff rises, only the rows marked `in` under the old version are open again. We first judge them against the statistics we already have, which may move whole pages to `out` or back to `in`. The rows still at `maybe` may then be tested once more, before the output columns are decoded. The scan is free to skip that test, because the host checks every surviving row itself.

## Limitations

Facts are summarized one column at a time. Disjoint intervals can decide two-column comparisons such as `a < b` even across misaligned pages, yet row-wise correlations are invisible: if `ship_date >= order_date` holds everywhere while both columns span one month, `ship_date < order_date` stays `maybe`. Arithmetic such as `a + b > 100` is unbounded. Optional page-index or zone statistics fetched after a file opens are judged on arrival instead of being re-intersected with earlier statistics. Every limit fails safe to `maybe`, leaving exact evaluation to decide the remaining `WHERE` conditions as needed.

---

[1] G. Moerkotte. Small Materialized Aggregates: A Light Weight Index Structure for Data Warehousing. Proc. 24th VLDB, pp. 476–487, 1998.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`domain.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/domain.rs), [`truth.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/truth.rs), [`zones.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs).
