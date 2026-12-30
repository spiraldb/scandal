# The evidence lattice

Most scan engines wire pruning as a fixed pipeline: partition pruning, footer statistics, Bloom filters, page indexes, dictionaries, then row evaluation. Each pass owns its own control flow and usually drops whole groups or pages. Adding a bitmap index, deletion vector, or mid-scan join bound means adding another branch.

ScanDAL replaces the pipeline with one three-state lattice. For a condition and a row, the state is `maybe`, `in`, or `out`. Every row begins at `maybe`, and each piece of evidence moves rows downward without reversing earlier verdicts. A `WHERE` filter splits into conjuncts: a row is `out` as soon as one conjunct says `out`, and `in` once every conjunct says `in`.

Verdicts travel as row ranges and sets, so one verdict can cover a file, a page, or a row. Evaluating the filter on decoded values is the last source: the costliest, and the only one that leaves no `maybe`.

Because verdicts never reverse and exact evaluation closes every remaining `maybe`, optional sources can arrive in any order, late, or never. A new source needs no new control flow. An output page can be decoded once it holds no `maybe`, decoding only `in` rows (its bytes may still ride speculatively in a filter's wait; see [I/O scheduling](io.md)).

<!-- FIGURE evidence-lattice: A three-node Hasse diagram with `maybe` at the top and two leaf nodes below, `in` on the left and `out` on the right, with downward arrows only (no upward edges). Arrows reaching both `in` and `out` are labeled: exact evaluation (leaves no maybe), zone statistics and partition constants, dictionaries, exact sidecar indexes, deletion masks. Arrows reaching `out` only are labeled: Bloom filters, lossy sidecar indexes, runtime hints (join and Top-N bounds). Caption: The evidence lattice for one condition and row. Sources move rows strictly downward from maybe to in or out. -->

## Both ends of the lattice

Dropping rows (`out`) avoids reading output columns, so most pruning focuses there. Settling rows as `in` is the neglected half.

When a conjunct settles a page as `in`, that filter column goes unread there. When every conjunct settles an entire file as `in`, whole-file `COUNT`, `MIN`, `MAX`, exact integer `SUM`, and constant-key `GROUP BY` can be answered from statistics alone (see [aggregates](aggregates.md)).

A range filter uses both ends at once. On a time-ordered file, `day BETWEEN DATE '2026-03-14' AND DATE '2026-03-16'` marks outside pages `out`, marks interior non-null pages `in` so `day` goes unread, and tests only the two edge pages.

Take one 1,000,000-row Parquet row group of `orders`: 50 pages of 20,000 rows sorted by non-null `day` across `2026-03-13..2026-03-15`, with footer bounds `03-13..03-15` and `'cancelled'..'shipped'`.

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

Suppose the `day` page index places `2026-03-14` in pages 15–33, while the `status` page index puts pages 16–27 in `['cancelled', 'pending']` and pages 28–32 in a range containing `'refunded'`:

| Pages | `day` range | Footer | Page indexes | What remains to test |
| --- | --- | --- | --- | --- |
| 0–14 | `03-13` | `maybe` | `day`: `out` -> `out` | skipped |
| 15 | `03-13..03-14` | `maybe` | `day`: `maybe`, `status`: `maybe` | `status`, then `day` |
| 16–27 | `03-14` | `maybe` | `day`: `in`, `status`: `out` -> `out` | skipped |
| 28–32 | `03-14` | `maybe` | `day`: `in`, `status`: `maybe` | `status` codes only |
| 33 | `03-14..03-15` | `maybe` | `day`: `maybe`, `status`: `maybe` | `status`, then `day` |
| 34–49 | `03-15` | `maybe` | `day`: `out` -> `out` | skipped |

43 of 50 pages are `out` before any data page is read. Across the 17 interior pages of `2026-03-14` (340,000 rows), `day` settled as `in` and goes unread; pages 28–32 test only `status` codes against the dictionary bitmask, and `customer` and `amount` decode only for surviving rows on pages 15 and 28–33.

## How facts become evidence

Statistics, dictionaries, Bloom filters, and partition values are facts about the data, supplied in types such as [`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs). Judging a condition against them yields evidence.

When multiple facts about a column are available together, ScanDAL intersects their bounds and allowed kinds (values, `NULL`, `NaN`) before judging. Two facts that each leave `maybe` can settle a page together on `WHERE amount >= 100`:

- Group statistics give `min = 5`, `max = 500`, `null_count = 0`: `[5, 500]` straddles `100` (`maybe`).
- Page 3 (rows `40,000..60,000`) gives `min = 120`, `max = 240`, with `null_count` omitted: an unknown `NULL` could fail `WHERE` (`maybe`).
- Together they yield `[120, 240]` with no nulls, settling page 3 as `in`.

Dictionaries meet covering bounds the same way. On `status LIKE '%ed'`, a dictionary `['archived', 'hold', 'open', 'pending', 'refunded']` has hits and misses (`maybe`), and page bounds `['hold', 'pending']` with no nulls cannot decide a suffix wildcard (`maybe`). When sorting the dictionary once costs less than testing codes, ScanDAL slices it to `['hold', 'open', 'pending']` and settles the page as `out`.

This combined picture of a column is only a working step; once the condition is judged, only the row verdicts enter the lattice.

## Why `in` demands more than `out`

At `WHERE`, SQL drops both `FALSE` and `NULL`, so proving `out` rules out `TRUE`, whereas proving `in` must rule out both. On `amount >= 100` with an unknown null count, `max = 80` yields only `FALSE` or `NULL` and settles as `out`, while `min = 120` can still yield `NULL` and stays `maybe` until `null_count = 0` or a non-nullable type clears it.

Inside an expression, `FALSE` and `NULL` stay distinct because `NOT (x = 5)` on a null stays `NULL`. ScanDAL keeps three-valued outcomes until `WHERE`, and on single-column conditions evaluates null and non-null slices separately so `amount IS NULL OR amount >= 100` still settles as `in` at `min = 100`.

Floats stay open to `NaN` until `nan_count = 0`, and the host's float order decides which side an unknown `NaN` blocks. On `x > 10.0`, IEEE 754 makes `NaN` fail ordered comparisons, so `min = 20.0` cannot prove `in` while `max = 5.0` proves `out`. Under DuckDB and Polars' canonical order, `NaN` sorts above every number, flipping the rule: `max = 5.0` no longer proves `out` on `x > 10.0`, and `x <= 10.0` loses `in`. Under DataFusion's zero-equal or total order, unknown `NaN` blocks both sides.

Formats may also round bounds outward, such as a truncated Parquet string maximum. Loose bounds stay sound for ranges and leave more edge pages `maybe`, yet for equality (`status = 'refunded'`) a rounded-up upper bound forces `min < max` and blocks `in`; aggregates require exact bounds.

## Sort order is not evidence

A declared [`SortKey`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) (column, direction, null placement, float order) describes row arrangement. Knowing `orders` is sorted by `day` says nothing about which dates appear, so sort order settles no rows on its own. It is a layout fact, never evidence.

Sort order makes finding evidence and consuming rows cheaper. On `IN` and `NOT IN`, ScanDAL gallops across sorted zones to skip runs below the next literal while shrinking the remaining key slice, and intersects decoded sorted pages by merge or gallop walks instead of hashing each row. On Top-N, zone bounds on a sorted key let the scheduler visit promising files and strips first so winners tighten the cutoff early, and host adapters read sort order to drop redundant sorts.

## Sources that can only say `out`

A [`Membership`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) index, such as a Parquet Bloom filter, handles single-column equality, `IN`, or same-column `OR` of non-null literals on an infallible conjunct. A miss sets the range to `out`; a hit stays `maybe` because false positives occur.

Runtime hints from a hash join or Top-N arrive as [`Advice`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs) (see [runtime filters](runtime-filters.md)). A hint can only say `out`. First, the host checks emitted rows again, so ScanDAL waits for nothing on its account and gains nothing from `in`. Second, the bound tightens mid-scan as Top-N lowers its cutoff or a join publishes its keys. Marking rows `in` against a loose early bound would break monotonicity; keeping survivors `maybe` lets later updates reject more rows, even on resident key pages before output decodes, while `out` stays final. Hints must be infallible and place dynamic parts only under `AND` and `OR`.

Two other sources share the lattice. A sidecar [`Index`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs) marks non-candidates `out`, while candidates become `in` if exact and `maybe` if lossy. Row deletions enter as `deleted = false`, so zero-delete statistics settle them as `in` without reading the delete vector.

## Subtle cases

Child statistics say nothing about an enclosing nullable struct. On `customer.tier >= 10`, a `NULL` `customer` yields `NULL` even when `tier` has `min = 15` and `null_count = 0`, so proving `in` from child statistics alone would admit null structs. ScanDAL adds every nullable ancestor struct as a premise: unless the parent rules out nulls, `NULL` joins the child's possible kinds and blocks `in`, and an all-null parent removes non-null values too. Aggregates fold nested leaf statistics only when the format certifies they include parent nulls.

A conjunct that can fail, such as division or a narrowing cast, turns reordering and eager pruning into spurious errors. In `WHERE b != 0 AND 12 / b > 1`, running `12 / b > 1` first or over unreferenced dictionary entries can divide by zero on a guarded row, and skipping a file with a Top-N cutoff can hide a real error. Fallible conjuncts therefore wait for all earlier conjuncts (including deletes) and produce no zone, Bloom, dictionary, or index proofs. When any conjunct can fail, ScanDAL also disables Top-N cutoff publishing and conditional aggregate hoisting, and on a `LIMIT` scan binary-searches a failing batch to see if enough rows passed before the first error.

A sidecar bitmap index records row positions for one file state. Applying it after a rewrite, compaction, or schema change would drop live rows or certify wrong ones. Every sidecar index pins an object and a non-empty snapshot revision and matches one immutable, infallible conjunct, while schema evolution drops attached indexes. On a match, the scheduler checks the pinned revision against the file in scope and fails the scan on mismatch.

## Price and limits

Optional facts cost I/O or CPU: fetching a page index, Bloom filter, sidecar index, or dictionary ahead of codes. The lattice says what each fact can prove; [the cost model](cost.md) decides whether buying it saves time, crediting `out` with skipped downstream work and `in` with skipping that conjunct's column.

Verdicts come per conjunct from per-column summaries. Disjoint intervals prove two-column comparisons like `a < b`, and ScanDAL fuses same-column ranges and factors common infallible predicates out of `OR`-of-`AND` trees. Row-wise correlations are not tracked: if `ship_date >= order_date` holds on every row while both span the same month on a page, `ship_date < order_date` stays `maybe`. Arithmetic like `a + b > 100` cannot be bounded, multi-column predicates ignore dictionaries, and cold zone tables fetched after open are judged on arrival rather than re-intersected with earlier tables (except a dictionary meeting its covering zone table). Every limit fails safe, leaving more rows `maybe`.
