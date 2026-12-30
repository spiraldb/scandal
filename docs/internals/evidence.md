# The evidence lattice

A scan can learn about a table from many sources: row-group statistics, page indexes, dictionaries, Bloom filters and bounds published by a running join. Each source arrives at a different time and covers a different granularity of rows. In ScanDAL, *evidence* means one thing: a verdict on rows for a filter conjunct, taken from three values (`maybe`, `in` or `out`). Every row starts at `maybe`, and any source can move it downward to `in` or `out`.

## One-way verdicts

Verdicts never reverse. Once a source settles a row as `in` or `out` for a conjunct, no later source can move it back to `maybe` or flip it to the other side. Because exact evaluation against decoded data closes every remaining `maybe`, a source can arrive in any order, arrive late while pages are already being read, or never be fetched at all without changing the result. The scheduler therefore needs no fixed pipeline of pruning passes; it fetches an optional proof only when [the cost model](cost.md) expects it to save time.

We split a `WHERE` clause into its top-level conjuncts and track, for each conjunct, two disjoint sets of row positions: those settled `in` and those settled `out`. A row is `out` as soon as any conjunct rules it `out`, and it is `in` once every conjunct accepts it. Storing verdicts as row sets lets summaries at different granularities compose directly. A file-level partition constant, a row-group Bloom filter and a page index with misaligned boundaries all narrow the same sets of rows without forcing their cuts to line up.

## Facts are not evidence

Statistics, dictionaries, Bloom filters, partition constants and sidecar indexes are facts about the stored data. They never enter the lattice themselves; judging a conjunct against them is what produces evidence. Before judging a conjunct, we intersect the facts at hand for each column into one domain describing its lower bound, its upper bound, which value kinds remain possible (ordinary values, `NULL` and floating-point `NaN`) and any dictionary.

Intersecting facts before judging lets incomplete summaries settle rows that neither could decide alone. A row-group header may report zero nulls without useful bounds while a page index gives tight bounds without null counts. Folding both into one domain settles pages that each summary left open, and the result is the same in either order.

Sort order is a layout fact about how rows are arranged, and never evidence. Knowing that `orders` is sorted by `day` proves nothing by itself about which dates a file holds, so it moves no row away from `maybe`. Its value is navigational: when a conjunct tests `IN` or `NOT IN` against a sorted column, we gallop across whole runs of sorted zones between matching keys instead of inspecting every zone in the gap.

## The neglected value of `in`

Pruning usually targets `out`, because an eliminated page spares the scan from reading its projected columns. Settling rows as `in` is the neglected half of the lattice. When a conjunct settles `in` over a page, that predicate is finished for those rows, so the scan never reads or decodes that filter column for the page. When every conjunct settles `in` across a whole file, all rows survive, and the scan can answer [aggregates](aggregates.md) such as `COUNT`, `MIN`, `MAX` and exact integer `SUM` from metadata with zero decoded pages.

Moerkotte [1] classified buckets of small materialized aggregates in the same three ways (qualifying, disqualifying and ambivalent) to skip predicates and fold aggregates on qualifying buckets. We extend that idea into one monotone lattice across asynchronous sources and arbitrary row sets.

Consider one 1,000,000-row Parquet row group of `orders`, split into 50 pages of 20,000 rows and sorted by a non-null `day` column spanning `2026-03-13` through `2026-03-15`, under `WHERE day = DATE '2026-03-14' AND status = 'refunded'`. Suppose the `day` page index confines `2026-03-14` to pages 15–33, while the `status` page index bounds pages 16–27 to `['cancelled', 'pending']`.

| Pages | `day` | `status` | Combined | Remaining work |
| --- | --- | --- | --- | --- |
| 0–14, 34–49 | `out` | `maybe` | `out` | none |
| 16–27 | `in` | `out` | `out` | none |
| 28–32 | `in` | `maybe` | `maybe` | `status` only |
| 15, 33 | `maybe` | `maybe` | `maybe` | `status`, then `day` |

*Table 1. Page-index verdicts for one 50-page row group of `orders`.*

Page indexes mark 43 of the 50 pages `out` before any data page moves. Just as important, `day` settles `in` across all 17 interior pages of `2026-03-14` (340,000 rows), so on pages 28–32 the scan evaluates `status` and never reads `day`. Only the two boundary pages 15 and 33 still need both filter columns. Across the seven pages that remain, `customer` and `amount` are decoded only for surviving rows.

## Why `in` demands more than `out`

Proving `in` is stricter than proving `out`, starting with SQL nulls. At a `WHERE` clause, SQL drops both false and null, so `out` only needs to rule out true whereas `in` must rule out both false and null. On `amount >= 100` with no null count, a page maximum of `80` proves `out`, since a null row would still be dropped. A page minimum of `120` stays `maybe` until a zero null count or a non-nullable type clears nulls. Inside a compound expression we keep true, false and null distinct, because `NOT (x = 5)` on a null remains null.

Floats add a second hurdle: `NaN` remains possible until metadata reports a zero `NaN` count, and the host's float order decides which side an unknown `NaN` blocks. Under IEEE 754 order, `NaN` fails every ordered comparison. On `x > 10.0`, a maximum of `5.0` still proves `out`, while a minimum of `20.0` stays `maybe` because a `NaN` row would fail. Under a canonical order that places `NaN` above every finite number, the asymmetry shifts: a maximum of `5.0` loses `out` on `x > 10.0` and loses `in` on `x <= 10.0`.

Outward-rounded bounds create a third asymmetry. Formats often truncate long string statistics and round the upper bound up so that every stored value stays at or below it. Range predicates remain sound against a rounded bound, and equality still proves `out` outside the widened interval. Proving `in` on equality requires the lower and upper bounds to meet at the target value, which a rounded-up maximum prevents. Aggregates are stricter still: because a rounded bound may never occur in the data, `MIN` and `MAX` decode pages unless the format certifies that the bound is attained.

## Sources that can only say `out`

Some sources can never settle a row as `in`, and they fit the same lattice without special rules. A Parquet Bloom filter tests whether a row group can contain the non-null literals of an equality or `IN` predicate. A miss rules out the row group as `out`, while a hit may be a false positive and leaves the rows at `maybe`. A sidecar index returns a covered set of rows and a subset of candidates: covered rows outside the candidates become `out`, while candidates become `in` only when the index is exact and stay `maybe` when it is lossy.

[Runtime filters](runtime-filters.md) pushed from a join or a Top-N operator are also one-sided, for a different reason. Their bounds arrive during the scan and only tighten over time, and the host rechecks surviving rows anyway. Marking a row `in` against an early bound would gain nothing and would break monotonicity once a tighter bound arrived to rule that same row `out`. Leaving surviving rows at `maybe` lets each update reject more rows while every `out` verdict stays final.

## Limitations

Facts are summarized one column at a time. Disjoint intervals settle two-column comparisons such as `a < b` even across misaligned pages, yet row-wise correlations are invisible: if `ship_date >= order_date` holds everywhere while both columns span one month, `ship_date < order_date` stays `maybe`. Arithmetic such as `a + b > 100` is unbounded. Optional zone tables fetched after a file opens are judged on arrival instead of being re-intersected with earlier zone tables. Every limit fails safe to `maybe`, leaving exact evaluation to decide the rest.

---

[1] G. Moerkotte. Small Materialized Aggregates: A Light Weight Index Structure for Data Warehousing. Proc. 24th VLDB, pp. 476–487, 1998.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`domain.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/domain.rs), [`truth.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/truth.rs), [`zones.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs).
