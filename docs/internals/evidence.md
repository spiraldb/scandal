# The evidence lattice

In ScanDAL, *evidence* means one thing: a verdict on rows for a filter conjunct (`maybe`, `in`, or `out`). Statistics, dictionaries, Bloom filters, partition constants, sidecar indexes, and sort order are facts; judging a conjunct against facts yields evidence. Every row starts at `maybe`, and sources move rows downward to `in` or `out` without reversing earlier verdicts. Because verdicts are monotone and exact evaluation closes every remaining `maybe`, sources can arrive in any order, late, or never without altering the answer or fixing a pass order.

Moerkotte [1] already classified buckets of small materialized aggregates as qualifying, disqualifying, or ambivalent, skipping predicates and answering aggregates on qualifying buckets. We extend that model into one monotone lattice across heterogeneous, asynchronous sources (including sources that only emit `out`), over arbitrary row sets under SQL nulls, host float orders, and fallible expressions.

## Verdicts across conjuncts

A `WHERE` predicate splits into conjuncts, each tracking disjoint row sets for `in` and `out`. A row is `out` once any conjunct rules it `out`, and `in` once every conjunct accepts it. Deletions enter as a leading conjunct (`deleted = false`), so a zero-delete manifest settles them `in` without reading the delete vector. Row sets let misaligned pages, multi-granularity summaries, and deletion masks compose directly.

Most pruning targets `out` to skip output columns. Settling rows as `in` is the neglected half: a page settled `in` never reads that conjunct's column, and a file settled `in` for every conjunct answers [aggregates](aggregates.md) (`COUNT`, `MIN`, `MAX`, exact integer `SUM`) from metadata with zero decoded pages.

Consider one 1,000,000-row Parquet row group of `orders` (50 pages of 20,000 rows, sorted by non-null `day` across `03-13..03-15`) under `WHERE day = DATE '2026-03-14' AND status = 'refunded'`. The `day` page index confines `03-14` to pages 15–33, and the `status` index bounds pages 16–27 to `['cancelled', 'pending']`.

| Pages | `day` | `status` | Combined | Remaining work |
| --- | --- | --- | --- | --- |
| 0–14, 34–49 | `out` | `maybe` | `out` | none |
| 16–27 | `in` | `out` | `out` | none |
| 28–32 | `in` | `maybe` | `maybe` | `status` codes only |
| 15, 33 | `maybe` | `maybe` | `maybe` | `status`, then `day` |

*Table 1. Page-index verdicts for one 50-page row group of `orders`.*

Page indexes mark 43 of 50 pages `out` before any data page moves. Across the 17 interior pages of `03-14` (340,000 rows), `day` settles `in` and goes unread; `customer` and `amount` decode only for surviving rows on pages 15 and 28–33.

## Why `in` demands more than `out`

Before judging a conjunct, we intersect available column facts into a domain of bounds, value kinds (values, `NULL`, `NaN`), and dictionaries. Two inconclusive summaries can settle a range together: in our `a < 2` test on a 12-row group at `5..17` queried over `6..16`, group metadata gives `null_count = 0` without bounds while three 4-row pages give `max = 1` on page 0 and `min = 2` on page 2 without null counts; meeting them in either order settles `6..9` as `in` and `13..16` as `out`. Only verdicts enter the lattice.

At `WHERE`, SQL drops `FALSE` and `NULL`, so `out` rules out `TRUE`, whereas `in` rules out both. On `amount >= 100` with no null count, `max = 80` proves `out`, while `min = 120` stays `maybe` until `null_count = 0` or a non-nullable type clears nulls. Inside an expression, `FALSE` and `NULL` stay distinct because `NOT (x = 5)` on null stays `NULL`; for single-column conjuncts we evaluate null and non-null slices separately so `amount IS NULL OR amount >= 100` proves `in` at `min = 100`.

Floats keep `NaN` open until `nan_count = 0`, and the host's float order decides which side it blocks. On `x > 10.0`, IEEE 754 makes `NaN` fail ordered comparisons, so `max = 5.0` proves `out` while `min = 20.0` stays `maybe`. Under canonical order (`NaN` above all numbers), `max = 5.0` loses `out` on `x > 10.0` and `x <= 10.0` loses `in`; zero-equal and total orders block both sides.

Outward-rounded bounds (such as a truncated Parquet string maximum) stay sound for ranges, while on equality a rounded-up maximum forces `min < max` and blocks `in`. Aggregates need format-certified exactness flags: in our Parquet test on `[17, 41]`, clearing `max_is_exact` still answers `MIN` with `0` decoded pages while `MAX` decodes pages.

## One-sided sources and sort order

Sources that only emit `out` compose in the same lattice. A Parquet Bloom filter handles single-column equality, `IN`, or same-column `OR` of non-null literals on an infallible conjunct: misses yield `out`, hits stay `maybe`. [Runtime filters](runtime-filters.md) from a join or Top-N arrive as tightening advisory bounds; because the host rechecks output, `in` buys nothing and would break monotonicity once a tighter bound arrives, whereas leaving survivors `maybe` lets later updates reject more rows while `out` stays final.

A sidecar bitmap index returns coverage and candidate sets: coverage rows outside candidates become `out`, candidates become `in` if exact and `maybe` if lossy. In our 32-file sidecar test, every file settled by an exact 1-byte bitmap skips its 16 KB filter column, whereas an uninformative lossy bitmap loses the bid on later files while all 32 filter columns run.

Sort order describes row arrangement and is a layout fact, never evidence. Knowing `orders` is sorted by `day` proves nothing about its dates, yet lets `IN` and `NOT IN` gallop across sorted zones between keys and lets Top-N visit promising files first.

## Subtle cases

Child statistics describe stored leaves without enclosing nullable structs: on `customer.tier >= 10`, a null `customer` yields `NULL` even with `min = 15` and `null_count = 0` on `tier`. Every nullable ancestor enters as a premise, adding `NULL` to block `in` unless the parent rules out nulls and removing non-null values if the parent is all null. Aggregates fold nested statistics only when certified to include parent nulls.

A fallible conjunct such as `12 / b > 1` after `b != 0` cannot run ahead of earlier conjuncts or over unreferenced dictionary entries, and skipping a losing file under Top-N could hide an error. Fallible conjuncts wait for preceding conjuncts and deletes, emit no metadata or index proofs, and disable Top-N cutoff publishing.

Because a sidecar index records physical positions for one file revision, each pins an object and non-empty snapshot revision to one immutable, infallible conjunct; schema evolution drops attached indexes, and a mismatch fails the scan.

## Limitations

Facts are summarized per column. Disjoint intervals settle two-column comparisons (`a < b`) across misaligned cuts, yet row-wise correlations are absent: if `ship_date >= order_date` everywhere while both span one month, `ship_date < order_date` stays `maybe`. Arithmetic (`a + b > 100`) is unbounded, multi-column predicates ignore dictionaries, and cold zone tables fetched after open are judged on arrival rather than re-intersected with earlier tables (except a dictionary meeting its covering zone table). Every limit fails safe, and [the cost model](cost.md) decides which optional facts to fetch.

---

[1] G. Moerkotte. Small Materialized Aggregates: A Light Weight Index Structure for Data Warehousing. Proc. 24th VLDB, pp. 476–487, 1998.

Source: [`condition.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs), [`domain.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/domain.rs), [`truth.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/truth.rs), [`zones.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs), [`index.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs).
