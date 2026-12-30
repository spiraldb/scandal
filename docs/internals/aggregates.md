# Aggregates and UNNEST

An engine that aggregates rows outside the scan discards file metadata before the reduction begins, and decodes every surviving row into host batches first. Running the reduction inside ScanDAL keeps file statistics and the [evidence lattice](evidence.md) in view until partial states are formed: files settled by a filter answer from metadata alone, and the rest decode straight into the same state. Pushing `UNNEST` works the same boundary, filtering list elements before sibling columns or other element fields are decoded.

## Answering from metadata

Consider `SELECT COUNT(*), MAX(amount) FROM orders WHERE day >= DATE '2026-03-01' AND day < DATE '2026-04-01'`. Because `orders` is written day by day, the [evidence lattice](evidence.md) marks the interior files of March as wholly `in`, files outside March as `out`, and boundary files as `maybe`. The `out` files are skipped. Every `in` file folds its resident statistics into a partial state without reading a data page, while the `maybe` files decode their surviving rows into the same state.

This mixing works because ScanDAL never finalizes an aggregate. The host supplies the aggregate function and its mergeable partial state, and merges whatever partials the scan emits. In an unordered scalar scan, each worker accumulates decoded batches privately and flushes one state row on drain, while metadata-answered files emit their partial states straight to the output stream. If no row survives, the scan emits the zero-row identity state that a scalar aggregate requires.

Queries whose results depend on row order, such as floating-point sums or checked arithmetic, cannot fold files arbitrarily. When the host requests an ordered scalar scan, workers pass one shared accumulator in physical order rather than accumulating privately. A metadata-answered file still skips its data pages, merging its partial state into that accumulator when its turn arrives.

Whole-file folding requires that every physical row belongs to the result. A `LIMIT`, row subset, or partial deletes break that premise: once rows are deleted, stored `MIN`, `MAX` and `SUM` still include the removed rows. `COUNT(*)` is the one exception. A single delete layer with a known count answers `COUNT(*)` with zero reads, whereas two stacked delete layers can mask the same row twice and force the scan to read both delete vectors.

## When pruning facts cannot answer

A fact that safely rules out rows under a filter is often too weak to answer an aggregate. Pruning fails safe: a loose statistic turns `out` into `maybe` and falls back to reading pages. A folded aggregate has no fallback, so every statistic must prove the exact state that decoding would produce (Table 1).

| Fact | Sufficient for pruning | Required for an aggregate answer |
| --- | --- | --- |
| Truncated min and max | excludes ranges outside bounds | exact value attained by a row, or equal bounds |
| Floating-point min and max | compares under host float order | non-zero extremum; known NaN count where NaNs affect the result |
| Stored sum | unused | proof no prefix overflows for checked integers; never floats |
| Dictionary entries | proves `out` when no entry matches | every entry referenced and no null codes |

*Table 1. Facts that suffice for pruning versus producing an aggregate partial.*

Checked integer overflow is the sharpest trap. Suppose a file records `sum = 10` for an `i64` column with bounds `[i64::MIN, i64::MAX]`. The final total fits in 64 bits, yet summing rows in physical order could overflow before a later negative value cancels the total back to 10. We therefore fold a stored sum for a checked integer aggregate only when the total row count and bounds prove that no prefix can overflow across the scan. Floating-point sums always read rows, because rounding depends on accumulation order.

Bounds and dictionaries show the same asymmetry. Parquet string columns often store truncated bounds, which are sound for pruning because a wider bound never hides a matching row, yet an aggregate cannot report a truncated string unless a row attains it or both bounds coincide. Floating-point extrema also reject zero bounds, since statistics may not distinguish `-0.0` from `+0.0`. Likewise, an unused dictionary entry never causes a false rejection during pruning, whereas `DISTINCT` skips the codes only when every entry is proven referenced and no code is null.

## Optional local grouping

Grouped aggregates, including `DISTINCT` with no measures, emit partial batches whose keys may repeat across batches and workers. Because the host performs the final merge either way, local grouping inside the scan is optional. On a low-cardinality key such as `status` in `orders`, collapsing 20,000 rows into a few partial groups removes almost all of the host's hash-table merges. On a nearly unique key such as an order identifier, local hashing does the same work twice.

Before committing to local reduction on a batch, we compare the remaining work. For *n* rows collapsing into *g* groups across *k* keys and *s* measures, local grouping avoids *n − g* host merges at the cost of gathering *g* representatives and their states:

```text
(n − g) · merge(k + s)  >  g · gather(k + s)
```

When a batch fails this test, we skip local reduction and emit singleton partials.

On a high-cardinality table, even testing each batch wastes CPU. Workers share atomic counters that sum input rows and output groups across completed batches. Once at least 16,384 rows have been observed and the cumulative ratio of groups to rows exceeds 75%, local grouping switches off permanently and workers stream singleton partials straight to the host. Measuring full batches avoids birthday-paradox bailouts on medium-cardinality inputs: 4,000 groups in 64,000 rows look nearly unique in a short prefix yet still reduce sharply over the batch.

## UNNEST in two row spaces

As [Decoding](decoding.md) describes, a list column spans two row spaces: parent rows hold offsets into a separate element column with its own pages and statistics. Suppose each row of `orders` carries a list of `items` with fields `sku` and `price`, and a query unnests `items` with `WHERE items.price > 500` while selecting `customer` and `items.sku`. Unnesting before filtering would decode `customer`, `sku` and `price` for every order only to discard most items.

Pushing `UNNEST` into ScanDAL splits predicates between the two spaces. Parent-only filters run first, before list offsets are read. Pure element filters push into the element space when they cannot fail, carry no live runtime filter, and reject `NULL` under policies that preserve empty or null lists, since accepting `NULL` early would blur an empty list with one the filter emptied. Inside the element space, late materialization repeats: element statistics prune pages first, `price` decodes page by page, and `sku` decodes only for surviving positions.

Sibling parent columns wait for the element filter. Because the list expansion acts as a filter on parent rows, any order with zero surviving items is eliminated before `customer` is decoded; if no order in a page of `customer` retains a match, that page stays unread. When surviving elements meet their parents for cross-space filters and projection, we wrap surviving parent columns in run-end arrays sharing one boundary vector instead of copying values per element.

A `LIMIT` on an unnested scan counts expanded rows rather than parent rows. On monotone offsets without a post-filter, element evaluation stops once the limit is met, even mid-list, leaving later element pages unread.

## Limitations

A scan produces one kind of output: projection, aggregation or `UNNEST`. An aggregate above an `UNNEST` cannot fuse inside ScanDAL, so the scan runs `UNNEST` and its element filters while the host aggregates the expanded batches. Aggregation requires a mergeable partial state, leaving functions such as `MEDIAN`, ordered-set aggregates and `HAVING` in the host. Finally, `UNNEST` expands a single list path per scan.

Source: [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs), [`zone.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg/zone.rs), [`adaptive.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/adaptive.rs), [`unnest.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/unnest.rs).
