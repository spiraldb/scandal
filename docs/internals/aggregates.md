# Aggregates and UNNEST

A query engine that aggregates rows after a scan only sees them once they are decoded. Running the reduction inside ScanDAL keeps file statistics and the [evidence lattice](evidence.md) in view until partial aggregate states are formed. The lattice tracks whether each row passes (`in`), fails (`out`) or is undecided (`maybe`) per condition. Files wholly accepted by a filter can answer from metadata alone when their statistics determine the aggregate; the rest contribute decoded rows. Pushing `UNNEST` into ScanDAL uses the same idea, filtering list elements before sibling columns or other element fields decode.

There is a second reason to aggregate in the scan: the values are still compressed there. A sum can multiply the value of a run by its length, and grouping can use the codes of a dictionary without hashing a string per row ([Staying encoded](encoded.md)).

## Shared partial states

The host specifies the input expression, the aggregate and the fields it expects back. At scan open we give each distinct accumulator one slot. For example, DataFusion asks for a count and a sum for `AVG(x)`. If the query also asks for `SUM(x)` and `COUNT(x)` with the same input and arithmetic, four output fields refer to two slots. We keep separate slots when the cast, accumulator type, NaN policy or permission to regroup additions differs.

We also split a Vortex binary aggregate into its two components when the binding supplies them. This lets a stored count satisfy one component while the other consumes encoded values. We assemble the requested fields from the resulting arrays in the host's order, so the host can merge and finalize its own state. For example, DuckDB retains a wide integer sum until it computes the final average.

## Answering from metadata

Consider `SELECT COUNT(*), MAX(amount) FROM orders WHERE day >= DATE '2026-03-01' AND day < DATE '2026-04-01'` on Parquet files of `orders`. With exact file bounds on non-null `day` and files ordered by date (one straddling each boundary), the [evidence lattice](evidence.md) marks interior March files `in`, outside files `out`, and boundary files `maybe`. The `out` files are skipped. An `in` file with a known row count and exact maximum emits a partial state without reading a data *page* (the smallest piece of a column a format decodes alone). Remaining files contribute surviving rows.

This mixing works because ScanDAL never finalizes an aggregate. The *host* (the query engine or program ScanDAL runs inside) supplies the aggregate function and its mergeable partial state, and merges the partials emitted. In an unordered scalar scan (an ungrouped aggregate independent of row order), each *worker* (a host thread running the scan) that receives decoded rows accumulates them privately and emits one state row when it finishes, while metadata-answered files emit straight to the output stream. If no row survives, the scan emits the zero-row identity state.

We record on each aggregate request whether the host accepts rounding differences from regrouping floating-point additions. DuckDB and DataFusion grant this permission for ordinary unordered floating-point `SUM` and `AVG`. We can then combine partials across runs, groups and workers. The accumulator type and the rules for nulls and NaNs still apply. We trust the format to identify a stored sum as exact for its accumulator. We can use it as one partial when the host accepts regrouping and the statistic accounts for NaNs as the request requires.

Checked arithmetic can overflow in one order even when another succeeds. When the host requests an ordered scalar scan, workers pass one shared accumulator in physical order. A metadata-answered file still skips its pages, merging its partial state when its turn arrives.

Whole-file folding requires every physical row to belong to the result, so a `LIMIT` or explicit row subset disables it. After partial deletes, stored `MIN`, `MAX` and `SUM` still include removed rows. On a file with no row gaps of its own, one layer of deletes with a known delete count still answers `COUNT(*)` and `COUNT` of a non-null integer column with zero reads. Stacked layers of deletes can delete the same row twice, so their counts alone cannot determine the total.

## When pruning facts cannot answer

A *fact* about stored values (such as statistics or a dictionary) that safely rules out rows under a filter is often too weak to answer an aggregate. A loose statistic can turn `out` into `maybe`. A folded aggregate has no fallback, so the statistics must prove the exact result decoding would produce (Table 1).

| Fact | Sufficient for pruning | Required for an aggregate answer |
| --- | --- | --- |
| Truncated min and max | excludes ranges outside bounds | exact bound attained by a row, or equal bounds with no nulls |
| Floating-point min and max | compares under host float order | attained non-zero bound with a known zero NaN count |
| Stored sum | unused | checked integers require safe prefixes, floating-point sums require permission to regroup and compatible NaN handling |
| Dictionary entries | proves `out` when neither entries nor null codes match | for single-column integer `DISTINCT`, an exact distinct count equal to the dictionary size and no nulls |

*Table 1. Facts that suffice for pruning versus producing an aggregate partial.*

Checked integer overflow is the sharpest trap. Suppose a file records `sum = 10` for an `i64` column with bounds `[i64::MIN, i64::MAX]`. The final total fits in 64 bits, yet summing in physical order could overflow before a later negative value cancels it back to 10. We fold a stored sum for a checked integer aggregate only when total row count and bounds prove no prefix can overflow across the scan.

Bounds and dictionaries show the same asymmetry. Parquet strings often store truncated bounds, which are sound for pruning because a wider bound never hides a match, yet an aggregate cannot report a truncated string unless a row attains it or both bounds coincide with no nulls. Floating-point extrema also reject zero bounds, since statistics may not distinguish `-0.0` from `+0.0`. Likewise, an unused dictionary entry never causes a false rejection during pruning, whereas a single integer `DISTINCT` key can return the dictionary directly when the exact distinct count equals its size and no row is null.

## Optional local grouping

Grouped aggregates, including `DISTINCT` (keys with no aggregate values), emit partial *batches* (groups of rows handed to the host at once) whose keys may repeat across batches and workers. Because the host performs the final merge either way, local grouping inside the scan is optional. On a low-cardinality key such as `status` in `orders`, collapsing 20,000 rows into a few partial groups removes almost all host hash-table merges. On a nearly unique key such as an order identifier, local hashing does the work twice.

When adjacent rows share a key, we can collapse consecutive runs of identical keys in a batch without hashing or sorting. Before doing so, we compare remaining work: for *n* rows collapsing into *g* runs across *k* keys and *s* aggregates, local grouping avoids *n − g* host merges at the cost of gathering *g* representatives and their states:

```text
(n − g) · merge(k + s)  >  g · gather(k + s)
```

When a batch fails this test, we skip local reduction and emit one-row partial states.

On a high-cardinality table, even testing each batch wastes CPU. Workers share atomic counters summing input rows and emitted partials (including one-row states) across completed batches. Once at least 16,384 rows are observed and the cumulative groups-to-rows ratio exceeds 75%, local grouping switches off permanently and workers stream one-row states straight to the host. We wait for 16,384 rows because a short prefix can look nearly unique even when 64,000 rows hold only 4,000 distinct groups.

## UNNEST in two row spaces

`UNNEST` turns each element of a list into a row and repeats the other columns beside it. Suppose each `orders` row carries a list of `items` with the fields `sku` and `price`, and a query returns `customer` and `items.sku` for every item. A scan that knows nothing of the `UNNEST` rebuilds the lists, and the host then takes them apart again and repeats `customer` beside each item. ScanDAL can return the expanded rows for the whole scan, with or without a filter.

It can do so cheaply because the file already holds the answer. A list column with separately stored elements spans two row spaces ([Decoding](decoding.md)): the parent rows hold offsets, and the elements are a column of their own, with their own pages and statistics. When the elements are contiguous and in output order, `sku` passes through as it was decoded. The offsets say where each order's items end, and that is just what a run-end encoding needs: an array that stores each repeated value once, together with the row at which its run ends. We build the run ends from the offsets, leaving out lists that produce no rows, and share them between all parent columns. An order with 4,000 items costs one `customer` value and one run end. The DuckDB adapter, which connects ScanDAL to DuckDB, can pass repeated values on as constants or dictionary entries.

A filter on the elements makes the two spaces more useful still. With separately readable fields and `WHERE items.price > 500`, element statistics rule out pages first, `price` is decoded for the remaining candidates, and `sku` only for the elements that survive. An order without any surviving item drops out as if a filter on the parent had rejected it, so `customer` waits for that result, and a `customer` page left with no orders is never decoded. Filters on the parents run in the same order of cost and selectivity as in any other scan.

Two kinds of element filter have to wait until the lists are expanded: one that can fail, and a [runtime filter](runtime-filters.md), which arrives from a join or a Top-N while the scan runs. The same holds for a filter that accepts `NULL` when the query keeps a row for each null or empty list. Even these filters run before the parent columns are repeated.

Expansion also changes how the work is divided. A stretch of 10,000 orders is a small task for a filter on `customer`, but it can expand to forty million items. Once the offsets are decoded, the number of output rows is known exactly, so we price the remaining work by those rows and divide the output into batches of the host's size. Several workers can then expand and deliver a single stretch, and a long list may be split between batches.

A `LIMIT` counts expanded rows. When the only filter is on the elements and the query drops null and empty lists, the scan can stop after the page of elements that satisfies the limit, even in the middle of a list. This needs a list at the top level of the table, with ordinary offsets.

## Limitations

A scan produces one kind of output: projection, aggregation or `UNNEST`. When ScanDAL runs `UNNEST` and its element filters, the host aggregates the expanded batches. Aggregation requires a mergeable partial state. Each host's adapter (connecting ScanDAL to DuckDB, DataFusion or Polars) leaves `MEDIAN`, ordered-set aggregates and `HAVING` to the host. Finally, a scan expands one list by one level. A query that unnests two lists side by side, or a list within a list, gets the lists from the scan and expands them in the host.

Source: [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs), [`zone.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg/zone.rs), [`adaptive.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/adaptive.rs), [`unnest.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/unnest.rs).
