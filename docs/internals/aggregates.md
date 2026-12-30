# Aggregates and UNNEST

A query engine that aggregates rows after a scan only sees them once they are decoded. Running the reduction inside ScanDAL keeps file statistics and the [evidence lattice](evidence.md) in view until partial aggregate states are formed. The lattice tracks whether each row passes (`in`), fails (`out`) or is undecided (`maybe`) per condition. Files wholly accepted by a filter can answer from metadata alone when their statistics determine the aggregate; the rest contribute decoded rows. Pushing `UNNEST` into ScanDAL uses the same idea, filtering list elements before sibling columns or other element fields decode.

## Answering from metadata

Consider `SELECT COUNT(*), MAX(amount) FROM orders WHERE day >= DATE '2026-03-01' AND day < DATE '2026-04-01'` on daily Parquet files of `orders`. With exact file bounds on non-null `day` and files ordered by date (one straddling each boundary), the [evidence lattice](evidence.md) marks interior March files `in`, outside files `out`, and boundary files `maybe`. The `out` files are skipped. An `in` file with a known row count and exact maximum emits a partial state without reading a data *page* (the smallest piece of a column a format decodes alone). Remaining files contribute surviving rows.

This mixing works because ScanDAL never finalizes an aggregate. The *host* (the query engine or program ScanDAL runs inside) supplies the aggregate function and its mergeable partial state, and merges the partials emitted. In an unordered scalar scan (an ungrouped aggregate independent of row order), each *worker* (a host thread running the scan) accumulates decoded rows privately and emits one state row when the scan finishes, while metadata-answered files emit straight to the output stream. If no row survives, the scan emits the zero-row identity state.

Queries sensitive to row order, such as floating-point sums or checked arithmetic, cannot fold files arbitrarily. When the host requests an ordered scalar scan, workers pass one shared accumulator in physical order instead. A metadata-answered file still skips its pages, merging its partial state when its turn arrives.

Whole-file folding requires every physical row to belong to the result, so a `LIMIT` or explicit row subset disables it. After partial deletes, stored `MIN`, `MAX` and `SUM` still include removed rows. On a file with no row gaps of its own, one delete file (or deletion vector) with a known delete count still answers `COUNT(*)` and `COUNT` of a non-null integer column with zero reads. Stacked delete files can delete the same row twice, so their counts alone cannot determine the total.

## When pruning facts cannot answer

A *fact* about stored values (such as statistics or a dictionary) that safely rules out rows under a filter is often too weak to answer an aggregate. A loose statistic turns `out` into `maybe`. A folded aggregate has no fallback, so the statistics must prove the exact result decoding would produce (Table 1).

| Fact | Sufficient for pruning | Required for an aggregate answer |
| --- | --- | --- |
| Truncated min and max | excludes ranges outside bounds | exact bound attained by a row, or equal bounds with no nulls |
| Floating-point min and max | compares under host float order | attained non-zero bound with a known zero NaN count |
| Stored sum | unused | proof no prefix overflows for checked integers; never floats |
| Dictionary entries | proves `out` when neither entries nor null codes match | for single-column integer `DISTINCT`, an exact distinct count equal to the dictionary size and no nulls |

*Table 1. Facts that suffice for pruning versus producing an aggregate partial.*

Checked integer overflow is the sharpest trap. Suppose a file records `sum = 10` for an `i64` column with bounds `[i64::MIN, i64::MAX]`. The final total fits in 64 bits, yet summing in physical order could overflow before a later negative value cancels it back to 10. We fold a stored sum for a checked integer aggregate only when total row count and bounds prove no prefix can overflow across the scan. Floating-point sums never use stored sums, because rounding depends on accumulation order.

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

As [Decoding](decoding.md) describes, a list with separately stored elements spans two row spaces: parent rows hold offsets into an element column with its own pages and statistics. Suppose each `orders` row carries a list of `items` with fields `sku` and `price`, and a query unnests `items` with `WHERE items.price > 500` while selecting `customer` and `items.sku`.

Pushing `UNNEST` into ScanDAL splits conditions between the two spaces. Parent-only filters compete with list expansion in the filter order whenever expanding the list cannot fail. Pure element filters push into element space when they cannot fail and carry no [runtime filter](runtime-filters.md) (a filter fed in during the scan by a join or Top-N). Under outer-style `UNNEST` policies preserving empty or null lists, the filter must also reject `NULL`, since accepting `NULL` early would blur an empty list with one the filter emptied. With separately readable fields, element statistics prune pages first, `price` decodes for remaining candidates, and `sku` decodes only for surviving positions.

Parent columns used only for projection wait for the element filter. Because list expansion filters parent rows, any order with zero surviving items drops before `customer` decodes, and an empty `customer` page needs no decode. When surviving elements meet parents for filters combining both spaces and for projection, we wrap surviving parent columns in run-end arrays sharing one boundary vector instead of copying values per element.

A `LIMIT` on an unnested scan counts expanded rows rather than parent rows. With ordinary (monotonic) list offsets and no nullable enclosing fields, an expansion that drops null and empty lists stops after the element page satisfying the limit, even mid-list, when all selection happens in the element filter.

## Limitations

A scan produces one kind of output: projection, aggregation or `UNNEST`. When ScanDAL runs `UNNEST` and its element filters, the host aggregates the expanded batches. Aggregation requires a mergeable partial state. Each host's adapter (connecting ScanDAL to DuckDB, DataFusion or Polars) leaves `MEDIAN`, ordered-set aggregates and `HAVING` to the host. Finally, `UNNEST` expands a single list path per scan.

Source: [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs), [`zone.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg/zone.rs), [`adaptive.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/adaptive.rs), [`unnest.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/unnest.rs).
