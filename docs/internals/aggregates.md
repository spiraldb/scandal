# Aggregates

Most query engines run aggregation above the scan, so the reader decodes every surviving row before the aggregate sees it.

We move aggregation into ScanDAL and emit partial aggregate states. Statistics can answer whole files without reading a data page. Columns that must be read stay encoded while we sum runs, inspect dictionaries or group by codes, and decode only when an operation needs plain values ([Staying encoded](encoded.md)).

## Partial states from metadata and rows

ScanDAL never finalizes an aggregate. The host supplies the aggregate function and its mergeable partial state, and merges the partials the scan emits. Because metadata and decoded rows produce the same partial state, a single scan can mix both sources freely.

A file qualifies for metadata folding when [evidence](../reference/glossary.md#evidence "What we know about a row and a condition: it passes (in), it fails (out), or it has to be tested (maybe).") marks every row `in` for every condition, including an unfiltered scan ([The evidence lattice](evidence.md)). When its statistics determine every requested aggregate, we emit one partial state directly and read no data pages. Whole-file folding requires every physical row to belong to the result, so a `LIMIT` or an explicit row selection disables it.

In an unordered ungrouped scan, each worker folds its decoded rows into a private accumulator and emits one partial state at the end. Metadata-answered files emit straight to the output. If no row survives anywhere in the scan, we emit the empty partial state so the host still receives one row.

A floating-point sum depends on the order of additions, so some aggregates cannot combine files in arbitrary order. When the host requests an ordered ungrouped scan, workers pass one shared accumulator along in physical order and merge any metadata-answered file when its turn arrives.

## Facts strong enough to answer

A [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") that safely prunes rows is often too weak to answer an aggregate. A statistic too loose to prune with costs us a test of the rows; an aggregate taken from a statistic is never checked against the rows. Statistics therefore have to prove the exact result that decoding would produce.

Checked integer sums fail this test even when the stored total is exact. A file of 64-bit signed integers spanning the full range can record a sum of 10, yet summing in physical order can overflow on a prefix before later negative values cancel it back to 10. We fold a stored sum for a checked integer aggregate only when the scan's row count and column bounds prove no prefix can overflow. Floating-point sums never use stored totals, because rounding depends on accumulation order.

Column bounds can answer `MIN` or `MAX` only when a row is known to attain the bound. Parquet often truncates string bounds. A wider bound still prunes safely because it hides no match, yet it cannot answer `MIN` or `MAX` unless both bounds coincide with no nulls. Unless the aggregate ignores `NaN`, floating-point extrema also need a known `NaN` count, because a `NaN` can change the result under the host's float order. They reject zero bounds as well, because statistics may not distinguish `-0.0` from `+0.0`.

## Optional local grouping

Grouped aggregates, including `DISTINCT`, emit partial batches whose keys may repeat across batches and workers. Because the host merges those partials either way, local grouping in the scan is optional. It saves hash-table work in the host when many rows share a key, such as `status` in `orders`, and does the work twice when keys are nearly unique.

When adjacent rows share a key, we can collapse consecutive runs in a batch without hashing or sorting. We normally do so when the host merges saved outweigh the cost of gathering one representative and its states per run. Otherwise we skip local reduction and emit one-row partial states instead.

On a high-cardinality table, trying to group each batch still wastes CPU. Workers share atomic counters of input rows and emitted partial groups across completed batches, including one-row states. Once at least 16,384 rows are observed and the cumulative groups-to-rows ratio exceeds 75%, local grouping turns off for the rest of the scan and workers stream one-row states straight to the host. Waiting for 16,384 rows prevents a short prefix from triggering the switch on medium-cardinality data, such as 4,000 groups across 64,000 rows.

## Limits

A scan returns one kind of output: rows, partial aggregates or expanded lists ([Lists and UNNEST](lists.md)). A query that expands a list and aggregates it runs the `UNNEST` in ScanDAL and aggregates the expanded batches in the host. Functions without a mergeable partial state, such as `MEDIAN` and ordered-set aggregates, also stay in the host, along with `HAVING` filters.

Deletes spoil stored `MIN`, `MAX` and `SUM`, because those statistics still include the removed rows. On a file with no row gaps of its own, one delete layer with a known delete count can still answer `COUNT(*)` without reading data pages. Stacked delete layers can remove the same row twice, so their counts alone cannot fix the total.

Source: [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs), [`zone.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg/zone.rs), [`adaptive.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/adaptive.rs).
