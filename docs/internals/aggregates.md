# Aggregates

Running aggregation above a scan forces the reader to decode every surviving row before the aggregate sees it. ScanDAL moves aggregation into the scan and emits partial aggregate states instead. Statistics can answer whole files without reading a data page. Columns that must be read stay encoded while we sum runs, inspect dictionaries, or group by codes, expanding only when an operation needs plain values ([Staying encoded](encoded.md)).

## Partial states from metadata and rows

The scan itself never finalizes an aggregate. The host supplies the aggregate function and its mergeable partial state, then merges the partials the scan emits. On ungrouped queries, an adapter such as DuckDB can still remove the engine's `UNGROUPED_AGGREGATE` operator because the adapter combines the scan's partials internally through `PartialMerger` and returns one finalized row ([Describing a query](../reference/host-api.md#describing-a-query)).

Because metadata and decoded rows produce the same partial state, a single scan mixes both freely. For `AVG(amount)`, one file answered from metadata might emit `(sum = 900, count = 3)` while a filtered file emits `(sum = 100, count = 1)`. Merging both partials yields `(1000, 4)`, and the host divides once at the end to get `250`.

A file qualifies for metadata folding when [evidence](../reference/glossary.md#evidence "What we know about a row and a condition: it passes (in), it fails (out), or it has to be tested (maybe).") marks every row `in` for every condition, including an unfiltered scan ([The evidence lattice](evidence.md)). When its statistics determine every requested aggregate, we emit one partial state directly and read no data pages. Whole-file folding requires every physical row to belong to the result, so a `LIMIT` or an explicit row selection disables it.

In an unordered ungrouped scan, each worker folds its decoded rows into a private accumulator and emits one partial state at the end, while metadata-answered files emit straight to the output. If no row survives anywhere in the scan, we emit the empty partial state so the host still receives one row. When the host requests an ordered ungrouped scan, workers pass one shared accumulator along in physical order and merge each metadata-answered file when its turn arrives.

Floating-point addition is not associative, so rounding depends on the order of additions. We combine floating-point partial sums across files, zones, runs, and workers only when the host permits regrouping on that measure. DuckDB and DataFusion grant this permission for ordinary unordered floating-point `SUM` and `AVG`, while compensated or ordered aggregates keep it off. Without that permission, floating-point sums neither merge out of order nor fold stored totals.

## Facts strong enough to answer

A [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") that safely prunes rows is often too weak to answer an aggregate. A loose statistic used for pruning only costs a row test, whereas an aggregate taken from a statistic is never checked against the rows. Statistics must therefore prove a result that satisfies the host's semantics.

Checked integer sums care about order even when the stored total is exact. A file of 64-bit signed integers spanning the full range can record a sum of 10, yet summing in physical order can overflow on a prefix before later negative values cancel it back to 10. We fold a stored sum for a checked integer aggregate only when the row count and column bounds prove no prefix can overflow.

Column bounds can answer `MIN` or `MAX` only when a row is known to attain the bound. Parquet often truncates string bounds. A wider bound still prunes safely because it hides no match, yet it cannot answer `MIN` or `MAX` unless both bounds coincide with no nulls.

Stored floating-point sums, averages, and extrema also depend on completeness, `NaN` handling, and exact zero bounds certified by the format. See [Answer aggregates from metadata](../reference/file-format-api.md#answer-aggregates-from-metadata) for the exact promises a format makes for each statistic.

## Optional local grouping

Grouped aggregates, including `DISTINCT`, emit partial batches whose keys may repeat across batches and workers. Because the host merges those partials either way, local grouping in the scan is optional. It saves hash-table work in the host when many rows share a key, such as `status` in `orders`, and does the work twice when keys are nearly unique.

When adjacent rows share a key, we can collapse consecutive runs in a batch without hashing or sorting. We normally do so when the host merges saved outweigh the cost of gathering one representative and its states per run. Otherwise we skip local reduction and emit one-row partial states instead.

On a high-cardinality table, trying to group each batch still wastes CPU. Workers share atomic counters of input rows and emitted partial groups across completed batches, including one-row states. Once at least 16,384 rows are observed and the cumulative groups-to-rows ratio exceeds 75%, local grouping turns off for the rest of the scan and workers stream one-row states straight to the host. Waiting for 16,384 rows prevents a short prefix from triggering the switch on medium-cardinality data, such as 4,000 groups across 64,000 rows.

## Limits

Because a scan produces one kind of output ([Lists and UNNEST](lists.md)), a query that expands a list and aggregates it runs `UNNEST` in ScanDAL and aggregates the expanded batches in the host. Functions without a mergeable partial state, such as `MEDIAN` and ordered-set aggregates, also stay in the host, along with `HAVING` filters.

Deletes spoil stored `MIN`, `MAX`, and `SUM`, because those statistics still include the removed rows. On a file with no row gaps of its own, one delete layer with a known delete count can still answer `COUNT(*)` without reading data pages. Stacked delete layers can remove the same row twice, so their counts alone cannot fix the total.

Source: [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs), [`zone.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg/zone.rs), [`adaptive.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/adaptive.rs).
