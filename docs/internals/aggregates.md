# Aggregates

ScanDAL runs aggregation inside the scan and emits partial states instead of decoding every surviving row for the host. Statistics can answer whole files without reading a data page. Columns that must be read stay encoded while we sum runs, inspect dictionaries, or group by codes, expanding only when an operation needs plain values ([Staying encoded](encoded.md)).

## Partial states from metadata and rows

We register array kernels from `scandal-vortex-kernels` on the host’s Vortex session. The scan supplies the predicate evaluator so conditional aggregates can use the same column filters as the query. The host finalizes each aggregate. The host supplies the aggregate function and merges the partial states. On ungrouped queries, an adapter such as DuckDB can still remove `UNGROUPED_AGGREGATE` by combining partials internally through `AccumulatorSet` ([Describing a query](../reference/host-api.md#describing-a-query)).

Aggregates that need the same accumulator share one slot, and compound states such as `AVG(x)` split into their components when the binding supplies them. Asking for `AVG(x)`, `SUM(x)`, and `COUNT(x)` over one input with the same cast, `NaN` policy, and regrouping permission runs two accumulators instead of four, and ScanDAL borrows those arrays to assemble the host's requested fields. Separate slots stay whenever any of those policies differ.

Metadata and decoded rows produce the same partial state, so one scan mixes both. For `AVG(amount)`, a metadata-answered file can emit `(sum = 900, count = 3)` and a filtered file `(sum = 100, count = 1)`, which merge to `(1000, 4)` before the host divides to get `250`.

A file qualifies for metadata folding when [evidence](../reference/glossary.md#evidence "What we know about a row and a condition: it passes (in), it fails (out), or it has to be tested (maybe).") marks every row `in` for every condition, including an unfiltered scan ([The evidence lattice](evidence.md)). When its statistics determine every requested aggregate, we emit one partial state directly and read no data pages. A `LIMIT` or explicit row selection disables whole-file folding.

In an unordered ungrouped scan, each worker folds its decoded rows into a private accumulator and emits one partial state at the end, while metadata-answered files emit straight to the output. If no row survives anywhere in the scan, we emit the empty partial state so the host still receives one row. When the host requests an ordered ungrouped scan, workers pass one shared accumulator along in physical order and merge each metadata-answered file when its turn arrives.

Floating-point addition is not associative, so rounding depends on the order of additions. We fold stored totals and reuse reordered floating-point partials across files, zones, and runs only when the host permits regrouping on that measure. DuckDB and DataFusion grant this permission for ordinary unordered floating-point `SUM` and `AVG`, while compensated or ordered aggregates keep it off. To preserve scalar input order, leave regrouping off and request an ordered scan so workers pass one serial accumulator instead of accumulating private subsets in parallel ([Describing a query](../reference/host-api.md#describing-a-query)).

## Facts strong enough to answer

A [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") that safely prunes rows can still be too weak to answer an aggregate, because a loose pruning bound only costs a row test whereas a metadata aggregate is never rechecked against rows.

Checked integer sums care about order even when the stored total is exact. A file of 64-bit signed integers spanning the full range can record a sum of 10, yet summing in physical order can overflow on a prefix before later negative values cancel it back to 10. We fold a stored sum for a checked integer aggregate only when the row count and column bounds prove no prefix can overflow.

Column bounds can answer `MIN` or `MAX` only when a row is known to attain the bound. Parquet often truncates string bounds. A wider bound still prunes safely because it hides no match, yet it cannot answer `MIN` or `MAX` unless both bounds coincide with no nulls.

Stored floating-point sums, averages, and extrema also depend on completeness, `NaN` handling, and exact zero bounds certified by the format. See [Answer aggregates from metadata](../reference/file-format-api.md#answer-aggregates-from-metadata) for the exact promises a format makes for each statistic.

## Optional local grouping

Grouped aggregates, including `DISTINCT`, emit partial batches whose keys may repeat across batches and workers. Because the host merges those partials either way, local grouping in the scan is optional. It saves hash-table work in the host when many rows share a key, such as `status` in `orders`, and does the work twice when keys are nearly unique.

When adjacent rows share a key, we collapse consecutive runs without hashing whenever the saved host merges outweigh gathering one representative per run, and otherwise emit one-row partials.

On a high-cardinality table, trying to group each batch still wastes CPU. Workers share atomic counters of input rows and emitted partial groups across completed batches, including one-row states. Once at least 16,384 rows are observed and the cumulative groups-to-rows ratio exceeds 75%, local grouping turns off for the rest of the scan and workers stream one-row states straight to the host. Waiting for 16,384 rows prevents a short prefix from triggering the switch on medium-cardinality data, such as 4,000 groups across 64,000 rows.

## Limits

Because a scan produces one kind of output ([Lists and UNNEST](lists.md)), a query that expands a list and aggregates it runs `UNNEST` in ScanDAL and aggregates the expanded batches in the host. Functions without a mergeable partial state, such as `MEDIAN` and ordered-set aggregates, also stay in the host, along with `HAVING` filters.

Deletes spoil stored `MIN`, `MAX`, and `SUM`, because those statistics still include the removed rows. On a file with no row gaps of its own, one delete layer with a known delete count can still answer `COUNT(*)` without reading data pages. Stacked delete layers can remove the same row twice, so their counts alone cannot fix the total.

Source: [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs), [`zone.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg/zone.rs), [`adaptive.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex-kernels/src/group_by/adaptive.rs).
