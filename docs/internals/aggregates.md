# Aggregates and UNNEST

An aggregate inside the scan sees facts that vanish once rows cross into the host. ScanDAL already holds the [evidence lattice](evidence.md), file statistics, and dictionary tables: it answers files settled as `in` from metadata without reading data pages, and reduces the rest in place without assembling host batches. Pushing `UNNEST` serves the same boundary, running element filters in the element row space before decoding unmatched fields or sibling columns. Aggregates emit mergeable partial states, and `UNNEST` emits expanded batches with run-end encoded parent columns.

## Mixing metadata answers with decoded rows

An unfiltered dense file folds resident statistics into a partial state without opening data pages. Under deletes, `COUNT(*)` and non-nullable, non-float `COUNT(col)` (bound as a row count) finish with zero reads when one delete layer records an exact count. Because stacked delete layers can mark the same row twice, we track live-row lower and upper bounds rather than summing delete counts: a 4-row group with one delete layer answers `COUNT(*)` with zero reads, whereas adding a second layer reads both delete vectors. Any partial delete disqualifies whole-file `MIN`, `MAX`, `SUM`, and nullable `COUNT`; only files whose delete mask settles as zero deletes qualify.

Under a filter, a file folds statistics wherever the [evidence lattice](evidence.md) settles every row as `in` with no `LIMIT` or row subset. Neighbouring files with `maybe` rows decode into the same partial states. For integer `MIN` and `MAX`, a file with loose bounds still skips its pages once another worker publishes an equal or better attained value to a shared atomic slot, substituting that constant. In a two-group test at offsets 0 and 5,000, the first group's decoded maximum rules out the second and reads only offset 0.

Cold summary tables compete against reading the data column under the [cost model](cost.md). Over a 4 KiB page, a 32-byte summary at offset 20,000 wins on a zero-latency link; a 64 KiB summary, or the 32-byte summary with local-disk latency, loses to reading the 4 KiB page.

## When pruning facts cannot answer

A fact that safely rules out rows is often too weak for an aggregate state. Table 1 contrasts what suffices for pruning with what an answer requires.

| Fact | Pruning | Aggregate answer |
| --- | --- | --- |
| Loose min/max (truncated string bound) | ranges | exact attainment, `min == max`, or stronger published integer extremum |
| Float min/max (`±0.0` or unknown `nan_count`) | host float order | non-zero extremum; `nan_count = 0` for ordered or NaN-propagating extrema |
| Stored `sum` (checked integer or float) | unused | proof no prefix overflows (integers); never floats |
| Child stats under nullable struct | with parent validity | format certifies parent nulls are included |
| Dictionary entries | `out` | every entry referenced, codes valid and in bounds (`DISTINCT`) |

*Table 1. Facts that suffice for pruning versus producing an aggregate partial.*

Checked integer overflow is the sharpest trap. A zone with `sum = 10` and bounds `[i64::MIN, i64::MAX]` cannot answer a checked `SUM`, because row order could overflow an intermediate prefix before cancelling back to 10. We fold a stored sum only when total row count and bounds prove every prefix fits; float sums always read rows because rounding depends on accumulation order. For `DISTINCT` on a dictionary, entries alone can include unused values, so we skip codes only when `null_count = 0` and `distinct_count` equals the dictionary length, or when the array certifies every entry is referenced with valid, in-bounds codes.

## Partial states and local grouping

The host defines aggregate semantics and state types via [`AggRequest`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/aggregate.rs). An unordered scalar scan accumulates privately per worker and flushes one state row on drain, emitting the zero-row identity state when empty. An ordered scalar scan passes one shared accumulator in strip order, merging metadata-answered files at their physical turn so float rounding and checked overflow stay deterministic. Conditional scalar measures (`FILTER` or single-branch `CASE`) share one mask per distinct predicate per batch; when every measure ignores non-matches with infallible predicates, we hoist their union into the scan filter so non-matching pages never decode.

Grouped aggregates and `DISTINCT` (a grouped aggregate with no measures) emit partial batches whose keys may repeat across batches and workers, leaving the final merge to the host. Local grouping is therefore optional. For *n* rows and *g* groups across *k* keys and *s* measures, grouping avoids *n − g* host hash-table merges at the cost of gathering *g* representatives:

```text
(n − g) · merge(k + s)  >  g · gather(k + s)
```

On a single dictionary key with at most *n* entries, we accumulate directly into an array indexed by code (reserving one slot for null codes) without hashing. Because distinct codes can alias equal values and split one logical group across non-adjacent rows, we verify entry uniqueness before code indexing for any order-sensitive measure. Across batches, a lock-free policy sums observed rows and emitted groups across workers. Once at least 16,384 rows are observed and `groups / rows` exceeds 75%, local grouping switches off permanently and workers emit singleton partials straight to the host. Measuring whole batches avoids birthday-paradox bailouts on medium-cardinality inputs such as 4,000 groups in 64,000 rows.

## UNNEST across two row spaces

As [decoding](decoding.md) describes, a list spans parent rows and element rows, each with its own pages and statistics. Pushing `UNNEST` via [`UnnestSpec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/unnest.rs) splits predicates across those spaces.

Parent-only predicates run in `WHERE` before reading offsets. Pure element predicates push into the element space when infallible, non-dynamic, and rejecting `NULL` under null-preserving policies (accepting `NULL` early would blur an empty list with one emptied by the filter). Element zone tables prune pages first, and late materialization repeats: filter fields decode page by page, and projected element fields decode only for surviving positions. Over six parents and twelve `{p, q}` elements in three 4-element pages (offsets at byte 0, `p` at 100, 108, and 116, parent `b` at 200, `q` at 300, 308, and 316), `p > 9` reads only the last page of `q` at byte 316; `p > 99` reads neither `q` nor `b`.

When assembling virtual rows for cross-space post-filters and projection, surviving parent columns wrap as run-end arrays sharing one boundary vector instead of copying values per element. A `LIMIT` counts expanded output rows rather than parent rows. Each strip snapshots its expansion so limit counting and projection agree, and for monotone offsets without a post-filter, element evaluation stops as soon as the limit is met, even mid-list.

## Limitations

Scan output is a single stage: [`Emit`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs) selects projection, aggregation, or `UNNEST`. An aggregate above an `UNNEST` cannot fuse inside ScanDAL, so the scan runs `UNNEST` and its filters while the host aggregates the expanded batches. Functions without a mergeable state (such as `MEDIAN` or ordered-set aggregates) stay in the host, and `COUNT(DISTINCT)` or `SUM(DISTINCT)` rely on the host to union distinct sets across workers (leaving differently filtered `DISTINCT` measures in the host). `UNNEST` expands one list path, `HAVING` stays in the host, and runtime join filters on grouped scans prune only by direct grouping keys.

Source: [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs), [`zone.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg/zone.rs), [`dictionary.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/dictionary.rs), [`adaptive.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/adaptive.rs), [`unnest.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/unnest.rs), [`lists.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode/lists.rs).
