# Lists and UNNEST

Rebuilding a list column only for the host to take every list apart in `UNNEST` decodes elements that fail the filter and copies parent columns beside every surviving item.

A list column with separately addressable elements spans two row spaces. Parent rows hold the offsets that bound each list, or offsets and lengths for list views. The elements form a column of their own, with separate pages and [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter."). We treat both spaces as rows, so filtering, encoding, and work division work in element space too.

## Filtering in two row spaces

Parent filters run as in any other scan. For a single list, we can order an infallible static element predicate among them when the scan drops null and empty lists. Both policies that preserve null lists delay `item IS NULL` until after expansion ([List unnesting](../reference/datafusion-pushdown.md#list-unnesting)). Only `PreserveNullsAndEmpty` also gives an empty list a synthetic null. Under that policy, `[]` must pass the test once and `[7]` must never pass. Removing `7` first would make the two lists look alike.

For parents still under consideration, we decode only the offsets that bound their lists. Queries that ask only for list length or nullability finish here without reading an element page.

With an early element filter, late materialization repeats in element space. Element statistics prune unread pages first. On a list of structs whose fields are stored separately, we decode the filtered field next and read other projected fields only for surviving elements.

When a query drops null and empty lists, a parent whose elements all fail drops out as if a parent filter had rejected it. Sibling parent columns wait for that result, so any parent page left with no surviving rows is never decoded.

## Projection through nested lists

When the host expands another list, it can still tell us which fields it observes. We follow each output path back through aliases and field references. At a struct we consume one field name. At a list we consume an element step and keep the offsets and validity needed to reconstruct that list. A whole-value reference covers every descendant, and we include the fields used by predicates even when they do not appear in the result.

The host still addresses the fields in their original order. Where the layout separates them, we can skip the unobserved fields and put constants in their slots. Where the layout stores them together, we can pass through the original array. Rebuilding a list solely to clear unused fields would allocate space for every element without saving a read.

## Expanding without copying

Contiguous elements in output order pass through as decoded. A single list can require a gather in two cases: overlapping or out-of-order list views can visit elements out of sequence or more than once, and null-preserving `UNNEST` inserts synthetic `NULL` entries for null lists and, under `PreserveNullsAndEmpty`, for empty lists.

For parent columns, the offsets already mark where each list ends. Leaving out dropped parents and accumulating the surviving counts turns those offsets into run ends: each parent value is stored once beside the output row where its run ends.

| Parent row | `customer` | Offsets | Element rows (`price`) | Surviving element rows | Run end |
| ---: | --- | --- | --- | --- | ---: |
| 0 | `A` | `0..2` | 0 (`200`), 1 (`600`) | 1 | `1` |
| 1 | `B` | `2..2` | — | — | *(dropped)* |
| 2 | `C` | `2..4` | 2 (`100`), 3 (`300`) | — | *(dropped)* |
| 3 | `D` | `4..6` | 4 (`800`), 5 (`900`) | 4, 5 | `3` |

*Table 1. Expanding `orders` with `WHERE items.price > 500`, showing element row numbers with each `price` in parentheses.*

Every parent column shares that array of run ends, so a list of thousands of items costs one value per column and one run end. Hosts with encoded vectors preserve those runs on export, while Arrow hosts expand them ([Staying encoded](encoded.md#handing-over-to-the-host)).

For side-by-side lists, the longest list after applying the null and empty list policy determines the run length for each parent. We borrow a contiguous child that fills every run and pad missing positions in shorter children with nulls. Filtering any child independently could shift a surviving value onto the wrong sibling, so we evaluate element predicates on the aligned rows.

## Dividing work and stopping at LIMIT

Dividing an `UNNEST` scan by parent rows misjudges the work, because a small stretch of parents can hold millions of elements. We therefore defer splitting output work until expansion, when the surviving elements and run ends give the exact expanded row count. We slice that output into host-sized batches on the output queue, so several workers can deliver one stretch in parallel and a long list can be split across batches.

A `LIMIT` counts expanded rows. For each stretch, we compute each parent's cumulative output count, stop the scan at the parent that reaches the limit, and trim trailing elements from that last list. For a single list whose surviving elements map one-to-one to output rows in order, such as with ordinary offsets and no parent filter, decoding can stop within an element page that fills the limit, even in the middle of a list.

## Deriving lists from Parquet levels

Parquet has no offsets. Instead, it stores a repetition level and a definition level beside every leaf value. We read each leaf column with our flat page decoders and derive list offsets and enclosing validity from those levels. For a list of structs, the smallest compressed leaf supplies shared offsets and validity by default. When we decode a list as a unit and need just one leaf, its levels supply the offsets and validity along the entire path, including through nested lists and structs. Indexed lists and separate ancestor validity can still require the default leaf.

A Parquet page cannot always be read on its own, because a list may begin on the previous page. To decode a page independently, the offset index must record each page's first parent row and column-index level histograms must give its element count. With both at hand, each leaf keeps its own page boundaries. Without histograms, we still split at parent row boundaries shared across leaves. Without a page index, or when a list continues onto the next page, we decode the row group in order.

## Limits

A scan expands one or more lists by one level. The host performs subsequent expansions. A scan also produces only one kind of output: projection, aggregation, or `UNNEST`. Any aggregation above an `UNNEST` therefore runs in the host ([Aggregates](aggregates.md)).

Fallible element filters, [runtime filters](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") ([Runtime filters](runtime-filters.md)), and null-accepting filters under null-preserving `UNNEST` cannot prune pages early and wait until expansion. A fallible filter must see only surviving parents so an excluded row cannot raise an error, and a runtime filter arrives only while the scan runs. All three still run before parent columns are repeated.

Source: [`decode/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode), [`unnest.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/unnest.rs).
