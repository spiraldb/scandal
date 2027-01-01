# Lists and UNNEST

Most scanners treat a list column as one value per row. When a query runs `UNNEST`, the scanner decodes the elements, rebuilds each list, and hands the nested column to the host. The host then takes every list apart again, applies any filter on its elements, and copies the parent columns beside each surviving item.

A list column with separately addressable elements spans two row spaces. Parent rows hold the offsets that bound each list, or offsets and lengths for list views. The elements form a column of their own, with separate pages and [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter."). We treat both spaces as rows, so filtering, encoding, and work division work in element space too.

## Filtering in two row spaces

Parent filters run as in any other scan, and a filter on the elements can be ordered among them. For parents still under consideration, we decode only the offsets that bound their lists. Queries that ask only for list length or nullability finish here without reading an element page.

With a filter on the elements, late materialization repeats in element space. Element statistics prune unread pages first. On a list of structs whose fields are stored separately, we decode the filtered field next and read other projected fields only for surviving elements.

When a query drops null and empty lists, a parent whose elements all fail drops out as if a parent filter had rejected it. Sibling parent columns wait for that result, so any parent page left with no surviving rows is never decoded.

## Expanding without copying

Contiguous elements in output order pass through as decoded. We gather elements into a new array only for overlapping or out-of-order list views, or when a query emits a `NULL` for empty and null lists. For parent columns, the offsets already mark where each list ends. Leaving out dropped parents and accumulating the surviving counts turns those offsets into run ends: each parent value is stored once beside the output row where its run ends.

| Parent row | `customer` | Offsets | Element rows (`price`) | Surviving element rows | Run end |
| ---: | --- | --- | --- | --- | ---: |
| 0 | `A` | `0..2` | 0 (`200`), 1 (`600`) | 1 | `1` |
| 1 | `B` | `2..2` | — | — | *(dropped)* |
| 2 | `C` | `2..4` | 2 (`100`), 3 (`300`) | — | *(dropped)* |
| 3 | `D` | `4..6` | 4 (`800`), 5 (`900`) | 4, 5 | `3` |

*Table 1. Expanding `orders` with `WHERE items.price > 500`, showing element row numbers with each `price` in parentheses. Parents `B` and `C` drop out; the three output rows keep element rows `[1, 4, 5]` and store `customer` as `[A, D]` with run ends `[1, 3]`.*

Every parent column shares that array of run ends, so a list of thousands of items costs one value per column and one run end. A host with encoded vectors can keep that form ([Staying encoded](encoded.md)). The DuckDB [adapter](../reference/glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter.") exports a run-end column as a constant when a batch lies inside one run and normally as a dictionary vector otherwise. Hosts expecting flat Arrow arrays expand the runs on export.

## Dividing work and stopping at LIMIT

Dividing an `UNNEST` scan by parent rows misjudges the work, because a small stretch of parents can hold millions of elements. We therefore defer splitting output work until expansion, when the surviving elements and run ends give the exact expanded row count. We slice that output into host-sized batches on the output queue, so several workers can deliver one stretch in parallel and a long list can be split across batches.

A `LIMIT` counts expanded rows. For each stretch, we compute each parent's cumulative output count, stop the scan at the parent that reaches the limit, and trim trailing elements from that last list. When surviving elements map one-to-one to output rows in order, such as with ordinary offsets and no parent filter, decoding can stop within an element page that fills the limit, even in the middle of a list.

## Deriving lists from Parquet levels

Parquet has no offsets; it stores a repetition level and a definition level beside every leaf value. We read each leaf column with our flat page decoders and derive list offsets and enclosing validity from those levels. In a list of structs, the smallest compressed leaf supplies the shared offsets and validity, while sibling leaves decode their own values independently.

A Parquet page cannot always be read on its own, because a list may begin on the previous page. To decode a page independently, the offset index must record each page's first parent row and column-index level histograms must give its element count. With both at hand, each leaf keeps its own page boundaries. Without histograms, we still split at parent row boundaries shared across leaves. Without a page index, or when a list continues onto the next page, we decode the row group in order.

## Limits

A scan expands at most one list by one level. Queries that unnest two lists side by side or flatten nested lists expand them in the host. A scan also produces only one kind of output: projection, aggregation, or `UNNEST`. Any aggregation above an `UNNEST` therefore runs in the host ([Aggregates](aggregates.md)).

Some element filters cannot prune pages early and wait until expansion: filters that can fail, [runtime filters](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") ([Runtime filters](runtime-filters.md)), and filters that accept `NULL` under null-preserving `UNNEST`. A fallible filter must see only surviving parents so an excluded row cannot raise an error. A runtime filter arrives only while the scan runs. Filtering a null-preserving list early would confuse an empty list with one whose elements all failed. All three still run before parent columns are repeated.

Source: [`decode/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode), [`unnest.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/unnest.rs).
