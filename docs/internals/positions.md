# Random access

Most formats and query engines build a point-lookup path apart from the scan engine and fetch one batch at a time. That duplicates decoding, fixes layout choices inside the reader, and forfeits read merging and page sharing across requests.

Random lookups are scans whose filter is already answered. In ScanDAL, we run them on the same [plans](plans.md) and [I/O scheduling](io.md) as a scan, so formats carry no second path. What differs is the request: rows are asked for in any order, with repeats, and often several batches ahead.

## Addresses and revisions

As [Plans](plans.md) describes, a directory gives each file a fixed `2^40`-row slot in a 64-bit address space, so division and remainder split an address into a file index and a physical row. Once the table is open, we read footers only for files whose slots appear in the request.

Pruning files from a manifest at open would shift later files to lower indices, and replacing or reordering a file would redirect saved addresses. When positions are used, the host therefore opens the complete, unpruned snapshot and pins every file's identity and version up front ([Metadata cache](caching.md)).

In-memory pins last only for one open handle. For saved addresses, we serialize the ordered file names, their validators, and any pinned metadata objects into an opaque revision token. Reopening against a saved token fails on any mismatch instead of returning other rows. An input without a validator cannot mint a token, so its addresses hold only for the live handle.

## Sharing pages across batches

Answering one batch at a time repeats page reads and decodes whenever batches hit the same page. Through `Gather`, the host instead announces upcoming batches ahead, can cancel unneeded ones, and collects results in announcement order. We group a prefix of announced batches into one wave, bounded by available [memory](memory.md) and the cost of delaying the oldest batch. Addresses across the wave route together by file, row group, and page so the batches share the read and the decode of each touched page. We then scatter values back into each batch in request order with duplicates intact.

Reads use the scan's pull-based queue, so demand can change until a transfer starts. Cancelling a batch drops queued pages no remaining batch wants. Nearby byte ranges from different batches can merge within the coalescing and memory budgets.

## What sharing can and cannot recover

Cross-batch sharing gains almost nothing until the lookahead window approaches the page count. For *W* uniformly random rows across *P* pages, each page averages *W / P* hits, and under the Poisson approximation the expected hits per touched page are

```text
hits per touched page = (W / P) / (1 − e^(−W/P))
```

Table 1 evaluates this for an 8-byte column in a one-billion-row table with 20,000-row pages (*P* = 50,000, 160 KB uncompressed per page).

| Window *W* | *W / P* | Hits per touched page | Bytes read per 8-byte row |
| --- | ---: | ---: | ---: |
| 2,048 rows | 0.04 | 1.02 | 157 KB |
| 50,000 rows | 1.0 | 1.58 | 101 KB |
| 500,000 rows | 10.0 | 10.0 | 16 KB |

*Table 1. Reuse and read amplification on 160 KB, 20,000-row pages with P = 50,000.*

On uniform lookups, cutting read amplification by a large factor requires a window many times *P*, which touches almost every page in the column. Cutting bytes per row tenfold takes a 500,000-row window. Holding all 50,000 decoded pages would take 8 GB for an 8-byte column and 600 GB for a 600-byte column such as `note`.

## Joins, indexes, and training

Carrying wide columns through a hash join stores payload bytes for rows that never match. A query can instead scan filter columns, join keys, and a virtual position column, then fetch wide columns such as `note` only for surviving rows. For an inner join on a single equality with an unfiltered scan's position column, optimizer rules in the [DataFusion](../engines/datafusion.md) and [DuckDB](../engines/duckdb.md) [adapters](../reference/glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter.") rewrite the join into a position-fetch operator. That operator preserves input batch order and drops null or deleted addresses.

An external index stores `(position, revision)` pairs beside its search structure. Direct predicates on the position column, such as `WHERE pos IN (...)`, narrow an ordinary scan to those rows. When index hits return in a later session, the host opens the table against the saved revision token so stale entries fail before fetching any rows.

A training loop knows its shuffled row order before an epoch starts, so its lookahead window can be long. The host can announce shuffled batches well ahead and submit another as each finishes. ScanDAL shares reads and decodes across that window while delivering rows in the shuffled order.

## Limits

Results are delivered strictly in announcement order. One slow page in the oldest batch holds back completed batches behind it, even when the host could consume them out of order.

DataFusion's position-join operator announces one upstream batch at a time. DuckDB's operator overlaps one batch ahead per worker, and falls back to synchronous delivery when a downstream sink requires DuckDB's batch-indexed output order.

Source: [`gather/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs), [`files.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/files.rs), [`take.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs), [`position.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/position.rs).
