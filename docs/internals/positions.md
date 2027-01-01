# Random access

Building a point-lookup path apart from the scan engine duplicates decoding, fixes layout choices inside each reader, and forfeits read merging and page sharing across requests. Random lookups are scans whose filter is already answered. ScanDAL runs them on the same [plans](plans.md) and [I/O scheduling](io.md), so formats carry no second path. Only the request differs: rows arrive in any order, with repeats, and often several batches ahead.

## Addresses and revisions

A row position is a root physical address in one pinned plan, and deleting a row never renumbers the next. It differs from a *live ordinal*, which counts surviving rows sequentially after filters or deletes, and from a *request ordinal*, the zero-based index of an entry in one `Gather` batch.

Address-to-file mapping depends on the plan layout. A strided `Directory` gives each file a `2^40`-row slot, so division and remainder split file index and file-local row. A compact `Plan::lazy` concatenates known file row counts with no inter-file gaps. Lance tables expose fragment-local physical addresses, packed when fragment row counts are known and strided otherwise, distinct from a Lance dataset's own row IDs. Once open, we read footers only for files named in the request.

Pruning files at open would shift later files, and replacing or reordering a file would redirect saved addresses. When positions are used, the host therefore opens the complete, unpruned snapshot and pins every file's identity and version up front ([Metadata cache](caching.md)).

In-memory pins last only for one open handle. For saved addresses, we serialize ordered file names, validators, and pinned metadata objects into an opaque revision token. Reopening against a saved token fails on any mismatch instead of returning other rows. An input without a validator cannot mint a token, so its addresses hold only for the live handle.

## Sharing pages across batches

Answering one batch at a time repeats page reads and decodes whenever batches hit the same page. Through `Gather`, the host announces upcoming batches ahead, can cancel unneeded ones, and collects results in announcement order. We group a prefix of announced batches into one wave, bounded by [memory](memory.md) and the cost of delaying the oldest batch.

To share reads and decodes across the wave, `Gather` converts each page's requested addresses into a deduplicated `RowSet`. That drops request order and duplicates, so `Gather` keeps each hit's batch and request ordinal alongside the decode and scatters values back in request order with duplicates intact. Reads use the pull-based queue, so cancelling a batch drops unwanted queued pages and nearby ranges across batches can coalesce.

A requested address can fall on a deleted row, inside a strided gap, or past the end of the plan. `Gather` omits those addresses from the delivered array and reports their zero-based request ordinals in ascending order through `Delivery::missing()`. Requesting `[live, deleted, live again, gap]` delivers two rows for ordinals 0 and 2 and reports `[1, 3]` in `Delivery::missing()`. An inner position join discards missing rows directly, whereas an external index or training loader must check `Delivery::missing()` to stay aligned with its request ordinals.

## What sharing can and cannot recover

For a fixed batch size such as 2,048 rows, cross-batch lookahead adds little reuse until the combined window *W* approaches the page count *P*. Across a wave of *W* uniformly random rows spanning *P* pages, each page averages *W / P* hits, and under the Poisson approximation the expected total hits per touched page, combining within-batch and cross-batch hits, are:

```text
hits per touched page = (W / P) / (1 − e^(−W/P))
```

Table 1 evaluates this for an 8-byte column in a one-billion-row table with 20,000-row pages (*P* = 50,000, 160 KB uncompressed).

| Window *W* | *W / P* | Hits per touched page | Uncompressed bytes per 8-byte row |
| --- | ---: | ---: | ---: |
| 2,048 rows | 0.04 | 1.02 | 157 KB |
| 50,000 rows | 1.0 | 1.58 | 101 KB |
| 500,000 rows | 10.0 | 10.0 | 16 KB |

*Table 1. Reuse and whole-page read amplification on 160 KB, 20,000-row pages with P = 50,000, ignoring gaps, metadata, and coalescing.*

Cutting read amplification tenfold on uniform lookups takes a 500,000-row window, touching almost every page in the column. Holding all 50,000 decoded pages would take 8 GB for an 8-byte column and 600 GB for a 600-byte column such as `note`.

## Joins, indexes, and training

Carrying wide columns through a hash join stores payload bytes for non-matching rows. A query can instead scan filter columns, join keys, and a virtual position column, run the business-key join, and join surviving positions back to the wide table on equality with its virtual position column. Optimizer rules in [DataFusion](../reference/datafusion-pushdown.md#joins-on-row-position) and [DuckDB](../reference/duckdb-pushdown.md#joins-on-row-position) replace that second inner join with a position-fetch operator that preserves batch order and drops null or deleted addresses.

ScanDAL provides no built-in primary-key lookup interface. An external index owns the mapping from keys to `(position, revision)` pairs, narrowing an ordinary scan with `WHERE pos IN (...)` or reopening against the saved revision token to call `Gather`.

A training loop knows its shuffled row order before an epoch starts and can announce batches ahead up to the per-batch cap in `Config::batch_rows` ([Output and ordering](../reference/host-api.md#output-and-ordering)).

## Limits

Results are delivered strictly in announcement order. One slow page in the oldest batch holds back completed batches behind it, even when the host could consume them out of order.

DataFusion's position-join operator announces one upstream batch at a time. DuckDB's operator overlaps one batch ahead per worker and falls back to synchronous delivery when a downstream sink requires DuckDB's batch-indexed output order.

Source: [`gather/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs), [`files.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/files.rs), [`take.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs), [`position.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/position.rs).
