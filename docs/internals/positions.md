# Row positions and Gather

Fetching rows by physical address is the same problem as a scan whose filter has already been answered. The difference is that the caller supplies addresses in arbitrary order, may ask for the same row more than once, and often knows several batches in advance. We give every row a stable 64-bit address before its file opens, and resolve those addresses through one engine, [`Gather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs), built on the same plans and I/O scheduler as a scan.

## Stable addresses

Numbering rows densely across a multi-file table would require reading every file's footer before assigning an address to a row in the last file. As [Plans](plans.md) describes, a directory instead reserves a fixed slot of `2^40` addresses for each file, placing file *i* at `i · 2^40`. Unused space past the end of a file remains empty, and rows removed by a deletion mask stay as holes rather than shifting later rows.

Because the slot width is fixed, any address splits by division and remainder into a file index and a physical row within that file. Callers can store addresses across thousands of files and later request a handful of rows. Only the files that hold requested rows ever have their footers read.

## Pinning and revisions

An address has meaning only against the ordered snapshot of files that produced it. Pruning files from a manifest while binding a table would shift later files to lower indices, and replacing or reordering a file would redirect saved addresses. Hosts that expose or fetch positions therefore bind the complete, unpruned snapshot and pin every file up front.

In-memory pins hold only for one table handle. An external index saves addresses to disk and uses them again in a later session, so we serialize the ordered files, any manifest metadata, and a version validator for each object into an opaque revision token. On object storage, the validator pairs length with a strong `ETag` or object version. On local Unix filesystems, it combines length, device, inode, and modification and status-change timestamps. Both timestamps must be at least one second old, so an overwrite within the same clock tick cannot match.

An object without a validator cannot mint a revision token, confining its addresses to the live handle. Reopening a table against a saved token, through `at_revision` in DataFusion or `revision` in DuckDB, checks every pinned object and fails if any file changed or moved.

## Fetching through the scan engine

Because `Gather` walks the same plan tree as a scan, formats need no separate lookup path. Unopened files open on demand, and optional refinements such as Parquet offset indexes are weighed with the same cost model and link estimate as a scan. Deletion masks run before data columns are decoded, so any address that lands on a deleted row or past the end of a file is omitted from the output and reported as missing.

Reads flow through the pull-based queue described in [I/O scheduling](io.md). The host asks for work with `next_read` only when it can start another request, so demand can change until a transfer begins. Cancelling a batch drops its queued pages before they are fetched, and nearby ranges from different batches merge when the link estimate says one read beats two round trips.

## Sharing pages across batches

Fetching one small batch at a time throws away the overlap between batches that touch the same pages. We therefore separate submission from collection: callers submit upcoming batches with `announce`, drop batches they no longer need with `cancel`, and collect results in announcement order with `pop`.

We admit a prefix of the announced batches together as one wave, bounded by available memory and the cost of delaying the oldest batch. All addresses in the wave are routed together by file, row group, and page. Each touched page is read and decoded once for every batch that needs it, then scattered into each batch in request order with duplicates intact. Decoded pages that later announced batches also reference can stay cached until the last batch that needs them completes.

Consider a column split into four pages of three rows each (`0..3`, `3..6`, `6..9`, and `9..12`). A caller announces batch 7 for `[2, 8]`, batch 3 for `[5, 1, 5, 6, 0]`, batch 2 for `[0, 8, 1]`, and batch 1 for `[10]`. Batch 1 is cancelled before reads are pulled, leaving page 3 with no subscriber, so only three reads issue. Batch 7 is then cancelled in flight. Even when those three pages arrive in reverse order, `Gather` decodes each page once and delivers batch 3 then batch 2.

| Page (rows) | Batch 3 | Batch 2 | Reads | Decodes |
| --- | --- | --- | ---: | ---: |
| 0 (`0..3`) | `1`, `0` | `0`, `1` | 1 | 1 |
| 1 (`3..6`) | `5`, `5` | none | 1 | 1 |
| 2 (`6..9`) | `6` | `8` | 1 | 1 |
| 3 (`9..12`) | none | none | 0 | 0 |

*Table 1. Page sharing across overlapping batches `[5, 1, 5, 6, 0]` and `[0, 8, 1]` after earlier cancellations.*

## The cost of random access

Sharing helps only when batches hit the same pages. Under truly random access, lookups remain bounded by the smallest unit a format can decode. On the `orders` table in Parquet with 20,000-row pages, fetching a single row from a page decoded whole reads 160 KB to keep 8 bytes of `amount`, or 12 MB to keep 600 bytes of `note`.

A window of *W* uniformly random positions over *P* pages averages *W / P* hits per page. Among the pages touched at least once, the expected hits per touched page are

```text
hits per touched page  =  (W / P) / (1 − e^(−W/P))
```

Table 2 evaluates this for `amount` on a one-billion-row table with *P* = 50,000 pages.

| Window *W* | *W / P* | Hits per touched page | Bytes read per 8-byte row |
| --- | ---: | ---: | ---: |
| 2,048 rows | 0.04 | 1.02 | 157 KB |
| 50,000 rows | 1.0 | 1.58 | 101 KB |
| 500,000 rows | 10.0 | 10.0 | 16 KB |

*Table 2. Expected page reuse and read amplification on 160 KB, 20,000-row pages with P = 50,000.*

A small window changes almost nothing: 2,048 random rows touch about 2,007 distinct pages, keeping read amplification near the single-row worst case. Cutting bytes per row tenfold takes a window of half a million rows, which visits nearly every page in the column. Holding all 50,000 decoded pages at once requires 8 GB for `amount` and 600 GB for `note`. Whenever the window is much smaller than the page count, or the working set exceeds memory, random access stays bound by page size.

## Joins, indexes, and training

Late materialization across a join avoids carrying wide columns through a hash table. A query scans the filter columns, the join keys, and the virtual position column, runs the join, and fetches wide columns such as `note` only for surviving rows. Optimizer rules in [DataFusion](../engines/datafusion.md) and [DuckDB](../engines/duckdb.md) rewrite an inner equality join on the position column into a position-gather operator, preserving input order and dropping null or deleted addresses.

External indexes store `(position, revision)` pairs beside their own search structure. Direct predicates on the position column, such as `WHERE pos IN (...)`, narrow an ordinary scan through [`Query::rows`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs). Joining index hits against the table runs through `Gather` after verifying the saved revision token, so stale entries fail rather than reading a rewritten file.

Training loops know their shuffled row order before an epoch starts. A caller can announce several shuffled batches ahead through [`Take`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs) and submit another whenever one finishes. `Gather` then shares reads and decodes across that window while still returning rows in the shuffled order.

## Limitations

`Gather` delivers batches strictly in announcement order. A slow page in the oldest batch therefore holds back completed batches behind it, even when the caller could process them out of order. The SQL join operators also use little lookahead: DataFusion's position-join operator announces one upstream batch at a time, while DuckDB's take operator overlaps one batch ahead per worker and falls back to synchronous delivery when a sink requires batch-indexed order.

---

Source: [`gather/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs), [`files.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/files.rs), [`take.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs), [`position.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/position.rs).
