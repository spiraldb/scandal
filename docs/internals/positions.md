# Row positions and Gather

Fetching rows by physical address is the same problem as a scan whose filter has already been answered. The difference is that the *host* (the query engine or program ScanDAL runs inside) supplies addresses in arbitrary order, may repeat a row, and often knows several *batches* (groups of rows requested and returned at once) ahead. ScanDAL gives every row a stable 64-bit address before its file opens, and resolves addresses through [`Gather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs), built on the same file [plans](plans.md) (trees describing files) and [I/O scheduling](io.md) as a scan.

## Stable addresses

Without row counts, numbering rows densely across files would require reading every preceding footer before numbering the last file. As [Plans](plans.md) describes, a directory of files instead reserves a fixed slot of `2^40` addresses per file, placing file *i* at `i · 2^40`. Unused space past a file's end stays empty, and deleted rows remain as holes rather than shifting later rows.

Because the slot width is fixed, division and remainder split any address into a file index and a physical row within that file. The host can store addresses across thousands of files and later request a handful of rows. Once the table is opened, `Gather` opens only files whose slots contain requested addresses.

## Pinning and revisions

An address has meaning only against the ordered snapshot of files that produced it. Pruning files from a manifest while opening a table would shift later files to lower indices, and replacing or reordering a file would redirect saved addresses. DataFusion and DuckDB therefore open the complete, unpruned snapshot and *pin* every file up front (recording its identity and version validator so files cannot shift or change) whenever physical positions are used.

In-memory pins hold only for one table handle. An external index saves addresses to disk and uses them again in a later session, so we serialize the names and validators of the ordered files and any pinned metadata objects into an opaque revision token. On object storage, the validator pairs length with a strong `ETag` or object version. On local Unix filesystems, it combines length, device, inode, and modification and status-change timestamps. Both timestamps must be at least one second old, so an overwrite within the same clock tick cannot match.

An object without a validator cannot mint a revision token, confining its addresses to the live handle. Reopening a table against a saved token, through `at_revision` in DataFusion or `revision` in DuckDB, compares the new token with the saved one and fails on a mismatch.

## Fetching through the scan engine

Because `Gather` walks the same plan tree as a scan, formats need no separate lookup path. Unopened files open on demand, and optional *refinements* (finer layouts for the same rows, such as Parquet's offset index) are weighed with ScanDAL's [cost model](cost.md) and `Gather`'s own estimate of storage latency, throughput and concurrency. Deletion masks run before data columns decode, so any address on a deleted row or past file end is omitted and reported as missing.

Reads flow through the pull-based queue in [I/O scheduling](io.md). The host asks for work with `next_read` only when it can start another request, so demand can change until a transfer begins. Cancelling a batch withdraws demand for queued *pages* (the smallest pieces of a column a format decodes alone; Parquet's term). Nearby byte ranges from different batches can merge when the gap fits measured storage latency and throughput and the host's [memory budget](memory.md).

## Sharing pages across batches

Fetching one small batch at a time limits sharing between batches touching the same pages. We separate submission from collection: the host submits upcoming batches with `announce`, drops unneeded batches with `cancel`, and collects results in announcement order with `pop`.

We group a prefix of announced batches into one wave, bounded by available memory and the cost of delaying the oldest batch. All addresses in the wave route together by file, row group, and page. The batches share the read and decode of each touched page, then we scatter rows into each batch in request order with duplicates intact. Decoded pages needed by later announced batches stay cached until their last batch completes.

Consider a column split into four pages of three rows each (`0..3`, `3..6`, `6..9`, `9..12`). The host announces four batches in order, using arbitrary IDs: batch 7 for `[2, 8]`, batch 3 for `[5, 1, 5, 6, 0]`, batch 2 for `[0, 8, 1]`, and batch 1 for `[10]`. The first wave takes batches 7, 3 and 2. Batch 1 is cancelled before entering a wave, so page 3 is never requested. The other pages are far enough apart to issue three reads. Batch 7 is cancelled in flight. Even if those three pages arrive in reverse order, `Gather` decodes each once and delivers batch 3 then batch 2.

| Page (rows) | Batch 3 | Batch 2 | Reads | Decodes |
| --- | --- | --- | ---: | ---: |
| 0 (`0..3`) | `1`, `0` | `0`, `1` | 1 | 1 |
| 1 (`3..6`) | `5`, `5` | none | 1 | 1 |
| 2 (`6..9`) | `6` | `8` | 1 | 1 |
| 3 (`9..12`) | none | none | 0 | 0 |

*Table 1. Page sharing across overlapping batches `[5, 1, 5, 6, 0]` and `[0, 8, 1]` after earlier cancellations.*

## The cost of random access

Sharing a decode helps when batches hit the same page. Under truly random access, lookups remain bounded by the size of a single page. For 20,000-row pages of a Parquet table `orders`, fetching one row from a whole uncompressed page reads 160 KB of values to keep 8 bytes of `amount`, or 12 MB to keep 600 bytes of a wide `note` column.

A window of *W* uniformly random positions over *P* pages averages *W / P* hits per page. Among the pages touched at least once, the Poisson approximation gives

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

A small window changes almost nothing: 2,048 random rows touch about 2,007 distinct pages, keeping read amplification near the single-row worst case. Cutting bytes per row tenfold takes a window of half a million rows, which visits nearly every page in the column. Holding the values alone for all 50,000 pages requires 8 GB for `amount` and 600 GB for `note`. When the window is much smaller than the page count, random access stays bound by page size.

## Joins, indexes, and training

Late materialization across a join avoids carrying wide columns through a hash table. A query scans the filter columns, the join keys, and a virtual position column carrying each row's 64-bit address, runs the join, and fetches wide columns such as `note` only for surviving rows. Optimizer rules in the [DataFusion](../engines/datafusion.md) and [DuckDB](../engines/duckdb.md) adapters (the code connecting ScanDAL to each host) can rewrite an inner join on a single equality with the position column of an unfiltered scan into a position-gather operator, preserving order within each input batch and dropping null or deleted addresses.

External indexes store `(position, revision)` pairs beside their own search structure. Direct filters on the position column, such as `WHERE pos IN (...)`, narrow an ordinary scan through [`Query::rows`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs). To reject stale entries, the host supplies the saved revision token when opening the table, before joining index hits through `Gather`.

Training loops know their shuffled row order before an epoch starts. The host can announce several shuffled batches ahead through [`Take`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs) (the DataFusion adapter's stream wrapper for `Gather`) and submit another whenever one finishes. `Gather` then shares reads and decodes across that window while still returning rows in the shuffled order.

## Limitations

`Gather` delivers batches strictly in announcement order. A slow page in the oldest batch therefore holds back completed batches behind it, even when the host could process them out of order. The SQL join operators also use little lookahead: DataFusion's position-join operator announces one upstream batch at a time, while DuckDB's take operator overlaps one batch ahead per *worker* (one of the host's threads running the scan) and falls back to synchronous delivery when a downstream sink requires DuckDB's batch-indexed output order.

---

Source: [`gather/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs), [`files.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/files.rs), [`take.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs), [`position.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/position.rs).
