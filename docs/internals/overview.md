# How a scan runs

ScanDAL is a library that reads tables for other programs. We call the program it runs inside the *host*: a query engine such as DuckDB or DataFusion, or an application with no SQL at all, such as a training loop that reads batches of rows. The host hands ScanDAL a query over some files, and ScanDAL returns the rows that pass the filter, with the columns the query asked for.

Most of the work in between is a matter of order. Catalog statistics can rule out a file before we open it. In the files that remain, we'd like to test the filter before reading the wide columns. But one file's filter can run while another file is still being opened, and it's often worth reading a column before we know that any of its rows survive. ScanDAL makes these choices while the scan runs, from what it has measured so far. It can do so because three parties divide the work strictly: the format, the host and ScanDAL.

## Who does what

A *format* describes its files. For each file, its reader gives ScanDAL a *plan*: a tree that says how the rows are laid out, which bytes hold each column, what is known about the values, and which function decodes them ([Plans](plans.md)). A table format such as Iceberg describes a whole table in the same way, with the files, their deletes and the changes to the schema. Neither performs I/O or starts threads, and neither decides whether an optional index is worth reading.

The host supplies the query and the resources: the threads, the memory budget, the clock and the means to read bytes. ScanDAL asks for a range of bytes, and the host fetches it in its own way. What the host doesn't do is reorder filters, merge reads or choose how far to read ahead. The code that connects ScanDAL to a particular host is that host's *adapter*. There is a DuckDB adapter, a DataFusion adapter and a Polars adapter, and all three leave scan scheduling to ScanDAL.

ScanDAL makes the decisions between the two: which files and groups of rows to skip, which optional metadata to read, which part of the filter to test first, how to shape the reads and when to decode each *page* (Parquet's word for the smallest piece of a column decoded on its own; other formats have their own). It knows nothing about any particular format, and it takes its threads, its bytes and even the time from the host.

## From open to batch

To trace a scan from start to finish, consider a table `orders` stored as daily Parquet files on object storage, with row groups of 1,000,000 rows, data pages of 20,000 rows, and columns `day`, `status` (entirely dictionary-encoded), `customer`, `amount` and a wide `note`:

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

When the host opens the scan, it passes a plan listing the files in `orders` and any facts already in memory, such as partition values or catalog statistics. Because the query ignores `note`, ScanDAL requests no separate read for it. Each file receives a fixed range of row numbers so row positions stay stable while footers remain unread ([Plans](plans.md)). We split the `WHERE` filter into *conditions* joined by `AND`. Every row starts at `maybe`, and judging a condition against known facts yields *evidence*: a verdict of `in`, `out` or `maybe` on those rows ([The evidence lattice](evidence.md)). With no `LIMIT`, opening the scan checks those file-level facts and marks files whose bounds exclude `2026-03-14` as `out` before any thread runs.

The host's threads run the scan as *workers*, opening surviving files on demand. For each unread footer, the host fetches the tail bytes Parquet requests and the Parquet reader parses the footer synchronously. We check row-group statistics before requesting data pages. Row groups whose `status` bounds exclude `'refunded'` drop at once, and those whose `day` bounds equal `2026-03-14` with no nulls prove `day` is `in`, so `day` needs no read.

Inside a surviving row group, Parquet exposes the column chunks alongside the `status` dictionary and any Bloom filter, page statistics and offset index. We price optional reads in expected nanoseconds against the work they could save, using observed storage speed ([One price for every decision](cost.md)). Here we request the adjacent `status` dictionary and codes together. The Parquet reader parses the entries, and ScanDAL tests `'refunded'` once per entry before filtering on integer codes.

While scheduling `status`, we decide whether to fetch `customer` and `amount` alongside it ([I/O scheduling](io.md)). When read capacity is spare and the wait we expect to save outweighs the time wasted on empty pages, we can queue those output columns without waking a decoder when their bytes arrive. Pages with no surviving rows are discarded undecoded.

Inside a file, we divide rows into *stretches*, contiguous ranges whose filters are evaluated independently, while each column decodes in its own pages. Stretches follow one column's page boundaries, so other columns' pages can cross them. Each output-only page waits until every stretch touching it finishes filtering, then decodes for the union of their surviving rows, or skips decoding if none survive ([Decoding](decoding.md)). Decoders that accept the host's allocator write directly into its buffers. Once a stretch's output pages arrive, we slice surviving rows into *batches* (rows handed to the host at once) and release each page when its last stretch finishes ([Memory and caching](memory.md)).

## Concurrency and price

Once open, this query needs no barrier across the table. Opening file 5, testing `status` on file 2 and decoding `customer` for file 1 share one lock-free work queue ([Dividing work between workers](workers.md)). Each time a worker calls `Worker::step`, ScanDAL returns a ready batch if one is waiting, starts a file or stretch when the scan needs more work, or claims a task from the queue. Workers advance other files while one waits for bytes.

A task needing unread bytes or an undecoded page never blocks its worker. It leaves a note on each missing input and returns so the worker takes other work or reports idle (`Progress::Idle`). Only the first task needing a byte range queues a read; later ones share it, and tasks sharing a dictionary or page reuse its result while it stays in memory. When ready for I/O, the host pulls the next read via `Scan::next_read`, merging nearby waiting byte ranges into one request. Completing it with `Read::complete_timed` stores the bytes and wakes tasks whose last missing input has arrived.

```mermaid
sequenceDiagram
    participant W as Host worker
    participant S as ScanDAL
    participant R as Host I/O
    W->>S: worker.step(clock)
    alt Ready batch
        S-->>W: Ok(Progress::Output(batch))
    else Missing input
        Note over S: Record waiting task on missing inputs
        S-->>W: Ok(Progress::Continue)
    end
    R->>S: scan.next_read(now)
    Note over S: Merge waiting byte ranges into one read
    S-->>R: Some(read)
    R->>S: read.complete_timed(sent, clock, bytes)
    Note over S: Update storage estimate, store bytes, wake ready tasks
```

One running estimate of the storage's latency, throughput and useful concurrency governs both planning and I/O. ScanDAL updates this estimate from completed reads and uses it to price every optional step in expected nanoseconds ([One price for every decision](cost.md), [I/O scheduling](io.md)). Fetching optional metadata, ordering filters, reading output columns early and merging nearby byte ranges across gaps all share that single currency. As the estimate adapts, the same scan can bridge wide gaps on object storage and stay selective on a local disk, with no format-specific rules or tuned constants.

## Why ScanDAL is sans-I/O

A *sans-I/O* library performs no network or disk calls itself. Keeping I/O, threads and clocks out of ScanDAL lets one library run unchanged inside hosts with incompatible execution models. DataFusion drives it from Tokio streams over local files or an object store. DuckDB drives it from its pipeline threads, running local reads inline and using an async pool for remote reads when available. Polars runs it behind its streaming engine. Because ScanDAL owns no threads or runtime, it never competes for host cores or forces an async runtime onto a synchronous engine.

The same boundary makes scheduling testable as a pure state machine. Our tests drive real scans in a single-threaded simulator with a virtual clock, varying worker interleavings, read completion order, memory limits and injected failures ([Testing](../extend/testing.md)). With the same setup, one seed replays a simulated schedule deterministically.

The cost of a sans-I/O design sits in each host's adapter. ScanDAL exposes no stream of batches to await. The host must manage its worker threads, record wake-up notifications without calling back into ScanDAL, pull reads with `Scan::next_read`, report each completed read with its timing and export batches into its own format ([Embed it in an engine](../extend/engine.md)). Transport retries and cancelling in-flight reads stay with the host too; after a scan is cancelled or dropped, ScanDAL discards queued work and drops late bytes. We pay that wiring once per host so every format and scheduling decision above it is shared.

Source: [`format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`scheduler/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs).
