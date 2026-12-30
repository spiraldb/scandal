# How a scan runs

ScanDAL is a library that reads tables for other programs. We call the program it runs inside the *host*: a query engine such as DuckDB or DataFusion, or an application with no SQL at all, such as a training loop that reads batches of rows. The host hands ScanDAL a query over some files, and ScanDAL returns the rows that pass the filter, with the columns the query asked for.

Most of the work in between is a matter of order. A file has to be opened before its filter can be tested, and a filter should be tested before the wide columns are read. But one file's filter can run while another file is still being opened, and it's often worth reading a column before we know that any of its rows survive. ScanDAL makes these choices while the scan runs, from what it has measured so far. It can do so because three parties divide the work strictly: the format, the host and ScanDAL.

## Who does what

A *format* describes its files. For each file, its reader gives ScanDAL a *plan*: a tree that says how the rows are laid out, which bytes hold each column, what is known about the values, and which function decodes them ([Plans](plans.md)). A table format such as Iceberg describes a whole table in the same way, with the files, their deletes and the changes to the schema. Neither performs I/O or starts threads, and neither decides whether an optional index is worth reading.

The host supplies the query and the resources: the threads, the memory budget, the clock and the means to read bytes. ScanDAL asks for a range of bytes, and the host fetches it in its own way. What the host doesn't do is reorder filters, merge reads or choose how far to read ahead. The code that connects ScanDAL to a particular host is that host's *adapter*. There is a DuckDB adapter, a DataFusion adapter and a Polars adapter, and they all get the same scheduling because none of them contains any.

ScanDAL makes the decisions between the two: which files and row groups to skip, which optional metadata to read, which filter to test first, how to shape the reads and when to decode each page. It knows nothing about any particular format, and it takes its threads, its bytes and even the time from the host.

## From open to batch

To trace a scan from start to finish, consider a table `orders` stored as daily Parquet files on object storage, with 1,000,000-row groups, 20,000-row pages and columns `day`, `status` (entirely dictionary-encoded), `customer`, `amount` and a wide `note`:

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

When the host calls `Scan::open`, the host already has a plan for `orders` in the form of a directory with partition values or catalog statistics. Because the query ignores `note`, that column is never bound. Each file gets a fixed address slot so row addresses stay stable while footers stay unread ([Plans](plans.md)). Every row starts undecided (`maybe`) per condition, and judging a condition against facts yields *evidence*: `in`, `out` or `maybe` ([The evidence lattice](evidence.md)). On an unbounded scan, `Scan::open` checks those resident directory facts and settles files whose bounds exclude `2026-03-14` as `out` before any worker steps.

Workers open surviving files lazily as they admit them. For each unread footer, the host supplies the tail bytes Parquet requests and the format parses the footer synchronously. We check row-group statistics from the footer before decoding data pages. Row groups whose `status` bounds exclude `'refunded'` drop at once, and those whose `day` bounds equal `2026-03-14` with no nulls settle `day` as `in`, so we need no read for `day`.

Inside each surviving row group, Parquet exposes the data chunks alongside the `status` dictionary and any Bloom filter, page statistics and offset index. We price optional reads in nanoseconds against the work they could save, using the storage speed observed so far ([One price for every decision](cost.md)). Here the dictionary and codes are adjacent, so we request them together. The format parses the entries, and we test `'refunded'` once per entry, then filter on integer codes.

When scheduling the `status` read, we decide whether `customer` and `amount` should ride along ([I/O scheduling](io.md)). With spare read capacity, we can queue projected pages passively when the expected wait saving outweighs the wasted work. Their bytes land without waking a decoder, and pages with no survivors need no decoding.

Inside a file, we divide rows into *stretches*, contiguous ranges whose filters settle independently, while columns decode in their own *pages*. Stretches follow the page boundaries of one column, so other columns' pages can cross them. Each page needed only for projection waits until every stretch touching it has settled, then decodes for the union of their surviving rows, or skips decoding if none survive ([Decoding](decoding.md)). Format codecs write directly into host-allocated buffers. Once a stretch's projected pages land, we slice surviving rows into output *batches* and release each page when its last stretch retires ([Memory and caching](memory.md)).

## Concurrency and price

After `Scan::open`, this query needs no barrier across the table. Opening file 5, testing `status` on file 2 and decoding `customer` for file 1 share one lock-free work queue ([Dividing work between workers](workers.md)). Each `Worker::step` pops a ready batch if one is waiting, admits a file or stretch when the scan needs more work, or claims a unit from the queue. Workers can advance other files while one waits for bytes.

A task that needs unread bytes or an undecoded page does not block its worker. It attaches a continuation to each missing input and returns so the worker can take other work, or report `Progress::Idle` if nothing else is ready. Only the first subscriber to an empty byte slot registers a read. Tasks sharing a dictionary or page reuse its result while the slot is live. When the host calls `Scan::next_read`, we can merge nearby waiting ranges into one read. Completing it wakes continuations whose last input has arrived.

```mermaid
sequenceDiagram
    participant W as Host worker
    participant S as ScanDAL
    participant R as Host reader
    W->>S: worker.step(clock)
    alt Ready batch
        S-->>W: Ok(Progress::Output(batch))
    else Missing input
        Note over S: Attach continuation to missing slots
        S-->>W: Ok(Progress::Continue)
    end
    R->>S: scan.next_read(now)
    Note over S: Merge waiting spans into one read
    S-->>R: Some(read)
    R->>S: read.complete_timed(sent, clock, bytes)
    Note over S: Update link, fill slots, wake ready work
```

The same live link model governs planning and I/O together. From completed reads, ScanDAL estimates storage latency, throughput and useful concurrency, and prices optional work in expected nanoseconds ([One price for every decision](cost.md), [I/O scheduling](io.md)). Buying optional metadata, ordering filters, fetching projected columns early and coalescing gaps all share that single currency. As the estimate adapts, the same scan can bridge wide gaps on object storage and stay selective on a local disk, with no format-specific rules or tuned constants.

## Why the core is sans-I/O

Keeping I/O, threads and clocks out of the core lets one engine run unchanged inside hosts with incompatible execution models. DataFusion drives it from Tokio streams over `object_store`. DuckDB drives it from its pipeline threads, running local reads inline and using an async pool for remote reads when available. Polars runs it behind its streaming engine. Because ScanDAL owns no threads or runtime, it never competes for host cores or forces an async runtime onto a synchronous engine.

The same boundary makes the scheduler testable as a pure state machine. Our tests drive real scans in a single-threaded simulator with a virtual clock, varying worker interleavings, read completion order, memory limits and injected failures ([Testing](../extend/testing.md)). With the same setup, one seed replays a simulated schedule deterministically.

The cost of a sans-I/O core sits in each host adapter. The core exposes no stream of batches to await. The host must manage worker seats, latch wake notifications without calling back into the scan, pull reads with `Scan::next_read`, report timings with `complete` or `complete_timed` and export batches into its own format ([Embed it in an engine](../extend/engine.md)). Transport retries and cancelling reads already under way stay with the host as well; after `Scan::cancel` or drop, queued work is discarded and late bytes are dropped on arrival. We pay that wiring once per host so every format and scheduling decision above it is shared.

Source: [`format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`scheduler/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs).
