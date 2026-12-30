# How a scan runs

A ScanDAL scan has no sequence of phases. Opening files, pruning row groups, testing filters and decoding output run concurrently on the same host threads. Whenever a worker asks for work, we pick whichever step advances the scan next, pricing optional work against a live model of the storage link. That design depends on a strict boundary between formats, the host engine and ScanDAL.

## Who does what

A file format describes one object as an immutable tree, called a *plan*, naming its row layout, byte spans, facts about values and synchronous decoders ([Plans](plans.md)). A table format assembles many such files with their manifests, schema evolution and deletes into the same tree. Neither may perform I/O, start threads or decide which optional metadata to read. A format only says what is in the data and how to parse or decode it once bytes arrive.

The host is the engine or application running the scan, such as DataFusion, DuckDB or Polars. It supplies the query, worker threads, a memory budget and a monotonic nanosecond clock, and executes the reads ScanDAL requests. The host may not reorder filters, merge reads or choose how far to read ahead. Keeping policy out of the adapter gives every engine the same scheduling behaviour.

ScanDAL makes every decision between the plan and the output: which files and row groups to drop, which optional metadata to fetch, which filter to run first, how to shape reads and when to decode each page. In return, it knows nothing about any file format. It performs no I/O, issues no syscalls, spawns no threads and never reads a clock. Every external resource crosses the boundary through explicit host calls.

## From open to batch

To trace a scan from start to finish, consider a table `orders` stored as daily Parquet files on object storage, with 1,000,000-row groups, 20,000-row pages and columns `day`, `status` (dictionary-encoded), `customer`, `amount` and a wide `note`:

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

When the host calls `Scan::open`, the format has already lowered `orders` into a directory of unopened files with partition values or catalog statistics. Because the query ignores `note`, that column is never bound. Each file gets a fixed address slot so row addresses stay stable while footers stay unread ([Plans](plans.md)). Every row starts undecided (`maybe`) per condition, and judging a condition against facts yields *evidence*: `in`, `out` or `maybe` ([The evidence lattice](evidence.md)). On an unbounded scan, `Scan::open` checks those resident directory facts and settles files outside `2026-03-14` as `out` before any worker steps.

Surviving files open lazily as workers admit them. For each file, Parquet names a read at the end of the object, the host fetches those bytes, and the format parses the footer synchronously. We check row-group statistics from the footer before touching any data page. Row groups whose `status` bounds exclude `'refunded'` drop at once, and those whose `day` bounds equal `2026-03-14` with no nulls settle `day` as `in`, leaving `day`'s pages unread.

Inside each surviving row group, Parquet exposes the data chunks alongside optional metadata: the `status` dictionary page, a Bloom filter, page statistics and an offset index. We price each option in nanoseconds against reading the column directly, using the storage speed observed so far ([One price for every decision](cost.md)). Checking `status`'s dictionary page usually pays. The format parses its entries, and we test `'refunded'` once per entry, dropping the row group if absent or reducing exact filtering to integer codes.

While `status` is in flight, we decide whether `customer` and `amount` should ride along ([I/O scheduling](io.md)). Small projected columns whose expected wait saving outweighs wasted bandwidth queue passively. Their bytes land without waking a decoder, and rejected stretches discard them undecoded.

Inside a file, we divide rows into *stretches*, contiguous ranges whose filters settle independently, while columns decode in their own *pages*. Stretches and pages rarely align, because a dictionary-coded filter column packs far more rows per page than a wide projected column. Each projected page waits until every stretch touching it has settled, then decodes once for the union of their surviving rows, or skips decoding if none survive ([Decoding](decoding.md)). Format codecs write directly into host-allocated buffers. Once a stretch's projected pages land, we slice surviving rows into output *batches* and release each page when its last stretch retires ([Memory and caching](memory.md)).

## Concurrency and price

After `Scan::open`, no stage waits for an earlier stage across the table to finish. Opening file 5, testing `status` on file 2 and decoding `customer` for file 1 share one lock-free work queue ([Dividing work between workers](workers.md)). Each `Worker::step` pops a ready batch if one is waiting, admits the next file or stretch when queued reads run low, or claims a unit from the queue. Keeping every task in one pool prevents a slow file from stalling the scan and bounds resident metadata.

A task that needs unread bytes or an undecoded page does not block its worker. It attaches a continuation to each missing input and returns so the worker can take other work, or report `Progress::Idle` if nothing else is ready. Only the first task to request an empty byte range registers a read; later tasks wait on the same slot. A shared dictionary or page is therefore read and decoded once, even though its consumers know nothing about one another. When the host calls `Scan::next_read`, we merge adjacent waiting ranges into one read, and completing it wakes the waiting continuations.

```mermaid
sequenceDiagram
    participant W as Host worker
    participant S as ScanDAL
    participant R as Host reader
    W->>S: worker.step(clock)
    alt Ready batch
        S-->>W: Progress::Output(batch)
    else Missing input
        Note over S: Attach continuation to missing slots
        S-->>W: Progress::Continue or Progress::Idle
    end
    R->>S: scan.next_read(now)
    Note over S: Merge waiting spans into one read
    S-->>R: Some(read)
    R->>S: read.complete_timed(sent, clock, bytes)
    Note over S: Update link, fill slots, wake ready work
```

The same live link model governs planning and I/O together. From completed reads, ScanDAL estimates storage latency, throughput and useful concurrency, and prices every optional choice in expected nanoseconds ([One price for every decision](cost.md), [I/O scheduling](io.md)). Buying optional metadata, ordering filters, fetching projected columns early and coalescing gaps all share that single currency. As the estimate adapts, the same scan bridges wide gaps on object storage and stays selective on a local disk, with no format-specific rules or tuned constants.

## Why the core is sans-I/O

Keeping I/O, threads and clocks out of the core lets one engine run unchanged inside hosts with incompatible execution models. DataFusion drives it from Tokio streams over `object_store`. DuckDB drives it from its pipeline threads, running local reads inline and remote reads on an async pool. Polars runs it behind its streaming engine. Because ScanDAL owns no threads or runtime, it never competes for host cores or forces an async runtime onto a synchronous engine.

The same boundary makes the scheduler testable as a pure state machine. Our tests drive real scans in a single-threaded simulator with a virtual clock, varying worker interleavings, read completion order, memory limits and injected failures ([Testing](../extend/testing.md)). One seed replays any failing schedule deterministically.

The cost of a sans-I/O core sits in each host adapter. A host cannot await a stream of batches. It must manage worker seats, latch wake notifications without calling back into the scan, pull reads with `Scan::next_read`, report timings with `complete_timed` and export batches into its own format ([Embed it in an engine](../extend/engine.md)). Transport retries and cancelling reads already under way stay with the host as well; after `Scan::cancel` or drop, queued work is discarded and late bytes are dropped on arrival. We pay that wiring once per host so every format and scheduling decision above it is shared.

Source: [`format.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs), [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`scheduler/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs).
