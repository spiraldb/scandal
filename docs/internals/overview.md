# How a scan runs

A ScanDAL scan has no sequence of phases. Opening files, pruning row groups, testing filters, and decoding output run concurrently on the same workers; whenever a worker asks for work, we pick whichever operation advances the scan next. Three actors share the job: a format describes layouts, metadata spans, facts about values, and synchronous decoders without I/O; a host supplies workers, reads, a memory budget, and a nanosecond clock; ScanDAL makes every pruning, scheduling, and decoding decision.

Consider `orders` stored as daily Parquet files on object storage, with 1,000,000-row groups, 20,000-row pages, and columns `day`, `status` (dictionary-encoded), `customer`, `amount`, and a wide `note`:

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

## Four units

Four units carry a scan: a *file*, a *stretch*, a *page*, and a *batch*. A *file* is one object, given a 2^40-row slot before its footer opens so addresses stay stable while opening stays lazy ([Plans](plans.md)). A *stretch* is a row range within a file whose filter settles independently, taken from the page boundaries of the filtered column with the fewest pages (or the fewest-page column when unfiltered) and subdivided only when idle workers can share row work without repeating reads or decodes. A *page* is one column's unit of decoding, such as a 20,000-row Parquet page or an unrefined chunk. A *batch* is an output slice returned to the host, capped at `batch_rows`, with row positions and a sequence number.

Stretches and pages need not align: a dictionary-coded filter column packs more rows per page than a wide projected column. Keeping them separate lets filters settle independently without decoding any output page twice.

## Opening, pruning, and filtering

When the host calls `Scan::open`, the format has lowered `orders` into a directory of unopened files with partition values or catalog statistics; `note` is never bound. Each row starts undecided (`maybe`) per conjunct, and judging a conjunct against facts yields *evidence*: `in`, `out`, or `maybe` ([The evidence lattice](evidence.md)). On an unbounded scan, the engine checks resident directory facts inside `Scan::open`, settling files outside `2026-03-14` as `out` before any worker steps. Remaining files open when admitted: the format names a suffix read (up to 64 KB when length is unknown), the host fetches it, and the format parses the footer synchronously. The engine checks footer statistics first, dropping row groups whose `status` bounds exclude `'refunded'` and settling `day` as `in` when its bounds match with no nulls, so `day`'s pages are never read.

For each surviving row group, Parquet exposes `status`, `customer`, and `amount` alongside optional cold metadata: `status`'s dictionary page, a Bloom filter, a Column Index, and an Offset Index refining chunks into 20,000-row pages. We price each option in nanoseconds against reading the column directly via a live link model ([One price for every decision](cost.md)). Checking `status`'s dictionary page usually wins: the host reads it, the format parses its entries, and the engine tests `'refunded'` once per entry, dropping the row group if absent or reducing exact filtering to integer codes. In our Parquet tests, a 600,000-row file of even integers with a Bloom filter settles `key = 101` (inside min and max) with zero pages decoded.

While scheduling `status`, we decide whether `customer` and `amount` ride along ([I/O scheduling](io.md)). When wait saved on surviving stretches beats transfer risked on empty ones, their spans queue passively: bytes land without waking a decoder, and rejected stretches drop them undecoded. Wide columns like `note` wait.

## Decoding once per page and stopping early

A stretch settles once every conjunct moves its rows to `in` or `out`. Each projected page counts down unsettled rows across intersecting stretches. When that count hits zero, every touching stretch has settled, and the engine schedules one decode for the union of surviving rows (or skips the page if empty), reusing filter-decoded pages and pricing an unbought Offset Index when sparse rows survive in a coarse chunk. Format codecs decode synchronously into host-allocated buffers ([Decoding](decoding.md)). Once all projected pages for a stretch land, the engine slices survivors into batches up to `batch_rows`, enqueueing them immediately when unordered or publishing in address order when ordered. Each page counts referencing stretches and drops its decoded data and read buffers when the last retires ([Memory and caching](memory.md)).

Under a `LIMIT`, stretches join survivor counts in address order. Once a prefix suffices, we set a row cutoff, remove queued spans past it before a reader pulls them, and settle the unexplored suffix in one step. That zeroes the unsettled-row counter on straddling pages, letting them decode immediately for the prefix without opening later pages or files. One scheduler test verifies this on two 12-row files with 4-row filter pages and a straddling 9-row projected page: under `LIMIT 2`, the scan returns `[0, 1]` with one page per column and never opens the second filter page or second file. On `Scan::cancel` or drop, we discard queued work, return `None` from `next_read`, and wake parked workers with the error; reads already in flight are counted as abandoned and dropped on arrival.

## Nobody waits

All runnable CPU work shares one lock-free queue ([Dividing work between workers](workers.md)): opening file 5, testing `status` on file 2, and decoding `customer` for file 1 compete for the same workers. Each `Worker::step` pops a ready batch, admits the next file or stretch when reads run low, or claims a unit from the queue and republishes the rest.

```mermaid
sequenceDiagram
    participant W as Host worker
    participant S as ScanDAL
    participant R as Host reader
    W->>S: worker.step(clock)
    alt Ready batch
        S-->>W: Progress::Output(batch)
    else Missing input
        Note over S: Subscribe continuation to missing slots
        S-->>W: Progress::Continue or Progress::Idle
    end
    R->>S: scan.next_read(now)
    Note over S: Prune needs, merge spans, charge memory
    S-->>R: Some(read)
    R->>S: read.complete_timed(sent, clock, bytes)
    Note over S: Update link, fill slots, wake ready work
```

When a unit needs unread bytes or an undecoded page, it subscribes a continuation with a missing-input counter to each missing slot and returns; only the first subscriber to an empty byte slot queues its span. The worker takes other work or returns `Progress::Idle` after arming its wake callback. The host calls `Scan::next_read` when ready for I/O, and the last landing re-enqueues the continuation and wakes a worker.

## Why the engine is sans-I/O

ScanDAL spawns no threads, tasks, or runtimes, issues no syscalls, and never reads a clock; waits cross through `Progress::Idle`, `Scan::next_read`, and explicit nanosecond timestamps. One core therefore runs in three distinct hosts: DataFusion on Tokio streams and `object_store`, DuckDB on its pipeline threads with inline local reads and an async remote pool, and Polars behind its streaming engine. Tests drive the same scan in a single-threaded deterministic simulator with a virtual clock, varying interleavings, completion order, memory limits, and read failures; one seed replays the exact schedule ([Testing](../extend/testing.md)).

The cost sits in each host adapter. A host cannot await batches: it manages worker seats, latches wakeups without re-entering the scan, drives `next_read` and `more_reads`, supplies timestamps, exports batches, and handles transport retries and in-flight cancellation ([Embed it in an engine](../extend/engine.md)). We pay that wiring once per host so every format and scheduling decision above it is shared.

Source: [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`execution.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution.rs), [`scheduler/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs), [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs).
