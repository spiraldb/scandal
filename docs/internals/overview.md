# How a scan runs

Most scan engines run fixed phases: list files, read footers, prune row groups, scan filters, decode output, and emit batches. Stepping phase by phase stalls behind object-storage round trips, while eager prefetching transfers columns a filter or `LIMIT` would have dropped.

ScanDAL has no sequence of phases. Files open, filters run, and output pages decode concurrently; each time a worker asks for work, the engine picks whatever advances the scan next.

Three actors share the job. A format implements [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) (or a table format above it) to describe layouts, metadata spans, and synchronous decoders without touching storage. A host supplies workers, storage reads, a memory budget, and a monotonic nanosecond clock. ScanDAL sits between them and makes every pruning, scheduling, and decoding decision.

Take a table `orders` stored as daily Parquet files on object storage, with 1,000,000-row groups, 20,000-row pages, and columns `day`, `status` (dictionary-encoded), `customer`, `amount`, and a wide `note`:

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

## Four units: file, stretch, page, batch

Later pages use four names:

| Unit | What it covers | Why it is separate |
| --- | --- | --- |
| File | One object, given a `2^40`-row slot before its footer opens | Keeps opening lazy with stable addresses |
| Stretch | A row range whose filter settles independently ([`Stretch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs)) | Lets settled rows decode while later ranges filter |
| Page | One column's unit of decoding, with its own byte spans and codec | Matches the format's compression and encoding boundaries |
| Batch | Output returned to the host ([`Batch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/batch.rs)), capped at `batch_rows`, with row positions and a sequence number | Matches the host's vector size and ordering contract |

Stretches and pages need not align. On open, the engine builds stretches from the filtered column with the fewest pages (or the fewest-page column when unfiltered), and splits a stretch further when idle workers can share row work without repeating reads or decodes. A dictionary-coded column also packs more rows per page than a wide column, so several stretches often overlap one page. Keeping stretches separate from pages lets filters settle independently without decoding any page twice.

## Opening files and dropping what cannot match

The host binds the query via [`Scan::open`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), passing the filter, projection, ordering, and any `LIMIT`. The format has already lowered the directory into unopened file nodes, with partition values or catalog statistics on the directory (see [Describing files as plans](plans.md)).

Inside `Scan::open`, the engine judges the filter against those resident facts first. Every row starts as `maybe` per conjunct, and facts move rows to `in` or `out` (see [The evidence lattice](evidence.md)). If `orders` carries partition values on `day`, every file except `2026-03-14` settles as `out` immediately and drops out before any worker steps.

Remaining files stay closed until the admission frontier reaches them. When a worker opens a file, the format names its footer span (on a cold object store with unknown length, a suffix read fetches length and trailer in one round trip). The host reads those bytes; the format parses the footer synchronously into row groups and footer statistics.

Before building column recipes, the engine checks those footer statistics. Any row group whose `status` bounds exclude `'refunded'` is skipped untouched. In surviving row groups of `2026-03-14`, `day` has `min = max = 2026-03-14` with no nulls, settling `day = DATE '2026-03-14'` as `in`. The engine drops `day` from the work list so its pages are never read, and never binds `note`.

## Buying page metadata and testing `status`

For each surviving row group, the format exposes `status`, `customer`, and `amount` with optional cold metadata: Bloom filters, a Column Index, an Offset Index refining a chunk into 20,000-row pages, and `status`'s dictionary page. The format names where those bytes live and how to parse them; it never decides whether to read them.

The engine prices each option in nanoseconds against reading the column directly, using a live link model fitted from completed reads (see [One price for every decision](cost.md)). Checking `status`'s dictionary page first is usually cheap: the host fetches it and the format decodes its entries synchronously. If `'refunded'` is absent, the row group settles as `out` with zero code pages read; otherwise, a single pass over the dictionary yields a bitmask so exact evaluation tests integer codes rather than strings.

If the row group stays `maybe`, the engine prices a Bloom filter or Column Index by the same rule. When a Column Index wins, the host fetches it, the format parses the page bounds, and the engine settles non-matching 20,000-row pages as `out`. Only remaining `maybe` rows test `status` codes.

## Letting output columns ride along

On object storage, waiting for `status` to settle before fetching `customer` and `amount` adds a round trip to every surviving stretch. Because the engine sees pending filter reads, projected columns, and link latency together, it decides while scheduling `status` whether `customer` and `amount` should ride along (see [I/O scheduling](io.md)).

When expected wait saved on surviving stretches beats transfer risked on empty ones, the engine registers `customer` and `amount` as passive byte fetches alongside `status`. Their bytes land in their page slots without waking a decoder; rejected stretches drop those bytes untouched at zero decode cost. Projecting `note` instead would invert that balance, so `note` waits until `status` settles.

## Decoding what survives, once per page

A stretch settles once every conjunct has moved all its rows to `in` or `out`. Each output page counts down its remaining unsettled rows as overlapping stretches settle. Once that counter hits zero, every stretch touching the page has settled; the engine takes the union of their surviving rows and schedules one decode, or skips the page if the union is empty.

A page already decoded for a filter is reused directly if also projected. When a coarse chunk still has an unbought Offset Index and only sparse rows survived, the engine prices fetching it first so the format reads and decodes only hit 20,000-row pages. Format codecs decode synchronously into buffers from the host's allocator (see [Decoding](decoding.md)).

## Delivering batches and retiring pages

Once every projected page covering a stretch has landed, the engine slices each column to the stretch's survivors, evaluates projected expressions, and splits the output into batches up to `batch_rows`. Unordered scans enqueue batches immediately. Ordered scans still filter and decode out of order across stretches, then publish completed batches in row-address order.

Each page also counts how many stretches still reference it. When the last stretch retires, the engine drops the decoded page and its input buffers, returning credit to the host's memory bank (see [Memory, caching, and cancellation](memory.md)).

## When the consumer stops early

A scan stops early in two ways, and lazy read pulling keeps both cheap.

With a `LIMIT`, stretches join surviving counts in address order. Once a prefix covers the limit, the engine sets a row cutoff, removes queued spans past it before any reader pulls them, and settles the unexplored suffix in one step. Settling that suffix frees any straddling page to decode immediately for the rows before the limit, and later files never open.

When a consumer stops without a `LIMIT`, such as a cancelled query or closed downstream operator, the host calls `Scan::cancel` or drops `Scan`. The engine marks the scan ended, discards queued CPU work, returns `None` from future pulls, and wakes parked workers to return the cancellation error. ScanDAL does not abort reads already in flight on the host's transport; late completions are counted as abandoned and dropped safely.

## Nobody waits

The whole scan runs on one non-blocking loop between host workers, ScanDAL, and host readers.

```mermaid
sequenceDiagram
    participant W as Host worker
    participant S as ScanDAL
    participant R as Host reader
    W->>S: worker.step(clock)
    alt Ready output
        S-->>W: Progress::Output(Batch)
    else Missing bytes or page
        Note over S: Subscribe continuation to Slot; worker stays free
        S-->>W: Progress::Continue or Progress::Idle
    end
    R->>S: scan.next_read(now)
    Note over S: Drop cancelled needs, coalesce spans, charge memory
    S-->>R: Some(Read)
    R->>S: read.complete_timed(sent, clock, bytes)
    Note over S: Update link, fill Slots, push ready work, ring worker
```

All runnable CPU work sits in one lock-free queue, [`Cursor`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs), driven by [`Scheduler`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs) (see [Dividing work between workers](workers.md)). Opening file 5, testing `status` on file 2, and decoding `customer` for file 1 share that queue. Each `Worker::step` pops ready output if queued, admits the next file or stretch when reads run low, or claims one unit from `Cursor` and republishes the rest.

When a unit needs unread bytes or an undecoded page, it subscribes a continuation with a missing-input counter to each missing slot and returns immediately. The worker never blocks: it takes other runnable work, or returns `Progress::Idle` after arming its wake callback. Only the first subscriber to an empty byte slot registers that span as pending.

When the host can start I/O, it calls `Scan::next_read`. Only then does ScanDAL drop cancelled needs, coalesce adjacent spans on the same object revision, charge memory, and return a `Read`. When storage returns, `Read::complete_timed` updates the link model, slices the buffer into each slot, and decrements waiting continuations; the last landing pushes the work onto `Cursor` and rings a parked worker.

## Why the engine is sans-I/O

ScanDAL spawns no threads, tasks, or runtimes, issues no syscalls, and never reads the clock. Every wait crosses the boundary through `Progress::Idle`, `Scan::next_read`, and explicit nanosecond timestamps.

Two capabilities follow. First, one core embeds into three incompatible hosts: DataFusion steps workers from async Tokio streams over `object_store` futures, DuckDB steps them on its own threads with inline local reads and an async pool for remote storage, and Python Polars drives the loop behind a streaming source. Second, tests run the real `Scan` in a single-threaded deterministic simulator with a virtual clock, varying interleavings, completion order, memory pressure, and read failures (see [Testing](../extend/testing.md)). One seed replays the exact schedule.

The cost falls on each host adapter. A host cannot await a batch stream: it manages worker seats, latches wakeups without re-entering the scan, and feeds readers from `next_read` and `more_reads`. It also supplies timestamps, owns transport retries and in-flight cancellation, and converts output arrays to its own batch format (see [Embedding ScanDAL](../extend/engine.md)). That wiring is written once per host; every format reader and scheduling change above it is shared.
