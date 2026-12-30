# I/O scheduling

A filtered scan has to balance two competing costs. Waiting for filter columns to settle avoids fetching projected columns for empty pages, yet object storage charges tens of milliseconds per round trip. Decide late and waits serialize; read eagerly and the scan transfers columns a filter would have excluded. Local flash flips that balance, because a read returns in microseconds and wasted transfer costs more than another request.

ScanDAL handles both with one scheduler. Nothing is tuned for S3 or NVMe: the engine fits a live model of the link from completed reads, and hosts pull reads only when ready to start them.

## Riding a filter's wait

Take one 20,000-row Parquet page of `orders` on object storage:

```sql
SELECT customer, amount
FROM orders
WHERE day = DATE '2026-03-14' AND status = 'refunded'
```

Link speeds and selectivity below are assumptions: a 30 ms, 1 GB/s store (1 MB/ms, or 30 MB per round trip) and a clustered filter where one page in four has a match (`live = 0.25`). Suppose `day` has already been settled, the page's `status` codes take 20 KB, and `customer` and `amount` take 160 KB each. We compare them with projecting `note`, whose page takes 12 MB. Ignoring sub-millisecond CPU isolates the wire arithmetic:

| Strategy (assumed 30 ms, 1 GB/s, `live = 0.25`) | Rejected | Surviving | Expected time | Expected bytes |
| --- | --- | --- | --- | --- |
| `customer, amount`: wait for `status` | 30.0 ms | 60.3 ms | 37.6 ms | 100 KB |
| `customer, amount`: ride with `status` | 30.3 ms | 30.3 ms | 30.3 ms | 340 KB |
| `note` (12 MB): wait for `status` | 30.0 ms | 72.0 ms | 40.5 ms | 3.0 MB |
| `note` (12 MB): ride with `status` | 42.0 ms | 42.0 ms | 42.0 ms | 12.0 MB |

Notice the first two rows. For `customer` and `amount`, reading more than three times as many bytes still wins on wall time, because the 30 ms wait for `status` is already paid for. Carrying both small pages on the same round trip removes a second wait whenever rows survive, and empty pages pay no decode CPU because decoding waits until `status` settles. For `note`, transfer dominates and waiting wins on both time and bytes.

One rule covers both cases. A projected column rides as a companion in the filter's exposed wait when the wait it expects to save on surviving pages beats the transfer time it risks wasting on rejected pages ([`Trip::rides`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs)):

```text
live * remaining_wait > (1 - live) * transfer_time
```

Each companion subtracts its transfer time from `remaining_wait`, so small columns cannot pile on endlessly. On the 30 ms link, `customer` and `amount` ride while `note` waits. Change only the link to an assumed 0.1 ms, 3 GB/s NVMe drive. The transfer of `customer` now takes 0.053 ms, half as long as the wait it might hide, and three pages in four would waste it, so nothing rides. The same rule says yes on object storage and no on local flash.

<!-- FIGURE filtered-read-timeline: Horizontal timeline (0 to 75 ms) on an assumed 30 ms, 1 GB/s link at live = 0.25 with two pairs of bars. Top (customer, amount): waiting reads status (0..30.0 ms) then customer+amount on 25% of pages (30.0..60.3 ms, expected 37.6 ms); riding reads all three (0..30.3 ms, decode once status is known). Bottom (12 MB note): riding reads status+note (0..42.0 ms); waiting reads status then note on 25% (30.0..72.0 ms, expected 40.5 ms). Caption: Wire timelines for one filtered page at 25% survival. -->

## Pulled reads

Pushing reads into an async queue as soon as the planner finds them freezes choices early. Once queued outside the engine, a range can no longer merge with a neighbour discovered a millisecond later, and a `LIMIT` or late filter cannot quietly remove it.

ScanDAL holds pending needs in [`Reads`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs) as weak references to byte slots ordered by object and offset, reserving no memory until a read starts. When the host can begin I/O, it calls [`Scan::next_read`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) with the current monotonic nanosecond timestamp. At that last moment before a request hits the wire, ScanDAL:

- drops slots whose consumers have gone or passed a `LIMIT`;
- lends a zero-copy slice if a still-alive buffer already covers the range;
- merges adjacent ranges on the same object revision;
- charges memory and returns a `Read`.

A single-threaded host drives stepping and reading in one loop:

```rust
// clock: impl Fn() -> u64 returning monotonic nanoseconds
let mut worker = scan.worker();
loop {
    match worker.step(&clock)? {
        Progress::Output(batch) => emit(batch),
        Progress::Continue => {}
        Progress::Idle => {
            while let Some(read) = scan.next_read(clock()) {
                let sent = clock();
                let bytes = fetch(read.span());
                read.complete_timed(sent, &clock, bytes);
            }
        }
        Progress::Done => break,
    }
}
```

Passing `sent` to `complete_timed` keeps read formation off the link model so CPU scheduling jitter does not inflate latency. Dropping an uncompleted `Read` returns its still-wanted ranges to the queue and refunds its memory charge.

Async hosts separate workers from reader tasks using wake callbacks; [embedding ScanDAL](../extend/engine.md) covers that loop and its wakeups.

## Learning the link

A host passes a starting guess via `Config::link` (100 µs at 3 GB/s for local disk, or 30 ms at 1 GB/s for object storage) only for the first round trip.

Each completed non-empty read reports its byte count and start and finish times to [`Link`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs), which fits `duration = latency + bytes / rate`. Separating latency from transfer rate requires reads of different sizes. If every read so far was 200 KB taking 32 ms, we learn the average duration, yet cannot distinguish 30 ms at 100 MB/s from 12 ms at 10 MB/s. Until sizes vary, the fit scales to the measured level while keeping the prior's wait-to-transfer ratio; once sizes vary, the observed slope displaces the prior.

Storage shifts mid-scan as caches warm or endpoints throttle. Whenever a read starts at or after the end of the previous wave of overlapping reads, `Link` halves the weight of past observations and of the prior. A handful of waves replace a prior that was ten times off and follow changes as they happen.

How many requests the link can usefully carry at once is harder to observe, because an overloaded link looks a lot like a parallel one. Send 64 requests down a single slow connection and all 64 are in flight, each taking 64 times as long as it would alone. Counting them would tell us that this store likes 64 requests. We therefore ask a different question: how many requests complete in the time that one takes when it has the link to itself? The fastest request we have seen stands in for that time. On the single connection the answer stays near two, however many we pile on, while a real object store keeps answering with larger numbers until its bandwidth runs out.

ScanDAL combines this parallelism with measured CPU per landed read to choose how many requests stay in flight, bounded by `Config::reads` as a ceiling, never a target.

## Coalescing adjacent reads

Two pending ranges on one object revision separated by unwanted bytes trade another request against reading the gap. At concurrency 1, a request costs the link's round-trip bytes (`latency * bandwidth`): bridging wins below 30 MB on our 30 ms, 1 GB/s link and below 300 KB on a 100 µs, 3 GB/s disk.

That price depends on how many requests are running. When `depth` requests fly together, they share one startup wait while competing for aggregate bandwidth, so each request occupies `1 / depth` of a round trip. Dividing by concurrency (capped at the link's measured parallelism) drops the 30 MB break-even at depth 1 to 3 MB at depth 10. Reading a wide gap while ten requests already hide latency wastes bandwidth without saving a wait.

Sequential scans keep the gap limit at zero until the first read lands, and coalescing never borrows past available memory. If a bridged gap later holds bytes another decoder needs while the buffer stays alive, ScanDAL lends a zero-copy slice instead of reading again.

## Read-ahead

Coalescing merges queued needs; read-ahead opens upcoming row ranges before earlier ones finish so the link stays busy.

[`Scheduler`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs) caps how many row ranges (stretches) may open ahead of the earliest unfinished delivery. Unfiltered, unlimited scans leave this window unbounded; filtered, `LIMIT`, and Top-N scans start it at the worker count.

Each stretch that settles with work doubles the window, quickly building look-ahead on a high-latency store. When speculation proves wasted because a late runtime filter ([runtime-filters.md](runtime-filters.md)) wipes out a stretch opened ahead of the head, the window halves from the exposure actually reached, floored at the worker count. `LIMIT` scans also stop admitting once rows in flight, scaled by measured survival, cover the remaining limit.

Fetching bytes ahead is separate from decoding them. Companions and speculative pages land in their slots without waking a decoder; decoding begins only after filters settle with surviving rows. Empty pages drop their raw bytes untouched, and waiting filter reads take priority over hints when reader slots or memory run short.

## The next delivery may always proceed

Speculative read-ahead or sibling scans sharing a pool can deadlock if they exhaust memory while the earliest unfinished delivery needs one more page to finish and release its buffers. ScanDAL tracks that earliest live delivery and its dependency path. Under memory pressure, pulling leaves offset order, picks a span serving that head delivery, and borrows past the budget for that span alone (coalescing never borrows). Speculative reads and later decodes wait until freed batches restore credit; [memory.md](memory.md) covers the memory bank.

## The first read of a file and local files

Trailer-based formats (Parquet, Vortex, Lance) place metadata pointers at the end of each file. On a cold object store with unknown length and an empty metadata store, [`scandal-store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-store/src/lib.rs) sends a 65,535-byte suffix `GET` instead of a `HEAD` followed by a range read. One round trip returns the length, pins the version or `ETag`, and fetches the trailer; stores that reject suffix ranges fall back to `HEAD`.

Locally, the link model shrinks round-trip bytes on its own, stopping wide coalescing and companions. What changes locally is dispatch overhead, because handing a 5 µs page-cache hit to a thread pool costs more than the read. Synchronous hosts read inline on the worker thread. Async hosts such as DataFusion cannot block Tokio workers, so on Linux ext4 and XFS `scandal-store` tries `preadv2` with `RWF_NOWAIT` inline on the verified descriptor; `EAGAIN` or a short read hands the `Read` and any partial buffer to a blocking thread.

## Limits

- Transport retries and timeouts belong to the host's storage client. A failed `Read` is final in ScanDAL: optional filter-map failures fall back to exact evaluation, while required data failures end the scan.
- ScanDAL does not cancel in-flight reads or issue hedged duplicates. Once `next_read` hands out a `Read`, a `LIMIT` withdraws only queued ranges; aborting tasks or hedging tail latency belongs in the host transport.
- One link model serves the whole scan. Mixing local files and object storage in one query fits a single blended estimate rather than separate models per tier.
