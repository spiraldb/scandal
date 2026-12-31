# I/O scheduling

The same scan can be limited by the network on object storage and by the CPU on a local disk. Which bytes to fetch, and when, therefore depends on the storage's latency, throughput and concurrency. ScanDAL, a library that reads tables for a *host* such as DuckDB or DataFusion, uses one scheduler for both cases. Starting from an initial estimate supplied by the host, it measures latency, throughput and useful concurrency from completed reads, and uses them to decide which columns to fetch before they are known to be needed, how wide a gap to read through, and how many reads to keep in flight.

## Late binding

ScanDAL performs no I/O of its own. Whenever the host can start another read it calls `next_read`, and ScanDAL answers with a single contiguous byte range, or with nothing.

```rust
while let Some(read) = scan.next_read(clock()) {
    let sent = clock();
    let bytes = fetch(read.span());
    read.complete_timed(sent, &clock, bytes);
}
```

Before that call, a range that the scan wants exists only as an entry in a queue ordered by file and byte offset. Columns are decoded in *pages*, the smallest pieces a format decodes on its own (Parquet's term; other formats have their own). Demand is volatile while a scan runs: a filter evaluated by one *worker* (one of the host's threads) can remove pages that another has queued, a `LIMIT` can be reached, or a newly queued range can turn out to be adjacent to one already waiting. Because no read exists yet, each of these is a change to the queue, and nothing has to be cancelled. The arrangement also leaves threading to the host. A synchronous engine can issue reads from its worker threads and an asynchronous one from a pool of tasks, as described in [Embed it in an engine](../extend/engine.md).

## Speculative column reads

Late materialization defers projected columns until the filters have run, so that pages without surviving rows need no separate read. Fetching the remaining pages can then cost a dependent round trip. We treat the choice as a wager. ScanDAL divides each file into *stretches*, contiguous ranges of rows filtered together. Let *p* be the probability that a stretch retains at least one row, estimated from earlier filter results, *w* the wait the two reads can share, and *t* the time to transfer and handle the projected page. Fetching the page alongside the filter saves *w* with probability *p* and wastes *t* otherwise. With spare read capacity and a page whose transfer and handling fit the remaining share of the filter read's wait, we fetch it early only when

```text
p · w  >  (1 − p) · t
```

Table 1 evaluates this for a filter on `status` expected to eliminate three stretches in four, when no other reads are hiding the round trip and handling time is negligible. Throughput here is that of the storage as a whole. A single request to an object store can leave much of that bandwidth free for others.

| Projected page | Storage | *p · w* | *(1 − p) · t* | Fetched with the filter |
| --- | --- | ---: | ---: | --- |
| `amount`, 160 KB | 30 ms, 1 GB/s | 7.5 ms | 0.12 ms | yes |
| `note`, 12 MB | 30 ms, 1 GB/s | 7.5 ms | 9 ms | no |
| `amount`, 160 KB | 0.1 ms, 3 GB/s | 0.025 ms | 0.04 ms | no |

*Table 1. The wager for two columns and two devices, with p = 0.25.*

The answer changes with the column on one device and with the device for one column, which is why neither "always defer" nor "always prefetch" is a useful setting. Columns fetched early share the filter's round trip, so each one shortens the *w* available to the next, and the speculation limits itself. Decoding waits for the filter, and a page with no surviving rows is discarded in its encoded form.

## Estimating the link

We call the path between the host and its storage the *link*, model a read's duration as latency plus size over throughput, and fit both terms to completed reads. The two can be separated only if reads differ in size. Until they do, we scale the host's initial guess to the durations observed and keep its ratio of latency to transfer time. We halve the weight of past measurements on the first completion of a read that started since the last halving. This lets the estimate follow a store that begins to throttle or a cache that warms up.

Concurrency is harder to observe, since an overloaded link resembles a parallel one. Sixty-four requests queued on a single connection are all in flight, although they are served one after another. To separate concurrency from queueing, we measure an uncontended service interval: the longer of our estimate of the shortest read duration and the time to transfer an average read at peak speed. We then estimate how many reads complete in one such interval. On a single connection this number stays small however many requests are queued. On an object store it grows until bandwidth is exhausted. We cap simultaneous reads at the host's concurrency limit ([`Config::reads`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs)), treating zero as one.

Durner et al. [1] study cloud object stores in detail and derive from their measurements a cost-effective request size and a model of the concurrency needed to reach a given throughput. Since ScanDAL is embedded in engines that run on hardware we have never measured, we estimate transfer capacity and useful concurrency during the scan and use prior knowledge only as a starting point.

## Coalescing

Merging two byte ranges spends extra bytes to save a read. We take the greater of the observed number of overlapping reads and the count in flight including the new one, capped at the estimated useful concurrency. At this depth *d*, one more read costs about 1/*d* of a round trip. The gap budget is the number of bytes the link could carry in that time:

```text
gap  =  latency · throughput / d
```

For the object store in Table 1 this is 30 MB at depth one and 3 MB at depth ten. On the local disk it is 300 KB at depth one. A busy scan thus merges less eagerly than a point lookup against the same store, because its latency is already hidden. Scans without an explicit list of row positions bridge no gaps until throughput has been measured. We scale the gap budget by the fraction of bytes requested so far that were outside gaps, so a scan that has been reading through gaps becomes more reluctant to continue.

## Read-ahead and memory

We open stretches to supply the reads that workers need. A fixed filter can eliminate the rest of a stretch, but its result cannot cancel the next stretch. We therefore let read demand govern how far to explore, even while the first filter is waiting for data. A footer read already gives us a sample of the link and the work per read.

A limit or a [runtime filter](runtime-filters.md) can make later stretches unnecessary. We start with one stretch per worker at risk, counting the independent output batches of the oldest stretch toward worker demand. Before the first read lands, idle workers on a scan without a limit can fill the remaining bytes of one round trip. We double the allowance as stretches reach the output stage or contribute Top-N candidates. When late advice eliminates a stretch opened ahead of its turn, we halve the allowance, down to one stretch per worker. For scans without a limit we first cap it at the number of open stretches.

Read-ahead introduces the possibility of deadlock. If speculative reads fill the *memory budget* (the amount of memory the host allows), the oldest unfinished stretch may be unable to load its last page, and no memory is released until it completes. We allow that stretch and the work it depends on to exceed the budget. Some stretch can then always finish, at the price of a budget that is a target and not a hard limit. [Memory and caching](memory.md) describes the accounting.

## Opening a file

Parquet, Vortex and Lance store their metadata at the end of the file, which ordinarily costs one request to learn the length and another to read the footer. When opening a file whose length is unknown and whose metadata cache is empty, ScanDAL's object-store helper requests the last 65,535 bytes as a suffix read. The response carries the length, any version information and as much of the footer as fits. Stores that report suffix requests as unsupported receive the usual `HEAD`.

On a local disk the cost to avoid is the handoff to a blocking thread, which can exceed that of the read itself when the data is in the page cache. On Linux, the DataFusion adapter (the code connecting ScanDAL to DataFusion) can try a nonblocking read on an open ext4 or XFS file and hand any remaining bytes to a blocking thread.

## Limitations

A scan maintains a single estimate of its link. A table split between local files and object storage is therefore scheduled for a blend of the two that describes neither. Separate estimates per store would address this, but we have not built them. We also leave the tail of the latency distribution to the host: ScanDAL neither retries a failed read nor issues a duplicate for a slow one, and only the host can cancel a read already under way when a `LIMIT` is satisfied.

---

[1] D. Durner, V. Leis, T. Neumann. [Exploiting Cloud Object Storage for High-Performance Analytics](https://doi.org/10.14778/3611479.3611486). PVLDB 16(11), 2023.

Source: [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs), [`link.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs).
