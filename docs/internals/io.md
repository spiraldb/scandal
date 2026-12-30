# I/O scheduling

The same scan can be limited by the network on object storage and by the CPU on a local disk. Which bytes to fetch, and when, therefore depends on a device that ScanDAL knows nothing about when the scan opens. We use one scheduler for both cases. It estimates the latency, throughput and useful concurrency of the storage from the reads that complete, and every I/O decision is derived from those estimates: which columns to fetch before they are known to be needed, how wide a gap to read through, and how many requests to keep in flight.

## Late binding

ScanDAL performs no I/O of its own. Whenever the host is able to start another request it calls `next_read`, and the scheduler answers with a single contiguous range, or with nothing.

```rust
while let Some(read) = scan.next_read(clock()) {
    let sent = clock();
    let bytes = fetch(read.span());
    read.complete_timed(sent, &clock, bytes);
}
```

Before that call, a range that the scan wants exists only as an entry in a queue ordered by object and offset. Demand is volatile while a scan runs. A filter evaluated by one worker removes pages that another has queued, a `LIMIT` is reached, and a range queued a moment later turns out to be adjacent to one already waiting. Because no request exists yet, each of these is a change to the queue, and nothing has to be cancelled. The arrangement also leaves threading to the host. A synchronous engine can issue reads from its worker threads and an asynchronous one from a pool of tasks, as described in [Embed it in an engine](../extend/engine.md).

## Speculative column reads

Late materialization defers the projected columns until the filters have run, so that pages without surviving rows are never fetched. Every page that does survive then pays for a dependent round trip. We treat the choice as a wager. Let *p* be the probability that a page retains at least one row, learned from the parts of the table already filtered, *w* the portion of the filter's round trip still outstanding, and *t* the transfer time of the projected page. Fetching the page alongside the filter saves *w* with probability *p* and wastes *t* otherwise, so it pays when

```text
p · w  >  (1 − p) · t
```

Table 1 evaluates this for a filter on `status` that eliminates three pages in four. Throughput here is that of the link as a whole. A single request to an object store achieves much less, but it also leaves the rest of the link free for others.

| Projected page | Storage | *p · w* | *(1 − p) · t* | Fetched with the filter |
| --- | --- | ---: | ---: | --- |
| `amount`, 160 KB | 30 ms, 1 GB/s | 7.5 ms | 0.12 ms | yes |
| `note`, 12 MB | 30 ms, 1 GB/s | 7.5 ms | 9 ms | no |
| `amount`, 160 KB | 0.1 ms, 3 GB/s | 0.025 ms | 0.04 ms | no |

*Table 1. The wager for two columns and two devices, with p = 0.25.*

The answer changes with the column on one device and with the device for one column, which is why neither "always defer" nor "always prefetch" is a useful setting. Columns fetched early share the filter's round trip, so each one shortens the *w* available to the next, and the speculation limits itself. Only bandwidth is at risk: decoding waits for the filter, and an eliminated page is discarded in its encoded form.

## Estimating the link

We model the duration of a read as latency plus size over throughput and fit both terms to completed reads. The two can be separated only if reads differ in size. Until they do, we scale the host's initial guess to the durations observed and keep its ratio of latency to throughput. Each wave of reads halves the weight of those before it, which lets the estimate follow a store that begins to throttle or a cache that warms up.

Concurrency is harder to observe, since an overloaded link resembles a parallel one. Sixty-four requests queued on a single connection are all in flight, although they are served one after another. We instead count the requests that complete in the time taken by the fastest, which approximates a request that met no contention. On the single connection this number stays small however many requests are queued. On an object store it grows until the bandwidth is exhausted. The host's `Config::reads` bounds the result from above.

Durner et al. [1] study cloud object stores in detail and derive from their measurements a cost-effective request size and a model of the concurrency needed to reach a given throughput. Since ScanDAL is embedded in engines that run on hardware we have never measured, we estimate the same quantities during the scan and use prior knowledge only as a starting point.

## Coalescing

Merging two ranges spends bytes to save a request. With *d* requests in flight the latency is shared among them, and one more request costs about 1/*d* of a round trip. The widest gap worth reading is the number of bytes the link could have carried in that time:

```text
gap  =  latency · throughput / d
```

For a lone request to the object store in Table 1 this is 30 MB, and with ten in flight it is 3 MB. On the local disk a lone request justifies 300 KB. A busy scan thus merges less eagerly than a point lookup against the same store, because its latency is already hidden. We scale the gap further by the fraction of recently fetched bytes that were wanted, so that a scan which has been reading through gaps becomes more reluctant to continue.

## Read-ahead and memory

Hiding latency requires work on several parts of the table at once. We divide each file into *stretches*, ranges of rows that are filtered and delivered together, and let several be open at a time. An unfiltered scan needs all of them eventually, so their number is limited only by memory and the link. Under a filter or a `LIMIT`, opening a stretch early is again speculation. The scan begins with one stretch per worker and doubles the allowance as stretches complete. It halves the allowance when a [runtime filter](runtime-filters.md) arrives late and eliminates a stretch that had been opened ahead of its turn.

Read-ahead introduces the possibility of deadlock. If speculative reads fill the memory budget, the oldest unfinished stretch may be unable to load its last page, and no memory is released until it completes. We allow that one stretch to exceed the budget. Some stretch can then always finish, at the price of a budget that is a target and not a hard limit. [Memory and caching](memory.md) describes the accounting.

## Opening a file

Parquet, Vortex and Lance store their metadata at the end of the file, which ordinarily costs one request to learn the length and another to read the footer. When the length is unknown we request the last 64 KB of the object. The response carries the length, the version and, for most files, the entire footer. Stores that reject suffix requests receive the usual `HEAD`.

On a local disk the cost to avoid is the handoff to a blocking thread, which can exceed that of the read itself when the data is in the page cache. On Linux we first attempt a read that succeeds only from the cache, and use the thread if it fails.

## Limitations

A scan maintains a single estimate of its link. A table split between local files and object storage is therefore scheduled for a blend of the two that describes neither. Separate estimates per store would address this, but we have not built them. We also leave the tail of the latency distribution to the host: ScanDAL neither retries a failed read nor issues a duplicate for a slow one, and a request that has started runs to completion even if a `LIMIT` has been satisfied in the meantime.

---

[1] D. Durner, V. Leis, T. Neumann. [Exploiting Cloud Object Storage for High-Performance Analytics](https://doi.org/10.14778/3611479.3611486). PVLDB 16(11), 2023.

Source: [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs), [`link.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs).
