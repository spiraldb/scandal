# I/O scheduling

A fixed prefetch depth, gap threshold, and early-read rule cannot fit both local NVMe and cloud object storage. Settings tuned for object storage waste bandwidth and memory on a local disk, while local-disk settings stall on object storage. Embedded in other engines, ScanDAL cannot know which storage sits behind the host's reads.

Starting from an initial guess supplied by the host, each scan measures latency, throughput, and useful concurrency from completed reads. That single estimate governs early reads, gap coalescing, and read-ahead.

## Estimating the link

We model the path between host and storage, the *link*, as a fixed startup latency plus transfer time proportional to size, fitted to the byte counts and durations of completed reads. Latency and throughput can be separated only when reads differ in size. Until they do, we scale the host's initial estimate to observed durations and keep its ratio of latency to transfer time. We give older measurements less weight as a cache warms or a store throttles. When a read completes, we compare its start time with the current wave boundary. If it started on or after that boundary, we halve the weight of earlier measurements and move the boundary to the latest completion time seen. Reads already in flight at that boundary still contribute samples without triggering another halving.

Many requests on one connection are all in flight, although storage serves them one after another. Counting requests in flight alone would mistake queueing delay for parallel capacity. From busy time with at least one read active, we track the busy byte rate `drain`, the mean read size `mean_bytes`, and the mean read duration `mean_ns`. Observed overlapping reads are `overlap = round(mean_ns · drain / mean_bytes)`. We also compute an uncontended service interval `service = max(quickest, mean_bytes / peak)`, combining our running estimate of the shortest read with an average read at peak single-read speed. Useful storage concurrency is the number of average reads completing in one such interval, `parallel = ceil(service · drain / mean_bytes)`. On a single connection, queueing lengthens `mean_ns` without raising `drain`, so `parallel` stays small. On an object store, parallel connections raise `drain` until bandwidth saturates, and `parallel` grows with them.

[Durner et al.](https://doi.org/10.14778/3611479.3611486) derive request sizes and concurrency models from benchmarks of cloud object stores. We instead estimate transfer capacity and useful concurrency online and use prior knowledge only as a starting point. Simultaneous reads stay within the host's concurrency limit.

## Early column reads

Fetching an output page alongside the filter saves a dependent round trip when rows survive, and wastes transfer when none do.

Let *p* be the probability that a stretch keeps at least one row, estimated from earlier filter results, *w* the remaining wait the two reads can share, and *t* the time to transfer and handle the page. An early read saves *w* with probability *p* and wastes *t* otherwise. With spare read capacity, and if the page fits into the filter's remaining wait, we issue an early read when:

```text
p · w  >  (1 − p) · t
```

Table 1 evaluates this rule for `p = 0.25` using aggregate storage throughput, with a filter on `status`, no other reads hiding the round trip, and negligible handling time.

| Output page | Storage | *p · w* | *(1 − p) · t* | Early read |
| --- | --- | ---: | ---: | --- |
| `amount`, 160 KB | 30 ms, 1 GB/s | 7.5 ms | 0.12 ms | yes |
| `note`, 12 MB | 30 ms, 1 GB/s | 7.5 ms | 9.0 ms | no |
| `amount`, 160 KB | 0.1 ms, 3 GB/s | 0.025 ms | 0.04 ms | no |

*Table 1. Early-read decisions for two columns and two devices.*

Each early read consumes *t* of the shared wait *w* left for the next, so speculation limits itself. Decoding still waits for the filter, so a page fetched early with no surviving rows is discarded in its encoded form.

## Coalescing

From the link estimate and the concurrency depth *d*, we compute the largest gap between nearby byte ranges worth bridging into one request. Here `d = max(1, min(max(overlap, in_flight + 1), parallel))`, capping observed overlap and the next in-flight count at useful storage concurrency.

Concurrent reads hide much of the round-trip latency, so a busy scan pays less latency for an extra request than a lone lookup and merges less eagerly. At depth *d*, one more request adds about 1/*d* of a round trip, so bridging a gap pays up to the bytes the link can carry in that time:

```text
gap  =  latency · throughput / d
```

For the object store in Table 1, that gives 30 MB at depth one and 3 MB at depth ten. On the local disk, it gives 300 KB at depth one.

Before the first read establishes throughput, the link is still unmeasured, so ordinary scans bridge no gaps. Scans with an explicit list of [row positions](positions.md) know their scattered ranges up front and can merge from the start within spare memory. Thereafter, we scale the gap budget by the fraction of non-gap bytes read so far, so a scan already paying for padding bridges less readily.

## Read-ahead

With only a fixed filter, no stretch can terminate later stretches, so every stretch must eventually be opened and read demand governs read-ahead.

With a `LIMIT` or a tightening [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running."), earlier stretches can finish the scan or eliminate later ones. Opening stretches ahead is then bounded by a window past the oldest unfinished work.

The window starts at one stretch per worker, doubles as stretches reach output or contribute Top-N candidates, and is cut by half or more, down to that floor, when a [runtime filter](runtime-filters.md) eliminates a stretch opened ahead of its turn. For a `LIMIT`, we also stop opening stretches once the rows already open are expected to satisfy it.

## Limits

A scan keeps one estimate of its link. If a table spans local files and cloud object storage, reads from both feed the same fit, and the resulting latency and throughput describe neither device.

ScanDAL neither retries a failed read nor issues a duplicate for a slow one, and only the host can cancel a read already in flight once a `LIMIT` is satisfied.

Source: [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs), [`link.rs`](https://github.com/spiraldb/scandal-core/src/link.rs).
