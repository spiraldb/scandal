# I/O scheduling

Most file readers fix their I/O policy up front: a prefetch depth, a gap threshold for merging ranges, and a rule for when to fetch output columns. Settings chosen for object storage waste bandwidth and memory on a local disk, and settings chosen for a local disk stall on object storage. Because ScanDAL runs embedded in other engines, it cannot know what storage sits behind the host's reads.

Starting from an initial guess supplied by the host, each scan measures latency, throughput, and useful concurrency from its completed reads. That single estimate governs what we fetch early, which gaps we bridge, and how far we read ahead.

## Estimating the link

We model the path between host and storage, the *link*, as a fixed startup latency plus transfer time proportional to size, fitted to the byte counts and durations of completed reads. Latency and throughput can be separated only when reads differ in size. Until they do, we scale the host's initial estimate to observed durations and keep its ratio of latency to transfer time. To follow a cache that warms or a store that throttles, we halve the weight of past measurements whenever a read started after the previous halving completes.

Many requests on one connection are all in flight, although storage serves them one after another. Counting requests in flight or measuring wall-clock overlap would mistake queueing delay for parallel capacity. Instead, we compute an uncontended service interval: the longer of our running estimate of the shortest read and the time to transfer an average read at peak speed. We then estimate how many reads complete in one such interval while the link is busy. On a single connection, queueing lengthens each read without raising completions, so the count stays small. On an object store, parallel connections raise completions until bandwidth saturates, and the count grows with them.

[Durner et al.](https://doi.org/10.14778/3611479.3611486) derive request sizes and concurrency models from benchmarks of cloud object stores; we instead estimate transfer capacity and useful concurrency online and use prior knowledge only as a starting point. Simultaneous reads stay within the host's concurrency limit.

## Speculative column reads

Fetching an output page alongside the filter saves a dependent round trip when rows survive, and wastes transfer when none do. We treat that choice as a wager on the link.

Let *p* be the probability that a stretch keeps at least one row, estimated from earlier filter results, *w* the remaining wait the two reads can share, and *t* the time to transfer and handle the page. Fetching early saves *w* with probability *p* and wastes *t* otherwise. With spare read capacity, and if the page fits into the filter's remaining wait, we fetch it early when

```text
p · w  >  (1 − p) · t
```

Table 1 evaluates this for a filter on `status` expected to eliminate three stretches in four, with no other reads hiding the round trip and negligible handling time.

| Output page | Storage | *p · w* | *(1 − p) · t* | Fetched early |
| --- | --- | ---: | ---: | --- |
| `amount`, 160 KB | 30 ms, 1 GB/s | 7.5 ms | 0.12 ms | yes |
| `note`, 12 MB | 30 ms, 1 GB/s | 7.5 ms | 9.0 ms | no |
| `amount`, 160 KB | 0.1 ms, 3 GB/s | 0.025 ms | 0.04 ms | no |

*Table 1. The wager for two columns and two devices, with p = 0.25 and aggregate storage throughput.*

Each early column consumes *t* of the shared wait *w* left for the next, so speculation limits itself. Decoding still waits for the filter, so a prefetched page with no surviving rows is discarded in its encoded form.

## Coalescing

From the link estimate and the concurrency depth *d*, we compute the largest gap between nearby byte ranges worth bridging into one request. Here *d* is the larger of observed overlapping reads and the in-flight count including the new read, capped at useful concurrency.

Concurrent reads hide much of the round-trip latency, so a busy scan pays less latency for an extra request than a lone lookup and merges less eagerly. At depth *d*, one more request adds about 1/*d* of a round trip, so bridging a gap pays up to the bytes the link can carry in that time:

```text
gap  =  latency · throughput / d
```

For the object store in Table 1, that gives 30 MB at depth one and 3 MB at depth ten; on the local disk, 300 KB at depth one.

Before the first read establishes throughput, the link is still unmeasured, so ordinary scans bridge no gaps. Scans with an explicit list of [row positions](positions.md) know their scattered ranges up front and can merge from the start within spare memory. Thereafter, we scale the gap budget by the fraction of non-gap bytes read so far, so a scan already paying for padding bridges less readily.

## Read-ahead

With a fixed filter, whatever we find in this stretch, the next one still has to be filtered. Opening later stretches early cannot be wasted, so read demand governs how far ahead we open.

With a `LIMIT` or a [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running."), earlier stretches can fill the limit or tighten the filter and make later stretches unnecessary. Opening them early is a bet, so we bound how many stretches may be open ahead of the oldest unfinished work.

The allowance starts at one stretch per worker, doubles as stretches reach output or contribute Top-N candidates, and is cut by half or more, down to that floor, when a [runtime filter](runtime-filters.md) eliminates a stretch opened ahead of its turn. For a `LIMIT`, we also stop opening stretches once the rows already open are expected to satisfy it.

## Limits

A scan keeps one estimate of its link. If a table spans local files and cloud object storage, reads from both feed the same fit, and the resulting latency and throughput describe neither device.

ScanDAL neither retries a failed read nor issues a duplicate for a slow one, and only the host can cancel a read already in flight once a `LIMIT` is satisfied.

Source: [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs), [`link.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs).
