# I/O scheduling

ScanDAL chooses which byte ranges to read, in what order and in what sizes. The host performs the reads. When it has room for another request it calls `Scan::next_read`, which returns one read, or `None` if nothing is worth starting now.

```rust
while let Some(read) = scan.next_read(clock()) {
    let sent = clock();
    let bytes = fetch(read.span());
    read.complete_timed(sent, &clock, bytes);
}
```

A read is formed during that call, from everything the scan wants at that moment. Until then a wanted range is only an entry in a queue, and it can still be:

- dropped, because a filter or a `LIMIT` removed its rows;
- served from a buffer that is already in memory;
- merged with a neighbour that was queued after it.

[Embed it in an engine](../extend/engine.md) shows the loop for asynchronous hosts.

## Reading projected columns early

Filter columns are read first, and projected columns only for pages where rows survive. On object storage that costs a second round trip, so ScanDAL sends a projected column together with the filter column when

```text
live × wait  >  (1 − live) × transfer
```

`live` is the share of pages expected to keep at least one row, `wait` is what remains of the filter's round trip, and `transfer` is the time the projected page occupies the link. The left side is the wait saved on pages that survive; the right side is the transfer wasted on pages that don't.

With one page in four surviving:

| Column page | Storage | Wait saved | Transfer wasted | Read early |
| --- | --- | ---: | ---: | --- |
| `amount`, 160 KB | 30 ms, 1 GB/s | 7.5 ms | 0.12 ms | yes |
| `note`, 12 MB | 30 ms, 1 GB/s | 7.5 ms | 9 ms | no |
| `amount`, 160 KB | 0.1 ms, 3 GB/s | 0.025 ms | 0.04 ms | no |

Each column sent early uses up part of `wait`, so the next one has less to gain. Decoding still waits for the filter, and a page with no surviving rows is discarded undecoded.

## Measuring the link

Latency, throughput and useful concurrency are measured from completed reads and updated throughout the scan. `Config::link` supplies the starting values: `LinkEstimate` has presets for local disk (100 µs, 3 GB/s) and object storage (30 ms, 1 GB/s).

- **Latency and throughput** come from fitting `duration = latency + bytes / throughput` over reads of different sizes.
- **Concurrency** is the number of reads that complete in the time the fastest one took. Reads that merely queue behind each other on one connection don't raise it. `Config::reads` sets an upper limit.

Each new wave of reads halves the weight of earlier ones, so the estimates follow a store that starts to throttle or a cache that warms up.

## Merging ranges

Two ranges in the same object are merged when reading the gap between them costs less than another request:

```text
gap  <  latency × throughput / reads in flight
```

| Storage | 1 read in flight | 10 reads in flight |
| --- | ---: | ---: |
| 30 ms, 1 GB/s | 30 MB | 3 MB |
| 100 µs, 3 GB/s | 300 KB | 30 KB |

Concurrent reads share the wait, which makes an extra request cheaper and a wide gap harder to justify. The limit also shrinks as the scan's recent reads contain more unwanted bytes.

## Read-ahead

A scan filters and delivers its rows in stretches, usually one page of a filter column. Read-ahead is the number of stretches that may be open beyond the earliest unfinished one.

| Scan | Read-ahead |
| --- | --- |
| No filter, no `LIMIT` | Not limited by count |
| Filter, `LIMIT` or Top-N | Starts at the number of workers and doubles as stretches finish |
| A [runtime filter](runtime-filters.md) rejects a stretch that was opened early | Halves, down to the number of workers |

A `LIMIT` scan also stops opening stretches once the rows it expects from the open ones cover the limit.

When memory runs short, reads for the earliest unfinished stretch go first and may exceed the budget. Everything else waits. This guarantees that the scan can always finish a batch and release its buffers; see [Memory and caching](memory.md).

## Opening a file

Parquet, Vortex and Lance keep their metadata at the end of the file. If the length of an object is unknown, `scandal-store` requests its last 64 KB. The response carries the length, the version and usually the whole footer, which saves a `HEAD` request. Stores that don't support suffix requests get the `HEAD`.

For local files on Linux, `scandal-store` first tries a read that succeeds only if the data is in the page cache (`preadv2` with `RWF_NOWAIT`), and moves to a blocking thread if it isn't.

## Limits

- ScanDAL doesn't retry failed reads. Retries and timeouts belong to the host's storage client.
- A read that has started isn't cancelled or duplicated, even if a `LIMIT` is reached.
- A scan has one link estimate. If it mixes local files and object storage, the estimate is a blend of both.

The scheduler is in [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs), the measurements in [`link.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs).
