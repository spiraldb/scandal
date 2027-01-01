# Metadata cache

Footers, page indexes, dictionaries and Bloom filters depend only on a file's bytes, so a host can share one metadata cache across queries rather than fetching and parsing them again. A file may change between queries and leave a cached entry out of date. Entries also vary widely in size and rebuild cost, so a cache can evict the wrong ones.

## File versions and validity

A cached entry is valid only for the exact bytes and interpretation that built it, so a changed file must miss rather than return stale metadata. Every cache key therefore combines the file path, reader options, byte range, parser identity and a version validator. Without a validator, nothing from the file is cached.

On object storage, the validator pairs file length with a strong `ETag` or object version. Weak tags and wildcards don't identify exact bytes, so they don't qualify. On local Unix filesystems, it pairs length, device and inode with modification and status-change timestamps. [Random access](positions.md) pins files with the same validator.

Filesystem timestamps can have one-second resolution, so an overwrite within the same tick can leave those fields unchanged. Local files modified or changed within the last second therefore receive no validator and aren't cached.

## Priority and eviction

Evicting by recency alone lets one large dictionary push out a hundred remote footers that each cost a round trip to rebuild. Following Cherkasova's GreedyDual-Size-Frequency policy (HP Labs HPL-98-69, 1998), we rank each entry by time saved per byte, scaled by reuse, plus a floor that rises on eviction so cold entries age out:

```text
priority = floor + accesses · remake cost / size
```

Here *remake cost* is estimated latency, transfer and parse time in nanoseconds, *size* is retained bytes plus key overhead, and *accesses* starts at one and rises on each hit.

Eviction drops the lowest-priority entry and raises *floor* to its priority. When the cache is full, a new entry worth less than everything present isn't inserted.

| Entry | Storage | Size | Remake cost | Accesses | Priority |
| --- | --- | ---: | ---: | ---: | ---: |
| `orders` footer | 30 ms, 1 GB/s | 50 KB | 30.55 ms | 1 | 611 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 1 | 65 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 10 | 650 ns/B |
| `orders` footer | 0.1 ms, 3 GB/s | 50 KB | 0.62 ms | 1 | 12 ns/B |

*Table 1. Priorities on `orders` at `floor = 0`, with one read each, 0.5 ms to parse a footer and 2 ms for a dictionary.*

Remote footers outrank both large dictionaries and local footers on first sight, yet a dictionary hit ten times overtakes a once-read remote footer.

## Admitting large by-products

Admitting every value on first sight lets a one-time scan flush the cache with large by-products, such as an embedded dictionary parsed from an already-read column chunk. An entry that issued its own read already paid for a trip to storage, so it enters on first build. A by-product enters on first build only when it's no larger than its byte range, or than the bytes one of the active reads could transfer in a round trip. Larger by-products keep only their key until a second build proves reuse.

## Effect on planning

A cached entry changes prices, not plans. A miss on an optional [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") or [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index.") triggers no read; the [cost model](cost.md) decides whether fetching it pays. An entry in memory has zero read cost, so the cost model takes it for free.

A scan keeps a reference to every hit it uses, so eviction cannot drop an entry mid-scan. Cache parsers receive an uncharged view of the read buffer. Cached values therefore never keep a finished scan's [memory budget](memory.md) charged.

## Limits

The cache has its own soft byte budget, separate from the scan's [memory budget](memory.md). Tightening a scan's budget doesn't shrink the cache, and evicting metadata doesn't free scan buffers. Concurrent inserts can also exceed the target briefly.

Data pages are normally not cached across queries.

Source: [`values.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs), [`files.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/files.rs).
