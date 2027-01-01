# Metadata cache

Footers, page indexes, dictionaries, and Bloom filters depend only on a file's bytes, so a host can share one metadata cache across queries. A changed file can leave entries stale, and entries vary widely in size and rebuild cost.

## File versions and validity

Every cache key combines the pinned object's name and version validator with byte range, marker type, result type, and part number, so changed files miss instead of returning stale metadata. Reader options are not added automatically. A format author must encode every option or mode that changes the parsed result into the marker type, the part number, or the object name ([Share parsed metadata across files and scans](../reference/file-format-api.md#share-parsed-metadata-across-files-and-scans)). Within one open scan, shared [cells](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it names the bytes it needs and the function that turns them into a value.") reuse results without validators. Across scans, entries cache only with a non-empty validator ([Memory, allocation, and caching](../reference/host-api.md#memory-allocation-and-caching)). Immutable table formats such as Iceberg and Delta publish a constant validator so their files cache without storage tags.

On object storage, the validator pairs length with a strong `ETag` or object version, rejecting weak tags and wildcards. On local Unix filesystems, it pairs length, device, inode, and modification and status-change timestamps. [Random access](positions.md) pins files with the same validator.

Because filesystem timestamps can have one-second resolution, an overwrite within the same tick can leave them unchanged. Local files modified or changed within the last second receive an empty validator and miss the cache until one second passes.

## Priority and eviction

Evicting by recency alone lets one large dictionary displace a hundred remote footers that each cost a round trip. Following Cherkasova's GreedyDual-Size-Frequency policy (HP Labs HPL-98-69, 1998), we rank each entry by time saved per byte, scaled by reuse, plus a floor that rises on eviction:

```text
priority = floor + accesses · remake cost / size
```

Here *remake cost* is estimated latency, transfer, and parse time in nanoseconds, *size* is retained bytes plus key overhead, and *accesses* starts at one on build and rises by one per hit.

Eviction drops the lowest-priority entry and raises *floor* to its priority. Capacity admission is separate: when full, an entry below the lowest resident priority or larger than capacity isn't inserted.

| Entry | Storage | Size | Remake cost | Accesses | Priority |
| --- | --- | ---: | ---: | ---: | ---: |
| `orders` footer | 30 ms, 1 GB/s | 50 KB | 30.55 ms | 1 | 611 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 1 | 65 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 10 | 650 ns/B |
| `orders` footer | 0.1 ms, 3 GB/s | 50 KB | 0.62 ms | 1 | 12 ns/B |

*Table 1. Priorities on `orders` at `floor = 0`, with one read each, 0.5 ms to parse a footer and 2 ms for a dictionary.*

Remote footers outrank large dictionaries and local footers on first sight, yet a dictionary built once and hit nine times overtakes a once-read remote footer.

## Admitting large by-products

Admitting every value on first sight lets one scan flush the cache with large by-products such as embedded dictionaries from read column chunks. An entry issuing its own read is eligible on first build, subject to capacity admission. A by-product is eligible on first build only when it fits within its byte range or one active read's round-trip bytes. Larger by-products keep only their key until a second build proves reuse.

## Effect on planning

A cached entry never changes a format's layout tree, though it can change decisions made against it. A miss on an optional [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") or [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index.") triggers no read, and the [cost model](cost.md) decides whether fetching pays. With zero additional read cost, a cached page index can steer the scan to page-level pruning instead of reading whole row groups.

A scan retains a reference to every hit it uses, so eviction never drops an entry mid-scan. Cache parsers receive an uncharged read view, never charging a scan's [memory budget](memory.md).

## Limits

The cache has its own soft byte budget, separate from the scan's [memory budget](memory.md), so tightening one doesn't shrink the other. Concurrent inserts can exceed the target briefly, and data pages aren't normally cached across queries.

Source: [`values.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs), [`files.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/files.rs).
