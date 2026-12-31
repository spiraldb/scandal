# Memory, caching and cancellation

ScanDAL reads tables inside a *host*, such as a query engine or training loop. A simple scan could decode one *page* at a time, the smallest piece of a column a format decodes on its own (to use Parquet's term), and hand each *batch* of rows straight to the host. Memory grows because hiding storage latency and keeping the host's threads, or *workers*, busy requires speculative work. ScanDAL limits that speculation with a shared *memory budget* while keeping one forward path open in each active scan or load so sharing cannot deadlock. Buffer ownership drives both accounting and cancellation, and a separate evictable cache keeps parsed metadata across queries.

## Speculation and the shared budget

Consider scanning a Parquet table `orders` with columns `status` and `amount` on object storage with several workers. To keep the storage busy, ScanDAL can open several *stretches* (contiguous ranges of rows filtered together) at once, fetch `amount` alongside the filter on `status`, and merge nearby byte ranges across small gaps ([I/O scheduling](io.md)). Workers also decode later stretches while an earlier one is still waiting on a read, holding finished batches until their turn arrives or the host takes them. This extra memory is bought for throughput, and left unchecked it grows until it crowds out the rest of the query.

A query engine rarely runs one scan alone. Concurrent scans, metadata loads, and random-access row lookups (called *gathers*) can share the same host memory pool. A host can key one [`Memory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs) budget to each pool and mirror tracked bytes into its own accounting as they change.

## Deadlock and the oldest unfinished stretch

A hard cap on a shared budget can deadlock in two ways. Within one scan, read-ahead for later stretches can fill the budget before the oldest unfinished stretch reads its last page. Until that page arrives, the stretch cannot finish and release its buffers, so no memory frees up. Across two scans sharing a pool, each can hold half the budget and wait for the other to free room for one more page.

We break both deadlocks by giving each operation sharing the budget one protected path that may always exceed the limit. While a scan works through stretches, that path is the oldest unfinished stretch in visit order together with every read, decode, and overlapping filter needed to finish it. Once a Top-N scan (`ORDER BY ... LIMIT`) chooses its winning rows, all reads and decodes for those winners may exceed the limit. A metadata load may exceed the limit for its next read when none is in flight. A [gather](positions.md) protects its first untaken batch. Speculative requests wait when room runs out, and wake up to retry once dropped buffers bring usage back below the budget.

Two consequences follow. Because each operation owns a protected path, a paused scan holding the budget overdrawn cannot stall a sibling scan. The same rule governs a page whose decoded array is far larger than its encoded bytes. If the second of two independent stretches arrives first and decoding it produces a larger buffer than the budget can cover, the worker discards the result and defers the decode without exceeding the limit. Once the first stretch finishes, the waiting stretch becomes the oldest unfinished stretch, exceeds the budget as needed, and retries the decode.

## Ownership is the accounting

Tracking memory with paired acquire and release calls breaks down once buffers are sliced, shared, and handed to the host. We tie each byte *charge* to buffer ownership instead. When a physical read starts, the budget reserves a charge for its byte range and attaches that token to the returning buffer. Slices of that buffer, including zero-copy slices handed to the host, share the token and keep the read counted until the last slice drops.

When decoding produces arrays, ScanDAL charges the backing allocation of each buffer that is not already a slice of a direct input, a completed read, or an earlier counted buffer in the same array. A queued output batch holds its share of that charge until the host takes it.

A slice of a decompressed page keeps the whole page alive. We charge its full backing capacity even when only a few rows survive. After the last reference drops, a host can keep the block for reuse in a bounded pool. All workers share one pool with one ceiling. It rounds a request up to its size class, at most a page or an eighth larger, and hands out the block of that class that was released last. When the pool is full, it takes the oldest block of each class in turn and returns it to the host. Requests below 4 KiB go straight to the host. The live budget covers the backing reported by Vortex. The pool counts idle blocks separately at their rounded size, including allocator padding for the size class.

Pending byte ranges in the read queue are weak references to the shared slots where tasks wait for those bytes. When the last consumer releases a slot, its queue entry can be discarded. When the host calls [`Scan::next_read`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) to pull a read, ScanDAL discards dead entries at the front of the queue before charging memory. A `LIMIT` cutoff also removes queued ranges that no earlier consumer needs.

Dropping the [`Scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) handle or calling `cancel` ends the scan, wakes sleeping workers, discards queued work, and releases the scan's reference to the state that schedules the work. Reads in flight hold weak pointers back to that state. Once it drops, a late completion discards the bytes and refunds the charge to the budget. If the host drops an uncompleted read while the scan lives, the charge is refunded and byte ranges still wanted return to the queue.

## Caching metadata across queries

Footers, page indexes, Bloom filters, dictionaries, and delete pages are immutable functions of a file's bytes ([Plans](plans.md)). Sharing one [`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) across queries avoids reading and parsing cached entries again. Entries are keyed by the file path, reader options, strong storage revision, byte range, and parser identity. Weak HTTP ETags and wildcard ETags supply no revision on their own. Local files modified or changed within the last second receive an empty revision and stay out of the store.

Cached entries vary widely in size and rebuild cost, so we rank them with GreedyDual-Size-Frequency [1] across shards selected by key under one byte budget. We use the estimated remake cost *c* in nanoseconds (latency, transfer, and parse time), the total size *s* in bytes (the bytes the reader attributes to the value plus key and entry overhead), and the access count *f*, starting at one. On insertion and on every hit, the entry's priority is

```text
priority  =  floor + f · max(c, 1) / s
```

Eviction inspects only the lowest-priority entry at the head of each shard, holding one shard lock at a time, and raises *floor* to the evicted entry's priority so cold values age out. When the cache is full, a new entry whose priority falls below that minimum is not inserted. Table 1 evaluates the score for `orders` on the object store and local disk from [I/O scheduling](io.md).

| Cached entry | Storage | Size *s* | Remake cost *c* | Accesses *f* | Priority (*floor* = 0) |
| --- | --- | ---: | ---: | ---: | ---: |
| `orders` footer | 30 ms, 1 GB/s | 50 KB | 30.55 ms | 1 | 611 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 1 | 65 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 10 | 650 ns/B |
| `orders` footer | 0.1 ms, 3 GB/s | 50 KB | 0.62 ms | 1 | 12 ns/B |

*Table 1. Worked example of GreedyDual-Size-Frequency priorities on `orders`, assuming one read of size s per entry, 0.5 ms to parse a footer and 2 ms to parse a dictionary, and omitting key and entry overhead.*

Remote footers outrank both large dictionaries and local metadata on first sight, yet a dictionary accessed ten times overtakes a once-read footer. When planning reads, ScanDAL holds references to cached hits for as long as the scan needs them so eviction cannot drop them mid-scan. A miss alone triggers no read; the [cost model](cost.md) decides whether optional metadata is worth fetching. Parsers that populate the store also receive an uncharged view of the read buffer, so a cached entry never keeps a finished scan's bytes counted.

To stop one-shot scans from filling the cache with large byproducts (such as embedded dictionaries), `Store` keeps a value on first build only if it did its own read or its retained size fits within its byte range or one round trip of transfer. Larger byproducts record only their key first and admit the value on a second completed build.

## Limitations

ScanDAL treats its memory budget as a soft target. Because every active scan, load, or gather may exceed the budget on its protected path, many concurrent scans under a tight cap can push live usage well past the budget, and a single oversized page can exceed capacity on its own. We allocate value buffers through the session. We pass on buffers allocated by outside decoders unchanged and charge their reported backing capacity to the same budget ([Decoding](decoding.md)). DataFusion 56 has a memory pool without a value-buffer allocator, so the DataFusion adapter (the code connecting ScanDAL to DataFusion) mirrors tracked usage into a non-spillable reservation. In a finite pool, exceeding the budget takes room from sibling operators such as hash joins and sorts, which may have to spill or fail while the scan continues.

Several allocations also sit outside the scan budget. Once the host takes scan batches and buffers them downstream, ScanDAL stops tracking their decoded memory after the scan drops its own references. Zero-copy read slices and charged gather buffers stay counted until dropped. The metadata `Store` has its own soft byte budget, and per-worker scratch space, such as hash tables, uses the process allocator. Cancelling a scan stops new reads, while reads already handed to the host hold their charge until I/O finishes or the host aborts them.

---

[1] L. Cherkasova. Improving WWW Proxies Performance with Greedy-Dual-Size-Frequency Caching Policy. HP Laboratories Technical Report HPL-98-69, 1998.

Source: [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs), [`scheduler/memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/memory.rs), [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs), [`values.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs).
