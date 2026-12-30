# Memory, caching and cancellation

A streaming scan can work a page at a time, decoding it and handing the batch to the host. Memory grows because hiding storage latency and feeding workers requires speculative work. ScanDAL limits that speculation with a memory bank while keeping one path open in each client so sharing cannot deadlock. Buffer ownership drives both accounting and cancellation, and a separate evictable cache keeps parsed metadata across queries.

## Speculation and the shared bank

Consider scanning `orders` on object storage with several workers. To keep the link busy, the scheduler can open several stretches at once, fetch `amount` alongside the filter on `status`, and merge nearby ranges across small gaps (see [I/O scheduling](io.md)). Workers also decode later stretches while an earlier one is still waiting on a read, holding finished batches until their turn arrives or the host pops them. This extra memory is bought for throughput, and left unchecked it grows until it crowds out the rest of the query.

A query engine rarely runs one scan alone. Concurrent scans, metadata loads, and random-access gathers can share the same host memory pool. A host can key one [`Memory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs) bank to each pool and mirror admitted bytes into its own accounting as they change.

## Deadlock and the delivery head

A hard cap on a shared bank can deadlock in two ways. Within one scan, read-ahead for later stretches can fill the budget before the earliest unfinished stretch reads its last page. Until that page arrives, the stretch cannot finish and release its buffers, so no memory frees up. Across two scans sharing a pool, each can hold half the bank and wait for the other to free room for one more page.

We break both deadlocks by giving each client a *delivery head* that may always borrow past capacity. While a scan works through stretches, the delivery head is the earliest active stretch in visit order together with every read, decode, and overlapping filter needed to finish it. Once a top-N scan finishes ranking, all work for the winners can borrow. A metadata load can borrow for its next read when none is in flight. A [gather](positions.md) designates its first unpopped batch as the head. Speculative requests park if there is too little room. When buffers drop and usage falls below capacity, parked clients wake up to retry.

Two consequences follow. Because each client owns a head, a paused scan holding the bank overdrawn cannot stall a sibling scan. The same rule governs a page whose decoded array is far larger than its encoded bytes. If the second of two independent stretches lands first and decoding it produces a larger buffer than the bank can cover, the worker discards the result and parks the decode without borrowing. Once the first stretch retires, the waiting stretch becomes the delivery head, borrows what it needs, and retries the decode.

## Ownership is the accounting

Tracking memory with paired acquire and release calls breaks down once buffers are sliced, shared, and handed to the host. We bind credit to buffer ownership instead. When a physical read starts, the bank reserves credit for its byte range and wraps the returning buffer with that credit token. Slices of the charged buffer, including zero-copy slices handed to the host, keep the read billed until the last such owner drops.

For decoded arrays, ScanDAL charges backing capacity for buffer views that no direct input, landed read or previously counted view covers. A queued scan batch holds its share of that credit until the host pops it.

Pending ranges in the read queue are weak references to the slots waiting for those bytes. When the last consumer releases a slot, its queue entry can be discarded. As `next_read` forms a read, it discards dead entries at the front of the queue before charging memory. A `LIMIT` cutoff also removes queued ranges that no earlier consumer needs.

Dropping `Scan` or calling `cancel` ends the scan, wakes parked workers, discards queued work, and releases the scan's reference to the scheduler. Reads in flight hold weak pointers back to the scheduler. Once it drops, a late completion discards the bytes and returns the credit to the bank. If the host drops an uncompleted read while the scan lives, the charge is refunded and spans still wanted return to the queue.

## Caching metadata across queries

Footers, page indexes, Bloom filters, dictionaries, and delete pages are immutable functions of a file's bytes (see [Plans](plans.md)). Sharing one [`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) across queries avoids reading and parsing resident entries again. Entries are keyed by the object's path, options, and strong storage revision together with the byte span and parser tag. Weak ETags and wildcards supply no revision on their own. Local files modified or changed within the last second receive an empty revision and stay out of the store.

Cached entries vary widely in size and rebuild cost, so we rank them with GreedyDual-Size-Frequency [1] across shards selected by key under one byte budget. We use the estimated remake cost *c* in nanoseconds (latency, transfer, and parse time), the total size *s* in bytes (value weight plus key and entry overhead), and the access count *f*, starting at one. On insertion and on every hit, the entry's priority is

```text
priority  =  floor + f · max(c, 1) / s
```

Eviction inspects only the lowest-priority entry at the head of each shard, holding one shard lock at a time, and raises *floor* to the evicted entry's priority so cold values age out. Under pressure, a candidate that ranks below that minimum is skipped. Table 1 evaluates the score for `orders` on the object store and local disk from [I/O scheduling](io.md).

| Cached entry | Storage | Size *s* | Remake cost *c* | Accesses *f* | Priority (*floor* = 0) |
| --- | --- | ---: | ---: | ---: | ---: |
| `orders` footer | 30 ms, 1 GB/s | 50 KB | 30.55 ms | 1 | 611 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 1 | 65 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 10 | 650 ns/B |
| `orders` footer | 0.1 ms, 3 GB/s | 50 KB | 0.62 ms | 1 | 12 ns/B |

*Table 1. Worked example of GreedyDual-Size-Frequency priorities on `orders`, assuming one read of size s per entry, 0.5 ms to parse a footer and 2 ms to parse a dictionary, and omitting key and entry overhead.*

Remote footers outrank both large dictionaries and local metadata on first sight, yet a dictionary accessed ten times overtakes a once-read footer. When planning reads, ScanDAL pins resident hits for as long as the plan needs them so eviction cannot drop them mid-flight. A miss alone triggers no read. The cost model decides whether optional metadata is worth fetching. Parsers that populate the store also receive an uncharged view of the read buffer, so a cached entry never keeps a finished scan billed.

## Limitations

ScanDAL treats its memory budget as a soft target. Because every active client's delivery head may borrow, many concurrent scans under a tight cap can push live usage well past the budget, and a single oversized page can exceed capacity on its own. Where a host supplies an allocator, output buffers come from it so the host can adopt batches without copying (see [Decoding](decoding.md)). DataFusion 56 has a memory pool without a value-buffer allocator, so our adapter mirrors bank usage into a non-spillable reservation. In a finite pool, borrowing takes room from sibling operators such as hash joins and sorts, which may have to spill or fail while the scan continues.

Several allocations also sit outside the scan bank. Buffering popped scan batches downstream hides their decoded memory from the scheduler once the scan releases its own shares. Zero-copy read slices and charged gather buffers stay billed until dropped. The metadata `Store` has its own soft byte budget, and private scratch uses the process allocator. Cancelling a scan stops new requests, while reads already handed to the host hold their credit until I/O finishes or the host aborts them.

---

[1] L. Cherkasova. Improving WWW Proxies Performance with Greedy-Dual-Size-Frequency Caching Policy. HP Laboratories Technical Report HPL-98-69, 1998.

Source: [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs), [`scheduler/memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/memory.rs), [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs), [`values.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs).
