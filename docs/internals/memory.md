# Memory, caching and cancellation

A streaming scan needs almost no memory if it reads one page, decodes it, and hands the batch to the host. Memory grows because hiding storage latency and feeding workers requires speculative work. ScanDAL bounds that speculation with a shared memory bank while keeping one path open in each client so sharing cannot deadlock. Buffer ownership drives both accounting and cancellation, and a separate evictable cache keeps parsed metadata across queries.

## Speculation and the shared bank

Consider scanning `orders` on object storage with several workers. To keep the link busy, the scheduler opens several stretches at once, fetches `amount` alongside the filter on `status`, and merges nearby ranges across small gaps (see [I/O scheduling](io.md)). Workers also decode later stretches while an earlier one is still waiting on a read, holding finished batches until their turn arrives or the host pops them. None of this memory is needed for correctness. It is bought for throughput, and left unchecked it grows until it crowds out the rest of the query.

A query engine rarely runs one scan alone. Concurrent scans, metadata loads, and random-access gathers share the same host memory pool. We therefore key one [`Memory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs) bank to each host pool and mirror admitted bytes into the host's own accounting as they change.

## Deadlock and the delivery head

A hard cap on a shared bank deadlocks in two ways. Within one scan, read-ahead for later stretches can fill the budget before the earliest unfinished stretch reads its last page. Until that page arrives, the stretch cannot finish and release its buffers, so no memory frees up. Across two scans sharing a pool, each can hold half the bank and wait for one more page from the other.

We break both deadlocks by giving each client one *delivery head* that may always borrow past capacity. In a scan, the delivery head is the earliest unfinished stretch together with every read, decode, and overlapping filter needed to finish it. A metadata load or a [gather](positions.md) designates its earliest pending read or unpopped batch in the same way. Every other request is speculative: it checks whether room remains and parks if the bank is full. When buffers drop and usage falls below capacity, parked clients wake up and resume.

Two consequences follow. Because each client owns a head, a paused scan holding the bank overdrawn cannot stall a sibling scan. The same rule governs a page whose decoded array is far larger than its encoded bytes. If a later stretch lands first and its decoded buffer exceeds the bank, it parks without borrowing. Once the earlier stretch retires and releases its credit, the waiting stretch becomes the delivery head, borrows what it needs, and finishes.

## Ownership is the accounting

Tracking memory with paired acquire and release calls breaks down once buffers are sliced, shared, and handed to the host. We bind credit to buffer ownership instead. When a physical read starts, the bank reserves credit for its byte range and wraps the returning buffer with that credit token. Any slice taken from the read, including a zero-copy slice handed to the host, keeps the read billed until its last owner drops.

Decoded arrays follow the same rule without double-charging shared buffers. When a decoder produces an array, ScanDAL inspects its direct inputs and landed reads and charges only newly allocated backing capacity. That credit stays with the batch in the output queue until the host pops it.

Tying liveness to ownership also removes the need for a cancellation protocol inside the scan. Pending ranges in the read queue are weak references to the slots waiting for those bytes. When a filter rules out a page or a `LIMIT` cuts off the tail of a file, the consumer drops its strong reference to the slot. At the next `next_read` pull, dead entries at the front of the queue are discarded before any read forms or memory is charged.

Cancelling a whole scan works the same way. Dropping `Scan` or calling `cancel` ends the scan, discards queued work, wakes parked workers, and drops the scheduler. Every read already in flight holds only a weak pointer back to the scan. If the host completes it afterward, the weak pointer has expired, so the bytes are discarded and the credit returns to the bank. If the host drops an uncompleted read while the scan lives, its spans return to the queue and the charge is refunded.

## Caching metadata across queries

Footers, page indexes, Bloom filters, dictionaries, and delete pages are immutable functions of a file's bytes (see [Plans](plans.md)). Sharing one [`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) across queries avoids reading and parsing them again. Entries are keyed by the object's path, options, and strong storage revision together with the byte span and parser tag. Weak ETags, wildcards, and local files modified or changed within the last second receive an empty revision and stay out of the store.

Cached entries vary widely in size and rebuild cost, so we rank them with GreedyDual-Size-Frequency [1] across per-worker shards under one byte cap. Each entry records its estimated remake cost *c* in nanoseconds (latency, transfer, and parse time), its total size *s* in bytes (value weight plus key and entry overhead), and its hit count *f*. On insertion and on every hit, its priority is

```text
priority  =  floor + f · max(c, 1) / s
```

Eviction inspects only the lowest-priority entry at the head of each shard, holding one shard lock at a time, and raises *floor* to the evicted entry's priority so cold values age out. A candidate that already ranks below that minimum is skipped. Table 1 evaluates the score for `orders` on the object store and local disk from [I/O scheduling](io.md).

| Cached entry | Storage | Size *s* | Remake cost *c* | Hits *f* | Priority (*floor* = 0) |
| --- | --- | ---: | ---: | ---: | ---: |
| `orders` footer | 30 ms, 1 GB/s | 50 KB | 30.55 ms | 1 | 611 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 1 | 65 ns/B |
| `status` dictionary | 30 ms, 1 GB/s | 500 KB | 32.50 ms | 10 | 650 ns/B |
| `orders` footer | 0.1 ms, 3 GB/s | 50 KB | 0.62 ms | 1 | 12 ns/B |

*Table 1. Worked example of GreedyDual-Size-Frequency priorities on `orders`, assuming 0.5 ms to parse a footer and 2 ms to parse a dictionary, and omitting fixed key overhead.*

Remote footers outrank both large dictionaries and local metadata on first sight, yet a dictionary reused across ten queries overtakes a once-read footer. During planning, ScanDAL checks only resident entries and pins any hit for the life of the scan so eviction cannot drop it mid-flight. A miss triggers no read; the cost model still decides whether optional metadata is worth fetching. Parsers that populate the store also receive an uncharged view of the read buffer, so a cached entry never keeps a finished scan billed.

## Limitations

ScanDAL treats its memory budget as a soft target. Because every active client's delivery head may borrow, many concurrent scans under a tight cap can push live usage well past the budget, and a single oversized page can exceed capacity on its own. Where a host supplies an allocator, output buffers come from it so the host can adopt batches without copying (see [Decoding](decoding.md)). DataFusion 56 has a memory pool without a value-buffer allocator, so our adapter mirrors bank usage into a non-spillable reservation. Whenever a delivery head overdraws, that borrowing takes room from sibling operators such as hash joins and sorts, which may have to spill or fail while the scan continues.

Several allocations also sit outside the scan bank. Decoded arrays leave ScanDAL's accounting once the host pops a batch from the output queue, so buffering popped batches downstream hides that memory from the scheduler; only read buffers sliced zero-copy into a batch stay billed until dropped. The metadata `Store` enforces its own byte cap, and private scratch uses the process allocator. Cancelling a scan stops new requests, while reads already handed to the host hold their buffers until I/O finishes or the host aborts them.

---

[1] L. Cherkasova. Improving WWW Proxies Performance with Greedy-Dual-Size-Frequency Caching Policy. HP Laboratories Technical Report HPL-98-69, 1998.

Source: [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs), [`scheduler/memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/memory.rs), [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs), [`values.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs).
