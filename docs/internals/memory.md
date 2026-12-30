# Memory, caching and cancellation

A streaming scan needs little memory if it reads one page, decodes it, and hands the batch to the host. Memory grows because hiding storage latency and feeding workers requires speculative work: read-ahead stretches, prefetched columns, bridged gaps, and out-of-order batches. ScanDAL's memory bank bounds that speculation across clients sharing a host pool while keeping one progress path open in each client so sharing cannot deadlock. Weak demand references and an evictable metadata store build on the same ownership model.

## One shared bank and the right to borrow

Query engines run concurrent scans, bind-time metadata loads, and random-access gathers inside one pool. We key one [`Memory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs) bank per host pool so every client shares one budget and mirrors admitted bytes into host accounting through [`MemoryAccount`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs).

A shared hard cap deadlocks whenever two scans each hold part of the bank and wait for one more page, or when read-ahead fills the budget ahead of the earliest unfinished stretch. Each client therefore designates one *delivery head* that may borrow past capacity: in a scan, the earliest unfinished stretch and every read, decode, or overlapping filter needed to complete it (see [I/O scheduling](io.md)); in a load or gather, the earliest root read or unpopped batch (see [Row positions and Gather](positions.md)). Speculative work checks capacity and parks when full; returned credit wakes parked clients once usage falls below capacity. Even a paused client holding debt indefinitely cannot stall a peer.

In a scheduler test, two 4-row files share a 16-byte bank and each 1-byte read decodes into a 4,096-byte buffer. When the second file lands first, its decoded capacity exceeds the bank; not being the head, it parks (`debt = 0`, `peak <= 16`). Once the first retires, the second becomes the head, borrows, and finishes in two reads.

Credit follows buffer ownership. A physical read wraps its buffer with a credit token so every slice keeps the read billed until its last owner drops; decoded pages inspect direct inputs and landed reads to charge only new backing capacities, holding that credit through the output queue until the final slice leaves.

## Weak demand and cancellation without a protocol

Pending spans in the read queue are weak references to single-assignment byte slots ([`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs)), the lending index for landed reads holds weak references to those allocations, and each in-flight read token holds a weak pointer back to the scheduler.

When a filter drops a page or a cutoff prunes trailing work, the consumer drops its strong reference to the slot. At the next `next_read` pull, dead entries at the front of the queue are discarded before any read forms or memory is charged. Bridged gap bytes in a landed read likewise stay lendable only while a slice survives. In one test, a 3-byte read bridges offsets 0 and 2 around a 1-byte payload at offset 1: while a slice lives, the payload reuses byte 1 in one total read (holding 3 bytes until the slice drops); dropping the slice early frees the bank and takes two reads.

Dropping `Scan` or calling `cancel` ends the cursor, discards queued tasks, wakes parked workers, and drops the scheduler. Any in-flight read finishing afterward sees the expired weak pointer, records its bytes as abandoned, and releases its credit; dropping an uncompleted read while the scan lives returns wanted spans to the queue and refunds its charge.

## Caching parsed metadata across queries

Footers, page indexes, Bloom filters, dictionaries, and delete pages are immutable functions of a file's bytes (see [Plans](plans.md)). Sharing one [`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) across scans avoids re-reading and re-parsing them. Entries are keyed by `(object, recipe)`, pairing path, options, and a strong storage revision with the physical span and parser tag. Weak ETags, wildcards, and local files modified or changed within the last second receive an empty revision and stay out of the store.

We rank entries with GreedyDual-Size-Frequency [1] across worker-sharded tables under one byte cap. Each entry has remake cost *c* (transfer time plus parse nanoseconds), total size *s* (weight plus key and entry overhead), and hit count *f*. On insertion or hit:

```text
priority  =  floor + f · max(c, 1) / s
```

*floor* rises to each evicted entry's priority, aging out cold values. Eviction checks only the lowest-priority head of each shard, holding one lock at a time, and skips insertion if the candidate sits below that minimum.

Direct reads enter immediately. A byproduct parsed without its own physical read, such as a structure unpacked from retained trailer bytes, may expand beyond its span and evict warm entries during a one-shot scan. Let *w* be its weight, *l* its span length, and *g* the link's gap budget (`round_trip_bytes / (flying + 1)`). A byproduct enters on first make only when *w ≤ max(l, g)*; otherwise the store keeps only its key and admits the value on a second make.

| Case | Span *l* | Gap budget *g* | Weight *w* | Stored on first make |
| --- | ---: | ---: | ---: | --- |
| Direct read (footer or index) | 64 B | – | 4,096 B | value |
| Compact byproduct | 64 B | 128 B | 128 B | value |
| Expanded byproduct | 64 B | 128 B | 160 B | key only (value on second make) |

*Table 1. Store admission for direct reads and byproducts, from the store unit tests.*

Keeping values obeys two constraints. Checking the store during planning returns only resident entries and pins any hit into the scan's scope so eviction cannot drop it mid-scan; a miss leaves the cost model to decide whether optional metadata is worth reading. At bind time, a non-empty store changes only object discovery: on object storage ScanDAL sends a `HEAD` to check the revision and reuse a cached footer instead of fetching a suffix (0 `HEAD` and 1 `GET` cold, versus 1 `HEAD` and 0 `GET` warm in our DataFusion test). Keyed parsers also receive an uncharged view of the read buffer, so a cached slice never keeps the scan's bank billed after the scan ends.

## Host allocators and limitations

Output buffers come from the allocator on the scan session (`MemorySessionExt::with_allocator`), letting hosts adopt batches without copying and recycle large buffers directly (see [Decoding](decoding.md)). Private scratch uses the process allocator.

The memory budget is a target with no hard wall. Every active client's delivery head may overdraw, an oversized page can exceed capacity, and decoded arrays leave the bank once popped into host ownership (only read buffers sliced into a zero-copy batch remain billed until dropped), leaving host queues outside ScanDAL's accounting. DataFusion 56 has a memory pool without a value-buffer allocator, so its adapter mirrors bank usage into a non-spillable reservation that can overdraw against sibling operators. `Store` has its own cap separate from the scan bank, private scratch is uncharged, and an in-flight read completes after cancellation unless the host aborts its I/O future.

---

[1] L. Cherkasova. Improving WWW Proxies Performance with Greedy-Dual-Size-Frequency Caching Policy. HP Laboratories Technical Report HPL-98-69, 1998.

Source: [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs), [`scheduler/memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/memory.rs), [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs), [`values.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs), [`scope.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode/scope.rs).
