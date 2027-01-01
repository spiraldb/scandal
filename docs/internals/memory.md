# Memory

To buy throughput, ScanDAL fetches pages ahead of the filter, decodes later stretches while earlier ones wait for bytes, and merges nearby reads across gaps ([I/O scheduling](io.md)). Finished batches also wait in memory until their turn or until the host takes them, so the host sets a budget for that buffering.

A host can bind concurrent scans, metadata loads that open manifests and footers, and [random-access lookups](positions.md) to one shared budget and mirror tracked bytes into its own accounting. Speculative reads and decodes ask that budget for room before running and wait when none is left.

## Deadlock under a hard cap

A hard cap deadlocks even within one scan. Read-ahead and early decodes for later stretches can fill the budget before the oldest unfinished stretch fetches its last page. Until that page arrives, the oldest stretch cannot finish and free its buffers, and later work waiting on reads or output order frees nothing either.

Sharing the budget creates the same deadlock between scans. Two scans can each hold half the budget in unfinished stretches and reads in flight, leaving neither room for one more page.

## One protected path

We break both deadlocks by giving each operation one protected path that may exceed the limit. In a scan, that path is the oldest unfinished stretch together with every read, decode, and overlapping filter it needs. A paused scan holding the budget overdrawn cannot stall a sibling scan, because the sibling still advances its own oldest stretch.

Speculative work stops at the budget, while protected work borrows past it and pays the overdraft back as batches finish. If a later stretch decodes a page into an array larger than the remaining budget, the worker discards the result and decodes it again once memory frees or that stretch becomes the oldest.

The same rule protects the other operations sharing the budget. A metadata load opening a plan or manifest protects its next read when none is in flight. A random-access lookup producing batches through `Gather` protects its first untaken batch.

## Charges follow buffers

We attach each byte charge to the buffer itself rather than pairing acquire and release calls around a task, because buffers are sliced, shared across stretches, and sometimes handed zero-copy to the host. Decoding charges each newly allocated array buffer once and skips slices of reads or inputs that already carry a charge. A slice of a decompressed page keeps the whole page alive, so we charge its full backing capacity even when few rows survive ([Decoding](decoding.md)).

| Buffer | Payer | Charge starts | Charge ends |
| --- | --- | --- | --- |
| Read bytes and zero-copy views | Operation's `Memory` budget | Read starts, including bridged gaps | Last slice drops, even after host export |
| Scan-owned decoded arrays | Scan's `Memory` budget | Page decode allocates new buffers | Host takes batch and scan drops its references |
| Exported `Gather` deliveries | `Gather`'s `Memory` budget | Page decode or output assembly | Host drops last slice of delivery |
| Idle blocks in `BufferPool` | Pool's separate idle cap | Last live slice returns block to pool | Block is reused or trimmed |
| Cached metadata entries | [Metadata cache](caching.md) soft budget | Entry admitted to `Store` | Entry evicted, while active scans keep their `Arc` |
| Worker scratch, hash tables, accumulators | Process heap, untracked | Worker allocates scratch | Worker or scan drops |

*Table 1. Buffer accounting by backing type. After a host takes a scan batch, its own accounting covers retained decoded arrays that are not zero-copy read slices.*

## Cancellation

When a `LIMIT`, filter, or cancelled scan drops waiting tasks, their queued byte ranges lose their last consumer. ScanDAL skips those dead ranges when the host asks for the next read, before charging memory.

A read already under way keeps its charge until it completes or drops, because the host owns the in-flight request. Bytes arriving for an ended scan are discarded. See [Driving reads](../reference/host-api.md#driving-reads) for how dropped and failed reads are handled.

## Limits

Many concurrent operations under a tight cap can push live usage well past the budget, and one oversized page can exceed it alone. In a finite host pool, that overdraft takes room from sibling operators such as hash joins and sorts, which may spill or fail while the scan continues.

Source: [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs), [`scheduler/memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/memory.rs), [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs).
