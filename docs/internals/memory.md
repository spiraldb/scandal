# Memory

To buy throughput, ScanDAL fetches pages ahead of the filter, decodes later stretches while earlier ones wait for bytes, and merges nearby reads across gaps ([I/O scheduling](io.md)). Finished batches also wait in memory until their turn or until the host takes them. That buffering takes room from the rest of the query, so the host sets a budget for it.

A host can bind concurrent scans, metadata loads, and [random-access lookups](positions.md) to one shared budget and mirror tracked bytes into its own accounting. Speculative reads and decodes ask that budget for room before they run. When none is left, they wait until released buffers bring usage back below the limit.

## Deadlock under a hard cap

A hard cap on that budget deadlocks even within a single scan. Read-ahead and early decodes for later stretches can fill the budget before the oldest unfinished stretch fetches its last page. Until that page arrives, the oldest stretch cannot finish and free its buffers, and later work waiting on reads or output order frees nothing either.

Sharing the budget creates the same deadlock between scans. Two scans can each hold half the budget in unfinished stretches and reads in flight, so neither has room for one more page.

## One protected path

We break both deadlocks by giving each operation one protected path that may exceed the limit. While a scan works through stretches, that path is its oldest unfinished stretch together with every read, decode, and overlapping filter it needs. A metadata load protects its next read when none is in flight, and a random-access lookup protects its first untaken batch. A paused scan holding the budget overdrawn cannot stall a sibling scan, because the sibling still advances its own oldest stretch.

Speculative work stops at the budget, while protected work borrows past it and pays the overdraft back as batches finish. If a later stretch decodes a page into an array larger than the remaining budget, the worker discards the result. It decodes the page again when enough memory is free, or when that stretch has become the oldest and may exceed the limit.

## Charges follow buffers

We attach each byte charge to the buffer itself instead of pairing acquire and release calls around a task. Buffers are sliced, shared across stretches, and handed zero-copy to the host, so no single task knows when the last consumer finishes. On the buffer, the charge travels with every slice and ends when the last one drops.

When a read starts, the budget reserves a charge for its full byte range, including any bridged gap, and attaches it to the returned buffer. Decoding charges each newly allocated array buffer once and skips slices of reads or inputs that already carry a charge. A queued output batch holds its decoded charges until the host takes it.

A slice of a decompressed page keeps the whole page alive, so we charge its full backing capacity even when few rows survive. Once the last slice drops, the host may keep the released block in a bounded pool for reuse. Those idle blocks are counted apart from the live budget.

## Cancellation

Queued byte ranges disappear once no task holds them any more. When a `LIMIT`, a filter, or a cancelled scan drops waiting tasks, their queued ranges lose their last consumer. ScanDAL skips those dead ranges when the host asks for the next read, before charging memory.

A read already under way keeps its charge until it lands or the host aborts it. Because the host owns the in-flight request, ScanDAL refunds the charge only when the read finishes or is dropped. Bytes arriving for an ended scan are discarded. Still-wanted ranges from an aborted read return to the queue.

## Limits

Many concurrent operations under a tight cap can push live usage well past the budget, and one oversized page can exceed it alone. Every active scan, load, and lookup may borrow past the limit on its protected path. In a finite host pool, that overdraft takes room from sibling operators such as hash joins and sorts, which may spill or fail while the scan continues.

Decoded arrays leave the budget once the host takes a scan batch and the scan drops its own references, even if the host buffers the batch downstream. Only zero-copy read slices and exported lookup buffers stay counted until dropped. Hash tables and other per-worker scratch use the process allocator and sit outside the budget. The [metadata cache](caching.md) has a separate soft budget of its own.

Source: [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs), [`scheduler/memory.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/memory.rs), [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/reads.rs).
