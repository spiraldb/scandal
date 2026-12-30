# Workers

ScanDAL is a library that reads tables inside a *host* such as a query engine, so a scan shares CPU cores with the rest of the host, and the same query can land on one large file or ten thousand small ones. Assigning files to threads up front stalls on the single file and finishes unevenly when a selective filter leaves most surviving rows in one part of the table. We leave threads to the host and expose fixed worker slots, called *seats* in the API, that host threads borrow and advance one step at a time, drawing work from a single queue that starts coarse and splits late.

## Worker seats

ScanDAL spawns no threads of its own. Opening a scan allocates a fixed number of *seats*, set by [`Config::workers`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), each with private scratch space for state such as scalar accumulators and grouping hash tables. Keeping that scratch per seat lets *workers* (the host's threads while working for the scan) run in parallel without contending for it.

A host thread requests a seat through [`Scan::worker`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) and lends itself to the scan by calling [`Worker::step`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) with a monotonic nanosecond clock. Each step does one unit of work and returns a [`Progress`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) value: `Output` returns a *batch* of rows handed to the host at once, `Continue` reports internal progress, `Idle` lets the host put the thread to sleep if no wake notification has arrived, and `Done` means no more output remains. Failures and cancellations return an error. Seats belong to no OS thread; a host can move one across async tasks or drop it between steps, returning it to a free list for another thread ([Embed it in an engine](../extend/engine.md)).

## Lazy splitting

Ready tasks live in one lock-free FIFO queue. Rather than pushing one item per unit of work, each entry pairs an operation with a range of indices. A worker pops an entry, claims the first index, and pushes any remaining tail back onto the queue before running its own unit, waking a sleeping worker if one is waiting. A scan opens with a single entry for the first file to visit. Starting to open that file makes the next file eligible to open, so ten thousand files never flood the queue up front.

Inside a file, rows are divided into *stretches*, contiguous ranges filtered and returned together ([I/O scheduling](io.md)). We split a stretch only when we estimate that other work leaves workers to spare. That choice runs when a file is opened and laid out and again after filtering, for projections and unordered aggregates except under a `LIMIT` without `ORDER BY`.

We pick the number of pieces *k* to split the stretch into from estimates updated by timings during the scan. Let *w* be the stretch's estimated work in nanoseconds, *q* the work already queued (including batches awaiting handoff), and *f* = (*q* + *w*) / *P* the minimum time for *P* workers to finish both. Each extra piece pays a dispatch cost *d*. Once *k* reaches *m*, the number of batches (each up to [`Config::batch_rows`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) rows) needed for the estimated output, any further piece also pays *b* to assemble and hand off an extra batch. Before filtering, *m* is zero because every split creates another stretch. Splitting stops at the available worker ceiling or the first *k* where

```text
w / k  <=  max(w / (k + 1), f) + d + e,    where e = b if k >= m else 0
```

| Stretch | *w* | *q* | *f* | *m* | *k* |
| --- | ---: | ---: | ---: | ---: | ---: |
| 300 rows | 40 µs | 0 µs | 5 µs | 1 | 1 |
| Large, idle | 1,200 µs | 0 µs | 150 µs | 4 | 4 |
| Large, busy | 1,200 µs | 4,000 µs | 650 µs | 4 | 2 |
| Very large, idle | 3,200 µs | 0 µs | 400 µs | 4 | 7 |

*Table 1. Split targets for P = 8 workers, d = 5 µs and b = 60 µs.*

Small stretches stay whole because an extra handoff costs more than the saving. A busy queue raises *f* and can cap fan-out below *m*. When a projection already needs several batches, we divide those batches among the pieces. If a selective filter leaves just one batch, we can still divide its rows when the saving pays for extra handoffs. Pre-filter splits cut only logical row ranges, so workers share the same physical *pages*, the smallest pieces of a column a format decodes on its own (Parquet's term; other formats have their own).

## Waiting without blocking

A task that needs bytes which have not arrived does not wait for them. It leaves a note on the missing range saying what to run when the bytes arrive, returns `Continue`, and lets its worker take other work.

Each byte range or decoded page has a write-once slot holding a value and a list of waiting notes. A filled slot satisfies that input at once. On an empty slot, the first task requests the read or decode and later tasks only add their notes. A waiting task returns to the queue when its last input arrives. A dictionary shared by fifty pages of a column has its own slot, so the fifty tasks can share one read and one decode.

## Waking a parked worker

When a worker finds nothing to run, it returns `Idle`. Putting it to sleep invites a classic race: one worker sees an empty queue and prepares to sleep, while a second pushes a task, sees no sleeper, and moves on. The first worker then sleeps with work waiting.

We close that window with an atomic bitmask holding one bit per seat when the host supplies a per-seat wake callback (`Config::ring`), or one shared bit when it supplies a single wake-all callback (`Config::notify`). Before returning `Idle`, a worker sets its bit and rechecks whether the scan has ended, then checks the queue, pending output and whether another file or stretch can be started. Every producer that pushes work or output runs an atomic read-modify-write on the mask, even when it is empty. If a bit is set, the producer wakes one registered seat or, with the shared bit, all waiters. Either the producer ran first and the recheck sees the work, or the worker set its bit first and the producer wakes a seat.

A host can also drop a sleeping worker. Under per-seat wakeups, dropping a seat clears its bit and passes the wake to a peer if that bit was already cleared by a wakeup in progress or if work is waiting.

## Settling and ordered delivery

Columns whose physical pages cross stretch boundaries and queries that require table order ([`Query::ordered`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs)) both tempt a scan to serialize. We keep them parallel by separating when a stretch *settles* its filters from when it *delivers* its rows. When a stretch finishes filtering, it records its surviving rows and subtracts its overlapping row count from a counter on each projected page it touches. A page needed only for projection waits until that counter reaches zero, meaning every overlapping stretch has settled. The stretches then share one decoded result for the union of their surviving rows, skipping the page if none survive ([Decoding](decoding.md)).

Ordered projections use the same split to stay parallel. Stretches filter, decode and assemble batches out of order, holding them on the stretch instead of handing them straight to the host. Each stretch after the first meets its predecessor at a two-way atomic flag, including file-boundary flags that exist before the next file opens. The first side to arrive sets its bit and leaves; the second publishes the buffered batches in row order with monotonic sequence numbers, then walks through any following stretches that have already finished.

A scan with a `LIMIT` without `ORDER BY` uses a separate bit on that flag to tally passing rows or elements expanded by `UNNEST` in table order as stretches settle, cutting off later stretches and withdrawing their queued reads without waiting for earlier stretches to output their rows.

## Limitations

Ready tasks share one FIFO queue rather than per-worker work-stealing deques, so workers have no cache affinity for tasks. `Config::workers` fixes the seat ceiling at open time, so concurrency cannot grow beyond it mid-scan, and steps run without preemption. Mutexes guard waiter lists and stretch state. None spans I/O, though tiny pages at high core counts can contend on them. Ordered projections also buffer out-of-order batches until earlier stretches finish, letting the oldest unfinished stretch exceed the host's soft memory budget to avoid deadlock ([Memory and caching](memory.md)).

Source: [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs), [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs).
