# Workers

An embedded scan shares cores with the engine around it, and the same query can land on one large file or ten thousand small ones. Assigning files to threads up front stalls on the single file and finishes unevenly when a selective filter leaves most surviving rows in one part of the table. We leave threads to the host and expose fixed worker seats that host threads advance one step at a time, drawing work from a single queue that starts coarse and splits late.

## Worker seats

ScanDAL spawns no threads of its own. Opening a scan allocates a fixed number of *seats*, set by `Config::workers`, each with private scratch space for state such as scalar accumulators and grouping hash tables. Keeping that scratch per seat lets workers run in parallel without contending for it.

A host thread requests a seat through `Scan::worker` and lends itself to the scan by calling `Worker::step` with a monotonic nanosecond clock. Each step takes one turn and returns a `Progress` value: `Output` delivers a batch of rows, `Continue` reports internal progress, `Idle` lets the host park the worker if no wake has arrived, and `Done` means there is no more output. Failures and cancellations return an error. Seats belong to no OS thread; a host can move one across async tasks or drop it between steps, returning it to a free list for another thread ([Embed it in an engine](../extend/engine.md)).

## Lazy splitting

Ready tasks live in one lock-free FIFO queue. Rather than pushing one item per unit of work, each entry pairs an operation with a range of indices. A worker pops an entry, claims the first index, and pushes any remaining tail back onto the queue before running its own unit, waking a parked peer if one is waiting. A scan opens with a single entry for the first file to visit. Starting its description exposes the next file for admission, so ten thousand files never flood the queue up front.

Inside a file, rows are divided into *stretches*, contiguous ranges that are filtered and delivered together ([I/O scheduling](io.md)). We split a stretch only when we estimate that other work leaves workers to spare. That choice runs when a file is described and again after filtering, for projections and unordered aggregates without a plain `LIMIT`.

We pick the lane count *k* from estimates updated by timings during the scan. Let *w* be the stretch's estimated work in nanoseconds, *q* the work already queued, including batches awaiting handoff, and *f* = (*q* + *w*) / *P* the completion floor across *P* workers. Each extra lane pays a dispatch cost *d*. Once *k* reaches *m*, the number of `Config::batch_rows` batches needed for the estimated output, any further lane also pays *b* to assemble and hand off an extra batch. Before filtering, *m* is zero because every split creates another stretch. Splitting stops at the lane ceiling or the first *k* where

```text
w / k  <=  max(w / (k + 1), f) + d + e,    where e = b if k >= m else 0
```

| Stretch | *w* | *q* | *f* | *m* | *k* |
| --- | ---: | ---: | ---: | ---: | ---: |
| 300 rows | 40 µs | 0 µs | 5 µs | 1 | 1 |
| Large, idle | 1,200 µs | 0 µs | 150 µs | 4 | 4 |
| Large, busy | 1,200 µs | 4,000 µs | 650 µs | 4 | 2 |
| Very large, idle | 3,200 µs | 0 µs | 400 µs | 4 | 7 |

*Table 1. Lane targets for P = 8 workers, d = 5 µs and b = 60 µs.*

Small stretches stay whole because an extra handoff costs more than the saving. A busy queue raises *f* and can cap fan-out below *m*. When a projection already needs several batches, we divide those batches among the lanes. If a selective filter on `orders` leaves just one batch, we can still divide its rows when the saving pays for extra handoffs. Pre-filter splits cut only logical row ranges, so workers share the same physical pages.

## Waiting without blocking

A task that needs bytes which have not arrived does not wait for them. It leaves a note on the missing range saying what to run when the bytes land, returns `Continue`, and lets its worker take other work.

Each byte span or decoded page has a write-once slot holding a value and a list of waiting notes. A filled slot satisfies that input at once. On an empty slot, the first task requests the read or decode and later tasks only add their notes. A waiting task returns to the queue when its last input lands. A `status` dictionary shared by fifty pages in `orders` has its own slot, so the fifty tasks can share one read and one decode.

## Waking a parked worker

When a worker finds nothing to run, it returns `Idle`. Parking invites a classic race: one worker sees an empty queue and prepares to sleep, while a second pushes a task, sees no sleeper, and moves on. The first worker then sleeps with work waiting.

We close that window with an atomic armed bitmask holding one bit per seat, or one shared bit when the host leaves `Config::ring` unset and uses `Config::notify`. Before returning `Idle`, a worker sets its bit and rechecks whether the scan has ended, then checks the queue, pending output and the admission frontier. Every producer that pushes work or output runs an atomic read-modify-write on the mask, even when it is empty. If a bit is set, the producer wakes one registered seat or, with the shared bit, all waiters. Either the producer ran first and the recheck sees the work, or the worker armed first and the producer wakes a seat.

A host can also drop a parked worker. Under per-seat wakeups, dropping a seat clears its bit and passes the wake to a peer if that bit was already cleared by an incoming ring or if work is waiting.

## Settling and ordered delivery

Columns whose physical pages cross stretch boundaries and queries that require table order (`Query::ordered`) both tempt a scan to serialize. We keep them parallel by separating when a stretch *settles* its filters from when it *delivers* its rows. When a stretch finishes filtering, it records its surviving rows and subtracts its overlap from a counter on each projected page it touches. A page needed only for projection waits until that counter reaches zero, meaning every overlapping stretch has settled. The stretches then share one decoded result for the union of their surviving rows, skipping the page if none survive ([Decoding](decoding.md)).

Ordered projections use the same split to stay parallel. Stretches filter, decode and assemble batches out of order, parking them on the stretch instead of handing them straight to the host. Each stretch after the first meets its predecessor at a two-way atomic gate, including file-boundary gates that exist before the next file opens. The first side to arrive sets its bit and leaves; the second publishes the parked batches in row order with monotonic sequence numbers, then walks through any following stretches that have already finished.

A scan with a plain `LIMIT` uses a separate bit on that gate to tally passing rows or expanded elements in table order as stretches settle, cutting off later stretches and withdrawing their queued reads without waiting for earlier delivery.

## Limitations

Ready tasks share one FIFO queue rather than per-worker work-stealing deques, so workers have no cache affinity for tasks. `Config::workers` fixes the seat ceiling at open time, so concurrency cannot grow beyond it mid-scan, and steps run without preemption. Mutexes guard waiter lists and stretch state. None spans I/O, though tiny pages at high core counts can contend on them. Ordered projections also buffer out-of-order batches until earlier stretches retire, letting the earliest unfinished stretch borrow past the soft budget to avoid deadlock ([Memory and caching](memory.md)).

Source: [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs), [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs).
