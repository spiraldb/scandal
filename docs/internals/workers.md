# Workers

An embedded scan shares cores with the engine around it, and the same query can land on one large file or ten thousand small ones. Assigning files to threads up front stalls on the single file and finishes unevenly when a selective filter leaves most surviving rows in one part of the table. We leave threads to the host and expose fixed worker seats that host threads advance one step at a time, drawing work from a single queue that starts coarse and splits late.

## Worker seats

ScanDAL spawns no threads of its own. Opening a scan allocates a fixed number of *seats*, set by `Config::workers`, each with private scratch space for state such as scalar accumulators and grouping hash tables. Keeping that scratch per seat lets workers run in parallel without contending on shared state.

A host thread claims a seat through `Scan::worker` and lends itself to the scan by calling `Worker::step` with a monotonic nanosecond clock. Each step does one bounded piece of work and returns a `Progress` value: `Output` delivers a batch of rows, `Continue` reports internal progress, `Idle` means nothing can run until a wake arrives, and `Done` ends the scan. Failures and cancellations return an error. Seats belong to no OS thread; a host can move one across async tasks or drop it between steps, returning it to a free list for another thread ([Embed it in an engine](../extend/engine.md)).

## Lazy splitting

Ready tasks live in one lock-free FIFO queue. Rather than pushing one item per unit of work, each entry pairs an operation with a range of indices. A worker pops an entry, claims the first index, and pushes any remaining tail back onto the queue before running its own unit, waking a parked peer if one is waiting. A scan opens with a single entry for the first file; describing a file exposes the next one only as needed, so ten thousand files never flood the queue up front.

Inside a file, rows are divided into *stretches*, contiguous ranges that are filtered and delivered together ([I/O scheduling](io.md)). We keep each stretch whole while other work fills the workers, and split only when spare workers are available. That choice runs when a file is described and again after filtering, when surviving rows enter projection or an unordered aggregate without a `LIMIT`.

We pick the lane count *k* from timings measured during the scan. Let *w* be the stretch's CPU time, *q* the CPU time already queued, and *f* = (*q* + *w*) / *P* the completion floor across *P* workers. Each extra lane pays a dispatch cost *d*. Once *k* reaches *m*, the stretch's natural count of `Config::batch_rows` batches, any further lane also pays *b* to assemble and hand off an extra batch. Before filtering, *m* is zero because every split creates another stretch. Splitting stops at the first *k* where

```text
w / k  <=  max(w / (k + 1), f) + d + e,    where e = b if k >= m else 0
```

| Stretch | *w* | *q* | *f* | *m* | *k* |
| --- | ---: | ---: | ---: | ---: | ---: |
| 300 rows | 40 µs | 0 µs | 5 µs | 1 | 1 |
| Large, idle | 1,200 µs | 0 µs | 150 µs | 4 | 4 |
| Large, busy | 1,200 µs | 4,000 µs | 650 µs | 4 | 2 |
| Very large, idle | 3,200 µs | 0 µs | 400 µs | 4 | 7 |

*Table 1. Lanes chosen for P = 8 workers, d = 5 µs and b = 60 µs.*

Small stretches stay whole because an extra handoff costs more than the saving. A busy queue raises *f* and caps fan-out below *m*, while an idle scan splits past *m* once the work justifies another batch. If a selective filter on `orders` leaves only one large page, all eight workers still divide its survivors at projection. Pre-filter splits cut only logical row ranges, so shared physical pages are still read and decoded once.

## Waiting without blocking

A task that needs bytes which have not arrived does not wait for them. It leaves a note on the missing range saying what to run when the bytes land, returns `Continue`, and lets its worker take other work.

Byte spans and decoded pages share one write-once slot holding a value and a list of waiting notes. A filled slot resumes the caller at once; on an empty slot, the first task starts the single read or decode and later tasks only add their notes. When the value lands, every waiting task returns to the queue. A `status` dictionary shared by fifty pages in `orders` is therefore read and decoded once, although none of the fifty tasks knows about the others.

## Waking a parked worker

When a worker finds nothing to run, it returns `Idle` so the host can park it. Parking invites a classic race: one worker sees an empty queue and prepares to sleep, while a second pushes a task, sees no sleeper, and moves on. The first worker then sleeps with work waiting.

We close that window with an atomic armed bitmask holding one bit per seat, or one shared bit when the host supplies `Config::notify` instead of a per-seat `Config::ring`. Before returning `Idle`, a worker sets its bit and rechecks the queue, pending output, the admission frontier, and whether the scan has ended. Every producer that pushes work or output runs an atomic read-modify-write on the mask, even when it is empty, and wakes a seat whose bit it clears. Either the producer ran first and the recheck sees the work, or the worker armed first and the producer wakes a seat.

A host can also drop a parked worker. Under per-seat wakeups, dropping a seat clears its bit and passes the wake to a peer if that bit was already cleared by an incoming ring or if work is waiting.

## Settling and ordered delivery

Columns whose physical pages cross stretch boundaries and queries that require table order (`Query::ordered`) both tempt a scan to serialize. We keep them parallel by separating when a stretch *settles* its filters from when it *delivers* its rows. When a stretch finishes filtering, it records its surviving rows and subtracts its overlap from a counter on each projected page it touches. Only when that counter reaches zero, meaning every overlapping stretch has settled, does the page decode once for the union of their surviving rows ([Decoding](decoding.md)).

Ordered projections use the same split to stay parallel. Stretches filter, decode and assemble batches out of order, parking them on the stretch instead of handing them straight to the host. Each stretch meets its predecessor at a two-way atomic gate, including file-boundary gates that exist before the next file opens. The first side to arrive sets its bit and leaves; the second publishes the parked batches in row order with monotonic sequence numbers, then walks through any following stretches that have already finished.

A `LIMIT` query uses a second bit on that gate to tally surviving rows in table order as stretches settle, cutting off later stretches and withdrawing their queued reads without waiting for earlier delivery.

## Limitations

Ready tasks share one FIFO queue rather than per-worker work-stealing deques, so workers have no cache affinity for tasks. `Config::workers` fixes the seat ceiling at open time, so concurrency cannot grow mid-scan, and steps run without preemption. Short-held mutexes guard waiter lists and stretch state; none spans I/O or decoding, though tiny pages at high core counts can contend on them. Ordered projections also buffer out-of-order batches until earlier stretches retire, letting the earliest unfinished stretch borrow past the soft budget to avoid deadlock ([Memory and caching](memory.md)).

Source: [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs), [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs).
