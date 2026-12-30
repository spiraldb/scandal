# Workers

An embedded scan runs on threads the host already owns over either one large file or ten thousand small ones. Assigning files to threads statically stalls on the large file and finishes unevenly under a selective filter; a private thread pool competes for cores. ScanDAL exposes fixed worker seats that host threads step without blocking, feeding runnable work through one lock-free queue that starts coarse and splits late from measured timings.

## Seats and steps

Opening a scan allocates `Config::workers` seats with private scratch (scalar accumulators and group-by hash tables) to avoid contention. `Scan::worker` claims a seat that may move across tasks or drop between steps, returning to the free list. `Worker::step` takes a monotonic nanosecond clock, runs one bounded turn and returns `Progress`: `Output` delivers a batch, `Continue` reports internal progress, `Idle` signals no runnable work until a wake arrives (or the thread calls `next_read`), and `Done` ends the scan; failures and cancellations return `Err`.

```mermaid
stateDiagram-v2
    [*] --> Ready : Scan::worker
    Ready --> Stepping : step
    Stepping --> Ready : Continue
    Stepping --> Delivering : Output
    Delivering --> Ready : batch consumed
    Stepping --> Parked : Idle
    Parked --> Ready : ring or notify
    Parked --> [*] : dropped
    Stepping --> [*] : Done or Err
```

## Lazy splitting and when it pays

Ready tasks sit in one lock-free FIFO queue of `(operation, range)` pairs. A worker pops an entry, claims the first index, and pushes any tail back before running its unit, waking a parked peer. Every scan opens with one task describing file 0, placing file 1 on an admission frontier rather than queuing the whole directory.

Inside a file, each stretch (a contiguous row range filtered and delivered together) stays whole while other work fills the workers. With spare workers at file description, or as surviving rows enter projection or unordered aggregation, we choose the lane count *k* from measured timings. Let *w* be the stretch's CPU time, *f* = (*q* + *w*) / *P* the completion floor across *P* workers for queued work *q*, *d* the dispatch cost per lane, *m* the natural `Config::batch_rows` batch count (zero before filtering, where every split adds a stretch), and *b* one batch assembly and host handoff. Splitting stops at *k* lanes when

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

Small stretches stay whole because the extra handoff outweighs the saving; a busy queue raises *f* and caps fan-out below *m*, while an idle scan splits past *m* once the saving pays for another batch. Pre-filter splits cut only logical row ranges, so shared physical pages are read and decoded once. On 8 workers, tests verify that one 4,096-row page splits into 8 stretches with one read, six 4,096-row pages stay at 6 (halving each still takes two waves), and a 25-row page stays whole; when a filter leaves only the last 65,536-row page of an 8-page table, all 8 workers emit a batch from it, unordered or ordered.

## Sticky roles

Reads start outside `step` via `next_read` ([I/O scheduling](io.md)); inside `step`, turns are frontier work (opening files and admitting stretches) or CPU work (filtering, decoding and assembly). Free switching lets threads pile into opens while batches wait or starve reads; a static ratio misses shifts between pruning and wide decoding. Each seat remembers its last role and checks admission after draining output: a frontier seat admits while queued reads sit below target demand, while a CPU seat stays on ready work while the estimated drain time of queued tasks, output, in-flight reads and queued requests covers a mean read wait plus dispatch time. An empty ready queue lifts stickiness; single-worker scans disable it.

## Waiting without blocking

A turn lacking bytes or a decoded page subscribes a continuation and returns `Continue`. Byte spans and decoded pages share write-once slots pairing a single-assignment value with a short-locked waiter list: a filled slot resumes immediately, the first waiter triggers the single read or decode, and later waiters join the list so identical work runs once. Landing writes the value, detaches waiters, drops the lock and resumes them. Multi-input turns count live work before subscribing and share an atomic countdown whose last arrival re-enqueues the turn; speculative prefetches attach passive hints so a consumer joins the flight.

An atomic armed bitmask (one shared bit under `Config::notify` without `Config::ring`) closes the lost-wakeup window. Before returning `Idle`, a seat sets its bit and rechecks terminal state, queues and frontier; every push or nudge runs an atomic read-modify-write on the mask even when empty, so either the recheck sees work or the producer rings the seat. Dropping a parked seat passes any claimed ring to a peer, and the reader doorbell uses the same arm-before-sample rule on `next_read` and `more_reads`.

## Settlement and ordered delivery

Each stretch claims a contiguous interval from a shared row partition; retirement fails the scan on any undelivered row. Separating filter settlement from delivery lets overlapping pages count down unsettled rows and decode once for the union of survivors, while keeping `Query::ordered` parallel. Ordered stretches filter, decode and assemble funded batches out of order, parking them on the stretch, and meet at a two-way atomic join gate spanning file boundaries before the next file opens. Whichever side arrives second publishes consecutive ready stretches in address order with monotonic sequence numbers, releasing each file at its last stretch; ordered `LIMIT` uses a second bit on that gate to tally rows in order and cancel trailing reads.

## Verification

[Loom](https://github.com/tokio-rs/loom) models exhaustively check wakeup masks, suffix handoffs, departing seats, reader doorbells, coverage joins and memory waiters. Whole-scan scheduling runs under a deterministic virtual-clock simulator (varying workers, completion order, memory limits, cancellation and read failures against an oracle), a threaded runner and a timer-free wake fuzzer ([testing](../extend/testing.md)).

## Limitations

Ready tasks share one lock-free FIFO queue without work-stealing deques, giving workers no locality preference beyond role stickiness. `Config::workers` fixes the seat ceiling at open time, so concurrency cannot grow mid-scan. Turns are non-preemptive, and ordered projections buffer out-of-order batches until earlier stretches retire, allowing the earliest live stretch to borrow past the soft budget to avoid deadlock ([memory and caching](memory.md)). Short-held mutexes protect waiter lists, stretch state and the pending-read queue; none spans I/O or decoding, yet tiny pages at high core counts can contend on them.

Source: [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs), [`coverage.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs), [`reads.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/reads.rs), [`ask.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/ask.rs), [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), [`scheduler/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), [`file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/file.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`reduce.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/reduce.rs).
