# Workers

Query engines already own thread pools and async runtimes. A scan library that spawns its own threads fights the host for cores, and one that assigns files to threads up front stalls whenever one file is huge or a filter skips most of the table.

ScanDAL spawns no threads, holds no global execution lock, and makes no static file split. The host supplies execution by stepping worker seats whenever it likes; the engine coordinates ready work through one lock-free queue and single-assignment slots.

## Seats and steps

Opening a scan allocates `Config::workers` seats inside [`Cursor`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs). `Scan::worker()` claims a free seat and returns a `Worker`. Each seat owns private scratch state, such as scalar accumulators and hash-aggregation tables, so the caller touches it without cross-thread contention.

A host thread advances a seat by calling [`Worker::step`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) with a monotonic nanosecond clock. The engine never blocks inside `step`. Each call runs one bounded turn and returns one of four `Progress` answers:

- `Progress::Output(batch)` delivers a finished batch; the host consumes it and calls `step` again.
- `Progress::Continue` means the seat finished an internal turn (planning, filtering, decoding, or admission) and should be stepped again.
- `Progress::Idle` means nothing is runnable now; the host waits for a wakeup (`Config::ring` for this seat, or `Config::notify` for all seats), or calls `Scan::next_read` if the same thread drives I/O.
- `Progress::Done` ends the scan for every seat; errors and cancellations return `Err` on the same call.

Seats are not pinned to OS threads. A host may move a `Worker` across tasks or drop it between steps, returning the seat to the free list and passing any already-claimed targeted wakeup on to a peer.

```mermaid
stateDiagram-v2
    [*] --> Ready : Scan::worker()
    Ready --> Stepping : Worker::step()
    Stepping --> Ready : Continue
    Stepping --> Delivering : Output(batch)
    Delivering --> Ready : batch consumed
    Stepping --> Parked : Idle (armed)
    Parked --> Ready : ring or notify
    Parked --> [*] : dropped (ring passed)
    Stepping --> [*] : Done or Err
```

## Claiming work without a global lock

Static file-to-thread splits fail at both ends. On `orders` (daily Parquet files, 1,000,000-row groups, 20,000-row pages), a query hitting one big day (`WHERE day = DATE '2026-03-14'`) leaves seven of eight cores idle, while ten thousand daily files under a selective filter finish unevenly. Expanding every file into page tasks at open time fails the other way: queue churn and wasted planning on files a `LIMIT` or late filter will cancel.

`Cursor` stores ready tasks in one lock-free FIFO queue of `(operation, range)` pairs, where `range` is a half-open interval of unit indices. A worker pops an entry, takes only the first index (`start..start + 1`), and immediately pushes the remaining tail (`start + 1..end`) back onto the queue before executing its unit. Pushing a non-empty tail wakes a parked seat.

Work starts large and splits late. Every scan opens with one task: describing file 0, which places file 1 on the admission frontier instead of queuing ten thousand files at once. Inside a file, each stretch (a contiguous row range planned as a unit) stays whole while other files or row groups fill the workers, splitting into multi-index ranges only when spare workers exist and the remaining work justifies fanning out. One mechanism fits both ten thousand small files and one huge file.

## Roles and when to switch

A running scan does three kinds of work: exploring metadata and admitting new stretches at the frontier, running CPU work (filtering, decoding, batch assembly) on admitted stretches, and starting storage reads.

Starting reads happens outside `step` via `Scan::next_read` (see [I/O scheduling](io.md)). Async hosts run reader tasks alongside workers; synchronous hosts pull reads on worker threads when idle.

Inside [`Scheduler`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/mod.rs), each seat remembers whether its last turn was frontier work or CPU work. Switching freely lets everyone pile into opening files while decoded batches wait, or leaves everyone decoding until the read queue dries up. A fixed thread ratio fails too, because metadata pruning and wide string decoding need different splits.

Role stickiness follows queue lengths and measured drain rates. ScanDAL tracks mean worker time per turn, per landed read, and per host batch return, alongside mean read latency and dispatch time. After checking for output batches, `step` chooses between frontier admission and ready work:

- A CPU seat stays on CPU work while ready tasks remain and the estimated drain time of queued tasks, queued output, in-flight reads, and queued read requests covers a mean read wait plus dispatch time.
- A frontier seat checks admission first while queued reads sit below target demand, switching to ready work once demand is met or the frontier is empty.
- Whenever the ready queue empties, the preference lifts and the seat checks the frontier unconditionally. Single-worker scans disable stickiness.

## Waiting without holding anything

When a turn lacks bytes, a decoded page, or memory credit, the worker subscribes a continuation and returns `Progress::Continue` to take other ready work.

Both raw byte ranges and decoded column pages live in single-assignment [`Slot`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/coverage.rs) values pairing a write-once value with a short-locked waiter list. Under that lock, an already-filled slot resumes the caller immediately. On an empty slot, the first waiter finds no existing waiters, triggers the single maker (a read or page decode), and appends itself; later waiters for the same bytes or page append themselves without duplicating the maker. When the maker lands the value, it writes the slot once, detaches the waiters, drops the lock, and resumes all of them.

Multi-input turns increment the scan's live-work count before subscribing and share an atomic countdown so the last input to land re-enqueues the turn. Speculative prefetches register passive hints on the same byte slots with no continuation, letting a real consumer join the in-flight read without starting a second one.

Non-blocking parking invites the classic lost wakeup: a worker sees an empty queue and sleeps while a producer pushes work, sees no sleeper, and skips the ring. `Cursor` closes that window with an atomic bitmask of armed seats (or one shared bit when `Config::ring` is unset). Before returning `Progress::Idle`, a seat sets its bit and rechecks the queue and terminal state. Every producer push or nudge also runs an atomic read-modify-write on the mask, even when empty, so either the seat sees the work on its recheck or the producer sees the bit and rings the seat. The reader doorbell ([`Ask`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/ask.rs)) uses the same arm-before-sample rule on `next_read` so a host getting `None` never misses new demand. See [embedding ScanDAL](../extend/engine.md) for the host wake loop.

## When splitting pays

Dividing a stretch across extra lanes shortens its critical path, yet each lane pays dispatch overhead. Once lanes exceed the natural count of `Config::batch_rows` batches, splitting also forces an extra batch assembly and host handoff. On `orders`, fanning 300 surviving rows after `status = 'refunded'` across eight workers costs more in overhead than running them whole, whereas a 1,000,000-row stretch with idle workers gains by splitting.

[`shares`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs) chooses the lane count from online measurements instead of a fixed row threshold. It compares the stretch's estimated CPU `work` against the scan's completion `floor` (queued work plus this stretch, divided across `workers`), measured `dispatch` latency, and measured `assembly + host` batch time:

```text
stop splitting at k lanes when:
  work / k <= max(work / (k + 1), floor) + dispatch + extra_batch_cost
```

`extra_batch_cost` equals `assembly + host` once `k` reaches the stretch's natural batch count, and zero below it. ScanDAL checks this when describing a file if workers outnumber open stretches (splitting row ranges without splitting physical pages), and after filtering when surviving rows enter projection or aggregation. Busy queues raise `floor` and keep pieces whole; idle workers on one large stretch fan out until splits stop paying off.

## Settlement, delivery, and order

Every stretch claims a contiguous row interval from a shared row partition. When the last unit retires, `Cursor` verifies that zero rows remain undelivered; any gap fails the scan instead of silently dropping rows.

Settling a stretch (recording which rows passed its filters) and delivering its output are separate steps for two reasons. First, physical column pages can cross stretch boundaries when columns have different page sizes or a coarse stretch splits into lanes. Settlement subtracts each stretch's overlap from every covered page's remaining-row counter, scheduling the page decode once when the last overlapping stretch settles.

Second, separating settlement from delivery keeps ordered scans parallel. Under `Query::ordered`, stretches filter, settle, decode, and assemble funded batches out of order across all workers. Ordered projections park their finished batches on the stretch and notify a two-way atomic join gate linking consecutive stretches, including across file boundaries. Whoever arrives second walks forward through every consecutive ready stretch in address order, assigning monotonic sequence numbers and releasing each file once its final stretch publishes. Ordered `LIMIT` uses a second bit on the same gate to tally rows in address order and cancel trailing reads past the cutoff.

## Verification

Lock-free wakeup masks, suffix handoffs, reader doorbells, coverage joins, and memory waiters are checked exhaustively under [Loom](https://github.com/tokio-rs/loom), exploring all legal atomic interleavings across small multi-thread models. Whole-scan scheduling runs under a deterministic single-threaded simulator with a virtual clock that varies worker counts, I/O completion order, memory limits, cancellation, and read failures against a brute-force oracle, paired with a real-thread runner and a wake-parking fuzzer. See [testing](../extend/testing.md).

## Limits

- Ready tasks share one lock-free FIFO queue instead of per-worker work-stealing deques. Lazy range splitting keeps queue volume modest, yet workers have no locality preference for a file or row group beyond role stickiness.
- `Config::workers` fixes the seat ceiling when a scan opens. Hosts can run fewer threads than seats or move seats across threads, yet cannot grow concurrency mid-scan.
- Turns run synchronously without preemption, and ordered projections hold completed out-of-order batches until earlier stretches retire (the earliest live delivery may borrow past the soft budget to avoid deadlock; see [memory and caching](memory.md)).
- Short-held mutexes still protect per-slot waiter lists, per-stretch filter state, and the pending-read queue. They are never held across I/O or decoding, yet tiny pages at high core counts can contend on them.
