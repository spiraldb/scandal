# Workers

ScanDAL cannot spawn threads, because the host owns them and shares them with the rest of the query. Assigning files or row groups to threads up front also leaves threads idle behind one large file or a skewed filter. Instead, host threads borrow fixed slots called *seats*, draw from one shared queue that starts coarse and splits late, and run one non-blocking step at a time.

## Seats

Opening a scan allocates a fixed number of seats, and each seat's scratch state, such as scalar accumulators and grouping hash tables, belongs to the scan. A live `Worker` handle borrows one seat and uses its scratch without contention. Any host thread or async task may poll that `Worker` through `step`, move it between threads between steps, or drop it to free the seat.

Each `step` runs one bounded ScanDAL task, distinct from a host async task, and returns a batch, continue, idle, completion, or an error. Because no seat is bound to an OS thread, the host can shift threads between scans or operators without waiting for a file or row group to finish ([Driving workers](../reference/host-api.md#driving-workers), [Embed it in an engine](../extend/engine.md)).

## Splitting work late

Ready tasks sit in one lock-free FIFO queue where each entry pairs an operation with a range of indices. A worker pops an entry, claims the first index, and puts any remaining tail back before running its unit.

A scan starts with one task to open the first file, keeping ten thousand files out of the ready queue. As soon as a worker starts opening file *k*, before its footer read lands, it posts file *k* + 1 to an admission queue. Later files are admitted while earlier footers are still in flight whenever read demand, worker count, and memory allow, overlapping footer latency without flooding the queue.

Inside a file, we decide whether to split a stretch at layout time, and again after filtering for projections and unordered aggregates. Pre-filter splits cut only logical row ranges, so workers share the underlying pages.

Splitting finishes a stretch sooner only until queued work already keeps every worker busy, or until an extra piece costs more to hand off than it saves. Every piece pays a dispatch cost, and a piece that creates another output batch also pays batch assembly and handoff. After filtering, pieces that only divide batches a stretch already needs avoid that extra batch cost.

We compute the split count from scan timings. Let *w* be the stretch's estimated work and *f* the floor, equal to queued work plus *w* divided across workers. We stop at the worker count, or at the first *k* pieces where:

```text
w / k - max(w / (k + 1), f) <= handoff cost
```

| Stretch | Work (*w*) | Floor (*f*) | Output batches | Pieces (*k*) |
| --- | ---: | ---: | ---: | ---: |
| Small, idle | 40 µs | 5 µs | 1 | 1 |
| Large, idle | 1,200 µs | 150 µs | 4 | 4 |
| Large, busy | 1,200 µs | 650 µs | 4 | 2 |
| Very large, idle | 3,200 µs | 400 µs | 4 | 7 |

*Table 1. Split counts after filtering, for 8 workers, 5 µs dispatch cost, and 60 µs per extra batch. In the busy row, 4,000 µs of work is already queued.*

## Going to sleep

A worker seeing an empty queue faces a lost-wakeup race if another thread pushes work before the worker parks. Inside ScanDAL, an atomic bitmask holds one bit per seat or one shared bit for a wake-all callback. Before returning `Idle`, a worker sets its bit with an atomic read-modify-write and rechecks for scan end, queued tasks, pending batches, and files or stretches ready to admit. Every producer adding work or output runs an acquire-release read-modify-write on the mask, even when zero, and wakes a marked seat or all waiters. That orders the push against the bit, so either the recheck sees the work or the producer rings the wake callback.

A separate race sits between returning `Idle` and sleeping in the host's event loop. The host closes it by latching callbacks against a counter recorded before calling `step` ([Driving workers](../reference/host-api.md#driving-workers)).

## Order without serializing

For ordered projections, workers filter, decode, and assemble batches out of order, and serialize only sequence assignment and publishing to the output queue. Finished stretches buffer their batches locally until earlier stretches finish.

Each stretch after the first meets its predecessor through an atomic flag, preallocated at file boundaries so a file can finish before the next opens. The first side to arrive sets the bit and leaves. The second assigns contiguous sequence numbers in row order, publishes the batches, and drains any following finished stretches. Because parallel workers can pop batches out of order, a multi-worker host needing one ordered stream must reorder by `batch.sequence` ([Output and ordering](../reference/host-api.md#output-and-ordering)).

A `LIMIT` without `ORDER BY` uses a second bit on that flag to count surviving rows in table order as soon as filtering finishes. Once the count reaches the limit, the scan cuts off later stretches and withdraws their queued reads ([I/O scheduling](io.md)).

## Limits

One shared FIFO queue gives workers no cache affinity. Mutexes guard waiter lists and per-stretch state without spanning I/O, though tiny pages at high core counts can contend on them.

Each step runs to completion without preemption.

Ordered projections buffer batches until earlier stretches catch up. Under a soft memory budget, the oldest unfinished stretch may exceed the budget so the scan keeps advancing ([Memory](memory.md)).

Source: [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs).
