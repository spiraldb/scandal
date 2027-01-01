# Workers

Most query engines assign files or row groups to threads up front. One large file then leaves the other threads idle, and a selective filter can leave most surviving rows with just a few of them.

ScanDAL cannot spawn threads to even this out, because the host owns them and shares them with the rest of the query. Instead, host threads borrow fixed slots called *seats*, draw from one shared queue that starts coarse and splits late, and run one non-blocking step at a time.

## Seats

Opening a scan allocates a fixed number of seats, each with private scratch state such as scalar accumulators and grouping hash tables. Each worker uses its seat's state without contending with other workers, and the state is not tied to an OS thread.

A host thread borrows a free seat and calls `step` with a monotonic clock. Each step runs one unit of work and returns a batch, a signal to continue, idle, completion, or an error.

After any step, the host can move a seat to another async task or return it to a free list for another thread ([Embed it in an engine](../extend/engine.md)). The host can therefore shift threads between scans or operators without waiting for a file or row group to finish.

## Splitting work late

Ready tasks sit in one lock-free FIFO queue where each entry pairs an operation with a range of indices. A worker pops an entry, claims the first index, and puts any remaining tail back before running its unit. A scan starts with one entry for the first file, and opening that file makes the next file eligible, so ten thousand files never flood the queue.

Inside a file, we decide whether to split a stretch at layout time, and again after filtering for projections and unordered aggregates. Pre-filter splits cut only logical row ranges, so workers share the underlying pages.

Splitting a stretch finishes it sooner only until queued work already keeps every worker busy, or until an extra piece costs more to hand off than it saves. Every extra piece pays a dispatch cost. A piece that creates another output batch also pays to assemble and hand it off. After filtering, pieces that only divide the batches a stretch already needs don't pay for that.

We compute the split count from timings measured during the scan. Let *w* be the stretch's estimated work and *f* the floor: all queued work plus *w*, divided across the scan's workers. We stop at the number of workers available, or at the first *k* pieces where:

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

A worker that finds nothing ready to run faces a lost-wakeup race. It sees an empty queue and prepares to sleep. Meanwhile, another thread adds a task, sees nobody asleep, and moves on. The first worker then sleeps with work waiting.

We close that race by announcing sleep before checking again, using an atomic bitmask with one bit per seat or one shared bit for a wake-all callback. Before returning idle, a worker sets its bit and rechecks for scan end, queued tasks, pending batches, and files or stretches ready to admit. Every producer adding work or output runs an atomic read-modify-write on the mask, even when it is zero, and wakes a marked seat or all waiters. That read-modify-write orders the push against the worker's bit, so either the recheck sees the work or the producer wakes a seat.

## Order without serializing

For ordered projections, workers still filter, decode, and assemble batches out of order, and serialize only delivery. Finished stretches buffer their batches locally instead of handing them straight to the host.

To preserve order, each stretch after the first meets its predecessor, and whoever arrives second handles delivery. They coordinate through an atomic flag, with one preallocated per file boundary so a file can finish before the next one opens. The first side to arrive sets the flag's bit and leaves. The second publishes the buffered batches in row order with monotonic sequence numbers, then walks through any following stretches that have already finished.

A `LIMIT` without `ORDER BY` uses a second bit on that flag to count surviving rows in table order as soon as stretches finish filtering, without waiting for delivery. Once the count reaches the limit, the scan cuts off later stretches and withdraws their queued reads ([I/O scheduling](io.md)).

## Limits

Ready tasks share one FIFO queue rather than per-worker work-stealing deques, so workers have no cache affinity. Mutexes guard waiter lists and per-stretch state. None spans I/O, though tiny pages at high core counts can contend on them.

The number of seats is fixed when the scan opens and caps its concurrency. Each step also runs to completion without preemption.

Ordered projections buffer completed batches until earlier stretches catch up. To avoid deadlock under a soft memory budget, the oldest unfinished stretch may exceed the budget so the scan keeps advancing ([Memory](memory.md)).

Source: [`work/mod.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/mod.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs).
