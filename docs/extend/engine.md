# Embed ScanDAL in an engine

To embed ScanDAL, you register format readers, open a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table."), bind a query, drive workers on your own threads, pull byte-range reads, and export batches. ScanDAL owns pruning, read coalescing, read-ahead, and decoding ([How a scan runs](../internals/overview.md)).

Each worker step runs to completion without blocking. Idle workers wait for a wakeup you deliver. You pull reads when your storage can start them and return bytes in any order, timed with a monotonic nanosecond clock.

Every listing below comes from [`examples/engine`](https://github.com/spiraldb/scandal/tree/develop/examples/engine). Each binary generates a 40,000-row Parquet fixture in eight 5,000-row groups with columns `day`, `status`, `customer`, `amount`, and `note`. Run the serial example on Unix from a clone of the repository. The example crate imports `std::os::unix::fs::FileExt`.

```console
$ cargo run -p tutorial-engine --bin serial
batch 0: 5000 rows, 5 cols
batch 1: 5000 rows, 5 cols
batch 2: 5000 rows, 5 cols
batch 3: 5000 rows, 5 cols
batch 4: 5000 rows, 5 cols
batch 5: 5000 rows, 5 cols
batch 6: 5000 rows, 5 cols
batch 7: 5000 rows, 5 cols
total: 40000 rows
```

## Run one thread over a local file

In [`src/serial.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/serial.rs):

```rust
pub fn open_orders(session: &VortexSession) -> VortexResult<(LocalFile, Arc<Plan>)> {
    let mut file = tempfile::tempfile()?;
    file.write_all(&orders()?)?;
    let formats = Formats::new().file(scandal_parquet::Parquet);
    let reader = formats
        .of(Path::new("orders.parquet"))
        .ok_or_else(|| vortex_err!("unknown format"))?;

    let tail = Span::trailer(0, file.metadata()?.len());
    let file = LocalFile {
        file,
        allocator: session.allocator(),
    };
    let plan = load(&reader.open(tail, session), session, |s| file.pread(s))?;
    Ok((file, Arc::clone(plan.as_ref())))
}
```

Local examples write the generated fixture to an unnamed temporary file. `Formats` registers file and table readers, and `formats.of` picks one by extension. Here `orders.parquet` selects Parquet without naming a file on disk. Before opening a file, a generic host also resolves `reader.check(path)` for path prerequisites. Parquet returns `Lookup::Ready(())`.

A `Span` names a byte range `(object, offset, len)` in a numbered file. `Span::trailer` covers up to the last 65,535 bytes of object `0`. `reader.open` returns a [cell](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it names the bytes it needs and the function that turns them into a value.") describing the footer without performing I/O.

`load` resolves that `Cell<Arc<Plan>>` synchronously through `pread`, a tutorial helper in [`src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/lib.rs) that reads a span into a `ByteBuffer`. Because `load` returns `Arc<T>`, resolving `Cell<Arc<Plan>>` yields `Arc<Arc<Plan>>`. Cloning the inner `Arc` produces the `Arc<Plan>` that `Scan::open` expects.

In [`bin/serial.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/serial.rs):

```rust
let session = new_scan_session();
let (file, plan) = open_orders(&session)?;
let query = Query {
    rows: None,
    filter: None,
    emit: Emit::Project(root().bind(plan.dtype())?),
    ordered: true,
    wanted: Wanted::All,
};
let mut config = Config::new(session);
config.clock = Arc::new(now);
let scan = Scan::open(plan, query, config)?;
```

`new_scan_session()` builds the `VortexSession` holding expression functions, kernels, and the buffer allocator. In `Query`, `rows: None` scans the whole plan rather than restricting to a `RowSet` of root row positions. `Emit::Project(root().bind(plan.dtype())?)` keeps every column. `ordered: true` numbers batches in row order, and `Wanted::All` asks for every surviving row.

`Config::new` defaults to one worker, a 1 GiB private budget, and local-disk timing estimates. `config.clock` supplies monotonic nanoseconds via `now`, a tutorial helper in [`src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/lib.rs).

In [`src/serial.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/serial.rs):

```rust
pub fn run_serial(
    scan: &Scan,
    file: &LocalFile,
    mut on_batch: impl FnMut(Batch) -> VortexResult<()>,
) -> VortexResult<usize> {
    let mut worker = scan.worker();
    let mut rows = 0;
    loop {
        match worker.step(now)? {
            Progress::Output(batch) => {
                rows += batch.array.len();
                on_batch(batch)?;
            }
            Progress::Continue => {}
            Progress::Idle => {
                while let Some(read) = scan.next_read(now()) {
                    let sent = now();
                    let bytes = file.pread(read.span());
                    read.complete_timed(sent, now, bytes);
                }
            }
            Progress::Done => return Ok(rows),
        }
    }
}
```

A `Worker` claims one slot on the scan and runs one bounded CPU turn per `worker.step(now)`. Each step returns one of four `Progress` outcomes:

- `Output(batch)` delivers a `Batch`. Its `array` is a Vortex `ArrayRef` with struct type whose columns may remain encoded. Its `sequence` counts batches from zero without gaps.
- `Continue` means the worker made progress. Step again.
- `Idle` means no CPU work is ready, usually because tasks wait on bytes. In this serial driver, drain `scan.next_read(now())` until `None`.
- `Done` ends the scan for every worker.

`bin/serial.rs` only inspects the field count and totals the rows in each `Batch`. An Arrow host enables `scandal`'s `arrow` feature and imports `scandal::kernel::arrow::ScanArrowExt`. Calling `batch.array.export_struct(target, options, ctx)` converts the batch using a target Arrow `Field`, `ArrowExportOptions`, and an `ExecutionCtx`. Another vector format needs a conversion layer that keeps ownership of borrowed buffers until those vectors are released.

Each `Read` from `scan.next_read` is one physical byte range formed when you pull it, possibly coalesced across nearby requests. `complete_timed(sent, now, bytes)` delivers the bytes and separates transfer time from host setup so ScanDAL can estimate latency and throughput ([I/O scheduling](../internals/io.md)). If a read fails, complete it with `Err`. Dropping a `Read` lets the scan ask again and can turn a permanent failure into endless retries.

## Cancel a scan

Cancel a scan when a query is interrupted, a downstream operator fails, or a host `LIMIT` stops pulling rows. In [`cancel.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/cancel.rs):

```rust
let mut seen = 0;
let result = run_serial(&scan, &file, |b| {
    seen += b.array.len();
    if seen >= 5_000 {
        let err = vortex_err!("host stopped after {seen} rows");
        scan.cancel(err.clone());
        return Err(err);
    }
    Ok(())
});
let error = result
    .err()
    .ok_or_else(|| vortex_err!("scan continued after cancellation"))?;
assert_eq!(seen, 5_000);
assert!(scan.next_read(tutorial_engine::now()).is_none());
```

`scan.cancel(err)` drops queued tasks and wakes waiting workers so their next step returns `err`. If the scan already finished or failed, that earlier outcome stays. `scan.next_read` returns `None`, and dropping `Scan` also cancels unfinished work.

Stopping reader threads and aborting in-flight async reads stays your job. Late completions are discarded safely.

Here the printed error comes from the callback's `return Err(err)` exiting `run_serial`. The program then verifies that `scan.next_read` is empty without stepping another worker.

```console
$ cargo run -p tutorial-engine --bin cancel
cancel result: host stopped after 5000 rows
```

## Push a filter and a projection

Push projections and predicates so ScanDAL skips row groups from statistics, filters encoded columns directly, and leaves unused columns unread. In the fixture, four row groups hold `day = "2026-03-13"` and four hold `day = "2026-03-14"`. `status` is dictionary-encoded, with one row in twenty set to `"refunded"`.

In [`src/filter.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/filter.rs):

```rust
pub fn daily_refunds(plan: &Plan) -> VortexResult<Query> {
    let filter = and(
        eq(col("day"), lit("2026-03-14")),
        eq(col("status"), lit("refunded")),
    );
    project(plan, filter)
}
// ...
fn project(plan: &Plan, filter: Expression) -> VortexResult<Query> {
    let emit = Emit::Project(
        pack(
            [("customer", col("customer")), ("amount", col("amount"))],
            Nullability::NonNullable,
        )
        .bind(plan.dtype())?,
    );
    let filter = filter.bind(plan.dtype())?;
    Ok(Query {
        rows: None,
        filter: Some(filter),
        emit,
        ordered: false,
        wanted: Wanted::All,
    })
}
```

`vortex_expr` builds both expressions. `pack` constructs the output struct, while `and`, `eq`, `col`, and `lit` build the predicate. Bind every expression to `plan.dtype()`, the plan's Vortex `DType`, before `Scan::open`.

ScanDAL owns every conjunct in `Query::filter` and never emits a failing row. Do not re-check pushed conjuncts above the scan. Here footer statistics prune the four `2026-03-13` row groups, the dictionary settles `status`, and `note` is never read.

Keep any predicate you cannot express with matching semantics, such as a host UDF, above the scan. Omit it from `Query::filter` and keep its input columns in `Emit::Project`.

```console
$ cargo run -p tutorial-engine --bin filter
batch 0: 250 rows, first={customer: 1i64, amount: 100i64}
batch 1: 250 rows, first={customer: 1001i64, amount: 5100i64}
batch 2: 250 rows, first={customer: 1i64, amount: 100i64}
batch 3: 250 rows, first={customer: 1001i64, amount: 5100i64}
total: 1000 rows
```

## Overlap work across worker and reader threads

To overlap I/O and decoding across OS threads, configure `config.workers`, `config.reads`, and two wake callbacks. `config.notify` fires when CPU work is ready for idle workers. `config.reader` fires when a reader that got `None` from `next_read` should ask again.

In [`threads.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/threads.rs):

```rust
#[derive(Default)]
struct Bell {
    rung: Mutex<u64>,
    heard: Condvar,
}

impl Bell {
    fn ring(&self) {
        *self.rung.lock() += 1;
        self.heard.notify_all();
    }
    fn count(&self) -> u64 {
        *self.rung.lock()
    }
    fn wait(&self, seen: u64) {
        let mut rung = self.rung.lock();
        while *rung == seen {
            self.heard.wait(&mut rung);
        }
    }
}
// ...
let work_bell = Arc::new(Bell::default());
let read_bell = Arc::new(Bell::default());
let mut config = Config::new(session);
config.workers = workers;
config.reads = readers;
config.clock = Arc::new(now);
{
    let b = Arc::clone(&work_bell);
    config.notify = Arc::new(move || b.ring());
}
{
    let b = Arc::clone(&read_bell);
    config.reader = Arc::new(move || b.ring());
}
```

`work_bell` wakes idle worker threads through `config.notify`. `read_bell` wakes idle reader threads through `config.reader`. Each `Bell` tracks a generation counter so a thread sleeps only when no wake arrived since it last checked.

ScanDAL calls both callbacks on whichever thread publishes work or lands a read. Neither callback may re-enter `Scan` or block on a lock held by a `Scan` caller. Keep both to signaling a condvar, atomic, or channel.

In [`threads.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/threads.rs):

```rust
thread::scope(|scope| -> VortexResult<()> {
    for _ in 0..readers {
        scope.spawn(|| {
            loop {
                // Take the count before checking for work so a wake can't slip past us.
                let seen = read_bell.count();
                if let Some(read) = scan.next_read(now()) {
                    let sent = now();
                    let bytes = file.pread(read.span());
                    read.complete_timed(sent, now, bytes);
                } else if done.load(Ordering::Acquire) {
                    return;
                } else {
                    read_bell.wait(seen);
                }
            }
        });
    }

    let mut handles = Vec::new();
    for id in 0..workers {
        let mut worker = scan.worker();
        let (work_bell, out) = (&work_bell, &out);
        handles.push(scope.spawn(move || -> VortexResult<()> {
            loop {
                let seen = work_bell.count();
                match worker.step(now)? {
                    Progress::Output(b) => out.lock().push((id, b.sequence, b.array.len())),
                    Progress::Continue => {}
                    Progress::Idle => work_bell.wait(seen),
                    Progress::Done => return Ok(()),
                }
            }
        }));
    }

    let result = handles
        .into_iter()
        .try_for_each(|h| h.join().map_err(|_| vortex_err!("worker panicked"))?);
    done.store(true, Ordering::Release);
    read_bell.ring();
    result
})?;
```

`Scan` is shared across threads. Any thread may call `next_read`, `cancel`, and `stats`, or complete and drop a `Read`. Each `Worker` claims one of `config.workers` seats ([Workers](../internals/workers.md)) and frees it on drop. One caller drives a `Worker` at a time, though you can move it between threads between steps.

Take `bell.count()` before calling `worker.step` or `scan.next_read`, then wait only if the count is unchanged. Otherwise a reader can land bytes and ring `config.notify` after `step` returns `Idle` and before the worker enters `wait`. After joining every worker, set `done` and ring `read_bell` so sleeping readers exit.

`daily_refunds` sets `ordered: false`, emitting batches as each [stretch](../reference/glossary.md#stretch "A range of rows in a file that is filtered together.") finishes. Set `ordered: true` and reorder on `batch.sequence` if your host needs row order.

Sample run. Worker IDs and batch arrival order vary across runs:

```console
$ cargo run -p tutorial-engine --bin threads
worker 3 -> batch 0: 250 rows
worker 0 -> batch 1: 250 rows
worker 3 -> batch 2: 250 rows
worker 0 -> batch 3: 250 rows
total: 1000 rows in 4 batches
```

## Drive an async host over an object store

Use an async driver instead of OS reader threads on an executor such as Tokio or over high-latency object storage. The example loads the fixture into an in-memory `object_store::memory::InMemory` store.

In [`object-store.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/object-store.rs):

```rust
let tail = Span::trailer(0, file_len);
let plan = Load::new(&reader.open(tail, &session), &session, &[])
    .run_async(|s| fetch(store.as_ref(), &key, s), || async {})
    .await?;
let plan = Arc::clone(plan.as_ref());
```

`Load::run_async` resolves the footer without blocking executor threads. Passing `&[]` leaves objects unnamed for caching.

In [`object-store.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/object-store.rs):

```rust
let progress = Arc::new(Notify::new());
let reader_wake = Arc::new(Notify::new());
let mut config = Config::new(session);
config.workers = workers;
config.reads = 32;
config.link = LinkEstimate::OBJECT_STORE;
config.clock = Arc::new(now);
{
    let p = Arc::clone(&progress);
    config.notify = Arc::new(move || p.notify_waiters());
}
{
    let r = Arc::clone(&reader_wake);
    config.reader = Arc::new(move || r.notify_waiters());
}
```

`Config::new` defaults `config.reads` to `usize::MAX`. Setting `config.reads = 32` caps concurrent reads for this store. Separately, `config.link = LinkEstimate::OBJECT_STORE` seeds the initial link estimate until live timings replace it.

`config.notify` wakes idle workers through `progress`, and `config.reader` wakes the reader driver through `reader_wake`. Wire `config.reader` only to a task that pulls reads, never to an idle worker calling `more_reads`.

In [`object-store.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/object-store.rs):

```rust
impl Readers {
    fn spawn_readers(self: &Arc<Self>) {
        for slot in self.queue.fill(&self.scan) {
            let readers = Arc::clone(self);
            tokio::spawn(async move {
                // Claim the read only when the executor starts this task.
                let Some(mut read) = slot.next_read(&readers.scan, now()) else {
                    return;
                };
                loop {
                    let sent = now();
                    let bytes = fetch(readers.store.as_ref(), &readers.key, read.span()).await;
                    read.complete_timed(sent, now, bytes);
                    let next = readers.scan.next_read(now());
                    readers.spawn_readers();
                    let Some(next) = next else { break };
                    read = next;
                }
            });
        }
    }
}
```

`ReaderQueue::fill` yields one `QueuedReader` slot per task to spawn. Follow four rules when queuing async reads:

1. Queue a chance to pull with `ReaderQueue::fill` instead of calling `scan.next_read` before `tokio::spawn`.
2. Call `slot.next_read` only when the spawned task runs, so ScanDAL forms the read from current demand.
3. Accept `None` and exit if demand has disappeared or coalesced away.
4. Refill the queue after every worker step and every read completion.

A formed read can still span gaps between needed ranges ([I/O scheduling](../internals/io.md)).

In [`object-store.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/object-store.rs):

```rust
// A memory reservation can become available while every worker is asleep.
let driver = Arc::clone(&readers);
let mut wake_driver = JoinSet::new(); // Dropping the set aborts the task on every exit.
wake_driver.spawn(async move {
    loop {
        let notified = reader_wake.notified();
        driver.spawn_readers();
        notified.await;
    }
});

let mut tasks = JoinSet::new();
for _ in 0..workers {
    let readers = Arc::clone(&readers);
    let progress = Arc::clone(&progress);
    tasks.spawn(async move {
        let mut worker = readers.scan.worker();
        let mut rows = 0usize;
        let mut budget = STEPS_PER_YIELD;
        loop {
            if budget == 0 {
                tokio::task::yield_now().await;
                budget = STEPS_PER_YIELD;
            }
            budget -= 1;
            // Register before stepping so an early wake still counts.
            let notified = progress.notified();
            let step = worker.step(now)?;
            readers.spawn_readers();
            match step {
                Progress::Output(batch) => {
                    worker.handoff(None);
                    rows += batch.array.len();
                }
                Progress::Continue => {}
                Progress::Idle => notified.await,
                Progress::Done => return VortexResult::Ok(rows),
            }
        }
    });
}

let mut total = 0;
while let Some(res) = tasks.join_next().await {
    total += res.map_err(|e| vortex_err!("{e}"))??;
}
```

Each worker task loops until `Progress::Done` and returns its row count to the `JoinSet`. Yielding periodically keeps CPU-bound decoding from starving network tasks. Registering `progress.notified()` before `worker.step` closes the same lost-wakeup race as `Bell::count`. Calling `worker.handoff(None)` excludes asynchronous batch consumption from ScanDAL's host-cost estimate.

Abort `wake_driver` once workers finish, because it holds an `Arc<Readers>` that retains `Scan`. Stop it on error paths too. In this example, an early `?` inside the `join_next` loop returns before `wake_driver.abort()`.

Sample run. The read count varies with concurrency:

```console
$ cargo run -p tutorial-engine --bin object-store
total: 1000 rows (8 reads)
```

## Add a runtime filter from a join

Use a [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") on a hash-join probe side where unmatched rows can be discarded, such as an inner or semi join ([Runtime filters](../internals/runtime-filters.md)). Never apply it to an outer join where unmatched probe rows must survive.

In [`join.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/join.rs):

```rust
let join = JoinFilter::default();
let advice = join.advice("customer", plan.dtype())?;
let mut query = refunds(&plan)?;
query.wanted = Wanted::Candidates(vec![advice]);

let build_keys = [1i64, 21, 41];
let mut keys = join.build(build_keys.len() as u64, 1 << 20);
keys.extend(build_keys.into_iter());
// Only the complete build side can rule out a customer.
keys.finish();

let scan = Scan::open(plan, query, local_config(session))?;
```

Unlike `daily_refunds`, `refunds` filters only `status = "refunded"` across both days. Wrap a `JoinFilter` in an `Advice` and pass it in `Wanted::Candidates`. Feed non-null integer build keys into `join.build(estimated_rows, budget_bytes)`. Call `finish()` only after exhausting the build side without error, because calling it early or on failure drops matches.

This example publishes the keys before opening the scan. A concurrent engine can open the probe scan first and publish while it runs.

Candidates pass `Query::filter`, but they can still include nonmembers even after publication. Keys outside the bitset budget fall back to a `[min, max]` range, and null probe keys always survive. Probing your join hash table stays your job.

```console
$ cargo run -p tutorial-engine --bin join
join candidates: 60 rows
```

## Push LIMIT and Top-N

Push row limits and leading `ORDER BY ... LIMIT` keys only when no host filter or join check sits above the scan. Otherwise rows rejected by the host count toward the limit. Here `refunds` covers both days, unlike `daily_refunds`.

In [`topn.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/topn.rs):

```rust
let mut limit = refunds(&plan)?;
limit.ordered = true;
limit.wanted = Wanted::First(10);
// ...
let mut query = refunds(&plan)?;
let key = OrderKey {
    expr: col("amount").bind(plan.dtype())?,
    descending: true,
    nulls_first: false,
};
query.wanted = if key.supported() {
    Wanted::TopN(TopN {
        keys: vec![key],
        float_order: FloatOrder::TotalOrder,
        limit: 5,
        offset: 0,
        complete: true,
    })
} else {
    Wanted::All
};
```

Pass `Wanted::First(n)` for a row limit, using `limit + offset` if your host strips an offset above the scan. ScanDAL returns at most `n` rows. For aggregated queries, `First` counts surviving input rows before aggregation.

Pass `Wanted::TopN` after checking `OrderKey::supported()`. Match `FloatOrder` to your engine's `NaN` and `-0.0` rules. Set `complete: false` when trailing sort keys remain in your host so ties at the cutoff survive. ScanDAL narrows candidates with a tightening cutoff, but `TopN` can still return extra rows. Final sorting, tie-breaking, and applying `offset` and `limit` stay your job.

```console
$ cargo run -p tutorial-engine --bin topn
first-10: 10 rows; top-5 candidates: 5 rows
```

## Push aggregates

Push scalar or grouped reductions when a query aggregates directly over a scan. ScanDAL can answer from metadata or aggregate encoded columns directly ([Aggregates](../internals/aggregates.md)). In [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/aggregate.rs):

```rust
let keys = vec![col("status").bind(plan.dtype())?];
let measures = vec![
    AggRequest::row_count(),
    AggRequest::expr(
        col("amount").bind(plan.dtype())?,
        Sum.bind(Default::default()),
    ),
];
let query = Query {
    rows: None,
    filter: Some(eq(col("day"), lit("2026-03-14")).bind(plan.dtype())?),
    emit: Emit::grouped_aggregate(keys, measures)?,
    ordered: false,
    wanted: Wanted::All,
};
let config = local_config(session.clone());
let scan = Scan::open(Arc::clone(&plan), query, config)?;
let mut ctx = ExecutionCtx::new(session);
// ...
// The footer alone can answer an unfiltered COUNT(*).
let scalar_q = Query {
    rows: None,
    filter: None,
    emit: Emit::scalar_aggregate(vec![AggRequest::row_count()]),
    ordered: false,
    wanted: Wanted::All,
};
let partial = scalar_q
    .metadata_partial(&plan, &mut ctx)
    .ok_or_else(|| vortex_err!("missing Parquet row count"))?;
let mut merger = PartialMerger::new(scalar_q.emit.aggregates(), |_| true)?;
merger.merge(&partial, &mut ctx)?;
let values = merger.finish()?;
```

For grouped aggregates, pass key expressions and `AggRequest` measures in `Emit::grouped_aggregate`. ScanDAL emits partial states, not final groups. Each batch carries keys `k0..` and states `a0..`, and the same key can repeat across batches. Merging partials, finalizing, and running `HAVING` stay your job. On `2026-03-14`, the four `refunded` partials sum to 1,000 rows and 5,090,000 in amount.

For scalar aggregates, pass `AggRequest` items in `Emit::scalar_aggregate`. When the query is unfiltered (`rows: None`, `filter: None`, `Wanted::All`), check `Query::metadata_partial` before `Scan::open`. If it returns `Some`, merge the partial with `PartialMerger` or your own reducer and skip the scan, using zero additional reads after opening the footer. If it returns `None`, open and run the scan normally. The example errors on `None` only because it expects this fixture to qualify.

```console
$ cargo run -p tutorial-engine --bin aggregate
partial: {k0: "refunded", a0: 250u64, a1: 1277500i64}
partial: {k0: "paid", a0: 3167u64, a1: 15944799i64}
partial: {k0: "shipped", a0: 1583u64, a1: 7935201i64}
...
metadata COUNT(*): 40000u64 (0 reads, 12 grouped partials)
```

## Install an allocator, a memory budget, and a cache

Install an allocator, a shared budget, or a metadata store when your engine tracks heap use, shares memory limits across scans, or reads the same files repeatedly. In [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/memory.rs):

```rust
let alloc = CountingAllocator::default();
let session = new_scan_session().with_allocator(BufferAllocatorRef::new(alloc.clone()));
let (file, plan) = open_orders(&session)?;

let pool_reserved = Arc::new(AtomicUsize::new(0));
let pool_id = Arc::as_ptr(&pool_reserved) as usize;
let bank = Memory::shared_accounted(pool_id, 64 << 20, PoolAccount(Arc::clone(&pool_reserved)));
let store = Store::with_workers(32 << 20, 4);
let objects = Sources::from(vec![Object {
    name: b"orders.parquet".to_vec(),
    revision: b"v1".to_vec(),
}]);
// ...
let mut config = local_config(session.clone());
config.bank = Some(Arc::clone(&bank));
config.store = Some(Arc::clone(&store));
config.objects = objects.clone();
```

- **Allocating buffers.** Pass an `allocator_api2::alloc::Allocator` to `MemorySessionExt::with_allocator` so decoded buffers come from your heap. Supply read bytes backed by the same session allocator when completing reads. The tutorial helper `pread` allocates a plain `Vec` instead.
- **Sharing reservations.** A shared bank is optional, and `Config::new` defaults to a 1 GiB private budget per scan. To share one across scans, build a `Memory` with `Memory::shared_accounted`, passing a stable `pool_id` and a `MemoryAccount`. Keep `grow` and `shrink` non-blocking, infallible, and free of calls back into `Memory`. The budget is soft: speculative work stops at the cap, while each scan can exceed it to finish its oldest work ([Memory](../internals/memory.md)). Taking a `Batch` releases the queued output charge from ScanDAL's bank, so retained batches count against yours. Borrowed read buffers keep their charge in the bank until you drop the array.
- **Reusing metadata.** Share a `Store` across scans and name each file in `Config::objects` with `Sources` of `Object` entries ([Caching](../internals/caching.md)). Set `Object::revision` (such as `b"v1"`) only when `(name, revision)` permanently names immutable bytes. Leave `revision` empty otherwise.

```console
$ cargo run -p tutorial-engine --bin memory
run 1: peak_bytes=212448, store_hits=0, alloc_live=454392
run 2: peak_bytes=212448, store_hits=40, alloc_live=454392
```

Run 2 hits the metadata store instead of re-parsing cached entries.

## Read profile counters

In [`profile.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/profile.rs):

```rust
let mut query = daily_refunds(&plan)?;
query.ordered = true;
let scan = Scan::open(plan, query, local_config(session))?;
assert_eq!(count_rows(&scan, &file)?, 1_000);
for (name, value) in scan.stats().metrics() {
    println!("{name}={value}");
}
```

Call `scan.stats()` during or after a scan to obtain a `Stats` snapshot. `Stats::metrics()` yields `(name, u64)` pairs mixing cumulative counters (such as `reads` and `rows_delivered`) with current gauges (such as `peak_bytes` and `bytes_in_flight`), plus non-zero pruning counts.

Against the 40,000-row fixture, `daily_refunds` prunes the four `2026-03-13` row groups from footer statistics. That leaves 20,000 rows considered in the four `2026-03-14` groups and 1,000 refunded rows delivered.

Sample run. Reads and timings vary across runs:

```console
$ cargo run -p tutorial-engine --bin profile
files=1
files_opened=1
files_excluded=0
rows_considered=20000
rows_delivered=1000
reads=6
bytes_read=233329
bytes_decoded=252192
store_hits=0
read_ns=94949
decode_ns=4669878
pages_decoded=12
values_tested=20000
peak_bytes=212448
...
```

## Open tables through Formats

To open table formats such as Iceberg or Delta Lake through the same registry:

1. Register table formats alongside file readers on `Formats::new().file(...).table(...)`.
2. Drive `TableFormat::open` with `Lookup::run` or `Lookup::run_async` over your `lookup::Host` or `lookup::AsyncHost`.
3. Inspect `table.dtype()` and pre-filter `table.count()` on the returned `Table`.
4. Probe `table.plan(None)`. If it returns `Lookup::Ready(plan)`, use that plan without driving pending work.
5. Otherwise bind your filter to `table.dtype()` and drive `table.plan(bound.as_ref())` to resolve the plan.
6. Keep the bound filter on `Query::filter`, because a table format may ignore the planning filter ([Add a table format](table-format.md)).

Every `Config`, `Query`, `Wanted`, and `Emit` option and what each adapter supplies is listed in the [Host API reference](../reference/host-api.md).
