# Embed ScanDAL in an engine

To embed ScanDAL, you register format readers, open a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table."), bind a query, drive workers on your own threads, pull byte-range reads, and export batches. ScanDAL owns pruning, read coalescing, read-ahead, and decoding ([How a scan runs](../internals/overview.md)).

Every listing below comes from [`examples/engine`](https://github.com/spiraldb/scandal/tree/develop/examples/engine), which uses `std::os::unix::fs::FileExt` on Unix. Each binary generates a 40,000-row Parquet fixture in eight 5,000-row groups with columns `day`, `status`, `customer`, `amount`, and `note`. Run the serial example from a clone of the repository:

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

`Formats::of` picks a registered reader by extension, and a generic host also resolves `reader.check(path)` before opening. `Span::trailer` covers up to the last 65,535 bytes of object `0`, and `reader.open` returns a [cell](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it names the bytes it needs and the function that turns them into a value.") describing the footer without performing I/O. `load` resolves that cell synchronously through `LocalFile::pread`, which reads into a `ByteBuffer` from `session.allocator()`.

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

`new_scan_session()` builds the `VortexSession` holding expression functions, kernels, and the buffer allocator. `Config::new` defaults to one worker, a 1 GiB private budget, and local-disk link priors, while `config.clock` supplies monotonic nanoseconds via `now`.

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

A `Worker` claims one [seat](../reference/glossary.md#seat "One of a scan's fixed worker slots, holding its per-worker scratch state. A host thread claims a seat through a Worker handle while stepping the scan.") and runs one non-blocking CPU turn per `worker.step(now)`:

- `Output(batch)` delivers a `Batch`. Its `array` matches the `Emit` type, which is a struct here because `plan.dtype()` is a struct, and columns may stay encoded. Its `sequence` numbers batches from zero without gaps ([Output and ordering](../reference/host-api.md#output-and-ordering)).
- `Continue` means the worker finished a bounded turn. Step again.
- `Idle` means no CPU task is ready. Drain `scan.next_read(now())` until `None` in this serial loop.
- `Done` reports the shared terminal outcome and ends this worker's loop. It does not wait for sibling workers, concurrent exports, or in-flight reads, which the host must join separately ([Driving workers](../reference/host-api.md#driving-workers)).

Arrow hosts enable `scandal`'s `arrow` feature and export with `ScanArrowExt::export_struct`. Each `Read` from `scan.next_read` is formed at pull time, possibly coalescing nearby ranges. `complete_timed(sent, now, bytes)` separates transfer time from host setup ([I/O scheduling](../internals/io.md)). Complete failed reads with `Err` so ScanDAL decides whether the span was required, because dropping a `Read` lets the scan ask again.

## Cancel a scan

Cancel a scan when a query is interrupted, a downstream operator fails, or a host `LIMIT` stops pulling. In [`cancel.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/cancel.rs):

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

`scan.cancel(err)` drops queued work, makes `next_read` return `None`, and wakes waiting workers to return `err` unless a terminal outcome already won. Stopping reader threads and aborting in-flight async reads stay your job ([Errors and cancellation](../reference/host-api.md#errors-and-cancellation)).

```console
$ cargo run -p tutorial-engine --bin cancel
cancel result: host stopped after 5000 rows
```

## Push a filter and a projection

Push projections and predicates so ScanDAL skips row groups from statistics, filters encoded columns directly, and avoids decoding unused columns. In the fixture, four row groups hold `day = "2026-03-13"` and four hold `day = "2026-03-14"`, while `status` is dictionary-encoded with one row in twenty set to `"refunded"`.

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

Bind every `vortex_expr` expression to `plan.dtype()` before `Scan::open`. Transfer ownership to ScanDAL only for exact pushed conjuncts, leaving unsupported predicates and inexact originals above the scan with their input columns in `Emit::Project`. Keep any fallible term, such as division or a checked cast, above the scan whenever an earlier guard stayed unpushed or inexact so it cannot fail on excluded rows. Here footer statistics prune the four `2026-03-13` groups, the dictionary settles `status`, and `note` is never decoded.

```console
$ cargo run -p tutorial-engine --bin filter
batch 0: 250 rows, first={customer: 1i64, amount: 100i64}
batch 1: 250 rows, first={customer: 1001i64, amount: 5100i64}
batch 2: 250 rows, first={customer: 1i64, amount: 100i64}
batch 3: 250 rows, first={customer: 1001i64, amount: 5100i64}
total: 1000 rows
```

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

`scan.stats()` returns a snapshot, and `Stats::metrics()` yields counters, gauges, and non-zero pruning counts. Against the 40,000-row fixture, `daily_refunds` prunes four row groups and leaves 20,000 rows considered and 1,000 delivered. See [Counters](../reference/host-api.md#counters) for metric definitions and which counters require the `counters` Cargo feature.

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
read_ns=138053
decode_ns=4867781
pages_decoded=12
values_tested=20000
peak_bytes=212448
...
```

## Scale out with OS threads or async I/O

Overlap I/O and decoding with either OS threads or an async runtime. Both drivers follow the wake, callback, `ReaderQueue`, and shutdown rules documented in [Driving workers](../reference/host-api.md#driving-workers) and [Driving reads](../reference/host-api.md#driving-reads).

### Alternative 1: Worker and reader threads

For thread-pool hosts, wire `config.notify` and `config.reader` to a generation-counted condvar such as `Bell` in [`threads.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/threads.rs).

```rust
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
// ...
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

Sampling `bell.count()` before `worker.step` or `scan.next_read` prevents lost wakeups, and setting `done` plus ringing `read_bell` after joining workers exits sleeping readers. Because `daily_refunds` sets `ordered: false`, batches arrive as each [stretch](../reference/glossary.md#stretch "A range of rows in a file that is filtered together.") finishes. Set `ordered: true` and reorder on `batch.sequence` when downstream needs row order.

```console
$ cargo run -p tutorial-engine --bin threads
worker 1 -> batch 0: 250 rows
worker 1 -> batch 1: 250 rows
worker 1 -> batch 2: 250 rows
worker 1 -> batch 3: 250 rows
total: 1000 rows in 4 batches
```

### Alternative 2: Async tasks over object storage

For async executors or high-latency object storage, open footers with `Load::run_async`, set `config.link = LinkEstimate::OBJECT_STORE`, and spawn read tasks through `ReaderQueue::fill` so each task calls `slot.next_read` only when it starts. In [`object-store.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/object-store.rs):

```rust
impl Readers {
    fn spawn_readers(self: &Arc<Self>, reads: &mut JoinSet<()>) {
        while reads.try_join_next().is_some() {}
        for slot in self.queue.fill(&self.scan) {
            let readers = Arc::clone(self);
            reads.spawn(async move {
                // Claim the read only when the executor starts this task.
                let Some(mut read) = slot.next_read(&readers.scan, now()) else {
                    return;
                };
                loop {
                    let sent = now();
                    let bytes = fetch(readers.store.as_ref(), &readers.key, read.span()).await;
                    read.complete_timed(sent, now, bytes);
                    let next = readers.scan.next_read(now());
                    readers.wake.notify_one();
                    let Some(next) = next else { break };
                    read = next;
                }
            });
        }
    }
}
// ...
let tail = Span::trailer(0, file_len);
let plan = Load::new(&reader.open(tail, &session), &session, &[])
    .run_async(|s| fetch(store.as_ref(), &key, s), || async {})
    .await?;
let plan = Arc::clone(plan.as_ref());
// ...
// A memory reservation can become available while every worker is asleep.
let driver = Arc::clone(&readers);
let mut wake_driver = JoinSet::new(); // Dropping the set aborts the task on every exit.
wake_driver.spawn(async move {
    let mut reads = JoinSet::new();
    loop {
        driver.spawn_readers(&mut reads);
        driver.wake.notified().await;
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
            readers.wake.notify_one();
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

Aborting the wake driver and in-flight read tasks on every exit, including early worker errors, ensures no background I/O or `Scan` handle outlives the query. Periodic `yield_now()` prevents CPU-bound decoding from starving network tasks, and `worker.handoff(None)` excludes async consumption from ScanDAL's host-cost estimate. Sample run, where read count varies with concurrency:

```console
$ cargo run -p tutorial-engine --bin object-store
total: 1000 rows (6 reads)
```

## Fetch shuffled rows by position

Training loops and external indexes read arbitrary row addresses out of order, often with duplicates and several batches announced ahead. Enable `scandal`'s `gather` feature and drive [`Gather`](../internals/positions.md) over the same pinned `Plan`. In [`positions.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/positions.rs):

```rust
let gather = Gather::open(plan, vec![2], local_config(session))?; // customer
let requests = [[5_008, 40_000, 2, 5_008], [19, 0, 8, 2], [39_999, 7, 5, 4]];
for (id, rows) in requests.iter().enumerate() {
    gather.announce(id as u64, Arc::from(*rows))?;
}
gather.end();

let mut delivered = 0;
loop {
    let batch = match gather.pop()? {
        Poll::Ready(Some(batch)) => batch,
        Poll::Ready(None) => break,
        Poll::Pending => {
            if !gather.turn()? {
                let read = gather
                    .next_read(now())
                    .ok_or_else(|| vortex_err!("gather stalled"))?;
                let sent = now();
                let bytes = file.pread(read.span());
                read.complete_timed(sent, now, bytes);
            }
            continue;
        }
    };
    // ...
    let mut missing = batch.missing().iter().copied().peekable();
    for (slot, row) in (0u32..).zip(rows) {
        if missing.next_if_eq(&slot).is_some() {
            assert_eq!(row, 40_000);
            result.push("missing".to_owned());
        } else {
            let customer = values.next().ok_or_else(|| vortex_err!("short batch"))?;
            assert_eq!(*customer, i64::try_from(row % 2_000 + 1)?);
            result.push(customer.to_string());
        }
    }
```

Announce upcoming batches with `gather.announce(id, positions)` and call `gather.end()` after the last one. Drive `gather.pop()`, `gather.turn()`, and `gather.next_read(now())` until `Poll::Ready(None)`. Results arrive in announcement order with request order and duplicates preserved, so `5_008` appears twice in batch 0. Deleted or out-of-range positions such as `40_000` are omitted from `batch.array` and reported by zero-based request ordinal in `batch.missing()` ([Output and ordering](../reference/host-api.md#output-and-ordering)).

```console
$ cargo run -p tutorial-engine --bin positions
batch 0: [5008, 40000, 2, 5008] -> customers [1009, missing, 3, 1009]
batch 1: [19, 0, 8, 2] -> customers [20, 1, 9, 3]
batch 2: [39999, 7, 5, 4] -> customers [2000, 8, 6, 5]
```

## Pushdown recipes

[Optimizer rules](optimizer-rules.md) lists the plan shapes and rewrite contracts that produce these requests in a query engine. The join and Top-N recipes below use `refunds`, which filters only `status = "refunded"` across both days. Full eligibility and merge rules live in [Describing a query](../reference/host-api.md#describing-a-query) and [Runtime filters](../reference/host-api.md#runtime-filters).

### Runtime filter from a join

Use a [runtime filter](../reference/glossary.md#runtime-filter "A filter that a join or a Top-N produces while the scan is running.") on a hash-join probe side where unmatched rows can be dropped ([Runtime filters](../internals/runtime-filters.md)). In [`join.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/join.rs):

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

Pass the `Advice` in `Wanted::Candidates` and call `keys.finish()` only after exhausting the build side without error, or you will drop valid matches. Candidates can still include nonmembers and null probe keys, so probing your join hash table stays your job.

```console
$ cargo run -p tutorial-engine --bin join
join candidates: 60 rows
```

### LIMIT and Top-N

Push row limits and leading `ORDER BY ... LIMIT` keys only when no host filter or join check sits above the scan. In [`topn.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/topn.rs):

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

Pass `limit + offset` to `Wanted::First`, and set `complete: false` on `Wanted::TopN` when trailing sort keys remain in your host. `TopN` can still return extra candidates, so final sorting, tie-breaking, and applying `offset` and `limit` stay your job.

```console
$ cargo run -p tutorial-engine --bin topn
first-10: 10 rows; top-5 candidates: 5 rows
```

### Aggregates

Import `scandal_vortex_kernels::AccumulatorSet` to merge partial states. Push scalar or grouped reductions when a query aggregates directly over a scan ([Aggregates](../internals/aggregates.md)). In [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/aggregate.rs):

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
let mut merger = AccumulatorSet::new(scalar_q.emit.aggregates(), |_| true)?;
merger.merge(&partial, &mut ctx)?;
let values = merger.finish()?;
```

Grouped scans emit partial states (`k0..`, `a0..`), and the same key can repeat across batches or within a single batch. Merging partials, finalizing, and evaluating `HAVING` stay your job. For unfiltered scalar aggregates, check `Query::metadata_partial` before `Scan::open` to answer from metadata with zero extra reads.

```console
$ cargo run -p tutorial-engine --bin aggregate
partial: {k0: "refunded", a0: 250u64, a1: 1277500i64}
partial: {k0: "paid", a0: 3167u64, a1: 15944799i64}
partial: {k0: "shipped", a0: 1583u64, a1: 7935201i64}
...
metadata COUNT(*): 40000u64 (0 reads, 12 grouped partials)
```

## Install an allocator, a memory budget, and a cache

In [`memory.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/memory.rs):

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

Install an `allocator_api2::alloc::Allocator` via `MemorySessionExt::with_allocator` and allocate read buffers through the same session allocator, as `LocalFile::pread` does, so both read bytes and decoded arrays count under your allocator. Share one `Memory` across concurrent scans with `Memory::shared_accounted` and non-blocking `MemoryAccount` hooks. The budget is soft: speculative work pauses at the cap while each scan's oldest work finishes. See [Charges follow buffers](../internals/memory.md#charges-follow-buffers) for who pays for each buffer and when charges end. Share a `Store` across scans with non-empty `Object::revision` only when `(name, revision)` permanently names immutable bytes ([Metadata cache](../internals/caching.md)).

```console
$ cargo run -p tutorial-engine --bin memory
run 1: peak_bytes=212448, store_hits=0, alloc_live=520183
run 2: peak_bytes=212448, store_hits=40, alloc_live=520183
```

Run 2 reuses cached entries from `Store` instead of re-parsing them.

## Open tables through Formats

Register table formats alongside file readers on `Formats::new().file(...).table(...)` and drive `TableFormat::open` and `Table::plan` through `Lookup::run` or `Lookup::run_async` ([How the host opens a table](table-format.md#how-the-host-opens-a-table)). Probe `table.plan(None)` first: if it returns `Lookup::Ready(plan)`, use that plan immediately without a second lookup, and always keep the bound filter on `Query::filter`.

For every `Config`, `Query`, `Wanted`, `Emit`, and C API option, see [Host reference](../reference/host-api.md).
