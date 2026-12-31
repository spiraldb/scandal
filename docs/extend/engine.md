# Embed ScanDAL in an engine

A *host* is the program ScanDAL runs inside, whether a query engine like DuckDB or a standalone loader. ScanDAL opens no files, spawns no threads, and owns no sockets; you supply threads, byte-range reads, a monotonic nanosecond clock, and a memory budget, while ScanDAL owns pruning, read scheduling, and decoding ([How a scan runs](../internals/overview.md)).

You will build a host in five steps against `orders.parquet`: 40,000 rows in eight Parquet row groups of 5,000 rows each (four for `2026-03-13`, four for `2026-03-14`), with a string `day`, dictionary-encoded `status`, `customer`, `amount`, and a 120-byte `note`.

## Step 1: One thread over a local file

First, turn the file's footer into a *plan*, the tree describing row groups, columns, and stored facts such as min/max statistics and dictionaries. Open the file, register Parquet in [`Formats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) so your host stays format-agnostic, and resolve the footer through [`load`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/seam/load.rs).

```rust
let path = Path::new("orders.parquet");
let file = File::open(path)?;
let session = new_scan_session();
let formats = Formats::new().file(scandal_parquet::Parquet);
let reader = formats.of(path).ok_or_else(|| vortex_err!("unknown format"))?;

let tail = Span::trailer(0, file.metadata()?.len());
let plan = load(&reader.open(tail, &session), &session, |s| pread(&file, s))?;
let plan = Arc::clone(plan.as_ref());
```

ScanDAL uses Vortex arrays and expressions for in-memory columns; [`new_scan_session`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/session.rs) builds the `VortexSession` holding functions, kernels, and allocator hooks. A [`Span`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/inputs.rs) is a byte range `(object, offset, len)` in a numbered file; `Span::trailer` names the last 65,535 bytes of object `0` here, and `pread` reads it via `FileExt::read_exact_at` into a `ByteBuffer`. `reader.open` returns a lazy footer description, and `load` drives it synchronously to `Arc<Arc<Plan>>` (unwrapped with `Arc::clone(plan.as_ref())`). Skip `Formats` and you hard-code Parquet instead of choosing a reader by extension; join multiple same-schema files with `Plan::concat`.

Next, open a [`Scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) and drive it from one [`Worker`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), the handle that runs scan turns on your thread.

```rust
let query = Query {
    rows: None,
    filter: None,
    emit: Emit::Project(root().bind(plan.dtype())?),
    ordered: true,
    wanted: Wanted::All,
};
let mut config = Config::new(session);
config.clock = now;
let scan = Scan::open(plan, query, config)?;
let mut worker = scan.worker();
let mut total = 0;

loop {
    match worker.step(now)? {
        Progress::Output(batch) => {
            total += batch.array.len();
            let cols = batch.array.dtype().as_struct_fields().nfields();
            println!("batch {}: {} rows, {} cols", batch.sequence, batch.array.len(), cols);
        }
        Progress::Continue => {}
        Progress::Idle => while let Some(read) = scan.next_read(now()) {
            let sent = now();
            let bytes = pread(&file, read.span());
            read.complete_timed(sent, now, bytes);
        },
        Progress::Done => break,
    }
}
println!("total: {total} rows");
```

[`Query`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) describes what to return: [`Emit::Project`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs) with `root()` keeps every column, `ordered: true` numbers `batch.sequence` in row order, and [`Wanted::All`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) asks for every surviving row. [`Config::new`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) defaults to one worker, a 1 GiB private memory budget, and local-disk settings; `config.clock = now` supplies a monotonic nanosecond clock based on elapsed time since a fixed `Instant`. ScanDAL uses `config.clock` to time metadata work. Decoding and reads use the times you supply to `step`, `next_read` and `complete_timed`.

Each `worker.step(now)` runs one bounded CPU turn and returns [`Progress`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs): `Output` yields a [`Batch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/batch.rs) of rows handed to the host at once. Its `array` is a Vortex struct array (Arrow hosts export it via [`ScanArrowExt::export_struct`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/arrow.rs)). `Continue` means step again, `Idle` means this worker has no work ready, and `Done` ends the scan. On `Idle`, call `scan.next_read(now())` until it returns `None`. Each [`Read`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) covers one byte range. `complete_timed` delivers the bytes and separates transfer time from host setup. Dropping a `Read` requeues the ranges still needed.

```console
$ cargo run --bin step1
batch 0: 5000 rows, 5 cols
batch 1: 5000 rows, 5 cols
...
batch 7: 5000 rows, 5 cols
total: 40000 rows
```

## Step 2: A filter and a projection

Step 1 reads all 40,000 rows and the 120-byte `note`. To run `SELECT customer, amount FROM orders WHERE day = '2026-03-14' AND status = 'refunded'`, replace `query` using `vortex_expr` (`pack` builds the output struct; `and`, `eq`, `col`, and `lit` build the filter) and print the first row of each batch with a Vortex `ExecutionCtx`.

```rust
let emit = Emit::Project(
    pack([("customer", col("customer")), ("amount", col("amount"))], Nullability::NonNullable)
        .bind(plan.dtype())?,
);
let filter = and(eq(col("day"), lit("2026-03-14")), eq(col("status"), lit("refunded")))
    .bind(plan.dtype())?;
let query = Query {
    rows: None,
    filter: Some(filter),
    emit,
    ordered: true,
    wanted: Wanted::All,
};
```

Bind expressions against `plan.dtype()` before `Scan::open`; for column ordinals, [`Path::project`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/fields.rs) builds the same `Emit::Project`. Each condition (a part of the filter joined by `AND`) in `Query::filter` belongs to ScanDAL alone. ScanDAL skips the four `2026-03-13` row groups from footer statistics, checks `status` against its dictionary, and never decodes `note`. Leave an unsupported condition (such as a host UDF) out of `filter`, evaluate it above the scan, and keep its columns in `emit`.

```console
$ cargo run --bin step2
batch 0: 250 rows, first={customer: 1i64, amount: 100i64}
batch 1: 250 rows, first={customer: 1001i64, amount: 5100i64}
batch 2: 250 rows, first={customer: 1i64, amount: 100i64}
batch 3: 250 rows, first={customer: 1001i64, amount: 5100i64}
total: 1000 rows
```

## Step 3: Worker threads and separate reader threads

In Step 2, decoding pauses while the thread blocks in `pread`. To overlap decoding and reads across cores, set `config.workers = 4`, `config.reads = 2`, and `query.ordered = false` (emitting completed batches without waiting behind a slower row group), and wire `config.notify` and `config.reader` to two `Bell` condition variables.

```rust
#[derive(Default)]
struct Bell { rung: Mutex<u64>, heard: Condvar }

impl Bell {
    fn ring(&self) { *self.rung.lock().unwrap() += 1; self.heard.notify_all(); }
    fn count(&self) -> u64 { *self.rung.lock().unwrap() }
    fn wait(&self, seen: u64) {
        let mut rung = self.rung.lock().unwrap();
        while *rung == seen { rung = self.heard.wait(rung).unwrap(); }
    }
}
```

Inside `std::thread::scope`, spawn reader threads waking on `config.reader` (stopped by an `AtomicBool`, `done`) and worker threads waking on `config.notify`.

```rust
let reader_handles: Vec<_> = (0..readers).map(|_| scope.spawn(|| loop {
    let seen = read_bell.count();
    if let Some(read) = scan.next_read(now()) {
        let sent = now();
        let bytes = pread(&file, read.span());
        read.complete_timed(sent, now, bytes);
    } else if done.load(Ordering::Acquire) {
        return;
    } else {
        read_bell.wait(seen);
    }
})).collect();

let worker_handles: Vec<_> = (0..workers).map(|id| {
    let mut worker = scan.worker();
    let (work_bell, out) = (&work_bell, &out);
    scope.spawn(move || -> VortexResult<()> { loop {
        let seen = work_bell.count();
        match worker.step(now)? {
            Progress::Output(b) => out.lock().unwrap().push((id, b.sequence, b.array.len())),
            Progress::Continue => {}
            Progress::Idle => work_bell.wait(seen),
            Progress::Done => return Ok(()),
        }
    }})
}).collect();
```

`Scan::open` allocates `config.workers` slots, called *seats* ([Workers](../internals/workers.md)); each `scan.worker()` tries to claim one and frees it on drop. If no seat was free, `step` tries again and fails if all are still taken. Latch `bell.count()` *before* `worker.step` or `scan.next_read`: reading it afterward lets a wake land before `wait` and hang the thread. Never call back into `Scan` from `notify` or `reader`, as ScanDAL runs them under internal state. When all workers return `Done` or a worker returns an error, set `done` and ring `read_bell`. For row order across workers, keep `ordered: true` and reorder on `batch.sequence` (`0, 1, 2, ...`, gap-free) in your sink.

```console
$ cargo run --bin step3
worker 0 -> batch 0: 250 rows
worker 1 -> batch 1: 250 rows
worker 0 -> batch 2: 250 rows
worker 0 -> batch 3: 250 rows
total: 1000 rows in 4 batches
```

## Step 4: An async host over an object store

For a store with a round-trip latency of tens of milliseconds, run reads as async tasks on Tokio. Open the footer with [`Load::run_async`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/seam/load.rs) over any `object_store::ObjectStore` where `fetch` wraps `get_range` into a `ByteBuffer` (the sample preloads `orders.parquet` into `InMemory`; S3 or GCS drop straight in).

```rust
let tail = Span::trailer(0, file_len);
let plan = Load::new(&reader.open(tail, &session), &session, &[])
    .run_async(|s| fetch(store.as_ref(), &key, s), || async {})
    .await?;
let plan = Arc::clone(plan.as_ref());
```

`Load::new` takes `&[]` when files are unnamed for caching and uses an unbounded budget, so `|| async {}` never waits. Set `config.link = LinkEstimate::OBJECT_STORE` ([`LinkEstimate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs) seeds latency and throughput until live reads replace it) and `config.reads = 32`. [`ReaderQueue`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/readers.rs) tells the host how many tasks to spawn by subtracting queued tasks from `scan.more_reads()`.

```rust
fn spawn_readers(scan: &Arc<Scan>, queue: &Arc<ReaderQueue>, store: &Arc<dyn ObjectStore>, key: &Arc<ObjPath>) {
    for slot in queue.fill(scan) {
        let (scan, queue, store, key) = (Arc::clone(scan), Arc::clone(queue), Arc::clone(store), Arc::clone(key));
        tokio::spawn(async move {
            let Some(mut read) = slot.next_read(&scan, now()) else { return };
            loop {
                let sent = now();
                let bytes = fetch(store.as_ref(), &key, read.span()).await;
                read.complete_timed(sent, now, bytes);
                let next = scan.next_read(now());
                spawn_readers(&scan, &queue, &store, &key);
                let Some(next) = next else { break };
                read = next;
            }
        });
    }
}
```

[`QueuedReader::next_read`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/readers.rs) decrements the queued count *before* asking the scan, so demand arriving after a miss is never hidden behind an exiting task. Buffering reads ahead defeats late pruning ([I/O scheduling](../internals/io.md)).

Wire `config.notify` and `config.reader` to `tokio::sync::Notify::notify_waiters`, run a task calling `spawn_readers` when `reader_wake` fires (restarting reads after memory pauses), and yield every `STEPS_PER_YIELD` (`8`) steps so decoding does not starve network tasks. Both `None` from `next_read` and `more_reads` arm `config.reader`, so wire it only to code that pulls reads; wiring it to an idle worker that calls `more_reads` wakes that worker on its own step.

```rust
let mut worker = scan.worker();
let mut budget = STEPS_PER_YIELD;
loop {
    if budget == 0 { tokio::task::yield_now().await; budget = STEPS_PER_YIELD; }
    budget -= 1;
    let notified = progress.notified();
    let step = worker.step(now)?;
    spawn_readers(&scan, &queue, &store, &key);
    match step {
        Progress::Output(batch) => { worker.handoff(None); rows += batch.array.len(); }
        Progress::Continue => {}
        Progress::Idle => notified.await,
        Progress::Done => return VortexResult::Ok(rows),
    }
}
```

`progress.notified()` before `worker.step` captures Tokio's waiter generation so wakes before `Idle` are never lost; `worker.handoff(None)` keeps the wait out of the host's cost per row. Omit `LinkEstimate::OBJECT_STORE` and ScanDAL starts with local disk estimates.

```console
$ cargo run --bin step4
total: 1000 rows (7 reads)
```

## Step 5: What a query engine adds

A host's *adapter* (the code connecting ScanDAL to one query engine) hands over operators one at a time, recognizing each shape and passing it whole without pricing it.

### A runtime filter from a join

A *runtime filter* is a filter a join or Top-N builds while the scan runs ([Runtime filters](../internals/runtime-filters.md)). Wrap an integer [`JoinFilter`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/join.rs) in [`Advice`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs) under `Wanted::Candidates`, then publish build keys once exhausted (passing estimated build rows and memory budget in bytes to `join.build`).

```rust
let join = JoinFilter::default();
let advice = join.advice("customer", plan.dtype())?;
let query = Query {
    rows: None,
    filter: Some(eq(col("status"), lit("refunded")).bind(plan.dtype())?),
    emit,
    ordered: false,
    wanted: Wanted::Candidates(vec![advice]),
};
let build_keys = [1i64, 21, 41];
let mut keys = join.build(build_keys.len() as u64, 1 << 20);
keys.extend(build_keys.iter().copied());
keys.finish();
```

`Advice` only rules rows out (never proves a match), so your engine still probes its hash table on returned rows. Call `keys.finish()` only after exhausting the build side; calling it on error or drop drops valid matches. Attach an interval check for host bitmaps via `Advice::with_integer_lookup`.

```console
$ cargo run --bin step5 -- join
join candidates: 60 rows
```

### A limit and Top-N

Use `Wanted::First(n)` for a row limit (`limit + offset` when your host skips the offset). For `ORDER BY ... LIMIT k`, check [`OrderKey::supported`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) and pass [`Wanted::TopN`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs).

```rust
let key = OrderKey { expr: col("amount").bind(plan.dtype())?, descending: true, nulls_first: false };
let wanted = if key.supported() {
    Wanted::TopN(TopN {
        keys: vec![key], float_order: FloatOrder::TotalOrder, limit: 5, offset: 0, complete: true,
    })
} else {
    Wanted::All
};
```

Choose a `FloatOrder` that matches your engine's `NaN` and `-0.0` rules. Never pass `Wanted::First` or `Wanted::TopN` beneath a filter or join check that the host still has to apply. Rows the host rejects would count toward the limit. `Wanted::TopN` uses available bounds to prefer promising files. Your engine still sorts and trims candidates (set `complete: false` to keep boundary ties when another sort key stays in the host).

```console
$ cargo run --bin step5 -- topn
first-10: 10 rows; top-5 candidates: 5 rows
```

### Aggregates

Push scalar or grouped reductions with [`Emit::scalar_aggregate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs), `Emit::grouped_aggregate`, and [`AggRequest`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/aggregate.rs) ([Aggregates and UNNEST](../internals/aggregates.md)).

```rust
let keys = vec![col("status").bind(plan.dtype())?];
let measures = vec![
    AggRequest::row_count(),
    AggRequest::expr(col("amount").bind(plan.dtype())?, Sum.bind(Default::default())),
];
let emit = Emit::grouped_aggregate(keys, measures)?;
```

For this run, filter on `day = '2026-03-14'` alone. Grouped scans emit keys `k0..` and partial states `a0..` (keys repeat across batches and workers), so merge partials before finalizing. For an unfiltered scalar aggregate (`rows: None`, `Wanted::All`), check [`Query::metadata_partial`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs) before `Scan::open`. If it returns a partial state, finalize via [`PartialMerger`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by.rs) without further reads.

```console
$ cargo run --bin step5 -- agg
partial: {k0: "refunded", a0: 250u64, a1: 1277500i64}
partial: {k0: "paid", a0: 3167u64, a1: 15944799i64}
...
metadata COUNT(*): 40000u64 (0 reads, 12 grouped partials)
```

### Custom buffer allocator and memory budget

For bounded reuse, wrap your allocator with `scandal::session::BufferPool::new(allocator, idle_bytes)` before installing it. Call `.accounted(account)` on the pool to mirror idle bytes through `MemoryAccount`. Sessions that ScanDAL creates, including those of the DataFusion adapter and the C library, come with a pool. A session you supply keeps its allocator. The DuckDB adapter pools DuckDB's allocator, and the Python Polars adapter uses the Polars allocator directly.

Install your `allocator_api2::alloc::Allocator` via `MemorySessionExt::with_allocator` so decoded buffers live in your engine's heap. Share one [`Memory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs) budget keyed by a stable pool address (`pool_id`) with a [`MemoryAccount`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs) mirror, and share a metadata [`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) keyed by file name and revision (`Sources` and `Object`), byte range, parser, result type and part.

```rust
let session = new_scan_session().with_allocator(BufferAllocatorRef::new(alloc.clone()));
let bank = Memory::shared_accounted(pool_id, 64 << 20, PoolAccount(Arc::clone(&reserved)));
let store = Store::with_workers(32 << 20, 4);
let objects = Sources::from(vec![Object { name: b"orders.parquet".to_vec().into(), revision: b"v1".to_vec().into() }]);

let mut config = Config::new(session.clone());
config.clock = now;
config.bank = Some(Arc::clone(&bank));
config.store = Some(Arc::clone(&store));
config.objects = objects.clone();
```

`Memory` is a soft cap: work needed for the next batch can borrow past capacity to avoid deadlock ([Memory, caching and cancellation](../internals/memory.md)). `MemoryAccount` methods must never fail, block, or re-enter `Memory`. Leave `Object::revision` empty unless the name and revision always identify the same bytes. This rules out a weak ETag alone and local files whose data or metadata changed in the last second.

```console
$ cargo run --bin step5 -- memory
run 1: peak_bytes=227288, store_hits=0, alloc_live=0
run 2: peak_bytes=227288, store_hits=40, alloc_live=0
```

### Cancellation

When downstream fails, a query is interrupted, or a host `LIMIT` finishes, call [`Scan::cancel`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs).

```rust
if seen >= 5_000 {
    let err = vortex_err!("host stopped after {seen} rows");
    scan.cancel(err.clone());
    return Err(err);
}
```

On a live scan, `cancel` drops queued work, makes `next_read` return `None`, and wakes waiting workers with that error. Once the scan has finished or failed, `cancel` leaves that result in place. Omit `cancel` when export fails on the last batch and siblings can see `Done` instead. In-flight reads finish safely; async hosts should also abort their futures. Dropping `Scan` also cancels unfinished work, and if a host callback panics inside a scan call, ScanDAL cancels the scan before resuming unwinding.

```console
$ cargo run --bin step5 -- cancel
cancel result: host stopped after 5000 rows
```

### Profile counters

Call [`Scan::stats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) and iterate [`Stats::metrics`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/profile.rs) to populate `EXPLAIN ANALYZE`.

```rust
for (name, value) in scan.stats().metrics() {
    println!("{name}={value}");
}
```

`Stats::metrics` omits zero-valued optional counters, showing only the pruning and decoding that ran.

```console
$ cargo run --bin step5 -- profile
files=1
files_opened=1
files_excluded=0
rows_considered=20000
rows_delivered=1000
reads=7
bytes_read=233119
bytes_decoded=369280
store_hits=0
read_ns=197752
decode_ns=2755075
pages_decoded=12
values_tested=20000
```

### Opening tables

Drive [`TableFormat::open`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) (and file-reader `check`) via [`Lookup::run`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/lookup.rs) or `run_async`: `list` returns immediate children and store metadata, `sizes` preserves order (`None` if missing), `whole` loads one object, and `read` runs one `Load` over all named objects (calling `Files::publish_immutable` when `immutable` is true). Probe `table.plan(None)`; if pending, call `table.plan(filter)` after binding filters.

## What a host can supply

Start with the defaults in `Config::new`. Supply every field of `Query` when you open the scan.

| Host input | Default if omitted | DataFusion adapter | DuckDB adapter | Polars adapter |
| --- | --- | --- | --- | --- |
| Monotonic clock (`Config::clock`) | `\|\| 0` (no metadata timing) | [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) | [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) | [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| Worker count (`Config::workers`) | `1` seat | [`exec.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) | [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) | [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| Read concurrency (`Config::reads`, `ReaderQueue`) | `usize::MAX`, inline pulls | `ReaderQueue` in [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) | Async pool in [`readers.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/readers.rs) | Remote `ReaderQueue` in [`driver.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/driver.rs) |
| Storage profile (`Config::link`) | `LinkEstimate::LOCAL_DISK` | [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) | [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) | [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| Worker wake (`Config::notify`, per-seat `Config::ring` + `Worker::seat`) | No-op; broadcast without `ring` | `notify` in [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) (`ring` unsafe with unpolled streams) | `notify` + `ring` in [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) | `notify` in [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| Reader wake (`Config::reader`) | No-op (poll after steps) | Polls `keep_reading` in [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) | Local wake in [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) | Polls `ReaderQueue` in [`driver.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/driver.rs) |
| Projection batch row cap (`Config::batch_rows`) | `usize::MAX` (full filtered range) | [`exec.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) | [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) | [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| Shared memory (`Config::bank`, `MemoryAccount`) | Private 1 GiB `Memory` | [`host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) | [`allocator.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/allocator.rs) | [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| Buffer allocator (`with_allocator`) | Pooled global allocator | Pooled default | [`allocator.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/allocator.rs) | [`python/scandal/src/lib.rs`](https://github.com/spiraldb/scandal/blob/develop/python/scandal/src/lib.rs) |
| Metadata cache (`Config::store`, `Config::objects`) | No cross-scan cache | [`table.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs) | [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) | [`source.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/source.rs) |
| Output order (`Query::ordered`) | Host chooses | [`exec.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) | [`ffi.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/ffi.rs) | [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| Filter, projection, `UNNEST`, aggregates (`Query`) | Host chooses | [`exec.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) | [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) | [`pushdown.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs) |
| Limit, Top-N, join filters (`Wanted`) | Host chooses | [`exec.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) | [`scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) | [`pushdown.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs), [`join.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/join.rs) |
| Planner estimates (`Plan::cardinality`, [`Cardinality::estimate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/estimate.rs)) | Host guesses ([Planner estimates](../internals/estimates.md)) | [`stats.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/stats.rs) | [`statistics.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/statistics.rs) | [Join filter sizing only](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/join.rs) |
| Position lookups ([`Gather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs), `Query::rows`) | Full scan ([Row positions and Gather](../internals/positions.md)) | [`take.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs) | [`take.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan/take.rs) | [`driver.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/driver.rs) |
| Profile counters (`Scan::stats`, `Stats::metrics`) | Unused unless queried | [`exec.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) | [`ffi.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/ffi.rs) | [`lib.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
