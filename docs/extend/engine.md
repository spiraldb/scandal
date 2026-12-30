# Embed ScanDAL in an engine

To embed ScanDAL in a query engine or another program that scans columnar files, such as a training loader, you supply threads, byte-range I/O, a memory budget, and a monotonic nanosecond clock. ScanDAL owns pruning, scheduling, read coalescing, and decoding ([How a scan runs](../internals/overview.md)).

## The smallest working host

The repository's minimal host is [`crates/scandal-formats/examples/scan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-formats/examples/scan.rs), and the unit-test runner in [`crates/scandal/src/tests/host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/tests/host.rs) uses the same loop. Every host does four things: open a [`Plan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) and a [`Scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), step a [`Worker`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), serve reads from `Scan::next_read`, and consume each [`Batch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/batch.rs).

```rust
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use arrow_array::ArrayRef as ArrowArrayRef;
use scandal::kernel::arrow::ScanArrowExt;
use scandal::plan::{Emit, Plan, Span};
use scandal::scan::{Config, Progress, Query, Scan, Wanted};
use scandal::seam::load;
use scandal::session::new_scan_session;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::Nullability;
use vortex_arrow::{ArrowExportOptions, ArrowSessionExt, CompactBuffers};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::{col, pack};

fn now() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    u64::try_from(START.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn pread(files: &[File], span: Span) -> VortexResult<ByteBuffer> {
    let mut buf = vec![0u8; span.len as usize];
    files[span.object as usize].read_exact_at(&mut buf, span.offset)?;
    Ok(buf.into())
}

pub fn minimal_scan(paths: &[&Path], columns: &[&str]) -> VortexResult<Vec<ArrowArrayRef>> {
    let session = new_scan_session();
    let formats = scandal_formats::defaults();
    let reader = formats
        .all()
        .find(|f| f.matches(paths[0]))
        .ok_or_else(|| vortex_err!("unknown format"))?;
    let files = paths.iter().map(File::open).collect::<Result<Vec<_>, _>>()?;
    let mut read = |span: Span| pread(&files, span);
    let mut plans = Vec::with_capacity(files.len());
    for (i, file) in files.iter().enumerate() {
        let tail = Span::trailer(i.try_into()?, file.metadata()?.len());
        let plan = load(&reader.open(tail, &session), &session, &mut read)?;
        plans.push(Arc::clone(plan.as_ref()));
    }
    let plan = Arc::new(Plan::concat(plans[0].dtype().clone(), plans)?);

    let emit = Emit::Project(
        pack(columns.iter().map(|&c| (c, col(c))), Nullability::NonNullable)
            .bind(plan.dtype())?,
    );
    let query = Query {
        rows: None,
        filter: None,
        emit,
        ordered: true,
        wanted: Wanted::All,
    };

    let mut config = Config::new(session.clone());
    config.clock = now;
    let scan = Scan::open(plan, query, config)?;
    let mut worker = scan.worker();

    let opts = ArrowExportOptions::default().with(CompactBuffers(false));
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut out = Vec::new();

    loop {
        match worker.step(now)? {
            Progress::Output(batch) => {
                let target = session
                    .arrow()
                    .default_arrow_export_field(batch.array.dtype())?;
                out.push(batch.array.export_struct(&target, &opts, &mut ctx)?);
            }
            Progress::Continue => {}
            Progress::Idle => {
                while let Some(read) = scan.next_read(now()) {
                    let sent = now();
                    let result = pread(&files, read.span());
                    read.complete_timed(sent, now, result);
                }
            }
            Progress::Done => break,
        }
    }
    Ok(out)
}
```

Five signatures in [`crates/scandal/src/scan/host.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) drive the entire lifecycle:

```rust
Scan::open(plan: Arc<Plan>, query: Query, config: Config) -> VortexResult<Self>
Scan::worker(&self) -> Worker
Worker::step(&mut self, now_ns: impl Fn() -> u64) -> VortexResult<Progress>
Scan::next_read(&self, now_ns: u64) -> Option<Read>
Read::complete_timed(mut self, sent: u64, now: impl Fn() -> u64, result: VortexResult<ByteBuffer>)
```

[`load`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/seam/load.rs) resolves each file's footer through your `read` closure, and `Plan::concat` joins files with the same schema. Each `worker.step` runs one bounded CPU turn and returns a [`Progress`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs): `Output` delivers a Vortex array you can consume directly or export to Arrow, `Continue` means more CPU work is ready, `Idle` means the worker needs bytes from `scan.next_read`, and `Done` ends the scan. Leaving `config.clock` at `Config::new`'s default (`|| 0`) or calling `Read::complete` instead of `Read::complete_timed` blinds the live link model, disabling adaptive coalescing and metadata pricing.

For a training loader that fetches shuffled rows rather than scanning whole files, you can restrict a scan via `Query::rows` or open [`Gather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs) on the same `Plan` ([Row positions and Gather](../internals/positions.md)):

```rust
use std::task::Poll;
use scandal::gather::Gather;

pub fn shuffled_gather(
    plan: Arc<Plan>,
    files: &[File],
    columns: Vec<usize>,
    batches: &[Arc<[u64]>],
) -> VortexResult<Vec<vortex_array::ArrayRef>> {
    let mut config = Config::new(new_scan_session());
    config.clock = now;
    let gather = Gather::open(plan, columns, config)?;
    for (id, positions) in batches.iter().enumerate() {
        gather.announce(id as u64, Arc::clone(positions))?;
    }
    gather.end();

    let mut out = Vec::new();
    loop {
        while let Some(read) = gather.next_read(now()) {
            let sent = now();
            let result = pread(files, read.span());
            read.complete_timed(sent, now, result);
        }
        if let Poll::Ready(next) = gather.pop()? {
            match next {
                Some(delivery) => out.push(delivery.array),
                None => break,
            }
        } else {
            let _ = gather.turn()?;
        }
    }
    Ok(out)
}
```

Announcing several batches ahead lets `Gather` decode each shared page once across overlapping batches while returning rows in the requested order.

## Several threads

To scan across multiple cores, set `Config::workers` and give each thread its own `Worker` from `scan.worker()`:

```rust
let mut config = Config::new(session);
config.workers = workers;
config.clock = now;
let scan = Scan::open(plan, query, config)?;

std::thread::scope(|scope| {
    for _ in 0..workers {
        let mut worker = scan.worker();
        let scan = &scan;
        scope.spawn(move || { /* step and read loop */ });
    }
});
```

`Scan::open` allocates `config.workers` fixed seats with per-seat scratch ([Workers](../internals/workers.md)). A `Worker` claims a seat and releases it on drop, so seats can move across tasks between steps. Leaving `config.workers` at 1 while spawning extra threads causes those extra workers to fail with `"more workers than seats"` when they step.

## Waking idle workers

When a worker receives `Progress::Idle` while another thread finishes I/O or decoding, spinning wastes CPU and timers add latency. Supply a wake callback through `Config::notify` (broadcast) or `Config::ring` (per seat):

```rust
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

#[derive(Default)]
pub struct Bell {
    rung: Mutex<u64>,
    heard: Condvar,
}

impl Bell {
    pub fn ring(&self) {
        *self.rung.lock().unwrap() += 1;
        self.heard.notify_all();
    }
    pub fn count(&self) -> u64 {
        *self.rung.lock().unwrap()
    }
    pub fn wait(&self, seen: u64) {
        let mut rung = self.rung.lock().unwrap();
        while *rung == seen {
            rung = self.heard.wait(rung).unwrap();
        }
    }
}

pub fn run_threaded(
    plan: Arc<Plan>,
    files: &[File],
    query: Query,
    session: vortex_session::VortexSession,
    workers: usize,
) -> VortexResult<Vec<scandal::scan::Batch>> {
    let bell = Arc::new(Bell::default());
    let notify_bell = Arc::clone(&bell);
    let mut config = Config::new(session);
    config.workers = workers;
    config.clock = now;
    config.notify = Arc::new(move || notify_bell.ring());

    let scan = Scan::open(plan, query, config)?;
    let out = Mutex::new(Vec::new());

    let results: Vec<VortexResult<()>> = thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let mut worker = scan.worker();
                let (scan, bell, out) = (&scan, &bell, &out);
                scope.spawn(move || loop {
                    let seen = bell.count();
                    let action = worker.step(now)?;
                    while let Some(read) = scan.next_read(now()) {
                        let sent = now();
                        let result = pread(files, read.span());
                        read.complete_timed(sent, now, result);
                    }
                    match action {
                        Progress::Output(batch) => out.lock().unwrap().push(batch),
                        Progress::Continue => {}
                        Progress::Idle => bell.wait(seen),
                        Progress::Done => return Ok(()),
                    }
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    results.into_iter().collect::<VortexResult<()>>()?;
    Ok(out.into_inner().unwrap())
}
```

Latch `let seen = bell.count()` *before* calling `worker.step(now)`. If you read it after `step`, a peer completing a read in between fires `notify` before you park and hangs the worker. Never call back into `Scan` from inside `notify`, `ring`, or `reader`; callbacks run on whichever thread updates the scan and are not re-entrant.

To wake one seat at a time, set `Config::ring` and claim the seat id first with `Worker::seat(&mut self) -> VortexResult<usize>`:

```rust
let bells: Arc<[Bell]> = (0..workers).map(|_| Bell::default()).collect();
let ring_bells = Arc::clone(&bells);
config.ring = Some(Arc::new(move |seat| ring_bells[seat].ring()));
// Inside each worker thread:
let seat = worker.seat()?;
let seen = bells[seat].count();
```

Use `ring` only when every parked seat is guaranteed to step again or drop when rung. If your host can keep a `Worker` handle without polling it (such as an unpolled DataFusion partition stream), a targeted wake lands on that dormant seat and stalls the scan; use `notify` instead.

## Asynchronous reads and read concurrency

Against object storage or a separate I/O pool, reads run asynchronously while workers keep stepping. ScanDAL forms a physical read only inside `Scan::next_read`, after discarding pruned pages and merging neighbouring spans for the live link ([I/O scheduling](../internals/io.md)). Set `Config::reads` to your transport's concurrency cap and `Config::link` to `LinkEstimate::OBJECT_STORE` as the initial estimate.

Drive reader tasks with [`Scan::more_reads`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) and [`ReaderQueue`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/readers.rs):

```rust
Scan::more_reads(&self) -> usize
ReaderQueue::fill<'a, S: ReadSource>(&'a self, scan: &S) -> impl ExactSizeIterator<Item = QueuedReader>
QueuedReader::next_read(self, scan: &impl ReadSource, now: u64) -> Option<Read>
Worker::handoff(&mut self, now: Option<u64>)
```

```rust
use std::future::Future;
use scandal::scan::{LinkEstimate, QueuedReader, ReaderQueue};
use tokio::sync::Notify;
use tokio::task::JoinSet;

const STEPS_PER_YIELD: usize = 8;

fn spawn_readers<F, Fut>(scan: &Arc<Scan>, queue: &Arc<ReaderQueue>, fetch: &Arc<F>)
where
    F: Fn(Span) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = VortexResult<ByteBuffer>> + Send + 'static,
{
    for slot in queue.fill(scan) {
        let (scan, queue, fetch) = (Arc::clone(scan), Arc::clone(queue), Arc::clone(fetch));
        tokio::spawn(async move { drive_reader(slot, scan, queue, fetch).await });
    }
}

async fn drive_reader<F, Fut>(
    slot: QueuedReader,
    scan: Arc<Scan>,
    queue: Arc<ReaderQueue>,
    fetch: Arc<F>,
) where
    F: Fn(Span) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = VortexResult<ByteBuffer>> + Send + 'static,
{
    let Some(mut read) = slot.next_read(&scan, now()) else {
        return;
    };
    loop {
        let sent = now();
        let bytes = fetch(read.span()).await;
        read.complete_timed(sent, now, bytes);
        let next = scan.next_read(now());
        spawn_readers(&scan, &queue, &fetch);
        let Some(next) = next else { break };
        read = next;
    }
}

pub async fn run_async<F, Fut>(
    plan: Arc<Plan>,
    query: Query,
    session: vortex_session::VortexSession,
    workers: usize,
    max_reads: usize,
    fetch: Arc<F>,
) -> VortexResult<Vec<scandal::scan::Batch>>
where
    F: Fn(Span) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = VortexResult<ByteBuffer>> + Send + 'static,
{
    let progress = Arc::new(Notify::new());
    let reader_wake = Arc::new(Notify::new());

    let mut config = Config::new(session);
    config.workers = workers;
    config.reads = max_reads;
    config.link = LinkEstimate::OBJECT_STORE;
    config.clock = now;
    {
        let p = Arc::clone(&progress);
        config.notify = Arc::new(move || p.notify_waiters());
    }
    {
        let r = Arc::clone(&reader_wake);
        config.reader = Arc::new(move || r.notify_waiters());
    }

    let scan = Arc::new(Scan::open(plan, query, config)?);
    let queue = Arc::new(ReaderQueue::default());

    let wake_driver = {
        let (scan, queue, fetch) = (Arc::clone(&scan), Arc::clone(&queue), Arc::clone(&fetch));
        let reader_wake = Arc::clone(&reader_wake);
        tokio::spawn(async move {
            loop {
                let notified = reader_wake.notified();
                if scan.more_reads() > 0 {
                    spawn_readers(&scan, &queue, &fetch);
                }
                notified.await;
            }
        })
    };

    let mut tasks = JoinSet::new();
    for _ in 0..workers {
        let (scan, queue, fetch) = (Arc::clone(&scan), Arc::clone(&queue), Arc::clone(&fetch));
        let progress = Arc::clone(&progress);
        tasks.spawn(async move {
            let mut worker = scan.worker();
            let mut batches = Vec::new();
            let mut budget = STEPS_PER_YIELD;
            loop {
                if budget == 0 {
                    tokio::task::yield_now().await;
                    budget = STEPS_PER_YIELD;
                }
                budget -= 1;
                let notified = progress.notified();
                let step = worker.step(now)?;
                spawn_readers(&scan, &queue, &fetch);
                match step {
                    Progress::Output(batch) => {
                        worker.handoff(None);
                        batches.push(batch);
                    }
                    Progress::Continue => {}
                    Progress::Idle => notified.await,
                    Progress::Done => return VortexResult::Ok(batches),
                }
            }
        });
    }

    let mut out = Vec::new();
    while let Some(res) = tasks.join_next().await {
        out.extend(res.expect("worker task panicked")?);
    }
    wake_driver.abort();
    Ok(out)
}
```

`ReaderQueue::fill` reads `scan.more_reads()` and returns only the extra `QueuedReader` tokens needed above tasks already queued. Calling `slot.next_read(&scan, now())` decrements the queued count *before* asking the scan, so demand arriving right after a miss is never hidden behind a departing task. Dropping an uncompleted `Read` returns still-needed spans to the queue and refunds its memory credit.

Pulling reads into a host buffer ahead of time defeats late pruning, and ignoring `more_reads` oversubscribes the transport or bank. Calling `worker.handoff(None)` after `Progress::Output` excludes async downstream waits from ScanDAL's host-time sample (pass `Some(now())` if the same thread did inline reads between `Output` and consumption). When workers share threads with network reads, yielding every few steps prevents busy scans from starving I/O tasks.

## Ordered output

Each [`Batch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/batch.rs) carries its row addresses and a gap-free sequence number:

```rust
pub struct Batch {
    pub rows: Positions,
    pub array: ArrayRef,
    pub start: u64,
    pub sequence: u64,
}
```

Setting `Query::ordered = true` assigns `sequence = 0, 1, 2, ...` in physical row order while workers decode in parallel. Because worker threads still race between receiving `Progress::Output` and reaching your sink, reorder on `batch.sequence` when downstream needs one ordered stream:

```rust
use std::collections::BTreeMap;
use scandal::scan::Batch;

#[derive(Default)]
pub struct Reorder {
    next: u64,
    buffered: BTreeMap<u64, Batch>,
}

impl Reorder {
    pub fn push(&mut self, batch: Batch) -> Vec<Batch> {
        self.buffered.insert(batch.sequence, batch);
        let mut ready = Vec::new();
        while let Some(batch) = self.buffered.remove(&self.next) {
            self.next += 1;
            ready.push(batch);
        }
        ready
    }
}
```

Call `batch.positions()` only when a query asks for physical row addresses; it builds the `Vec<u64>` on demand. Leave `Query::ordered = false` whenever order does not matter so completed batches emit immediately without buffering behind a slower stretch.

## Cancelling a scan

When downstream fails, a user interrupts the query, or a host `LIMIT` finishes, call [`Scan::cancel(&self, error: VortexError)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs):

```rust
pub fn consume_or_cancel(
    scan: &Scan,
    files: &[File],
    mut emit: impl FnMut(Batch) -> Result<(), String>,
) -> VortexResult<()> {
    let mut worker = scan.worker();
    loop {
        match worker.step(now)? {
            Progress::Output(batch) => {
                if let Err(msg) = emit(batch) {
                    let err = vortex_err!("downstream failed: {msg}");
                    scan.cancel(err.clone());
                    return Err(err);
                }
            }
            Progress::Continue => {}
            Progress::Idle => {
                while let Some(read) = scan.next_read(now()) {
                    let sent = now();
                    let result = pread(files, read.span());
                    read.complete_timed(sent, now, result);
                }
            }
            Progress::Done => return Ok(()),
        }
    }
}
```

`Scan::cancel` (and dropping `Scan`) discards queued tasks, makes `next_read` return `None`, and wakes parked workers with that error. In-flight reads complete safely afterward and add to `Stats::bytes_abandoned`; abort their futures if you want to cancel network I/O too. Skipping `cancel` when export fails on the last batch lets other workers or late polls see `Progress::Done` instead of the failure. Report a failed transport read with `read.complete_timed(sent, now, Err(err))`.

## A memory budget and your allocator

Each scan defaults to a private 1 GiB limit (`Config::DEFAULT_MEMORY`) and the process allocator. In an engine, share one [`Memory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs) bank per host pool, mirror admitted bytes via [`MemoryAccount`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs), share a metadata [`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs), and install your allocator on the session via `MemorySessionExt::with_allocator`:

```rust
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use allocator_api2::alloc::{AllocError, Allocator, Global, Layout};
use scandal::scan::{Memory, MemoryAccount, Sources};
use scandal::seam::Object;
use scandal::values::Store;
use vortex_array::memory::MemorySessionExt;
use vortex_buffer::BufferAllocatorRef;

#[derive(Clone, Debug, Default)]
pub struct HostAllocator {
    allocated: Arc<AtomicUsize>,
}

// SAFETY: delegates to Global with identical layout on allocate and deallocate.
unsafe impl Allocator for HostAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let ptr = Global.allocate(layout)?;
        self.allocated.fetch_add(ptr.len(), Relaxed);
        Ok(ptr)
    }
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.allocated.fetch_sub(layout.size(), Relaxed);
        unsafe { Global.deallocate(ptr, layout) }
    }
}

pub struct PoolAccount(Arc<AtomicUsize>);

impl MemoryAccount for PoolAccount {
    fn grow(&self, bytes: usize) {
        self.0.fetch_add(bytes, Relaxed);
    }
    fn shrink(&self, bytes: usize) {
        self.0.fetch_sub(bytes, Relaxed);
    }
}

pub struct HostResources {
    pub session: vortex_session::VortexSession,
    pub bank: Arc<Memory>,
    pub store: Arc<Store>,
}

impl HostResources {
    pub fn new(pool_id: usize, memory_limit: usize, cache_bytes: usize, workers: usize) -> Self {
        let session = new_scan_session()
            .with_allocator(BufferAllocatorRef::new(HostAllocator::default()));
        let reserved = Arc::new(AtomicUsize::new(0));
        let bank = Memory::shared_accounted(pool_id, memory_limit, PoolAccount(reserved));
        let store = Store::with_workers(cache_bytes, workers);
        Self { session, bank, store }
    }

    pub fn scan_config(&self, objects: Vec<Object>, workers: usize) -> Config {
        let mut config = Config::new(self.session.clone());
        config.workers = workers;
        config.bank = Some(Arc::clone(&self.bank));
        config.store = Some(Arc::clone(&self.store));
        config.objects = Sources::from(objects);
        config
    }
}
```

Key `Memory::shared_accounted` by a stable address for your memory pool so concurrent scans, bind-time `Load`s, and `Gather`s share one budget ([Memory, caching and cancellation](../internals/memory.md)). `Memory` is a soft cap: each client's earliest unfinished delivery can borrow past capacity to prevent deadlock. `MemoryAccount::grow` and `shrink` must never fail, wait, or re-enter the bank.

Value buffers decoded by ScanDAL come from `session.allocator()`; allocating read buffers from the same allocator keeps zero-copy slices in your heap too. Zero-copy slices keep their read buffer's bank charge until dropped, while decoded arrays leave the bank once popped. Sharing `Store` caches footers, indexes, and dictionaries keyed by `(Object, span, parser)`: scope each store to one access policy, populate `Config::objects`, and leave `Object::revision` empty for weak ETags or local files modified or changed within the last second.

## What to hand over

Start with a plain column projection and add pushdowns one by one. Never price pushdowns in your adapter; recognize the operator shape in your optimizer and pass it whole. Each pushdown leaves defined responsibilities in your engine.

### Projection

Pass column ordinals through [`Path::project`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/fields.rs), or computed expressions through `Emit::Project`:

```rust
use scandal::fields::Path;
use scandal::plan::FieldOrdinal;

pub fn project_columns(schema: &vortex_array::dtype::DType, ordinals: &[usize]) -> VortexResult<Emit> {
    let paths = ordinals.iter().map(|&i| FieldOrdinal(i).into()).collect();
    Path::project(schema, paths)
}
```

ScanDAL reads only referenced columns and struct leaves. Your engine still runs expressions it cannot lower (volatile UDFs, unsupported functions, host-specific coercions) on emitted batches.

### Filters and residuals

An exact predicate in `Query::filter` belongs to ScanDAL alone, including fallible expressions behind guards. A *residual* is any predicate or top-level `AND` conjunct your engine cannot translate and keeps above the scan:

```rust
use vortex_expr::{Expression, and};

pub fn split_filter<F>(
    schema: &vortex_array::dtype::DType,
    conjuncts: Vec<Expression>,
    can_push: F,
) -> VortexResult<(Option<vortex_array::expr::BoundExpression>, Vec<Expression>)>
where
    F: Fn(&Expression) -> bool,
{
    let mut pushed = None;
    let mut residual = Vec::new();
    for expr in conjuncts {
        if can_push(&expr) {
            pushed = Some(match pushed {
                None => expr,
                Some(prev) => and(prev, expr),
            });
        } else {
            residual.push(expr);
        }
    }
    Ok((pushed.map(|e| e.bind(schema)).transpose()?, residual))
}
```

Your engine still projects every column a residual references, evaluates residuals on emitted batches, and lowers comparisons with its own [`FloatOrder`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs). Remove fully pushed conjuncts from the host plan so they are neither evaluated nor costed twice.

### `LIMIT` and Top-N

[`Wanted`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) controls which surviving rows ScanDAL returns:

```rust
pub enum Wanted {
    TopN(TopN),
    All,
    First(u64),
    Candidates(Vec<Advice>),
}
pub struct OrderKey { pub expr: BoundExpression, pub descending: bool, pub nulls_first: bool }
pub struct TopN {
    pub keys: Vec<OrderKey>,
    pub float_order: FloatOrder,
    pub limit: u64,
    pub offset: u64,
    pub complete: bool,
}
```

Use `Wanted::First(n)` for `LIMIT` (passing `limit + offset` when you skip the offset in the host). ScanDAL counts rows before aggregation and after `UNNEST`, then cancels trailing reads. Keep `Wanted::All` whenever a residual filter or `Wanted::Candidates` remains in the host, because ScanDAL would otherwise stop before your host drops rejected rows.

For `ORDER BY ... LIMIT k`, check `OrderKey::supported()` on each key before passing `Wanted::TopN`:

```rust
use scandal::plan::FloatOrder;
use scandal::scan::{OrderKey, TopN};

pub fn topn_query(schema: &vortex_array::dtype::DType, emit: Emit, limit: u64, offset: u64) -> VortexResult<Query> {
    let key = OrderKey {
        expr: col("amount").bind(schema)?,
        descending: true,
        nulls_first: false,
    };
    let wanted = if key.supported() {
        Wanted::TopN(TopN {
            keys: vec![key],
            float_order: FloatOrder::TotalOrder,
            limit,
            offset,
            complete: true,
        })
    } else {
        Wanted::All
    };
    Ok(Query { rows: None, filter: None, emit, ordered: false, wanted })
}
```

ScanDAL visits promising files first and tightens its cutoff dynamically ([Runtime filters](../internals/runtime-filters.md)), emitting candidates in physical order and keeping boundary ties when `complete` is `false`. Your engine still sorts the candidates, breaks ties, and applies `offset` and `limit`.

### Aggregates

Push scalar or grouped reductions with [`Emit::scalar_aggregate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs), `Emit::grouped_aggregate`, and [`AggRequest`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/aggregate.rs):

```rust
use scandal::plan::AggRequest;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_expr::{gt, lit};

pub fn grouped_sum_query(schema: &vortex_array::dtype::DType) -> VortexResult<Query> {
    let keys = vec![col("status").bind(schema)?];
    let measures = vec![
        AggRequest::row_count(),
        AggRequest::expr(col("amount").bind(schema)?, Sum.bind(Default::default())),
    ];
    Ok(Query {
        rows: None,
        filter: Some(gt(col("amount"), lit(0i64)).bind(schema)?),
        emit: Emit::grouped_aggregate(keys, measures)?,
        ordered: false,
        wanted: Wanted::All,
    })
}
```

ScanDAL answers settled files from metadata when statistics suffice and emits partial states in columns `[k0.., a0..]` ([Aggregates and UNNEST](../internals/aggregates.md)); `Query::metadata_partial` checks for a complete unfiltered scalar answer before opening a scan. Your engine still merges partial states across batches and workers (keys can repeat), finalizes states into output values, runs `HAVING`, and keeps non-mergeable aggregates or differently filtered `DISTINCT` sets in the host. An empty scalar aggregate emits one identity row.

### Runtime filters

Attach dynamic hash-join bounds as [`Advice`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs) inside `Wanted::Candidates`. For integer keys, [`JoinFilter`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/join.rs) builds a direct bitset or range:

```rust
use scandal::condition::join::JoinFilter;
use vortex_expr::eq;

pub fn runtime_join_query(schema: &vortex_array::dtype::DType, emit: Emit) -> VortexResult<(Query, JoinFilter)> {
    let join = JoinFilter::default();
    let advice = join.advice("customer", schema)?;
    let query = Query {
        rows: None,
        filter: Some(eq(col("status"), lit("refunded")).bind(schema)?),
        emit,
        ordered: false,
        wanted: Wanted::Candidates(vec![advice]),
    };
    Ok((query, join))
}

pub fn publish_build_keys(join: &JoinFilter, build_batches: &[&[i64]], available: usize) {
    let total_rows: u64 = build_batches.iter().map(|b| b.len() as u64).sum();
    let mut keys = join.build(total_rows, available);
    for batch in build_batches {
        if !keys.needed() {
            return;
        }
        keys.extend(batch.iter().copied());
    }
    keys.finish();
}
```

For host-owned bitmaps, attach an interval probe via `Advice::with_integer_lookup` to prune gaps between key clusters ([Runtime filters](../internals/runtime-filters.md)). `Advice` only marks rows `out`, never `in`. Your engine still probes its join hash table on every returned row, guarantees updates only tighten and never fail, never pairs `Wanted::First` with `Wanted::Candidates`, never turns a projected `MARK` join column into a filter, and never prunes preserved outer-join or anti-join rows with a positive `IN` list. On grouped scans, ScanDAL keeps only advice on direct grouping keys.

### Estimates for the planner

Query the `Plan` before execution using only resident metadata:

```rust
use scandal::operator::scan::{Cardinality, ScanEstimate};
use scandal::plan::FieldOrdinal;

pub fn estimate_scan(
    plan: &Plan,
    session: &vortex_session::VortexSession,
    pushed_predicates: &[Expression],
    field: FieldOrdinal,
    limit: Option<u64>,
) -> Option<(Cardinality, Option<Cardinality>, bool)> {
    let input = plan.cardinality(session)?;
    let mut ctx = ExecutionCtx::new(session.clone());
    let estimate: ScanEstimate = input.estimate(plan.dtype(), pushed_predicates, |ordinal| {
        plan.column_facts(ordinal, &mut ctx)
    });
    let facts = plan.column_facts(field, &mut ctx);
    Some((
        estimate.cardinality(),
        estimate.distinct(field, &facts, limit),
        estimate.rejects_null(field),
    ))
}
```

`Plan::cardinality`, `Plan::column_facts`, and [`Cardinality::estimate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/estimate.rs) perform zero I/O and distinguish `Cardinality::Exact` from `Cardinality::Estimate` ([Planner estimates](../internals/estimates.md)). Pass only static predicates removed from your host plan: leave residuals out so your optimizer does not discount them twice, mark counts inexact when a residual or runtime filter remains, and never use estimates or sampled directory endpoints to skip reads.

## Mistakes that are easy to make

- Calling back into `Scan` from inside `Config::notify`, `Config::ring`, or `Config::reader`; wake callbacks are not re-entrant.
- Latching your wake state after `worker.step` or `scan.next_read` instead of before; a read landing in between drops the wakeup and hangs the worker or reader.
- Wiring `Config::reader` to an idle worker that calls `scan.more_reads()` itself; `more_reads` arms the `reader` wake, waking that worker on its own step.
- Setting `Config::ring` when your host can hold a `Worker` handle without polling or dropping it; a targeted wake lands on that dormant seat and stalls the scan, so use `Config::notify` instead.
- Sharing executor threads between workers and async network reads without yielding between steps; once active scans outnumber threads, tight step loops starve I/O.
- Pairing `Wanted::First` with a residual filter or `Wanted::Candidates`; ScanDAL counts surviving rows before your host rejects any and ends short.
- Leaving `Config::clock` at `|| 0` or calling `Read::complete` instead of `Read::complete_timed`; the link model never observes latency or bandwidth, disabling adaptive coalescing and cost pricing.
- Passing a host-retained residual or runtime filter to `Cardinality::estimate`, or omitting a filter removed from the host plan; the first double-discounts selectivity and the second hides the filter from your planner.
- Omitting `Config::objects` for named files, or caching weak ETags and local timestamps younger than one second; missing names fail reads at runtime, and unstable revisions serve stale entries from `Store`.
- Calling `JoinKeys::finish` on drop or error instead of only after exhausting the build side; publishing an incomplete key set drops matching probe rows.
- Skipping `Scan::cancel` when export or downstream consumption fails on the last batch; sibling workers or later polls can observe `Progress::Done` instead of the error.
- Ignoring `Batch::sequence` on multi-worker `ordered: true` scans, or assuming `Wanted::TopN` emits sorted rows.
