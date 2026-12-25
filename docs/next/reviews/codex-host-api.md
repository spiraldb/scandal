**Keep one immutable request, one shared scan per execution, and one drive loop.** Make the request describe the answer. Give the engine the files, including their schema mappings and visibility, separately. Let the host supply resources and execute reads. Keep Top‑K selection and aggregate finalization in the host.

I would remove public `Conditions`, `Lookahead`, `Wake`, `ReadId`, `Batch.start`, `set_wake` and `set_resident`.

## What I verified by reading

Paths below are relative to `crates/`. I abbreviate `scandal-next/src` as **N**, `scandal/src` as **S**, `scandal-datafusion/src` as **DF**, and `scandal-duckdb/adapter/src` as **D**.

| | Old engine | Next |
|---|---|---|
| Request | Compiled program, table type, requirements, hints and external deletes. S/format/request/host.rs:16–36 | Compiled conditions, projected ordinals, ordered flag and limit. N/scan.rs:28–34 |
| Output | Expressions, grouped and scalar aggregates, DISTINCT and UNNEST. S/plan/emit.rs:8–25 | Projected struct. Projection order **is preserved**. N/batch.rs:154–165 |
| Ordering | Separate positional delivery, column ordering requirements and best-first traversal hints. S/format/request.rs:380–445, S/scan/driver.rs:100–111 | Positional delivery and a dense batch sequence. `start` identifies a region. N/scan.rs:76–84 |
| Driving | Several builder and reduction protocols. S/scan/driver/builder.rs:241–271 | `step`, `take_reads`, `complete`, two wake reasons and optional resident lending. N/scan.rs:303–353 |

DataFusion already distinguishes a certified leading sort key from a preference for visiting promising regions. Its sort owns the winners. It also refuses to fuse a fetch through residual or dynamic predicates. DF/exec/traversal.rs:43–80, DF/rules/topk_zone_order.rs:24–26, DF/exec/mod.rs:626–648.

DuckDB reconstructs requirements from the compiled request and separately translates file-row selections. Its Top‑N comparison stays in DuckDB. D/scan_request.rs:22–61, D/table_function/init.rs:345–381.

## Proposed API

These are proposed Rust signatures. `Expr` is an unbound, immutable expression. The engine binds it once against the logical table and session.

```rust
pub struct Request {
    pub filter: Option<Expr>,
    pub emit: Emit,
}

pub enum Emit {
    Rows {
        project: Expr,
        order: Order,
        limit: Option<u64>,
    },
    Candidates {
        project: Expr,
        prefer: Vec<SortKey>,
    },
    Partials {
        keys: Vec<Expr>,
        measures: Vec<Measure>,
    },
}

pub enum Order {
    Any,
    Forward,
    Reverse,
    By(Vec<SortKey>),
}

pub struct SortKey {
    pub expr: Expr,
    pub descending: bool,
    pub nulls_first: bool,
}

pub struct File {
    pub root: Cell<Arc<Plan>>,
    pub mapping: SchemaMapping,
    pub rows: Option<RowSet>,
    pub deletes: Vec<Cell<RowSet>>,
}

pub struct Batch {
    pub sequence: u64,
    pub array: ArrayRef,
}
```

```rust
pub struct Config {
    pub session: VortexSession,
    pub workers: NonZeroUsize,
    pub memory: usize,
    pub link: LinkEstimate,
    pub store: Option<Arc<Store>>,
    pub resident: Option<Arc<dyn Fn(&Target) -> Option<Bytes> + Send + Sync>>,
    pub notify: Arc<dyn Fn() + Send + Sync>,
}

pub struct Scan<T = Batch> { /* private */ }

pub enum Progress<T> {
    Output(T),
    Read(Read),
    Continue,
    Idle,
    Done,
}

impl Scan<Batch> {
    pub fn open(
        table: DType,
        files: Arc<[File]>,
        request: Request,
        config: Config,
    ) -> Result<Self>;

    pub fn output_dtype(&self) -> &DType;
    pub fn tighten(&self, condition: Advisory) -> Result<()>;
}

impl<T: Send + Sync + 'static> Scan<T> {
    pub fn load(value: Cell<T>, config: Config) -> Self;
    pub fn step(&self, now_ns: u64, can_issue: bool) -> Result<Progress<T>>;
    pub fn cancel(&self);
}

#[must_use]
pub struct Read { /* private, Send, neither Copy nor Clone */ }

impl Read {
    pub fn target(&self) -> &Target;
    pub fn complete(self, now_ns: u64, result: Result<Bytes>);
}
```

`Scan::load` uses the same resolver and loop for schema discovery. The comparison harness currently implements a second recursive resolver, downcasts its result and only then constructs a query. `scandal-next-compare/src/new.rs:26–62`.

### Requirements

- **Rows.** Evaluate the required expression with SQL null semantics and written guards. Project a struct expression preserving names, order, duplicates under aliases and zero-column cardinality. Derive dependencies internally.
- **Visibility.** File selections and deletes use original physical file coordinates. Union stored and external deletes. Require visibility independently of projected fields. Resolve it before fallible evaluation. Give formats a mandatory visibility dependency on the row-producing node. Remove the ability to hide it under an optional field or refinement.
- **Schema.** Each mapping declares physical fields, defaults, nulls and permitted conversions. Validate when the file opens. Translate evidence only through sound mappings. Otherwise retain unknowns.
- **Addresses.** Expose `file_index()`, `file_row()` and `row_idx()` as expressions. Gather addresses through the same surviving selection as values. Global physical ordinals require exact preceding extents. Resolve those dependencies only when requested. Reject unavailable coordinates.
- **Order.** `Forward` and `Reverse` follow physical positions. `By` requires a certified lexicographic order across files and within them, including compatible comparison semantics. Reject unsupported guarantees before delivery. The host retains its sort otherwise.
- **Partials.** Emit mergeable states with a declared schema. The host merges once per key and finalizes, including the empty global group. No measures means DISTINCT. Accept metadata only for exactly covered, visible, qualifying rows. Require explicit per-measure permission for reassociation that changes answers. The old API correctly calls out floating sums. S/format/request/host.rs:150–156.

### Hints and dynamic filters

`prefer` ranks available regions. It never promises output ordering or requires fetching an index.

`Candidates` explicitly promises the host enough rows to finish its own operation. Only this mode accepts `tighten`. It has no scan limit or aggregate. The host retains its residual predicate, join or Top‑K heap and final ordering.

`Advisory` admits immutable necessary predicates, including completed join filters and conservative Top‑K bounds. Accumulate them by conjunction. Preserve ties and unknown comparisons. Never use them to prove a required condition or guard a fallible expression. Never wait for one or issue a read solely to evaluate it.

Rust can enforce the separate modes. The host must still guarantee that its bounds cannot discard winners. This follows `docs/next/DESIGN.md:48–62` and `docs/next/BOARD.md:45–50`.

### Driving and ownership

The host owns threads, runtime, monotonic clock, transport, memory allowance and optional weighted cache. The engine owns scheduling, reservations, dependency tracking and eviction within that allowance. Formats remain synchronous descriptions.

Each `step` performs bounded work. `can_issue` means the caller already has capacity to start one physical read immediately. Returning a read transfers that reservation to the transport. A read can cover many logical needs. No external pending-read queue is necessary.

Workers choose among interest, dispatch and work by the largest deficit against measured drain rate times refill time, breaking ties toward output. Keep output coarse until filtering. At dispatch, recheck survivors, resident evidence and current bounds, withdraw dead needs and coalesce the rest. Apply arriving evidence independently. Avoid an all-evidence barrier. These follow D23–D26, `docs/next/BOARD.md:46–49`.

`notify` signals possible progress outside locks, including released memory and termination. The host registers before stepping and parks only if its notification epoch is unchanged. It also signals returned transport capacity. A single caller with capacity and no outstanding read must never get stuck in `Idle`.

`Target` identifies an immutable object revision and range or suffix. Validate resident and transported bytes alike. Cache completed values by revision, format, kind, location and type. Derived deletes include both revisions. Keep flights local to the scan. Node and batch handles determine lifetime. Charge retained buffers until their last alias disappears. Allow the earliest task to exceed the soft budget for progress. `docs/next/reviews/primitives-design.md:75–106`.

**Cancellation and errors.** Dropping a read settles it as abandoned, following S/host/issued.rs:69–80,103–143. Cancellation withdraws queued work, wakes everyone and permits late completions to release resources. The host cancels actual transport where possible. Cancel the shared scan when the execution ends, never merely because one partition leaves.

Optional failures lose evidence. Retry live required ranges separately after a failed coalesced read. Attribute required failures to their positions, suppress failures beyond a satisfied ordered limit, and publish a sticky terminal error to all consumers. Malformed plans and panics must wake waiters and fail the scan.

**Many files and limits.** Open file cells lazily under one budget, frontier and limit. Order by file ordinal and local position even with unknown counts. `LIMIT 0` issues nothing. Estimates throttle exploration. Only certain or delivered rows justify discarding remaining work. Slice the final batch once globally.

## Host sketches

These illustrate adapter code. Helpers such as `arm`, `reserve` and `export` belong to the host.

**DataFusion** — share one execution across partition streams, using one output partition when advertising global order. DF/exec/shared.rs:336–389.

```rust
// Execution initialization
let scan = Arc::new(Scan::open(dtype, files, request, config)?);

// In each RecordBatchStream::poll_next
loop {
    let epoch = event.arm(cx.waker());
    let permit = io.try_reserve();
    match scan.step(clock.ns(), permit.is_some())? {
        Progress::Output(batch) =>
            return Poll::Ready(Some(export_arrow(batch.array))),
        Progress::Read(read) => {
            let permit = permit.unwrap();
            runtime.spawn(async move {
                let result = permit.read(read.target()).await;
                read.complete(clock.ns(), result);
            });
        }
        Progress::Continue => continue,
        Progress::Idle if event.unchanged(epoch) => return Poll::Pending,
        Progress::Idle => continue,
        Progress::Done => return Poll::Ready(None),
    }
}
```

**DuckDB** — one global scan, local vector exporter, inline local reads or host-managed remote tasks. D/native_io.rs:435–501,533–565.

```rust
// Global initialization
let scan = Arc::new(Scan::open(dtype, files, request, config)?);

// Local table-function callback
loop {
    if local.export_next(chunk)? {
        return Ok(HaveMoreOutput);
    }
    let epoch = waiting.arm();
    let permit = io.try_reserve();
    match scan.step(clock.ns(), permit.is_some())? {
        Progress::Output(batch) => local.accept(batch.array)?,
        Progress::Read(read) => {
            permit.unwrap().start_inline_or_remote(read);
        }
        Progress::Continue => continue,
        Progress::Idle if waiting.park_if_unchanged(epoch) =>
            return Ok(Blocked),
        Progress::Idle => continue,
        Progress::Done => return Ok(Finished),
    }
}
```

**Synchronous single-threaded host** — one worker, no runtime, no notification machinery.

```rust
config.workers = NonZeroUsize::MIN;
config.notify = Arc::new(|| {});
let scan = Scan::open(dtype, files, request, config)?;

loop {
    match scan.step(clock.ns(), true)? {
        Progress::Read(read) => {
            let result = disk.read(read.target());
            read.complete(clock.ns(), result);
        }
        Progress::Output(batch) => consume(batch.array)?,
        Progress::Continue => continue,
        Progress::Idle => {
            return Err(error!("scan has no progress source"));
        }
        Progress::Done => break,
    }
}
```

## What I would drop from `ScanRequest`

Delete the constructor family, exposed compiled dependencies, replaceable requirements and expansion snapshots. Derive masks, addresses and dynamic dependencies from expressions. Move external deletes and mapping beside each file. Remove preload flags, dictionary columns, random-access flags, morsel sizing and worker counts from format requests. The engine can observe demand and resources directly. S/format/request/host.rs:65–148,172–260, S/format/request.rs:388–430.

Keep UNNEST in the host until element-domain pruning demonstrates enough benefit to justify a separate output contract.

## Defects found by inspection

These are static findings. I did not build, test or measure them.

1. **Projection can bypass deletes.** Next permits deletes on any node, visits only demanded fields, and discovers deletes during those visits. Projecting `a` can miss deletes attached solely to `b`. N/plan.rs:146–151, N/explore.rs:347–362, N/evidence.rs:144–150.
2. **DuckDB can overcount.** Its empty-projection shortcut uses exact physical rows without checking visibility. DuckDB-format explicitly includes deleted tuples in that count. D/table_scan/mod.rs:292–310,445–465, S/plan/mod.rs:307–321, `scandal-duckdb-format/src/format/mod.rs:154–162`.
3. **Conditions can bind to the wrong schema.** Compilation validates one root. Opening validates ordinal bounds against another. Swapping same-typed fields can make evidence about `b` prove something about `a`. N/condition.rs:73–86,179–192, N/scan.rs:241–252.
4. **Read completion is unsafe as a protocol.** IDs repeat across scans. Wrong-scan completion can accept unrelated same-length bytes. Unknown IDs silently disappear. Dropping an issued read leaves a flight outstanding. N/reads.rs:227–231,252–260,312.
5. **Advisory filtering can underfill a limit.** Next permits dynamic conditions alongside a hard delivery limit. A host rejecting early candidates can lose later qualifying rows. N/scan.rs:28–34,630–645, N/batch.rs:136–150.
6. **Pruning waits unnecessarily.** Deletes share a required wave with filter or output bytes. Evidence waits for every admitted source. A completed exclusion can therefore wait behind the very read it would eliminate. N/batch.rs:111–124,217–223, N/evidence.rs:168–180.

I would fix visibility and schema binding first. Both can silently return plausible wrong answers, and both are preventable at the API boundary.