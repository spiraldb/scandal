# Host reference

Use this page for the [Rust host API](#describing-a-query) or [the C API](#the-c-api) when adding a pushdown or checking what a call promises. Build a working host with the [engine integration tutorial](../extend/engine.md) first.

## Describing a query

Call [`Query::dtype(self, root)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/query.rs) to validate a [`Query`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) and get its output batch type without opening a scan. For unfiltered scalar aggregates, call [`query.metadata_partial(&plan, &mut ctx)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs) before opening a scan. Call [`Scan::open(plan, query, config)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) to bind `Query` against a non-nullable struct `plan.dtype()` and start execution.

| Field of `Query` | Type | What you promise | What ScanDAL does | Example |
| --- | --- | --- | --- | --- |
| `rows` | `Option<RowSet>` | Positions belong to this `Plan`. | Scans only those root positions, or all rows if `None`. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) |
| `filter` | `Option<BoundExpression>` | Boolean over `plan.dtype()`. Pushed conjuncts belong to ScanDAL. | Keeps only rows where it evaluates to `true`. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |
| `emit` | [`Emit`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs) | Expressions match the target dtype. | Decodes referenced columns and emits rows, partials, or lists. | [Polars](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs) |
| `ordered` | `bool` | Reorder multi-worker output by `Batch::sequence`. | Numbers batches in position order and reduces scalar aggregates serially. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) |
| `wanted` | [`Wanted`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) | Matches downstream limit, sort, or recheck contract. | Applies row limits, Top-N pruning, or advisory filters. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |

Addresses in `rows` outside the plan or in directory gaps select nothing. Leave unsupported filter predicates in the host and keep their columns in `emit`. ScanDAL applies `rows` before `filter` and uses statistics, dictionaries, indexes, and Bloom filters before decoding.

**Projections (`Emit::Project`)**. Pass a `BoundExpression` over `plan.dtype()`, such as `Emit::Project(root().bind(plan.dtype())?)` or `Emit::Project(pack(...).bind(plan.dtype())?)`. To project by column ordinal, call [`Path::project(plan.dtype(), paths)?`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/fields.rs), which already returns `Emit`. ScanDAL reads only the columns referenced by `filter`, `wanted`, and the projection. It evaluates the projection on surviving rows. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs).

**Aggregates (`Emit::Aggregate`)**. Do not push an aggregate into ScanDAL if a residual host filter sits below the aggregation, because partial states would include rows the host later drops. Build measures with [`AggRequest::row_count()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/aggregate.rs), `AggRequest::expr`, `AggRequest::column`, `AggRequest::top_field`, or `AggRequest::root`. Every measure must expose a mergeable [`AggRequest::partial_dtype`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/aggregate.rs). Chain `AggRequest::with_float_reassociation()` on a floating-point `SUM` or `AVG` measure when the host accepts rounding differences from regrouped additions. That flag leaves other reductions unchanged and makes `permits_reordered_partials()` return `true` for that measure. Example: [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs).

- **Global aggregates**: construct with [`Emit::scalar_aggregate(measures)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs). Before `Scan::open`, an unfiltered query (`rows: None`, `filter: None`, `Wanted::All`) can call [`query.metadata_partial(&plan, &mut ctx)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs). It folds stored floating-point totals only for measures with `with_float_reassociation()`. On `Some(partial)`, call `merger.merge(&partial, &mut ctx)` on a [`PartialMerger`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by.rs) and then `merger.finish()` without opening a scan. On `None`, open the scan with `Scan::open`. A scan emits one-row struct batches of partial states `a0..` in measure order, including one identity row when zero rows survive.
- **Merging global partials**: construct [`PartialMerger::new(requests, accepts)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg.rs), call `merger.merge(&batch.array, &mut ctx)` for each batch, and finish with `merger.finish()`. `PartialMerger::new` returns an error for any measure where both `AggRequest::permits_reordered_partials()` and `accepts(req)` return `false`. `merger.finish()` returns the finalized scalars and reports checked sum overflow as an error.
- **Ordered and grouped scans**: in Rust, `with_float_reassociation()` is independent of `Query::ordered`. Leave it unset on order-sensitive floating-point reductions, and set `Query::ordered` to `true` to accumulate scalar scans serially. Construct grouped aggregates with [`Emit::grouped_aggregate(keys, measures)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs), passing empty `measures` for `DISTINCT`. Batches are structs with columns `k0..` followed by `a0..` in request order. Keys may repeat across workers, batches, and rows of one batch, so the host must merge partial states by `(k0, k1, ...)` before finalizing. With `with_float_reassociation()`, grouped floating-point sums and averages can use direct-slot accumulation, key-run collapsing, and grouped Top-N cutoffs. Without it, or for other order-sensitive aggregates, set `Query::ordered` to `true` and merge grouped partials in `batch.sequence` order and row order within each batch.

**List expansion (`Emit::Unnest`)**. Wrap an [`UnnestSpec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/unnest.rs) with `Emit::unnest(spec)` to expand one `List` or `FixedSizeList` field at `list_path`. ScanDAL prunes unreferenced list subfields. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/unnest.rs).

| [`UnnestNullHandling`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-list/src/lib.rs) | Null parent | Null list | Empty list |
| --- | --- | --- | --- |
| `Drop` (default) | 0 rows | 0 rows | 0 rows |
| `PreserveNulls` | 1 null element | 1 null element | 0 rows |
| `PreserveNullsAndEmpty` | 1 null element | 1 null element | 1 null element |

- Bind the optional boolean `element_filter` to `UnnestSpec::elem_dtype(root, list_path)?`, with `root()` as the element.
- Bind the optional boolean `post_filter` and `projection` to `UnnestSpec::virtual_row_dtype(root, list_path, null_handling)?`. That type replaces the list field in place with the element type, made nullable whenever `null_handling != Drop`.
- Synthetic `null` elements must pass both filters to survive.

**Row limits and selection ([`Wanted`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs))**

| Variant | What you promise | What ScanDAL does | Example |
| --- | --- | --- | --- |
| `Wanted::All` | None beyond `filter`. | Emits every surviving row or partial state. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) |
| `Wanted::First(n)` | No host filter or join check rejects rows. | Stops after `n` surviving rows. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |
| `Wanted::TopN(TopN)` | No host filter or join check sits above the scan. | Tracks a cutoff and prunes files and pages. | [Polars](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs) |
| `Wanted::Candidates(Vec<Advice>)` | Host rechecks every returned row. | Drops rows rejected by usable advice. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |

For `Wanted::First(n)`, pass `limit + offset` if the host skips an offset. When `ordered` is `true`, ScanDAL emits the earliest rows by position. It counts surviving inputs before aggregation and passing elements after both `Unnest` filters. For `Wanted::Candidates`, see [Runtime filters](#runtime-filters).

For [`Wanted::TopN`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), the host sorts the returned candidates, skips `offset` rows, and keeps `limit` rows. Include the sort keys in `emit` so the host can perform that sort. Set `complete: false` when trailing sort keys remain in the host so ScanDAL keeps ties at the cutoff. Check candidate keys with `OrderKey::supported()`, which accepts static, infallible `Primitive`, `Bool`, `Utf8`, `Binary`, `Decimal`, or integer-backed `Extension` expressions. Any order that ScanDAL actually binds rejects `FloatOrder::Ieee754`, so set `float_order` to `TotalOrder`, `ZerosEqual`, or `Canonical` to match the host.

- **`Emit::Project`**: `keys` must be non-empty and every key must be supported. If `Query::filter` may fail on some data, ScanDAL still ranks survivors but publishes no catalog pruning bound so errors are not hidden.
- **`Emit::Aggregate`**: ScanDAL binds the longest leading prefix of supported, non-float plain grouping fields. It falls back to `Wanted::All` without binding if no prefix exists, if any measure returns `false` from `permits_reordered_partials()`, or if `filter`, `keys`, or measure inputs may fail. That fallback bypasses key and `FloatOrder` validation. The host promises that every qualifying group reaches the final sort with no `HAVING` filter and that dropping worse groups cannot hide aggregate or host errors.
- **`Emit::Unnest`**: does not support `Wanted::TopN` and fails at bind time.

## Configuring a scan

Construct defaults with [`Config::new(session)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) and override only the fields your host supplies.

| Field of `Config` | Default | What you promise | What ScanDAL does | Example |
| --- | --- | --- | --- | --- |
| `session: VortexSession` | Required | Registers ScanDAL plugins and host allocator. | Supplies functions, kernels, and value-buffer allocator. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs) |
| `workers: usize` | `1` | At least `1`. | Allocates worker seats `0..workers`. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |
| `batch_rows: usize` | `usize::MAX` | None. | Caps output rows per `Project` or `Unnest` batch. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) |
| `reads: usize` | `usize::MAX` | Host can run this many concurrent reads. | Caps in-flight reads. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/readers.rs) |
| `objects: Sources` | `Sources::Numbered` | Numbered from `0` with stable `(name, revision)`. | Attaches `Read::object()` and enables `store` reuse. | [Polars](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| `store: Option<Arc<Store>>` | `None` | Sharing sessions accept shared immutable values. | Reuses parsed metadata, dictionaries, and decoded values. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs) |
| `clock: Clock` | `\|\| 0` | Cheap monotonic nanoseconds on the scan clock. | Times metadata and decoding scopes. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) |
| `memory: usize` | `1 GiB` | Capacity of private soft budget. | Sizes private `Memory` bank when `bank` is `None`. | [Polars](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/lib.rs) |
| `bank: Option<Arc<Memory>>` | `None` | Scans on one host pool share one bank. | Replaces `memory` with a shared soft budget. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/allocator.rs) |
| `link: LinkEstimate` | `LOCAL_DISK` | Initial latency and throughput prior only. | Seeds coalescing until measured reads replace it. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) |
| `notify: Arc<dyn Fn() + Send + Sync>` | No-op | Wake every worker that saw `Progress::Idle`. | Calls it when work, output, memory, or cancel arrives. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs) |
| `ring: Option<Arc<dyn Fn(usize) + Send + Sync>>` | `None` | Wake that `Worker::seat()` to step or drop. | Calls it for one idle seat instead of `notify`. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |
| `reader: Arc<dyn Fn() + Send + Sync>` | No-op | Wake code that calls `next_read`. | Calls it when read demand appears after an armed pull. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |
| `resident: Option<Lend>` | `None` | Never blocks or performs I/O. | Supplies bytes already in host memory. | Test harnesses |

Register ScanDAL plugins on `session` with [`new_scan_session`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/session.rs) or `with_scan_plugins`. Passing `workers: 0` panics during setup. Zero clamps to `1` for `batch_rows` and `reads`. `Config::DEFAULT_MEMORY` is `1 GiB`. [`LinkEstimate::LOCAL_DISK`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs) starts at `100 µs` and `3 GB/s`, while `LinkEstimate::OBJECT_STORE` starts at `30 ms` and `1 GB/s`. `resident` exists only under `cfg(test)` or the `audit` Cargo feature.

Do not set `ring` if a host stream can stay unpolled, because a rung seat must step again or drop its `Worker`. Even with `ring`, some events call `notify` directly. Do not wire `reader` to an idle worker that only calls `more_reads`.

Use one monotonic nanosecond clock function `now: impl Fn() -> u64` for `Config::clock` and every timed call. Pass the clock function itself to `worker.step(now)` and `read.complete_timed(sent, now, result)`, and pass `u64` timestamps from `now()` to `scan.next_read(now())`, `read.complete(now(), result)`, and `worker.handoff(Some(t))`.

## Driving workers

[`Scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) is `Send + Sync`, so any thread may call `worker`, `next_read`, `more_reads`, `cancel`, and `stats`. Each [`Worker`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) requires exclusive access (`&mut self`) for `seat`, `step`, and `handoff`, and may move between threads between calls. Example: [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs).

Call `scan.worker()` once per participating thread or partition to claim one of the `config.workers` seats. If all seats are busy, `scan.worker()` returns a seatless handle. Calling `worker.seat()` or `worker.step(now)` retries claiming a seat and returns an error while none is free. Seat exhaustion leaves the scan running, so a seatless handle can retry once another `Worker` drops and frees a seat. Dropping a `Worker` frees its seat and may synchronously call `ring` or `notify` for a parked peer.

**Wake protocol**. Callbacks (`notify`, `ring`, `reader`) may run synchronously on any thread inside `step`, `Read::complete`, `Read::complete_timed`, `Read::drop`, `Worker::drop`, `Scan::cancel`, or a shared `Memory` refund. Never call back into `Scan`, unwind, or wait on a lock held across a `Scan` call inside any callback.

Workers follow this sequence:

1. If using `Config::ring`, call `worker.seat()?` first so you watch that seat's wake slot.
2. Record your wake counter or arm your notifier before calling `worker.step(now)`.
3. On `Progress::Idle`, pull reads first if this thread also drives reads.
4. Sleep only if the wake counter is unchanged and no work can start immediately. Wake again when host read capacity returns.

Readers follow this sequence:

1. Record your reader wake counter before pulling reads.
2. Call `scan.next_read(now())` until it returns `None` or host read capacity is full.
3. Sleep on `Config::reader` only if `next_read` returned `None` and the wake counter is unchanged. If capacity filled up, resume pulling when capacity returns.
4. When all workers finish or fail, stop and wake dedicated reader threads or tasks explicitly, because ScanDAL does not guarantee a final `reader` callback on termination.

| Return from `Worker::step(now)` | What it means | What the host must do |
| --- | --- | --- |
| `Ok(Progress::Output(batch))` | One [`Batch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/batch.rs) is ready. | Consume or forward `batch`, then step again. |
| `Ok(Progress::Continue)` | One bounded CPU turn finished. | Step again, yielding periodically on async runtimes. |
| `Ok(Progress::Idle)` | No CPU task is ready now. | Follow the worker wake sequence above. |
| `Ok(Progress::Done)` | No more output exists for any worker. | Stop this worker and wait for concurrent exports and readers. |
| `Err(err)` | Seat exhaustion, scan failure, or cancellation. | Retry if seatless, or stop and propagate `err` on scan failure. |

After `Progress::Output`, call `worker.handoff(Some(t))` with `t` set to the scan-clock timestamp when consumption began to exclude intervening work (such as driving reads) from downstream timing. Call `worker.handoff(None)` if another task consumes the batch independently.

`Progress::Done` ends only that worker and does not join concurrent steps, exports, or reader tasks. Wait for concurrent exports before releasing shared state, and propagate export errors independently if `Done` already became the scan's terminal result. A scan failure or cancellation is terminal and repeats on subsequent `step` calls, whereas seat exhaustion is transient on a healthy scan.

## Driving reads

Call [`Scan::next_read(now())`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) only when you can start physical I/O immediately. ScanDAL coalesces pending byte ranges at pull time using the current link estimate, so buffering reads ahead of execution defeats late pruning and coalescing. `next_read` returns `None` when nothing is wanted, when `config.reads` flights are active, or when memory is full. Returning `None` on a live scan arms `Config::reader`.

Call [`Scan::more_reads()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) to learn how many `next_read` pulls are currently invited. Nothing is reserved, so joining, cancellation, or other callers can exhaust demand in fewer pulls. Every live call to `more_reads` arms `Config::reader`, even when positive, so a reader must still pull until `next_read` returns `None` before sleeping.

Use one [`ReaderQueue`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/readers.rs) per scan when scheduling reads on an async runtime or thread pool. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs).

- Call `queue.fill(&scan)` after every worker step, read completion, and reader wake, and spawn one task per returned [`QueuedReader`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/readers.rs). `queue.fill` accepts any [`ReadSource`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/readers.rs), including `Scan` and `Arc<Scan>`.
- Inside each task, call `slot.next_read(&scan, now())` when ready to start I/O. It decrements the queued count before asking the scan.
- Dropping unsubmitted iterator items or an unused `QueuedReader` returns its count automatically.

Each [`Read`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) exposes `read.span() -> Span` (`object`, `offset`, `len`) and `read.object() -> Option<&Object>` when the plan or `Config::objects` names that object. Settle every `Read` once from any thread:

| Operation on `Read` | What you promise | What ScanDAL does |
| --- | --- | --- |
| `read.complete_timed(sent, now, result)` | `sent` is I/O start on the scan clock. | Records transfer and handling separately, then wakes workers. |
| `read.complete(now(), result)` | Timestamp is on the scan clock. | Measures flight from `next_read`, then wakes workers. |
| `drop(read)` | Untried or cancelled read. Not under a callback lock. | Returns credit and requeues needed spans. |

For `Ok(buf)`, supply `span.len` bytes from the session allocator. A length mismatch becomes a read error. Dropping a `Read` never fails the scan. A zero-copy result buffer keeps the physical read and its `Memory` credit alive until the host drops the exported array.

## Memory, allocation, and caching

**Value-buffer allocator and `BufferPool`**. Allocate every buffer that can reach a host, including read `ByteBuffer`s, with the session allocator so the host's memory policy covers it. [`new_scan_session()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/session.rs) installs [`default_buffer_pool()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/session.rs), which wraps the static allocator in a `32 MiB` [`BufferPool`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/session/buffer_pool.rs). To use your engine's heap, implement `allocator_api2::alloc::Allocator` and install it with `MemorySessionExt::with_allocator(BufferAllocatorRef::new(alloc))`. Wrap your allocator in `BufferPool::new(alloc, idle_bytes)` to reuse idle blocks across workers. Chain `.accounted(account)` to mirror idle bytes into a `MemoryAccount`, and call `pool.trim()` to release idle storage. Example: [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/allocator.rs).

**Soft memory budget (`Memory` and `MemoryAccount`)**. Without `Config::bank`, `Scan::open` creates a private `Memory::new(config.memory)`. To share a budget across scans on one host pool, construct [`Memory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs) with `Memory::new(bytes)`, `Memory::accounted(bytes, account)`, `Memory::shared(pool_id, bytes)`, or `Memory::shared_accounted(pool_id, bytes, account)`. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs).

- **Pool ID**: pass a stable host pool address as `pool_id: usize`. While a bank for that ID is live, another `shared*` call returns the same bank and resizes it to `bytes`.
- **Accounting**: every caller sharing a `pool_id` must agree on its accounting, because the first registration owns the [`MemoryAccount`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs). `MemoryAccount::grow` and `shrink` mirror every admitted charge, including temporary overdrafts, and must never fail, block, wait for credit, or re-enter `Memory`.
- **Soft cap and inspection**: one delivery head per scan can borrow past `capacity` so scans never deadlock, while speculative work waits for credit. Call `bank.resize(bytes)` to change capacity live, which wakes waiters when capacity grows. Inspect usage with `capacity()`, `drawn()`, `peak()`, `debt()`, and `available()`.

**Cross-scan metadata cache (`Store`, `Object`, `Sources`)**. Create a [`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) with `Store::new(bytes)` or `Store::with_workers(bytes, workers)` and pass it in `Config::store`. Active consumers keep their `Arc` values safely across eviction, and cached blocks retain their allocator. Inspect reuse with `store.is_empty()` and `store.hits()`. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs).

Name files through `Config::objects` using [`Sources::from(Vec<Object>)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode/scope.rs) or `Sources::Pinned`, or through [`Plan::with_objects`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs), which takes precedence. You promise that equal [`Object::name`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs) and equal non-empty `Object::revision` always identify identical bytes across scans, such as a strong ETag or a reliable independent revision. Leave `Object::revision` empty when you cannot prove byte identity across scans, so reuse stays local to one handle in one scan.

## Output and ordering

Each `Progress::Output` yields a [`Batch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/batch.rs). Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs).

- `batch.array: ArrayRef` holds the Vortex output array, which is a struct array for struct projections and aggregates. Arrow hosts export it with [`ScanArrowExt::export_struct`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/arrow.rs) (`arrow` Cargo feature).
- `batch.sequence: u64` counts batches from `0` without gaps. When `Query::ordered` is `true`, `sequence` is the row-order position across workers. Workers can still receive batches out of order, so multi-worker hosts that need row order reorder on `batch.sequence`.
- `batch.start: u64` is the first root row position of the region the batch came from.
- `batch.rows: Positions` holds distinct parent root positions and dereferences to `RowSet`. It is empty for aggregates. Pass `Some(batch.rows.into_parents())` into `Query::rows` on the same pinned `Plan` when you need distinct parent rows.
- `batch.positions() -> Vec<u64>` materializes one physical row address per output row, repeating parent positions for `Emit::Unnest` and returning an empty vector for aggregates. Pass `Gather::announce(id, batch.positions().into())` into [`Gather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs) (`gather` Cargo feature) for per-element late reads on the same pinned `Plan`. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs).

Set `Query::ordered` to `false` whenever downstream does not need input order so fast row groups emit without waiting behind slower ones.

## Runtime filters

**Advisory predicates (`Advice`)**. Wrap a boolean `BoundExpression` with [`Advice::new(expr)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs) and pass it in `Wanted::Candidates`. Example: [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs).

- **Eligibility**: `Advice::new` rejects expressions that may fail on some data. It also rejects dynamic nodes (`DynamicComparison`, `DynamicExpression`) anywhere other than the root or beneath `AND` and `OR`.
- **Host recheck and monotonicity**: the host must recheck every returned row, and dynamic parts may only tighten over time so each later predicate implies the one before. An unavailable bound or a dynamic snapshot that could fail decides nothing until usable. Once usable, rejected rows are dropped permanently.
- **Aggregate limits**: grouped aggregates apply only advice over plain grouping keys to skip whole groups and ignore all other advice. Scalar aggregates ignore all advice.

To prune row groups or pages against a host integer bitmap or hash table, chain [`Advice::with_integer_lookup(lookup)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs) on a unary integer predicate. Your callback binds an immutable snapshot into `Box<dyn Fn(i128, i128) -> bool + Send + Sync>`. Returning `false` for `(lo, hi)` promises that no integer in the inclusive interval `[lo, hi]` matches and that `NULL` never matches.

**Integer join filters (`JoinFilter` and `JoinKeys`)**. Call `keys.finish()` only after exhausting the entire build side, because calling `finish()` on partial input drops valid join matches. Dropping `JoinKeys` without `finish()` leaves the predicate passing every row. Example: [Polars](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/join.rs).

1. Create [`JoinFilter::default()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/join.rs), bind an integer probe column with `join.advice(field, plan.dtype())?`, and pass it in `Wanted::Candidates`.
2. Start collecting keys on the build side with `let mut keys = join.build(estimated_rows, available_bytes)`.
3. Check `keys.needed()` to skip collection once every probe scan has closed.
4. Feed every non-null integer build key with `keys.extend(iter)`, where `iter` implements `Iterator<Item = T> + Clone` for `T: Into<i128> + Copy + Ord`.
5. Call `keys.finish()` once the build side is complete.

Negative keys, large outliers, or a small byte budget fall back from a direct-address bitset to a `[min, max]` range. Null probe keys always survive.

**Dynamic expressions in required filters or outputs**. When `Query::filter` or `Query::emit` contains a [dynamic node](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/dynamic.rs), ScanDAL takes one consistent snapshot per [stretch](glossary.md#stretch "A range of rows in a file that is filtered together.") or independent output batch. That same snapshot covers any advice evaluated on those rows instead of refreshing advice asynchronously.

## Errors and cancellation

Call [`Scan::cancel(error)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) when downstream fails, a query is interrupted, or a host `LIMIT` is satisfied. On an unfinished scan, `cancel` drops queued work, makes `Scan::next_read` return `None`, and wakes waiting workers so subsequent `Worker::step` calls return `Err(error)`. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs).

Once a scan has finished with `Done` or failed with an earlier error, `cancel` leaves that terminal result in place. Call `cancel` even when export fails on the last batch so sibling workers see the failure instead of `Done`. Propagate export errors independently if `Done` already won.

In-flight `Read` handles remain safe to complete or drop after cancellation, though async hosts should also abort their I/O futures to stop abandoned transfers. Dropping `Scan` cancels any unfinished scan with `"scan dropped"` and discards undrained output, so drain workers before dropping `Scan` when you need every batch. If a host callback panics inside a `Scan`, `Worker`, or `Read` call, ScanDAL cancels the scan with `"panic in scan host call"` before resuming unwinding.

Delivering `Err(e)` to `Read::complete` or `Read::complete_timed`, or supplying a buffer whose length differs from `span.len`, delivers that error to every consumer waiting on the span. A consumer that requires those bytes fails the scan on its next worker step, while speculative or withdrawn needs may ignore the failure. Dropping a `Read` requeues still-needed ranges without failing the scan.

## Counters

Call [`Scan::stats()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) for a point-in-time [`Stats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) snapshot, or iterate [`Stats::metrics()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/profile.rs) for `(Cow<'static, str>, u64)` pairs in display order. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs).

| Group | Emitted names | Suffixes or condition |
| --- | --- | --- |
| Core counters | `files`, `files_opened`, `files_excluded`, `rows_considered`, `rows_delivered`, `reads`, `bytes_read`, `bytes_decoded`, `store_hits`, `read_ns`, `decode_ns` | Always emitted. |
| Optional counters | `bytes_abandoned`, `map_ns`, `pages_decoded`, `zones_stats`, `zones_index`, `zones_bloom`, `zones_dict`, `zones_join`, `zones_top`, `values_tested` | Omitted when `0`. |
| Filter order | `test_1`, `test_2`, ... | Omitted when `<= 1` condition. |
| Gauges and transfer details | `peak_bytes`, `debt_bytes`, `link_bytes_per_s`, `link_latency_ns`, `queued_bytes`, `bytes_in_flight`, `ready`, `bytes_bridged`, `bytes_overlapping`, `needs_withdrawn`, `late_rejections`, `max_pages_per_column`, `files_visited` | Always emitted. |
| Decoded rows | `rows_decoded_0`, `rows_decoded_1` | `0`: before advice is usable. `1`: after. |
| Late tests | `late_tests_0`, `late_tests_1` | `0`: row evaluations. `1`: worker ns. |
| Column work | `column_work_<i>_<j>` | `counters` Cargo feature only. See below. |
| Aggregate work | `aggregate_work_0`, `aggregate_work_1`, `aggregate_work_2`, `aggregate_work_3` | `0`: group evaluations. `1`: partial rows. `2`: group ns. `3`: handoff ns. |

Notes on specific metrics:

- `reads` and `bytes_read` count issued reads, including dropped and failed ones. `read_ns` sums durations of successful live reads, counting concurrent flights separately. `decode_ns` sums worker time inside column page decoders. `rows_delivered` includes partial aggregate rows.
- `zones_*` count whole zones newly rejected on their finest grid, crediting the first proof when multiple conditions reject the same rows.
- `test_1`, `test_2`, ... give one-based condition numbers chosen on stretch `0`, the first [stretch](glossary.md#stretch "A range of rows in a file that is filtered together.") of rows, in visit order. Deletes precede required conjuncts, followed by dynamic conditions.
- `peak_bytes` and `debt_bytes` cover the whole `Memory` bank. The remaining gauges describe this scan.
- `column_work_<i>_<j>` records seven counters per column `i`: `0` pages, `1` selected rows, `2` array bytes, `3` slices, `4` filters, `5` concatenations, and `6` decode ns.

## The C API

The C API mirrors the Rust host API. Link one final library bundle and use its headers and destructors together. Custom Rust bundles can borrow sessions, formats, and batches at the boundary through [`scandal_c::ffi`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/src/ffi.rs).

**Ownership, threading, callbacks, and required fields**.

- Every returned handle belongs to the caller and must end once through its `_free` function or a consuming call, which frees the handle even on failure. Freeing `NULL` does nothing.
- Any thread may share a `const` handle. Calls taking a mutable handle (`scandal_worker`, `scandal_load`, `scandal_lookup`, `scandal_join_keys`, `scandal_merger`) require exclusive access.
- Callbacks must use the C calling convention and must not unwind, enter ScanDAL, or wait on a lock held across a ScanDAL call. Returning `NULL` from `scandal_allocator.allocate` aborts the process.
- For `scandal_allocator`, `scandal_callbacks`, and `scandal_memory_account`, a successful constructor takes ownership of `context` and calls optional `release(context)` once after the last use, including retained allocations or exported vectors. On failure the caller keeps `context` and `release` does not run.
- `scandal_callbacks.clock` and `scandal_resources.host` are required. Unlike Rust's `|| 0` default, C has no default clock.
- Fallible functions take a final optional `scandal_error **err`. On failure they return `NULL`, `false`, or `SCANDAL_ERROR` and store a new error if `err` is non-NULL. Success leaves `*err` untouched.

**Headers**.

| Crate | Header | What it covers |
| --- | --- | --- |
| `scandal-c` | [`scandal.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/scandal.h) | Core scan, query, plan, memory, read, and batch API. |
| `scandal-c` | [`scandal_table.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/scandal_table.h) | Format selection, options, file checks, and table lookups. |
| `scandal-c-arrow` | [`scandal_arrow.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-arrow/scandal_arrow.h) | Arrow C Data Interface schema and batch export. |
| `scandal-c-bundle` | [`scandal_formats.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-bundle/scandal_formats.h) | Default `libscandal` bundle with core and Arrow export. |
| `scandal-c-vectors` | [`scandal_vectors.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-vectors/scandal_vectors.h) | Parquet-only bundle and flat vector exporter. |

**Consuming read calls**. End every `scandal_read` once with one of these calls:

- `scandal_read_complete(read, sent_ns, buf)` maps to `Read::complete_timed` when `sent_ns` is non-NULL and `Read::complete` when `NULL`. Setting `buf->release` transfers immutable, thread-safe storage backed by the session allocator, and `release(owner)` runs once even on error or cancellation. Omitting `release` copies into the session allocator.
- `scandal_read_fail(read, sent_ns, message)` delivers a read error.
- `scandal_read_free(read)` returns an untried read without failing the scan.

**Zero and `NULL` defaults**. Zero-initialize every input struct before setting fields, because only the selected variant is read.

| C field or argument | Zero or `NULL` meaning | Rust equivalent |
| --- | --- | --- |
| `scandal_session_new(NULL, err)` | Library pooled allocator | `new_scan_session()` |
| `scandal_resources.memory == NULL` | Private `1 GiB` limit | `Config::memory` (`1 GiB`) |
| `scandal_link { 0, 0 }` | `LinkEstimate::LOCAL_DISK` | `LinkEstimate::LOCAL_DISK` |
| `scandal_store_new(bytes, 0)` | `1` shard | `Store::with_workers(bytes, 1)` |
| `scandal_config.workers == 0` | `1` seat | Panics on `0` in Rust |
| `scandal_config.batch_rows == 0` | `SIZE_MAX` | Clamped to `1` in Rust |
| `scandal_config.reads == 0` | `SIZE_MAX` | Clamped to `1` in Rust |

A single zero in `scandal_link` passes through unchanged. Call `scandal_object_store()` for `LinkEstimate::OBJECT_STORE`.

**Other C differences**.

- `scandal_scan_worker(scan, err)` claims a seat immediately and fails if exhausted, whereas Rust's `Scan::worker()` defers seat failure to `seat()` or `step()`.
- `scandal_worker_step` returns `SCANDAL_ERROR` (`-1`), `SCANDAL_DONE` (`0`), `SCANDAL_CONTINUE` (`1`), `SCANDAL_IDLE` (`2`), or `SCANDAL_OUTPUT` (`3`).
- `scandal_merger_new` maps to `PartialMerger::new`, using `scandal_agg_request.accept_reordered` per measure. On unordered C queries with `ordered == 0`, a non-zero `accept_reordered` also enables `with_float_reassociation()` for floating-point `SUM` and `AVG`. Ordered C queries leave float reassociation off. `scandal_query_measure` reports `permits_reordered` before host acceptance.
- `scandal_dynamic_join()` and `scandal_join_keys_*` map to `JoinFilter` and `JoinKeys`. Do not call `scandal_dynamic_set` on a join handle.

**Encoding requests**. Pass expressions (`vortex.expr.Expr`), aggregate functions (`vortex.expr.AggregateFn`), types (`vortex.dtype.DType`), and scalars (`vortex.scalar.Scalar`) as Vortex protobuf bytes in `scandal_bytes`. A `vortex.dynamic_expression` node carries a 4-byte little-endian `uint32` index into the enclosing `dynamics` array, and its body sees inputs as nullable fields `"0"`, `"1"`, and so on. Leave both `input` and `function` empty in `scandal_agg_request` for `COUNT(*)`. See [`scandal.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/scandal.h#L426-L431) for ScanDAL's custom aggregate IDs and option encodings.
