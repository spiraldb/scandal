# Host reference

Use this page for the [Rust host API](#describing-a-query) or [the C API](#the-c-api) when adding a pushdown or checking what a call promises. Build a working host with the [engine integration tutorial](../extend/engine.md) first.

## Describing a query

Call [`Query::dtype(self, root)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/query.rs) to validate a [`Query`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) and get its output batch type without opening a scan. For unfiltered scalar aggregates, call [`query.metadata_partial(&plan, &mut ctx)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs) before opening a scan. Call [`Scan::open(plan, query, config)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) to bind `Query` against a non-nullable struct `plan.dtype()` and start execution. See [Optimizer rules](../extend/optimizer-rules.md) for the query-engine rewrites that populate these fields.

| Field of `Query` | Type | What you promise | What ScanDAL does | Example |
| --- | --- | --- | --- | --- |
| `rows` | `Option<RowSet>` | Positions belong to this `Plan`. | Scans only those root positions, or all rows if `None`. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) |
| `filter` | `Option<BoundExpression>` | Boolean over `plan.dtype()`. Pushed conjuncts belong to ScanDAL. | Keeps only rows where it evaluates to `true`. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |
| `emit` | [`Emit`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs) | Expressions match the target dtype. | Decodes referenced columns and emits rows, partials, or lists. | [Polars](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs) |
| `ordered` | `bool` | Reorder multi-worker output by `Batch::sequence`. | Numbers batches in position order and reduces scalar aggregates serially. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) |
| `wanted` | [`Wanted`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) | Matches downstream limit, sort, or recheck contract. | Applies row limits, Top-N pruning, or advisory filters. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |

Addresses in `rows` outside the plan or in directory gaps select nothing. Leave unsupported filter predicates in the host and keep their columns in `emit`. ScanDAL applies `rows` before `filter` and uses statistics, dictionaries, indexes, and Bloom filters before decoding.

**Projections (`Emit::Project`)**. Pass a `BoundExpression` over `plan.dtype()`, such as `Emit::Project(root().bind(plan.dtype())?)` or `Emit::Project(pack(...).bind(plan.dtype())?)`. To project by column ordinal, call [`Path::project(plan.dtype(), paths)?`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/fields.rs), which returns `Emit`. ScanDAL decodes only columns referenced by `filter`, `wanted`, and the projection, and evaluates the projection on surviving rows. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs).

**Aggregates (`Emit::Aggregate`)**. Do not push an aggregate if a residual host filter sits below it, because partial states would include rows the host later drops. Build measures with [`AggRequest::row_count()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex-kernels/src/aggregate.rs), `AggRequest::expr`, `AggRequest::column`, `AggRequest::top_field`, or `AggRequest::root`. Every measure must expose a mergeable `partial_dtype`. Chain `AggRequest::with_float_reassociation()` on a floating-point `SUM` or `AVG` measure when the host permits rounding differences from regrouped additions, which makes `permits_reordered_partials()` return `true`. In Rust, `with_float_reassociation()` is independent of `Query::ordered`. Example: [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs).

- **Global aggregates and `scandal_vortex_kernels::AccumulatorSet`**: construct with [`Emit::scalar_aggregate(measures)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs). Before `Scan::open`, an unfiltered query (`rows: None`, `filter: None`, `Wanted::All`) can call [`query.metadata_partial(&plan, &mut ctx)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/aggregate.rs), which folds stored floating-point totals only for measures with `with_float_reassociation()`. On `Some(partial)`, merge it into [`AccumulatorSet::new(requests, accepts)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-vortex-kernels/src/agg.rs) and call `merger.finish()` without opening a scan. Otherwise open the scan, merge each one-row `a0..` struct batch with `merger.merge(&batch.array, &mut ctx)`, including the identity row emitted when zero rows survive, and finish with `merger.finish()`, which reports checked sum overflow as an error. `AccumulatorSet::new` fails for any measure where both `permits_reordered_partials()` and `accepts(req)` return `false`. For order-sensitive floating-point reductions, leave `with_float_reassociation()` unset and set `Query::ordered = true` so scalar scans accumulate serially.
- **Grouped aggregates and `DISTINCT`**: construct with [`Emit::grouped_aggregate(keys, measures)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/emit.rs), passing empty `measures` for `DISTINCT`. Batches are structs with columns `k0..` followed by `a0..` in request order. Adaptive grouping can bypass local reduction and stream one-row partials ([Aggregates](../internals/aggregates.md)), so keys may repeat across workers, across batches, and within a single batch. For example, one batch may carry two rows `("refunded", 20)` and `("refunded", 10)` and a second batch `("refunded", 60)`, so the host must always merge by `(k0, k1, ...)` before finalizing. With `with_float_reassociation()`, grouped float sums and averages can use direct-slot accumulation, key-run collapsing, and grouped Top-N cutoffs. For order-sensitive reductions, set `Query::ordered = true` and merge partials in `batch.sequence` order and row order within each batch.

**List expansion (`Emit::Unnest`)**. Wrap an [`UnnestSpec`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/unnest.rs) with `Emit::unnest(spec)` to expand a `List` or `FixedSizeList` field at `list_path`. ScanDAL prunes unreferenced list subfields. Example: [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec/unnest.rs).

| [`UnnestNullHandling`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-list/src/lib.rs) | Null parent | Null list | Empty list |
| --- | --- | --- | --- |
| `Drop` (default) | 0 rows | 0 rows | 0 rows |
| `PreserveNulls` | 1 null element | 1 null element | 0 rows |
| `PreserveNullsAndEmpty` | 1 null element | 1 null element | 1 null element |

For a single list, bind the optional boolean `element_filter` to `UnnestSpec::elem_dtype(root, list_path)?` with `root()` as the element. Bind `post_filter` and `projection` to `UnnestSpec::virtual_row_dtype(root, list_path, null_handling)?`, which replaces the list field with the element type and makes it nullable whenever `null_handling != Drop`. Synthetic `null` elements must pass both filters to survive.

For side-by-side lists, pass the additional paths to `with_zip_paths` and leave `element_filter` unset. Bind `post_filter` and `projection` to `UnnestSpec::virtual_row_dtype_zipped(root, list_path, zip_paths, null_handling)?`. Each element type is nullable because the longest list per parent sets the output length after applying the policy above. In C, use `SCANDAL_ZIPPED_UNNEST` and point `emit.unnest` at the `first` member of `scandal_zipped_unnest`.

Use `with_output_fields` when the host observes only part of an expanded result. Supply paths relative to the projection output, with a name for each struct field and `Field::ElementType` for each list traversal. A path includes its entire subtree. An empty set of paths requests the full output. The output schema and field positions stay fixed. The host must ignore the values of unobserved element fields. Predicates retain all their inputs.

In C, use `SCANDAL_PROJECTED_UNNEST` and point `emit.unnest` at `request.lists.first` in a `scandal_projected_unnest`. Each part of a `scandal_field_path` points to a field name or is null for a list element.

**Row limits and selection ([`Wanted`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs))**

| Variant | What you promise | What ScanDAL does | Example |
| --- | --- | --- | --- |
| `Wanted::All` | None beyond `filter`. | Emits every surviving row or partial state. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) |
| `Wanted::First(n)` | No host filter or join check rejects rows. | Stops after `n` surviving rows. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |
| `Wanted::TopN(TopN)` | No host filter or join check sits above the scan. | Tracks a cutoff and prunes files and pages. | [Polars](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/pushdown.rs) |
| `Wanted::Candidates(Vec<Advice>)` | Host rechecks every returned row. | Drops rows rejected by usable advice. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |

For `Wanted::First(n)`, pass `limit + offset` if the host skips an offset. When `ordered` is `true`, ScanDAL emits the earliest rows by position, counting surviving inputs before aggregation and passing elements after both `Unnest` filters. For `Wanted::Candidates`, see [Runtime filters](#runtime-filters).

For [`Wanted::TopN`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs), include the sort keys in `emit` so the host can sort the returned candidates, skip `offset`, and keep `limit`. Set `complete: false` when trailing sort keys remain in the host so ScanDAL keeps boundary ties. `OrderKey::supported()` accepts static, infallible `Primitive`, `Bool`, `Utf8`, `Binary`, `Decimal`, or integer-backed `Extension` expressions. Any bound order rejects `FloatOrder::Ieee754`, so set `float_order` to `TotalOrder`, `ZerosEqual`, or `Canonical` to match the host.

- **`Emit::Project`**: `keys` must be non-empty and supported. If `Query::filter` may fail, ScanDAL ranks survivors without publishing a catalog cutoff.
- **`Emit::Aggregate`**: ScanDAL binds the longest leading prefix of supported, non-float plain grouping fields. It falls back to `Wanted::All` without binding if no prefix exists, any measure returns `false` from `permits_reordered_partials()`, or `filter`, `keys`, or measure inputs may fail. The host promises that every qualifying group reaches the final sort with no `HAVING` filter and that dropping worse groups cannot hide errors.
- **`Emit::Unnest`**: fails at bind time with `Wanted::TopN`.

## Configuring a scan

Construct defaults with [`Config::new(session)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) and override only the fields your host supplies.

| Field of `Config` | Default | What you promise | What ScanDAL does | Example |
| --- | --- | --- | --- | --- |
| `session: VortexSession` | Required | Registers ScanDAL plugins and host allocator. | Supplies functions, kernels, and value-buffer allocator. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/lib.rs) |
| `workers: usize` | `1` | At least `1`. | Allocates worker seats `0..workers`. | [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs) |
| `batch_rows: usize` | `usize::MAX` | None. | Caps output rows per `Project`, `Unnest`, or `Gather` batch. | [DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs) |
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

Register ScanDAL plugins with [`new_scan_session`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/session.rs) or `with_scan_plugins`. `workers: 0` panics during setup, and zero clamps to `1` for `batch_rows` and `reads`. [`LinkEstimate::LOCAL_DISK`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs) starts at `100 µs` and `3 GB/s`, while `LinkEstimate::OBJECT_STORE` starts at `30 ms` and `1 GB/s`. `resident` exists only under `cfg(test)` or the `audit` Cargo feature.

Do not set `ring` if a host stream can stay unpolled, because a rung seat must step again or drop its `Worker`. Even with `ring`, some events call `notify` directly. Do not wire `reader` to an idle worker that only calls `more_reads`.

Use one monotonic nanosecond clock `now: impl Fn() -> u64` for `Config::clock` and every timed call. Pass the function itself to `worker.step(now)` and `read.complete_timed(sent, now, result)`, and pass `u64` timestamps from `now()` to `next_read`, `read.complete`, and `worker.handoff`.

## Driving workers

[`Scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) is `Send + Sync`, so any thread may call `worker`, `next_read`, `more_reads`, `cancel`, and `stats`. Each [`Worker`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) requires exclusive access (`&mut self`) for `seat`, `step`, and `handoff`, and may move between threads between calls. Example: [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs).

Call `scan.worker()` once per participating thread or partition to claim one of the `config.workers` seats. If all seats are busy, `scan.worker()` returns a seatless handle whose `seat()` and `step(now)` return a transient error while leaving the scan running, so it can retry once another `Worker` drops. Dropping a `Worker` frees its seat and may synchronously call `ring` or `notify` for a parked peer.

**Wake protocol**. Callbacks (`notify`, `ring`, `reader`) may run synchronously on any thread inside `step`, `Read::complete`, `Read::complete_timed`, `Read::drop`, `Worker::drop`, `Scan::cancel`, or a shared `Memory` refund. Never call back into `Scan`, unwind, or wait on a lock held across a `Scan` call inside any callback.

Workers follow this sequence:

1. If using `Config::ring`, call `worker.seat()?` first so you watch that seat's wake slot.
2. Record your wake counter or arm your notifier before calling `worker.step(now)`.
3. On `Progress::Idle`, pull reads first if this thread also drives reads.
4. Sleep only if the wake counter is unchanged and no work can start immediately. Wake again when host read capacity returns.

Readers follow this sequence:

1. Record your reader wake counter before pulling reads.
2. Call `scan.next_read(now())` until it returns `None` or host read capacity is full.
3. Sleep on `Config::reader` only if `next_read` returned `None` and the wake counter is unchanged, and resume when host capacity returns.
4. When workers finish or fail, stop and wake dedicated reader threads or tasks explicitly, because ScanDAL does not guarantee a final `reader` callback on termination.

| Return from `Worker::step(now)` | What it means | What the host must do |
| --- | --- | --- |
| `Ok(Progress::Output(batch))` | One [`Batch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/batch.rs) is ready. | Consume or forward `batch`, then step again. |
| `Ok(Progress::Continue)` | One bounded CPU turn finished. | Step again, yielding periodically on async runtimes. |
| `Ok(Progress::Idle)` | No CPU task is ready now. | Follow the worker wake sequence above. |
| `Ok(Progress::Done)` | Shared terminal completion for the scan. | Stop this worker and join concurrent steps, exports, and readers. |
| `Err(err)` | Seat exhaustion, scan failure, or cancellation. | Retry if seatless, or stop and propagate `err` on scan failure. |

After `Progress::Output`, call `worker.handoff(Some(t))` with `t` set to the scan-clock timestamp when consumption began to exclude intervening work from downstream timing, or `worker.handoff(None)` if another task consumes the batch independently.

**Shutdown timeline**. `Progress::Done` closes shared scan state as a terminal outcome for every worker, ending this polling loop without joining concurrent steps, exports, or reader tasks. A scan failure or cancellation is likewise terminal and repeats on later `step` calls. Before releasing shared host state, the host must stop its wake driver, abort or drain in-flight reads, join sibling workers and exports, and propagate any export error independently if `Done` already became the scan's terminal result.

## Driving reads

Call [`Scan::next_read(now())`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) only when you can start physical I/O immediately, because ScanDAL coalesces pending byte ranges at pull time. `next_read` returns `None` when nothing is wanted, `config.reads` flights are active, or memory is full, arming `Config::reader` on a live scan.

[`Scan::more_reads()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) reports how many pulls are currently invited without reserving them, and always arms `Config::reader` on a live scan. Still pull until `next_read` returns `None` before sleeping.

Use one [`ReaderQueue`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/readers.rs) per scan on async runtimes or thread pools ([DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs)). Call `queue.fill(&scan)` after every step, read completion, and reader wake, spawn one task per returned [`QueuedReader`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/readers.rs), and call `slot.next_read(&scan, now())` only when that task is ready to start I/O. Dropping an unused `QueuedReader` returns its slot automatically.

Each [`Read`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) exposes `read.span() -> Span` (`object`, `offset`, `len`) and `read.object() -> Option<&Object>` when named. Settle every `Read` once from any thread:

| Operation on `Read` | What you promise | What ScanDAL does |
| --- | --- | --- |
| `read.complete_timed(sent, now, result)` | `sent` is I/O start on the scan clock. | Records transfer and handling separately, then wakes workers. |
| `read.complete(now(), result)` | Timestamp is on the scan clock. | Measures flight from `next_read`, then wakes workers. |
| `drop(read)` | Untried or cancelled read, not under a callback lock. | Returns credit and requeues still-needed spans without failing the scan. |

For `Ok(buf)`, supply `span.len` bytes from the session allocator. A length mismatch becomes a read error. See [Memory](../internals/memory.md) for when zero-copy read views and exported deliveries release their `Memory` credit.

## Memory, allocation, and caching

**Value-buffer allocator and `BufferPool`**. Allocate every buffer that can reach a host, including read `ByteBuffer`s, with the session allocator. [`new_scan_session()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/session.rs) installs a `32 MiB` [`BufferPool`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/session/buffer_pool.rs). To use your engine's heap, implement `allocator_api2::alloc::Allocator` and install it with `MemorySessionExt::with_allocator(BufferAllocatorRef::new(alloc))`, optionally wrapped in `BufferPool::new(alloc, idle_bytes).accounted(account)` with `pool.trim()` to release idle storage. Example: [DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/allocator.rs).

**Soft memory budget (`Memory` and `MemoryAccount`)**. Without `Config::bank`, `Scan::open` creates a private `Memory::new(config.memory)`. To share a budget across scans on one host pool, construct [`Memory`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/work/memory.rs) with `new`, `accounted`, `shared(pool_id, bytes)`, or `shared_accounted(pool_id, bytes, account)` ([DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs)). A live `pool_id` returns the existing bank, resizes it, and keeps the first caller's `MemoryAccount`. `MemoryAccount::grow` and `shrink` mirror every admitted charge, including temporary overdrafts, and must never fail, block, or re-enter `Memory`. Call `bank.resize(bytes)` to change capacity live, and inspect usage with `capacity()`, `drawn()`, `peak()`, `debt()`, and `available()`. See [Memory](../internals/memory.md) for soft-cap rules and buffer-charge lifetimes.

**Cross-scan metadata cache (`Store`, `Object`, `Sources`)**. Create a [`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs) with `Store::new(bytes)` or `Store::with_workers(bytes, workers)` and pass it in `Config::store`. Active consumers keep their `Arc` values safely across eviction, and `store.is_empty()` and `store.hits()` inspect reuse ([DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/table.rs)).

Name files through `Config::objects` (`Sources::from(Vec<Object>)` or `Sources::Pinned`) or [`Plan::with_objects`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs), which takes precedence. Equal [`Object::name`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/objects.rs) and equal non-empty `Object::revision` must always identify identical bytes across scans. Leave `Object::revision` empty when you cannot prove byte identity so reuse stays local to one handle in one scan.

## Output and ordering

Each `Progress::Output` yields a [`Batch`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/batch.rs) ([DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs)):

- `batch.array: ArrayRef` holds the Vortex output array, which is a struct array for struct projections and aggregates. Arrow hosts export it with [`ScanArrowExt::export_struct`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/arrow.rs) (`arrow` Cargo feature).
- `batch.sequence: u64` counts batches from `0` without gaps. When `Query::ordered` is `true`, `sequence` is the row-order position across workers. Workers can still receive batches out of order, so multi-worker hosts needing row order reorder on `batch.sequence`.
- `batch.start: u64` is the first root row position of the region the batch came from.
- `batch.rows: Positions` holds distinct parent root positions, dereferences to `RowSet`, and is empty for aggregates. Pass `Some(batch.rows.into_parents())` into `Query::rows` on the same pinned `Plan` for distinct parent rows.
- `batch.positions() -> Vec<u64>` materializes one physical row address per output row, repeating parent positions for `Emit::Unnest` and returning empty for aggregates. Pass `Arc::from(batch.positions())` into [`Gather`](#random-access-reads-gather) for ordered per-element late reads on the same pinned `Plan`.

Set `Query::ordered` to `false` whenever downstream does not need input order so fast row groups emit without waiting behind slower ones.

## Random-access reads (`Gather`)

Use [`Gather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs) (`gather` Cargo feature) to fetch announced batches of physical row addresses while sharing decoded pages across batches ([Random access](../internals/positions.md)). See [`positions.rs`](https://github.com/spiraldb/scandal/blob/develop/examples/engine/src/bin/positions.rs) for a complete runnable loop and [DataFusion `Take`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/take.rs) for an async host.

```rust
let gather = Gather::open(plan, column_ordinals, config)?;
// Announce batches with unique live IDs and len <= gather.max_batch_rows().
gather.announce(id, positions)?;
gather.end();

match gather.pop()? {
    Poll::Ready(Some(delivery)) => { /* delivery.id, delivery.array, delivery.missing() */ }
    Poll::Ready(None) => { /* all announced batches drained; validate saved revision */ }
    Poll::Pending => {
        if !gather.turn()? {
            if let Some(read) = gather.next_read(now()) { /* complete or drop read */ }
        }
    }
}
```

- **Opening**: call `Gather::open(plan, columns, config)` or `Gather::open_with_position(plan, columns, config, Some(name))`, which exposes the virtual position column at ordinal `plan_fields.len()`.
- **Announcing and limits**: `gather.announce(id, positions: Arc<[u64]>)` accepts at most `gather.max_batch_rows()` addresses (`config.batch_rows.clamp(1, u32::MAX as usize)`). `id` must be unique among currently live unpopped, uncancelled batches. `announce` fails after `end()` or after an error or `abort()`.
- **Driving**: `gather.turn() -> VortexResult<bool>` runs one bounded CPU step and returns `false` when no CPU task is runnable. Pull coalesced reads with `gather.more_reads()` and `gather.next_read(now())`, settling each `Read` exactly as on `Scan`. Wakeups use `Config::notify` (or `Config::ring` rung across seats) and `Config::reader`.
- **Popping and missing ordinals**: `gather.pop()` yields `Delivery` values strictly in announcement order. `delivery.array` contains only live rows in request order, repeating duplicate positions as requested. `delivery.missing() -> &[u32]` lists the ascending zero-based request ordinals omitted because they were deleted, in a gap, or out of range. Walk slots `0..positions.len()` alongside `delivery.missing()` and the rows of `delivery.array` to map each delivered row back to its request slot.
- **Ending, cancelling, and aborting**: `gather.end()` closes input while queued batches keep draining until `pop()` returns `Poll::Ready(None)`. `gather.cancel(id)` drops one live batch and withdraws its exclusive work. `gather.abort(err)` fails the whole `Gather`, discards queued batches, and causes later `announce`, `turn`, and `pop` calls to return that error. If positions came from an earlier open, validate the snapshot or revision after `Poll::Ready(None)` before accepting completion.

## Runtime filters

**Advisory predicates (`Advice`)**. Wrap a boolean `BoundExpression` with [`Advice::new(expr)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs) and pass it in `Wanted::Candidates` ([DuckDB](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/adapter/src/table_scan/scan.rs)). `Advice::new` rejects fallible expressions and dynamic nodes outside the root or `AND`/`OR`. The host must recheck every returned row, and dynamic parts may only tighten monotonically ([The evidence lattice](../internals/evidence.md)). Grouped aggregates apply advice only over plain grouping keys, and scalar aggregates ignore advice.

Chain [`Advice::with_integer_lookup(lookup)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition.rs) on a unary integer predicate to prune zones against a host bitmap or hash table: returning `false` for `(lo, hi)` promises that no integer in `[lo, hi]` and no `NULL` matches.

**Integer join filters (`JoinFilter` and `JoinKeys`)**. Create `let join = JoinFilter::default();` ([Polars](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-polars/src/join.rs)). For the integer probe column, put `join.advice(field, plan.dtype())?` in `Wanted::Candidates`. On the build side, create `let mut keys = join.build(estimated_rows, available_bytes);` and drop the original `join` handle once all probes are bound so `needed()` reflects active probes. Feed each batch's non-null keys to `keys.extend(iter)`. If `!keys.needed()`, stop collecting filter keys and leave the join itself alone. Call `keys.finish()` only after a successful, complete build. Dropping `JoinKeys` without `finish()` passes every row. Negative keys, outliers, or small budgets fall back from a direct bitset to a `[min, max]` range, and null probe keys always survive.

**Dynamic expressions in required filters or outputs**. When `Query::filter` or `Query::emit` contains a [dynamic node](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/dynamic.rs), ScanDAL takes one consistent snapshot per [stretch](glossary.md#stretch "A range of rows in a file that is filtered together.") or independent output batch, covering any advice on those rows.

## Errors and cancellation

Call [`Scan::cancel(error)`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) when downstream fails, a query is interrupted, or a host `LIMIT` is satisfied ([DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/host.rs)). On an unfinished scan, `cancel` drops queued work, makes `next_read` return `None`, and wakes waiting workers so subsequent `step` calls return `Err(error)`. Once `Done` or an earlier error wins, `cancel` leaves that terminal outcome in place. Call `cancel` even when export fails on the last batch, and propagate the export error independently if `Done` already won.

In-flight `Read` handles remain safe to complete or drop after cancellation, though async hosts should also abort their I/O futures. Dropping `Scan` cancels any unfinished scan with `"scan dropped"` and discards undrained output. If a host callback panics inside a `Scan`, `Worker`, or `Read` call, ScanDAL cancels the scan with `"panic in scan host call"` before resuming unwinding.

Delivering `Err(e)` to `Read::complete` or `Read::complete_timed`, or supplying a buffer whose length differs from `span.len`, delivers that error to every consumer waiting on the span. A consumer that requires those bytes fails the scan on its next worker step, while speculative or withdrawn needs may ignore the failure. Dropping a `Read` requeues still-needed ranges without failing the scan.

## Counters

Call [`Scan::stats()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) for a point-in-time [`Stats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) snapshot covering the scan itself, not table opening, or iterate [`Stats::metrics()`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/profile.rs) for `(Cow<'static, str>, u64)` pairs in display order ([DataFusion](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/src/exec.rs)).

| Group | Emitted names | When emitted | Unit or scope |
| --- | --- | --- | --- |
| Core counters | `files`, `files_opened`, `files_excluded`, `rows_considered`, `rows_delivered`, `reads`, `bytes_read`, `bytes_decoded`, `store_hits`, `read_ns`, `decode_ns` | Always | Scan totals, detailed below |
| Optional counters | `bytes_abandoned`, `map_ns`, `pages_decoded`, `zones_stats`, `zones_index`, `zones_bloom`, `zones_dict`, `zones_join`, `zones_top`, `values_tested` | Omitted when `0` | Scan totals for optional work and pruning |
| Filter order | `test_1`, `test_2`, ... | Only when `>= 2` choices recorded on stretch `0` | 1-based condition IDs in visit order |
| Gauges and transfer details | `peak_bytes`, `debt_bytes`, `link_bytes_per_s`, `link_latency_ns`, `queued_bytes`, `bytes_in_flight`, `ready`, `bytes_bridged`, `bytes_overlapping`, `needs_withdrawn`, `files_visited` | Always | Whole `Memory` bank for `peak_bytes` and `debt_bytes`, this scan for the rest |
| Detailed work counters | `late_rejections`, `max_pages_per_column`, `rows_decoded_0..1`, `late_tests_0..1`, `column_work_<i>_<j>`, `aggregate_work_0..3` | `scandal/counters`, `scandal-datafusion/counts`, or tests only, absent otherwise | Indexed work breakdowns, detailed below |

Notes on specific metrics:

- `files_opened` counts files admitted to planning, including cached footers. `files_excluded` counts files ruled out before planning or by resident footer statistics. `rows_considered` counts root rows in admitted files before filter tests, excluding directory padding. `rows_delivered` includes partial aggregate rows.
- `reads` and `bytes_read` count issued requests and their lengths, including bridged gaps, dropped reads, and failed attempts. `read_ns` sums durations of successful live reads across concurrent flights, not wall time. `decode_ns` sums worker time inside column page decoders.
- `zones_*` count whole [zones](glossary.md#zone "A run of rows that one statistic summarizes, such as a Parquet page or row group, or a Vortex zone spanning several pages.") newly rejected on their finest grid, crediting only the first proof when several conditions reject the same rows.
- `test_1`, `test_2`, ... record condition numbers chosen on stretch `0` in visit order, with deletes before required conjuncts and dynamic conditions last. A multi-condition query still omits them if stretch `0` recorded fewer than two choices.
- In builds without `scandal/counters` or `scandal-datafusion/counts`, detailed work counters are absent from both `Stats` and `Stats::metrics()`. When enabled, `rows_decoded_0` and `_1` count rows decoded before and after advice is usable. `late_tests_0` and `_1` count late row evaluations and worker ns. `aggregate_work_0..3` count group evaluations, partial rows, group ns, and handoff ns. `column_work_<i>_<j>` records seven counters per column `i`: `0` pages, `1` selected rows, `2` array bytes, `3` slices, `4` filters, `5` concatenations, and `6` decode ns.

## The C API

The C API covers scans, queries, metadata lookups, caches, memory budgets, partial mergers, and join filters. It has no counterpart to `Gather::announce`, `turn`, and `pop` for ordered, duplicate-preserving batched position lookups, because `scandal_rows` converts ranges into a deduplicated `RowSet`. Link one final library bundle and use its headers and destructors together. See [`scan.c`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-bundle/examples/scan.c) for an end-to-end scan with dynamic predicate and Arrow export, [`api.c`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-bundle/tests/api.c) and [`catalog.c`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-bundle/tests/catalog.c) for full API coverage, and [Extra CI checks](contributing.md#extra-ci-checks) for the C link command. Custom Rust bundles can borrow handles at the boundary through [`scandal_c::ffi`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/src/ffi.rs).

**Ownership, lifetimes, callbacks, and required fields**.

- End every returned handle once with its `_free` function or a consuming call, which frees the handle even on failure. Freeing `NULL` does nothing.
- Input storage such as protobuf buffers and `scandal_object` arrays may be freed as soon as the call returns, except transferred `scandal_buffer` storage with `release` and callback contexts. Exported batches and vectors remain valid after freeing the worker and scan because handles retain what they need, and allocator or context `release` runs only after the last retained allocation or exported vector drops.
- Any thread may share a `const` handle. Mutable handles (`scandal_worker`, `scandal_load`, `scandal_lookup`, `scandal_join_keys`, `scandal_merger`) require exclusive access.
- Callbacks must use the C calling convention and must not unwind, enter ScanDAL, or wait on a lock held across a ScanDAL call. Returning `NULL` from `scandal_allocator.allocate` aborts the process.
- For `scandal_allocator`, `scandal_callbacks`, and `scandal_memory_account`, a successful constructor takes ownership of `context` and calls optional `release(context)` once after the last use. On failure the caller keeps `context`.
- `scandal_callbacks.clock` and `scandal_resources.host` are required, with no default clock in C. Fallible calls take a final optional `scandal_error **err`, returning `NULL`, `false`, or `SCANDAL_ERROR` on failure and leaving `*err` untouched on success.

**Headers**.

| Crate | Header | What it covers |
| --- | --- | --- |
| `scandal-c` | [`scandal.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/scandal.h) | Core scan, query, plan, memory, read, and batch API. |
| `scandal-c` | [`scandal_table.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/scandal_table.h) | Format selection, options, file checks, and table lookups. |
| `scandal-c-arrow` | [`scandal_arrow.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-arrow/scandal_arrow.h) | Arrow C Data Interface schema and batch export. |
| `scandal-c-bundle` | [`scandal_formats.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-bundle/scandal_formats.h) | Default `libscandal` bundle with core and Arrow export. |
| `scandal-c-vectors` | [`scandal_vectors.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-vectors/scandal_vectors.h) | Parquet-only bundle and flat vector exporter. |

**Consuming read calls**. End every `scandal_read` once with `scandal_read_complete(read, sent_ns, buf)`, `scandal_read_fail(read, sent_ns, message)`, or `scandal_read_free(read)` to requeue an untried read without failing the scan. `scandal_read_complete` maps to `complete_timed` when `sent_ns` is non-NULL, transfers `buf` when `buf->release` is set, and otherwise copies into the session allocator.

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

**Other C differences**. `scandal_scan_worker(scan, err)` claims a seat immediately and fails if exhausted. `scandal_worker_step` returns `SCANDAL_ERROR` (`-1`), `SCANDAL_DONE` (`0`), `SCANDAL_CONTINUE` (`1`), `SCANDAL_IDLE` (`2`), or `SCANDAL_OUTPUT` (`3`). `scandal_merger_new` uses `scandal_agg_request.accept_reordered` per measure, and on unordered C queries (`ordered == 0`) a non-zero `accept_reordered` also enables `with_float_reassociation()` for floating-point `SUM` and `AVG`. `scandal_dynamic_join()` and `scandal_join_keys_*` map to `JoinFilter` and `JoinKeys`, and must not be passed to `scandal_dynamic_set`.

**Encoding requests**. Pass expressions (`vortex.expr.Expr`), aggregate functions (`vortex.expr.AggregateFn`), types (`vortex.dtype.DType`), and scalars (`vortex.scalar.Scalar`) as Vortex protobuf bytes in `scandal_bytes`, as shown in [`scan.c`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c-bundle/examples/scan.c). A `vortex.dynamic_expression` node carries a 4-byte little-endian `uint32` index into `dynamics`, with inputs `"0"`, `"1"`, and so on. Leave `input` and `function` empty in `scandal_agg_request` for `COUNT(*)`. See [`scandal.h`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-c/scandal.h#L426-L431) for ScanDAL's custom aggregate IDs and option encodings.
