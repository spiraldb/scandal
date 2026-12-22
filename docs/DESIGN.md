# ScanDAL design: architecture, core API, risk register and test gates

> **Document purpose**: the design of the ScanDAL scan core ([`crates/scandal`](../crates/scandal)): the decisions it was built on, the `Plan` IR and plug-in traits, the execution pipeline, I/O scheduling and memory budgeting, the format lowerings, the adversarial risk register (`R1`–`R20`) and the stress gates (`S0`–`S9`). It began as the implementation handoff for this repository and was reconciled with the code at `f5a1577`. The API sketches (§2), the workspace layout (§7.1) and the status notes use the code's type, trait and module names; elsewhere some terms (`ExactConstant`, `DefinitelyTrue`, …) name design concepts rather than types. Rows marked *not built* are design only. Code comments cite this document by section (`§0.7`, `§1`, `§4.1`, …) and by risk/gate ID, so section numbers and IDs are stable. For capability status see [`CAPABILITIES.md`](CAPABILITIES.md); for measured numbers see [`BENCHMARKS.md`](BENCHMARKS.md).

---

## 0. Locked Engineering Decisions

These decisions were fixed before implementation and still hold unless noted:

1. **Target Repository & Branch**: Build directly on `develop` in [`spiraldb/scandal`](https://github.com/spiraldb/scandal).
2. **Vortex Dependency & `IoScheduler` Strategy**: Depend on a pinned `vortex-data/vortex` `develop` commit (currently [`f76cabae`](https://github.com/vortex-data/vortex/commit/f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f), set in the workspace `Cargo.toml`) for array, expression, scalar, mask, layout, row, and file crates. Own our hardened `IoScheduler` directly inside `scandal::io` (borrowing the design from PR [`#12594`](https://github.com/vortex-data/vortex/pull/12594) and hardening `DemandEntryState::Held` + Pioneer priority) so `scandal` is never coupled to unmerged rebases.
3. **Standalone Reader Benchmarks First — Defer Host Query Engines**: Host crates were to wait until `scandal` standalone (emitting Arrow `RecordBatch` / Vortex `ArrayRef`) matched or beat native Rust readers (`parquet-rs`, `vortex-file`, `iceberg-rust`) on NVMe, in-process throttled object stores, and `toxiproxy`. The standalone benches came first (`parquet_vs_native`, `standalone_vs_native` in `scandal-bench`); the DataFusion, DuckDB and C ABI hosts were added after them (§7.1). ClickHouse and PostgreSQL hosts are not built.
4. **No `VTable` Pattern**: Replace all `VTable` / `PlanSlots` / downcast rule registries with a concrete `enum Plan` (matched directly in Rust) paired with **dyn-compatible traits** strictly at format/storage plug-in seams (`LeafNode`, `LazyNode`, `PartitionSource`, `ZoneSource`, `SecondaryIndex`, `FieldSource`, `AsyncLeafNode`, `DeleteSource`; `crates/scandal/src/plan/traits.rs`).
5. **No Naked Public Functions**: Public entry points live as inherent constructors or methods on their owning struct/enum, or on extension traits. A few module-level helpers remain (`scan/group_by.rs`, `compile/mask.rs`); new code should not add more.
6. **Explicit `enum` State Machines Only**: No loose `bool` + `Option<T>` + counter flag combinations. Every stateful phase (`MorselContinuation`, `WorkerTask`, `FlightState`, `SortedProbeState`, `RandomProbeState`, `MergeState`, `SplitterState`) is a Rust `enum` stepped via exhaustive `match`.
7. **Relaxed Segment-Only `SegmentBudget`**: Track **only** `active_bytes + resident_bytes` for raw segments — drop decompressed-array pool tracking, upgrade deadlocks, and host-vector FFI drop guards, while retaining Global Pioneer, Detach-on-Retain, and `Chunking::Aligned { max_rows }` output run slicing.
8. **Iceberg v1 Scope**: Positional deletes work as either pre-loaded per-file `RowSet`s or lazy post-pruning `DeleteSource`s (data min/max pruning runs *before* reading delete bytes). **Equality deletes are explicitly out of scope for v1**: `scandal-iceberg` rejects equality-delete manifests with an error.
9. **Zero Disk Format Changes (v1)**: Read unmodified Vortex (`core2025.05+`), Parquet v1/v2, Apache Iceberg v2/v3, and DuckDB `.duckdb` files.
10. **Sans-IO Execution Core**: Async Rust `Future`s are used strictly as state-machine sugar inside workers; zero syscalls, blocking locks across waits, runtime spawns, or `Instant::now()` calls exist inside `scandal`'s core. The core never reads a clock: time enters only as explicit host-supplied nanosecond timestamps (`IoScheduler::observe_transfer_sample_ns`), and latency assumptions come from declarative `ObjectLatencyProfile`s (§4.2). Clocks live in host code (`scandal-tokio/src/shared_pump.rs`).

---

## 1. High-Level Architecture

A physical `Plan` describes data. The host chooses how to access it and wraps one concrete Rust API from `scandal::operator`. The same layout can serve a scan, point lookups, sorted key matching and a merge. Each has its own progress enum and inherent methods.

| Module | Driver and input | Host responsibility |
| --- | --- | --- |
| `operator::scan` | `ScanRequest` with an optional filter and an `Emit`. Bind a physical root and choose `ScanOrder`. | Start a `Scan` and attach workers. Step the workers. |
| `operator::probe` | `RandomProbe` accepts owned `RandomProbeWave`s of addresses or keys. | Associate the returned rows with the original requests. |
| `operator::probe` | `SortedProbe<K>` accepts sorted slices against compatible sorted runs. | Supply keys in order. Choose semi-join or anti-join with `MatchMode`. |
| `operator::merge` | `Merge<K>` consumes sorted runs under one `DuplicateKeyPolicy`. | A writer accepts decoded batches and handles physical passthrough zones. |

The `probe` and `merge` features gate the two corresponding modules. DataFusion can combine a narrow Top-K scan with a random probe to hydrate the winners. Its sorted probe rule can replace an eligible semi-join or anti-join. The adapter owns SQL semantics, input, resource admission, output conversion and cancellation.

A dynamic scan predicate can tighten during execution. The worker never waits for the next generation. A sorted probe has a different dependency. Until the next input arrives or the caller closes the stream, a trailing equal-key run may grow. Both probes express input dependencies with `NeedInput`.

For distributed work, `Scan::splitter(plan, n)` returns a `SplitterBuilder`. Supply the host request with `with_request` and call `start()?` to validate the physical extent and bind file-relative deletes. The first `step()?` captures dynamic predicates for the entire split operation. The splitter returns `SplitterProgress::Blocked(waiter)` while waiting and produces independently executable plans in `Done(splits)`. `ExpansionDepth` determines how far to open lazy inputs. Discovery starts from one root segment. Virtual sequences can yield windows without opening each child. `SplitterStats::segments_pruned` counts physical segments eliminated in full. A split can contain many pending subtrees. A terminal morsel can produce zero or many output batches.

---

## 2. Core Plan IR, Hybrid `RowSet`, & Complete Idiomatic Rust API Sketch

### 2.1 Writing a format

The [format module](../crates/scandal/src/format/mod.rs) defines how files open.
The [physical nodes](../crates/scandal/src/plan/mod.rs) and
[extension traits](../crates/scandal/src/plan/traits.rs) define what a format can return.

**Opening and binding.** Keep the object description and immutable metadata in the
opened file. Register the object with the current scheduler when expanding it.
A directory can freeze reusable metadata into a `DirectorySnapshot`. Bind the compiled
query with `DirectorySnapshot::prepare`. Use `prepared.start(scheduler)` for default settings or
`prepared.builder(scheduler).with_file_metadata_sink(cache).start()` to retain opened files.
The builder configures workers, limits and host resources before the scan creates
its frontier. Use `map_options` to change one setting while retaining inherited
options. A running scan can accept dynamic filter updates and cancellation.
Configure shared metadata caches when constructing the scheduler. Use
`Directory::resolving(table_dtype)` to bind files by name against one declared
schema. Both `into_plan` and `into_snapshot` check opened files immediately.
Deferred files undergo the same check when their metadata arrives.

**Run membership.** A host that will start workers lazily wraps the scan in an `Arc` and reserves a
`ScanLease` with `scan.acquire_lease()` before publishing a partition.
The lease can span a gap with no workers. A worker registers its deque
on entry and returns capacity only after handing off unfinished work. Use
`scan.try_worker(cap)` for bounded admission. When the final worker and
lease leave, core cancels any backlog. A bare scan supports manual
replacement workers until the caller cancels or drops it. `scan.shared_work_exhausted()`
alone says nothing about work held by a worker or a host computation.
Merge each scalar partial before retiring its worker. Use `scan.is_drained()?`
to check for successful completion after all workers retire. A worker reaching
EOF can still have peers with outstanding computations.

Tokio pump activity keeps the transport available during a pull. A dormant
partition needs no pump task. When a host suspends a worker after a cooperative
yield, `pause()` withdraws its promise to resume. Input closure revokes pending
compute promises across the run. Each physical buffer remains charged until
its final owner releases it.

**Storage snapshots.** In DataFusion, build a `ScandalStorage` with
`local_files`, `object_store` or `in_namespace`. Build custom layouts from
`storage.object_specs()` so lazy discovery and physical reads refer to the
same objects. Local snapshots hold open handles. A rename cannot redirect a
read, but writers must still avoid in-place mutation. Clones bound to the same
`ScanRuntime` share registrations. A stream retains the routes it needs even
if the provider goes away.

**Object revisions.** Each physical read carries the full `ObjectIdentity`.
Its location, revision and host scope also determine metadata, block and
plan cache keys. The size on `ObjectSpec` checks extents. A size or a
modification time alone cannot identify a revision.

- `Unversioned` paths must stay stable for the snapshot. DataFusion isolates
  them per table snapshot and excludes their blocks from persistent caching.
- `Immutable` is the host's guarantee of stable bytes for an opaque token.
  `ScandalObjectEntry::with_immutable_token` supplies this guarantee. The
  driver never sends this token to storage.
- `Validated` carries a strong entity tag, a backend version selector, or both.
  `ScandalObjectEntry::from_object_meta` preserves these independently. Each
  store GET sends the available conditions and checks the returned metadata
  before any cache admission. A revision conflict ends the read. A store that
  ignores a selector must still confirm it in the response.

A host that starts with a footer can use
`ObjectStoreDriver::execute_read_with_metadata` on an isolated unversioned
suffix read. The same GET supplies the bytes, extent and any validators.
Acknowledge the read normally. After successful delivery, bind a fresh
object for the same store, path and scope using `object_revision(&meta)`
and `meta.size`. Leave the discovery registration and its cache keys
unchanged. Without validators the snapshot still needs stable bytes.

DataFusion uses this flow for eager Parquet and Vortex registration when
a size or revision is missing. The format declares its footer layout through
`FileFormat::footer_layout`. Scandal sizes the first read for discovery and
direct opens using the same policy. `IoContext::read_opening_tail` issues
a suffix through the scheduler, and the host pump records the returned
metadata on the isolated route. The probe bypasses the block caches.
The new binding receives the acknowledged bytes once, with their original
memory charge. Larger footers and additional indexes can require follow-up
reads under the final identity. Formats without this capability retain the
HEAD fallback. Lazy tables still defer discovery.

A supplied extent and the extent learned from a range response must agree
before the decoder can use the bytes as the end of a file. This includes
prefix extensions and explicitly sized reads. A revision conflict remains
terminal across coalescing, shared delivery and format batch claims.

For a header followed by fixed-size blocks, the format describes the
geometry and any directory pointers. Scandal can read a complete small
image or start with the header. The opening owns one allowance for the
tail and all later directory offers. A hint within the allowance can
initiate a transfer alongside required work. Additional ranges can share
that transfer. They cannot start another. Scandal reserves room for the
next required pointer under both the object and scheduler limits.

A named DuckDB table follows the catalog even if a registry block is
late or unavailable. Only resident registry inputs can add further offers.
A whole image provides bytes for deferred checksums and descriptors on
demand. Synchronous consumers requesting every descriptor still need the
full directory. Metered reads can progress one required block at a time.

By default, pinned entries can share keys across clones of one store. To
reuse them across processes, supply a stable `StoreNamespace::named` that
uniquely identifies the store, including the bucket and any path prefix.
DuckDB's default filesystem bridge accepts unversioned paths. Supply an
`ObjectReader` that can enforce the requested identity for pinned inputs.

**I/O scopes.** Create a scope with `scheduler.scope()`, a session with
`scope.session()` and a format context with `IoContext::new(&scope, &mut session)`.
`io.submit_fetch(targets, FetchPriority::Normal)` publishes immediately. Await `batch.wait()`
when the buffers are needed. Use `scope.flush(&mut session)` for lower-level
requests. Every flush records the affected objects for cancellation, even
when no completed buffers need to be retained.

**Tokio ownership.** A scan can share reads with another scan. Releasing the
last subscriber detaches unused demand before aborting a read. The scheduler
keeps its credit until completion or cancellation is acknowledged. Async
reads and cache writes use a process-wide Tokio I/O pool by default. Supply
a long-lived multithreaded executor with `ScanRuntimeBuilder::with_tokio_handle`
to control that pool's placement and concurrency. Inline local reads need no
background runtime.

**Request lifetimes.** `ScanRequest::new(filter, emit)` compiles once. Use `new_with_session` for session-specific rules. For an explicit projection, `project_columns_with_session` and `project_masks_with_session` retain the requested columns or nested field masks. Clones share the internal `ScanProgram`, including predicate identities, `ScanMasks`, output and aggregate policies. A clone can have its own schema, `ScanRequirements`, `ScanHints` and file-relative deletes. `PreparedScan` pairs that request with a root and traversal settings. Each start creates fresh execution state and accounting. Changing aggregate or advisory policy on a clone uses copy-on-write. The clones still observe the same live dynamic inputs.

**Binding and physical demand.** `ColumnSelection::bind` checks every requested ordinal and declared path before a wildcard can subsume it. Duplicate struct names are ambiguous. A Variant path can guide a shredded decoder because the child schema is open. The bound masks determine both the output expression and the inputs it requests. Probes check projected types across runs, then check decoded keys and payloads against those declarations. Unselected fields may differ across runs.

Format implementations use `FieldMaskExt` on mask slices to narrow conservative demand to a physical child. `BoundFieldExt` identifies pure field accesses and checks whether physical evidence describes the expression. A whole struct has no single field ordinal. A scalar root has ordinal zero.

For a schema and generation, an `OpenSnapshot` pairs the expansion source with full demand. A `SubtreeRequest` keeps the original identities and narrows demand by ancestor proofs. Synchronous `LazyNode::prune` takes `&SubtreeDemand`. `PartitionSource::partition_plan` can receive that demand optionally. Neither needs executable root predicates. Asynchronous `expand` and `expand_parts` take `&ExpansionRequest` and a separate `IoContext`. A scoped expansion cannot start a new scan. Use `is_scalar_aggregate()` when local output no longer describes the original request.

Ordinary scans capture inputs on demand. For standalone expansion, call `request.for_expansion(&session)` once and reuse the immediate snapshot across the table and its files. A child proof applies only within its row domain. An element hint may prove that a parent list cannot match. It never authorizes dropping elements of a surviving list.

**Partitions.** Build horizontal partitions with `Plan::try_from_partitions(dtype, children)?`.
The constructor checks physical types and overflow. It computes boundaries once
when all child extents are known. Use `Plan::Empty` for a known empty result.
An unopened file with an estimate of zero still requires discovery. Both stored and
on-demand children use `Plan::Concat`. Use `Plan::from_partition_source`
with a `PartitionSource` for a virtual layout with known partition boundaries.
Use `PartitionSequence::selected` to seek to the partitions touched by a row mask.
The returned rows are child-local. Each span stays in parent coordinates even
when a child is pruned.

**Addresses.** Keep original physical positions across pruning and deletes.
A `FieldOrdinal` is a zero-based position in the current schema. Iceberg field IDs and other persistent identifiers stay in their format adapters. Use `ColumnSelection::may_contain` for a conservative answer without the schema and `contains_field` for a schema-aware check. Host projections reject invalid ordinals before deriving masks. During lazy expansion, `requires_exact_schema()` tells a format when even undemanded columns must keep their declared types.

Queries that require row addresses must preserve positions. Requests for row addresses, projections that need `row_idx` and scans in `ScanOrder::RowOrdered` or `ScanOrder::ReverseRowOrdered` require exact root boundaries at binding. `Unordered` allows estimated extents. The default `TraversalPolicy::Adaptive` uses legal zone and subtree rankings. Set `ScanBuilder::with_traversal_policy(TraversalPolicy::Unranked)` to ignore rankings while retaining unordered delivery and eligibility for streamed partials. Request-level deletes require a lazy file root and, for a reusable layout, a single file. The core validates
the extent of each part and checks that sparse locators cover all requested
ordinals. A format that cannot map file-relative deletes must return an error.
See the [mapping tests](../crates/scandal/src/format/parts/tests.rs).

**Columns.** Use `FieldSource::field_plans` for independent columns. Use a
`FieldGroup` for a packed leaf that returns one non-nullable struct. Its names,
order, types and row count must match the parent mapping. The parent supplies
validity. The core checks both the declaration and the decoded array.

**Zone statistics and secondary indexes.**

- `Plan::zoned(data, source)` binds a `ZoneSource` to that exact child. A fixed or ragged partition can expose resident statistics and acquire additional facts during execution. A whole-child statistic uses a single zone. A query selection or stored delete invalidates a whole-input partial even when a conservative bound still holds.
- `ExpandedFile::with_file_zones` binds resident file answers to the same `Plan::Zoned` variant when lowering preserves the full physical sequence, schema and visibility. Columns may have different page boundaries. Ask for `ZoneGrain::Finest` or `ZoneGrain::Reorderable` explicitly. A table contains final values, so an accumulator must obtain its partials separately. Execution skips resident-only bindings without scheduling a probe.
- `Plan::indexed(data, index)` binds a `SecondaryIndex` to the exact child snapshot and physical row mapping. A replacement child cannot use the previous binding, even at the same row count. It needs no zone statistics. A provider returns child-local sets and preserves uncovered rows. `Unknown` provides no restriction, `Candidates` requires a residual test and `Exact` can discharge that predicate within its proven scope. When coordinates change, rebind or decline. `RootIndex::bind_physical_rows` requires both snapshot identity and a verified root range. A matching row count alone is insufficient.

Zone and secondary index wrappers can appear separately or together. A file can also supply resident metadata independently. `ExpandedFile::expand` collects local `static_zones_pruned` and additional `dynamic_zones_pruned`. Calling `into_plan` credits those counts to the execution once.

Parquet uses `ParquetZoneSource` for row-group statistics and SBBF lookups. Each physical column can supply independent page bounds through `ParquetColumnZoneSource`. DataFusion can bind a Vortex Bloom sidecar. For secondary lookups, implement `index_cost` and `eval_index` or return a `PreparedIndex` with a cost from `prepare_index`. `EvidenceCost::RequiresIo { estimated_bytes }` prices acquisition. `ReadPreview::Estimate` can inform a decision but cannot be submitted as a read.

**Testing.** Compare projected values and physical positions with a full decode.
Include leading and interior empty groups, a pruned prefix, sparse duplicate
addresses, nullable parents, a delete at a group boundary and a restart with a
different scheduler. The [host matrix](../crates/scandal/tests/worker_matrix.rs)
exercises two scheduling models without embedding a query engine.

A filter continuation carries its predicate order and position through I/O and compute. The morsel owns the surviving rows across those boundaries. A bound field carries its read extent with the plan and masks. A predicate may evaluate a subset of live rows, read all live rows for reuse or decode the full column.

### 2.2 Hybrid `RowSet` Representation (Replacing Pointer-Chasing Interval Trees)

Evidence and selection masks represent **subsets of `0..N`**, not overlapping intervals. A single dense bitmap allocates **527 KiB of zeros** for 2 lists across 4.2M elements in StatPopGen, whereas runs alone allocate **512 KiB** on a 50% random filter over 64K 2-element lists. Hybrid adaptive representation solves every regime cleanly:

```rust
pub struct RowSet(RowSetRepr);

enum RowSetRepr {
    Empty,
    /// Single contiguous interval `[start..end)` — 16 B! (Unfiltered scans, single giant list)
    Range(Range<u64>),
    /// Sorted disjoint non-adjacent intervals — 16 B/run! (Zone maps, large lists like StatPopGen)
    Runs(Arc<[Range<u64>]>),
    /// Dense bitmask over `[base..base+len)` — 1 bit/row, BMI2 PDEP/AVX2! (Small lists, random filters)
    Bitmap { base: u64, mask: Mask },
    /// 64K-block hybrid (Array | Bitmap | Run per block) — zero-copy Iceberg v3 Puffin DVs!
    Roaring(Arc<RoaringTreemap>),
    /// Sorted point row ordinals (`u64`s) — sparse random access / small vector search hydration!
    Indices(Arc<[u64]>),
}
```

Only the kernel constructs the private representation. `RowSet::from_ranges`
coalesces overlapping and adjacent intervals. Point, bitmap and Roaring
constructors reject selected ordinals at or beyond `u64::MAX`, which is
reserved as the largest exclusive end. `shifted_forward` checks this same
bound before translation. `RowSpan` clips a selection to its child extent
before translating coordinates.

At every `LeafNode`, `rows.slice_to_mask(chunk_lo..chunk_hi)` skips disjoint chunks in $O(\log R)$ with zero allocation and materializes chunk-local `vortex_mask::Mask`s only for live chunks.

### 2.3 Driving the operators

Use `scandal::operator::scan::{Scan, ScanRequest, ScanOrder, ScanWorker, ScanWorkerProgress}`. The [README](../README.md#prepare-a-scan) shows reusable preparation. `Scan::open(plan, request, order)?` and `Scan::builder(plan, request, order)?` accept the same request directly. Use `scan.scheduler()` for its workers. Both probes and merge expose their own scheduler.

Configure probes and merges before the first input or read. `RandomProbe::builder`, `SortedProbe::builder` and `Merge::builder` return configurations. Calling `start()` consumes the builder, freezes its policies and submits any initial key metadata reads. Direct open methods start with defaults. The `scandal::operator::ordered` module owns the sorted run and key-bound descriptions shared by merges and sorted probes.

Call `step()?` on the worker, probe or merge. Propagate errors independently of exhaustion. `stats()` samples the operation without advancing it.

| Progress | What the host must do |
| --- | --- |
| `Compute(work)` | Submit pending reads. Run `work.execute_with(&mut ctx)` locally or on a CPU pool. Return every result to its issuer with `complete(result)?` and step again. |
| `Batch(batch)` | Consume the batch and keep driving. Service queued I/O even when output is ready. An empty result can carry a request mapping. |
| `Yield` | Service queued reads and schedule another turn. No external wake is promised. |
| `Blocked(waiter)` | Drive I/O, then register a wake with `waiter.register_scoped(waker)`. Hold the registration while suspended. Retry immediately on an advanced epoch. Include the host’s other wake sources. |
| `Done` | Stop stepping this worker or operation. Drain buffered output and finalize the adapter. Other workers can remain active. |
| `NeedInput` (both probes) | Supply input, suspend on the upstream source or close submission. |
| `PassthroughZone { source_idx, plan, source_row_range }` (merge) | Check source identity, projection and schema before copying the original physical interval. |

**Where work runs**

All four operators return the same movable `scandal::operator::ComputeWork` inside their own progress enums. Host wrappers decide which thread advances an operator, issues physical reads or executes a CPU task. The host must keep servicing completions while an operator is blocked. Scan can issue independent work and accept results out of order. A probe or merge waits for its dependent task before continuing. A dropped required task or result prevents successful completion.

Execution returns an opaque completion carrying success or failure. Only the issuing operator settles it. A scan can still deliver committed output when LIMIT closed input before the failure was accepted. Probe and merge task errors are terminal and surface through `complete`.

A format stages reads through `IoContext` and submits CPU work by awaiting `io.compute(move |ctx| ...)`. The closure owns its inputs. It cannot borrow the driver, issue reads or block. The suspended format operation retains its I/O session. The issuer delivers the result after accepting completion. This preserves the format’s error and cache policy. Direct format calls and split planning run the closure inline.

Resident describes where evidence lives. A cached proof can be returned immediately. Constructing a statistics column, checking Bloom literals or applying a predicate still goes through compute, even for a single zone. A source that answers from resident facts can supply a cheap shared view with `ZoneSource::resident_snapshot`. The default implementation acquires facts and checks the partition inside one job per batch. Sources with deferred inputs keep their acquisition callbacks and can offer a separate `resident_aggregates` job for partials available without I/O. A one-shot inspection can decline work without enqueueing a job for an abandoned receiver.

Projection jobs traverse the selected fields, resolve available list mappings and describe physical inputs. The issuer registers the resulting reads and async leaves. A scan can register a direct leaf immediately when `LeafNode::has_fixed_inputs` guarantees constant-time declarations for every nonempty selection. Leave this capability disabled for row-dependent page or segment planning. Probes carry the selected rows and dependency descriptions out of their existing compute jobs.

Scan counts a task against its dispatch window until the issuing worker accepts the result. Return completed work promptly, including when the next step is blocked.

The scheduler owns the memory wake for reads. When an offer must wait for funding, it restores the work and subscribes to the budget epoch captured before pricing. A concurrent refund makes registration fail and signals the drivers immediately. Releasing unrelated credit does not wake every parked worker.

* An independent pump or a thread that may occupy the last executor slot captures `IoScheduler::driver_waiter()` before draining. This includes notifications when provisional work becomes idle. Keep observing the operator's own waiter for its dependencies.
* Cooperating tasks such as DuckDB's asynchronous workers register their worker waiter and `IoScheduler::register_dispatch` before the final global drain. Retry on failed registration. Keep both registrations while parked. On reentry call `DispatchRegistration::resume` and serve its reads before returning output, even when a worker notification also fired. A cancelled selection passes the dispatch opportunity to a peer. The host must run or drop selected tasks.
* A worker publishing a subtree signals one peer immediately. At the end of its turn its registration checks for unclaimed work in the frontier. This covers a retiring peer without broadcasting every completed discovery. Run publication, handoff, admission gates and exhaustion still have their own notifications.

**Scan**

`drive(ctx, executor)` runs compute inline using a reusable context and a turn budget. It kicks the host I/O driver before computation and when returning output. `ScanOrder` governs output. `SubtreeRanking` only prioritizes work. A `ZoneRankingHint` cannot establish an `OrderedScanRequirement`. Call `pause` before relinquishing a runnable pull. A scalar aggregate host takes `worker.take_accumulators()?` once after `Done`. Streamed partials arrive as batches.

A sorted probe yields between key waves when the current wave has no output and the next is ready. A held trailing key instead needs another input or end of input. The wave size controls deduplicated key count. It gives no wall-clock bound. Only successful exhaustion credits the untouched suffix as skipped.

**Probe.** This adapter sketch assumes an upstream source that can produce the next input synchronously. For sorted keys, import `SortedProbeProgress as P` and return borrowed key slices from the source.

```rust
use scandal::operator::probe::RandomProbeProgress as P;

loop {
    match probe.step()? {
        P::Compute(work) => {
            host.submit_pending_reads()?;
            probe.complete(work.execute_with(&mut ctx))?;
        }
        P::Batch(batch) => host.consume(batch)?,
        P::NeedInput => match host.next_input()? {
            Some(input) => probe.push_input(input)?,
            None => probe.finish_input(),
        },
        P::Yield => host.reschedule().await,
        P::Blocked(waiter) => host.drive_or_wait(waiter).await?,
        P::Done => break,
    }
}
```

For a blocked scan, inspect `ScanWorker::dependencies()`. The current `wait_reason` clears when the waiter advances. `outstanding_compute_count` includes completed results still held by the host. The last scheduling decision may predate the current wait.

Input can arrive before the first step. `finish_input()` rejects later submissions. Keep stepping through pending output until `Done`.

- Probe and merge builders bind declared schemas in `start()?` before returning an operator. Invalid layouts and selections fail at binding. Deferred metadata and I/O errors still surface during execution.
- `RandomProbe` accepts owned waves. `RowAddress::file(file_index, row_in_file)` and `RowAddress::global(row_in_table)` name different physical coordinates. Preserve `RandomProbeBatch.request_indices`, including duplicates, the `found` mask and `wave_len` even on all misses. The C adapter returns on `NeedInput` to keep the handle reusable. Top-K hydration closes input after one wave and requires its expected result before exhaustion.
- `SortedProbe<K>` accepts `&[K]`. At `NeedInput`, read `probe.earliest_run_cursor().seek_row_hint` for the minimum physical row hint across runs. `probe.seek_key_hint()` borrows a separate key bound. Closing input releases a held equal-key run. An anti-join can still emit an unmatched tail.

**Merge.** Open sorted inputs with `scandal::operator::merge::Merge::open_runs`. Match `MergeProgress` from `step`. A zone range precedes deletion or payload compaction. The Vortex writer samples scheduler and budget epochs before draining reads and services those wake sources alongside the operator waiter. Sink backpressure and late failures still matter after earlier zones were copied.

---

## 3. End-to-End 5-Stage Compilation & Execution Pipeline

### Stage 1: Query Normalization (`ScanRequest::new`, Pure AST, Zero I/O)
1. Split filter predicates into conjuncts `[C_0 .. C_{m-1}]`.
2. Compile **three symbolic forms** per conjunct `C_i`:
   - **`falsify(C_i)`**: Expression over `ZoneSource` statistics proving **`DefinitelyFalse`** (prunes zones/files in 0 data I/O!). Under IEEE-754 `FloatOrder::Ieee754`, `==, <, <=, >, >=` against a non-NaN literal are **100% sound WITHOUT `NanCount`** (unlocking Parquet float pruning currently blocked by `with_non_nan_guards` in `vortex-expr/src/stats/rewrite/builtins.rs:281-352`, after widening signed zeros: `min == +0.0 → -0.0`, `max == -0.0 → +0.0`). `NanCount == Some(0)` remains mandatory for `!=`, `TotalOrder`, and all `satisfy` proofs. Also note: `falsify(A OR B) = falsify(A) AND falsify(B)`.
   - **`satisfy(C_i)`** proves that every row in the zone satisfies the predicate. For example, a conservative upper bound on a string column can prove `col <= literal` when the bound is at most the literal and the zone has no nulls. Even a truncated bound can suffice. Neither equal extrema nor `ExactConstant` is required. The scan can skip evaluating this predicate in the zone. An aggregate still needs sufficient coverage, compatible exact metadata and a legal merge order to avoid decoding its inputs.
   - **`eval(C_i)`**: Exact residual expression over leaf arrays.
3. Compute `ScanMasks` for `filter_cols[i]`, `output_cols` and `total_cols`.

### Stage 2: Top-Down Subtree Pruning & Special Layouts ($O(K)$ on 10K-Col Tables)
- **`Plan::Struct`**: Calls `FieldSource::field_plans(&masks)` so unprojected columns are never constructed or deserialized.
- **`Plan::Selected { data, restriction }`** intersects physical candidates with the live rows. Both `RowRestriction::Include` and `Exclude` use the exact local coordinates of `data`. Neither discharges residual predicates. Vortex window selections and Parquet page candidates use this wrapper. Stored visibility uses `Plan::Deleted`, even when the source lists live positions. Windows and splits rebase each mask separately. Both preserve safe bounds and invalidate whole-input exact aggregates. Restricted query results bypass the persisted result cache.
- **Optional evidence**. Keep `Plan::Zoned` and `Plan::Indexed` independent (§2.1). The planner can use a zone proof, attempt a secondary lookup, or decode the child. Discarding either optional source must preserve results.
- **Full `Plan::Dict` Handling (`codes: 0..N` vs `values: 0..D`)**:
  1. **Dual domains & caching**: `values` is fetched/cached once per `share_id` via `FlightTable` + `SegmentCache` (Detach-on-Retain!) and registered in **`CanonicalSlots`** (PR `#12625`) on `DecodeContext` rather than wrapped in a `Shared` encoding — keeping compressed execute-parent kernels (`LIKE` over FSST/OnPair) vectorized while `DuckDB ReusableDict` still hits across batches.
  2. **Dictionary eligibility**. `DictPushdownCompiler::check` returns `DictPushdownEligibility<FieldOrdinal>`. `check_path` uses `FieldPath` for nested addresses. The expression must be infallible even on unreferenced entries. Nullable codes or nullable ancestors require null-strict evaluation. `IneligibleReason` distinguishes multiple columns, null behavior and fallibility.
  3. **Runtime sparse-take escape hatch**: When prior conjuncts narrow `live_rows` so `live_rows.len() * 16 < D`, skip decoding all `D` values — gather `values.take(codes[live_rows])` first and evaluate `f` on the tiny slice.
  4. **Zero-`codes`-I/O short-circuits**: Evaluate pushed `C_i` on `values (0..D)` → `D`-bit mask. If `all_false()`, mark the whole range **`DefinitelyFalse`** (0 `codes` I/O!); if `all_true()` and `codes` are non-null, mark **`DefinitelyTrue`** (0 `codes` I/O!).
  5. **Struct-valued dicts (`Dict<Struct<a, b, c>>`)**: Project `total_cols` *through `Dict` into `values`* before caching (`vortex-layout/src/layouts/dict/mod.rs:123-128`).
  6. **Dictionary coverage.** `Plan::dict` assumes unknown coverage. A format with a trustworthy full-domain proof can use `Plan::dict_with_full_coverage`. The proof belongs to both the codes and values plans. Replacing either child invalidates it. A complete, unfiltered DISTINCT can skip codes only while that proof holds. Dictionary encoding alone says nothing about whether every entry occurs.
- **Terminal readers**. `Plan::Leaf` declares reads up front and decodes the supplied buffers. `Plan::AsyncLeaf` can issue dependent reads through `IoContext`, submit compute work and optionally evaluate an early filter. Both return arrays of primitive or nested values. `Plan::Lazy` expands to another plan.
- **Nested Domains (`Plan::List` and `Plan::Leaf` with `ShreddedPack`)**:
  - `Plan::List` exposes Vortex list coordinates (`0..N_parent → 0..N_elem`), stepping `ListReadState` (`NeedOffsets` → translate parent `RowSet` to element `RowSet` → **drop offsets permit** → `NeedElements`), plus **Unnest-and-Broadcast (`#9062`)** pushing element filters/aggs down into `0..N_elem` and repeating parent scalars via `RunEnd`.
  - **List regimes** (zero-I/O fanout $f = N_{\text{elem}} / N_{\text{parent}}$): Small ($f \le 8$: 1-RTT prefetch + `Bitmap`), Large ($10 < f \le 10{,}000$ like StatPopGen $f=4{,}151$: element-budgeted ~512K-elem parent morsels + strict 2-RTT + `Runs`), Giant ($f \gg 10{,}000$: 1 parent row + sub-chunk stream).
  - **Cross-domain list pruning**: Existential (`list_contains`/`list_any`) short-circuits `True` on first matching zone or `False` if all zones `False`; Universal (`list_all`) is the exact dual; global `SUM(LIST_SUM(L))` over non-null intervals reduces to 0-data `SUM(elements)` over `[off[r0]..off[r1])` (and excludes null/dead parent rows *before* mapping elements!).
  - **`ShreddedPack`** (Parquet) stays strictly in `0..N_parent` (sharing decoded Dremel `offsets`/`validity` in `ColumnCache`).

### Stage 3. Physical subtrees and ordered delivery

A proven-empty root needs no work. A nonempty `PartitionSequence` starts as a `PartitionRun`. For other roots the frontier queues a `PendingSubtree` containing its plan, subtree context, predicate proofs and optional selection. A selection can cover every row and still carry earlier folds or opaque deletes. The worker follows one path through directories, indexes, masks and lazy expansion. A `Morsel` pairs the terminal plan with its live physical rows. The worker creates `MorselExecution` only for payload execution. `PendingMorselReads` holds the execution and a `MorselContinuation` while a read batch is outstanding. Scan and probe both use `DecodeCache` for columns, async leaf results and resolved lists.

Scan work includes morsel evaluation, aggregate processing and format kernels. A `MorselTask` owns a per-dispatch `ComputeSnapshot`, the execution, read buffers and a `MorselOperation`. Workers can transfer ready tasks. Only handing a `ComputeWork` to the host creates a completion obligation. Its `ComputeCompletion` travels with the local `ComputeOutput` in the `ComputeResult` returned to the issuing worker.

A `DiscoveryGuard` keeps publication possible during discovery and handoff. `WorkerScheduler` evaluates a `SchedulingTurn` using pipeline occupancy, headroom and file capacity. `target_pending_expansions_per_worker` guides overlap. `max_expansion_permits_per_scan` controls the shared `ExpansionPermitPool`. Many descendants can share one `Arc<ExpansionPermit>` through the last dependent task. A failed speculative open returns its permit and leaves a demand retry. A metadata completion reenters scheduling.

`PartitionRun` maps a claim to a physical child. The child validates the layout boundaries before a proof can skip materialization. `RowPlacement` distinguishes an unresolved extent, positions local to a subtree, and positions traceable to the root. Only the last can bind a root sidecar. `physical_row_range()` and `delivery_row_range()` return optional ranges. An unresolved range differs from an exact empty one. A `Split` keeps `root_row_range` separate from `estimated_live_rows`. Retained evidence and row IDs use forward coordinates. A ranked window keeps its owner's origin. Ordered admission, sparse gaps and retirement use delivery ranges derived from placement. Reverse order reflects those ranges and reverses each delivered batch. A pruned child retires its original span, even if expansion returns zero rows.

For ordered delivery the frontier holds one next ordinal per open run alongside queued subtrees, keyed by delivery start. A claim publishes its successor from the current validated end and any proven gap before materialization. Workers can overlap reads while the earliest outstanding row stays reachable under backpressure. This rule applies with and without a limit. Independent runs can instead split on steal. A lazy node declares its capacity policy through `ExpansionScope`, independently of its optional `MetadataSource` or resident plan. A directory holds temporary capacity until it publishes independently admitted children. An opaque operation retains its permit through payload execution. A file descriptor and the file it opens share one expansion permit with all in-file work. A directory's conservative `may_need_expansion_permit` hint can reserve a slot before materialization. It cannot revoke the parent file's permit or start a new lifetime at an arbitrary split.

A split run holds its expansion permit and speculative scope only while it has outstanding claims. The last claim takes both. A retired cursor cannot keep either alive. Exact empty children retire before materialization, and adjacent empty intervals in the reorder buffer coalesce.

### Evidence, work size and physical access

A conjunct can exclude rows inside a work unit. Its zone boundaries do not oblige the scheduler to split that unit. Independent columns contribute evidence in physical row coordinates. A Parquet row group gives columns a common outer boundary even when their pages differ. A Vortex struct may have no common chunk cuts at all. Windows into the same segment can reuse its bytes and its deserialized array through the execution's bounded caches. Eviction can require another read. Reusing an encoded array does not imply that all slices share decompression.

Opening and worker proofs share one binding rule. A format can return a resident `ZoneTable` whose columns already contain directional bounds or counts. Scandal binds those columns directly when the physical cuts match the proof partition. Missing values stay unknown. For mismatched cuts, the planner projects scalar facts onto the common refinement. A split can inherit a lower or upper bound, while a count needs evidence about the rows inside that split. Proof columns never supply exact aggregate partials.

`ZoneInputs::column` returns a `ProofColumn`. Providers with scalar facts wrap them in `ProofColumn::Facts`. Providers using `ZoneDemand::resolve` return a resident table from the loader. A single covering table keeps its native columns. For several parts the planner obtains scalar facts within the same concurrency budget and preserves unknown gaps. A worker can use `ZoneSource::resident_zone_table` to expose the same evidence for its local window without fetching more data.

Leave work sizing, including dynamic resizing, to a separate experiment. Compare keeping one owner for a larger interval against admitting several independent windows. Measure contention, ready work, memory pressure, transferred ranges, array deserializations and actual decoder work separately. For example, a random-access array may serve sparse windows cheaply while a Zstd stream can require repeated decompression. The format may know the encoding from an array tree in layout metadata, or only after a segment header arrives. Treat missing information as unknown. Refine future choices when facts arrive without forcing an extra fetch for planning or changing the meaning of a proof already used.

### Compute ownership and delivery

Internal work can move between workers until dispatch. At handoff to the host a worker issues a unique ticket. Executing the work moves its ticket into the result. Only the issuing worker can accept it. A worker cannot finish while required tickets are outstanding. An independent reduction can pipeline several computations. An ordered reduction must wait for its prefix. A host can use `ScanWorker::step` and `complete` for offload or `drive` and the `before_compute` hook for inline execution. Losing a required ticket or retiring its issuer fails the execution and wakes peers. Explicit cancellation and a satisfied LIMIT permit discarding unnecessary work. The host bounds the number and working set of computations it takes. A worker owns its queue registrations for one park, including waits for an ordered reduction. Claims and retries consume a bounded turn so that even a self-waking format returns control to the I/O driver. A retiring worker holds the frontier open across transfer, including synchronous wakeups during deque removal.

Every worker and computation uses the same execution bindings. The execution owns dictionary values, evaluations and masks. Cancellation, failure or input closure seals cache publication before removing entries. A late decode can finish with private values. An input error cannot discard an ordered prefix that already covers LIMIT. Coverage stops at a gap or an unfinished page unless its available rows suffice.

An ordered region retires when the worker commits its batch or explicitly proves the interval empty. Dropping a suspended operation publishes nothing. For ordered UNNEST, a morsel that spans multiple pages waits for its delivery position before reading elements. It streams intermediate pages against the shared LIMIT while retaining the original interval. Only its last page retires the interval. This bounds decoded output behind an earlier sibling. A resolvable physical list keeps its cursor across predicate changes. If a residual needs the parent, projection carries that purpose through reads and list resolution. The worker checks the resulting proofs against the current generation before resuming offsets at the last completed page. Page retirement or replay discards the entire decode cache, including format-owned entries. A field-free residual can use the row count alone on a non-struct root. The order buffer retains each page, its byte charge and its slice cursor until the last slice leaves. Workers claim slices and debit LIMIT together. A head page covering the remaining LIMIT closes input while its committed slices remain available to any worker. Retiring workers return undispatched work, uncollected aggregate contributions and pending unordered batches to the frontier.

### Stage 4. Incremental evidence and execution

A format can supply three different guarantees from resident metadata.

- `exact_summary(&AggRequest)` returns a partial for the live rows. The execution still checks its merge order. A zone table instead stores nullable results, where null means the result is unavailable.
- `value_bound(&ValueBound)` encloses the non-null, non-NaN values on one side. A truncated prefix can survive deletes as a lower bound. It cannot answer an exact minimum. A sorted probe asks for both directions and exact counts together using `MetadataRequest`. DataFusion's ordering proof asks for exact extrema.
- `ranking_hint`, `zone_ranking_hints` and `partition_ranking_hints` influence scheduling only. A hint may describe a superset or a leading zone. The default file hint asks the corresponding budgeted method, which declines unless the format implements it. Neither budgeted method opens children.

`PruningEvidence` tracks regional proofs. Its `PruningResult` distinguishes candidate rows from live zones and attributes each rejected zone once. Only `PruneDecision::CannotMatch` authorizes skipping a lazy fragment before expansion.

1. **Bind proofs to a region.** The planner binds each residual predicate to the root or a field in its current dynamic snapshot. A nullable ancestor or dynamic generation can weaken an exact index to candidates. Only a static proof can remove the residual permanently. A `ProofBatch` binds static Vortex statistics once per batch of proofs and checks the zone count on both synchronous and asynchronous cache hits.
2. **Choose and resume work.** `EvidencePolicy::Adaptive` prices optional probes against outstanding work and the cost of reading the filter column. A whole or selected subtree can race a bounded filter read with an outstanding probe. The worker owns the suspended `NodeTask` and its I/O session. Completed probes survive a wait. `PruningEvidence` intersects their answers with the current selection, including restrictions from deletes and sibling predicates. A speculative read can supply bytes but cannot establish a proof. Both `WaitForEvidence` and `SkipOptionalEvidence` preserve resident proofs and residual evaluation.
3. **Reduce whole zones.** `ResidualAggregateRows` tracks each slot’s outstanding rows. An absent override inherits the current selection and an empty one is complete. `ZoneAggregateCoverage` checks that a format's zones partition the physical domain and selects whole zones covered by surviving rows and predicate proofs. An evidence source returns one state or a missing value per requested ordinal in `ZoneSelection` order. A sparse request therefore requires no placeholders for unrelated zones. The worker batches Vortex aggregate requests by field, retaining query slot order. Independent aggregates may use different partitions. Group keys and measures must agree on their boundaries. Each scalar measure owes one contribution per surviving row. A lazy summary can retire an entire measure. Region and field evidence can retire individual zones. Children inherit only the residual selections, rebased to their coordinates. A zone crossing an already consumed row cannot contribute a second time. Expressions sharing physical inputs decode their union once and evaluate on their own remaining rows. A cache entry must cover the complete requested tuple. Functions such as `First` require complete coverage before metadata can replace a region, because an earlier decode must precede a later partial. Scandal can mix an i64 sum with decoded rows if the minimum and maximum of every surviving zone establish nonnegative inputs and a total upper bound that fits. Unknown functions default to complete coverage. Hosts can declare commutative merges with `ScanRequest::with_reorderable_aggregates` when the bound function preserves results and overflow semantics under arbitrary merge order. When scalar measures require merge order, a worker retires its current contribution before it claims another subtree. Even a metadata claim can change the order in which opened children reach execution. This limits overlap until subtrees can retire independently of completion. Parallel reductions still combine worker states in host-defined order.
4. **Dynamic Conjunct Ordering (Never Baked Into Plan Tree!)**: At each step, pick the `Unknown` conjunct with the lowest estimated cost per rejected row using a lock-free EWMA (keyed by `(conjunct_id, plan_shape_hash)` so shredded vs unshredded `Variant` chunks track accurately), stage `IoIntent::Fetch` (+ `IoIntent::Hint(ReadHint::Announce)` for sibling projected columns) in a single-alloc `ReadBatch`; on high-latency objects `LateMatCostGate` (`kernel/late_mat.rs`) may fuse the payload columns into the same wave when a second round trip would cost more than the bytes the filter saves ($O(1)$ completion wake on 5,000-column tables!), evaluate via `CanonicalSlots`, intersect `active`, and cache in `ColumnCache` keyed by `(SlotId, RowSet)`.
5. **Terminal Sink**: Materialize remaining `output_cols` (or compute aggregate partials) over final `active`, slice to `Chunking::{Aligned, Unaligned}`, emit.

### Stage 5. Aggregate results and sorted probes
`Emit::Aggregate { keys, measures }` defines the reduction. Use `Emit::scalar_aggregate` for one global group, including on empty input. Use `Emit::grouped_aggregate` for observed keys, with no measures for DISTINCT. Keyed requests always stream partial batches. An empty input has no observed keys.

With scalar `start()`, collect each worker’s state once after completion. Merge the states before finalizing, or call `finish_aggregates()` for one complete worker. With `start_partials(max_input_rows)`, the consumer merges a possibly empty stream of states starting from the identity. The window limits decoded rows per pull and requires reorderable measures.

Use `AggRequest::row_count()` for COUNT(*). For checked arithmetic, a proof over one execution authorizes only disjoint contributions within it. Collect worker states and use `AccumulatorSet::merge_from` to preserve that provenance. A bare scalar carries no such guarantee. A host consuming streamed partials must enforce the measure's merge law in its final reducer. Count overflow is an error.

For scalar output, `AccumulatorSet` maintains an `AccumulatorSlot` per measure. A worker adds row counts, accumulates decoded values or merges compatible partials. The aggregate’s empty, overflow, NaN and ordering semantics must all match. `AggregatePartialPolicy` tracks stability and `PartialMergeStrategy`. Ordered reduction uses one owner. `Emit::grouped_aggregate` can emit a key more than once across batches. Merge corresponding partials before finalizing.

- **`SortedProbe` Protocol & Compressed Probing**:
  - `SortedProbe::push_input` accepts a borrowed slice of sorted keys. The key stream holds the last equal-key run across input boundaries until a larger key or `finish_input` closes it. At `NeedInput`, read `earliest_run_cursor().seek_row_hint` for a physical position and `seek_key_hint()` for a key bound. Each file cursor survives input boundaries.
  - Explicit `SortOrder { direction, nulls, null_eq, nan_eq }` + null-only zone handling; **`ALP`** excludes patch indices + probes patches on `±0.0` (`ALP` stores `-0.0` in patches!); **`FoR`** clamps keys before subtraction to prevent underflow; **`FSST`** is *not* order-preserving (sparse scalar decode or dense L1 decode to `VarBinView`); **`Dict`/`RunEnd`/`BitPacked`** probe encoded representations directly.

---

## 4. I/O Scheduling, Relaxed `SegmentBudget`, & V2 I/O Branch Review

### 4.1 Evaluation of `vortex-data/vortex` Experimental I/O Branches
From inspecting PR [`#12594` (`ngates/io-scheduler`)](https://github.com/vortex-data/vortex/pull/12594), `ngates/scan-worker-prototype` (`vortex-duckdb/src/native_io.rs`), and PR [`#12625` (`ngates/scan-canonical-slots`)](https://github.com/vortex-data/vortex/pull/12625):

- **Borrow Directly**:
  1. `vortex-io`'s declarative demand separation (`IoScheduler::take_reads` + `complete`), `ObjectSpec` with `object_len_bytes`, per-object `ObjectShard` locking, packed `PhysicalReadId`, and `IoScope` RAII interest cleanup.
  2. `IoIntent::Hint(ReadHint::Announce)` (coalescing interest that never initiates its own read) + `IoSession` swap-buffer staging (cut V1 allocations from 9 to 2.9/req) + batched `deliver()` wakes.
  3. Query-scoped `IoScheduler` with `open: None` for host-owned file handles & clean query cancellation.
  4. `CanonicalSlots` (`#12625`) on `DecodeContext` keeping compressed `LIKE` kernels fast without `Shared` wrapper indirection (2× speedup & 2× lower peak memory on ClickBench q20–q22).
- **Adopt & Harden (3 Gaps Closed)**:
  1. **Detach-on-Retain on `DemandEntryState::Held`**: In `vortex-io/src/request/scheduler.rs`, `DemandEntryState::Held` retains slices cut from coalesced 8–16 MiB `ByteBuffer`s (`member_bytes`), letting a 4 KiB held/announced slice pin an entire 16 MiB buffer! We detach whenever `slice.len() * 4 < backing.capacity()`.
  2. **Pioneer Priority in `SeedQueue`**: Key seeds by `(DispatchPriority::{Pioneer, Demand, Speculative}, seq)` instead of FIFO `u64` alone, and pair with `IoLimits { in_flight_bytes, concurrency }`.
  3. **Epoch-Checked `Waiter` Instead of `10ms` `Latch`**: Replaces `native_io.rs`'s `LATCH_WAIT = 10ms` polling fallback on blocked flights with zero-latency `Waiter::register_scoped(waker)`.
- **Leave Behind**: V2 `ScanDriver` (`vortex-scan/src/execution/driver.rs`, spawning Tokio per-chunk tasks + `mpsc` + `ordered` full-scan buffering) and `VTable`/`PlanSlots`.

### Consumer and transfer lifetimes

`IoIntent::Fetch(FetchPriority::Normal)` and pioneer fetches require a response. `IoIntent::Hint(ReadHint::Prefetch)` can initiate speculative work. An announcement can join coalescing without initiating a read. `DispatchPriority` ranks seeds as `Pioneer`, `Demand` or `Speculative`. `TransferPolicy` separately distinguishes required bytes, optional coalescing and speculation. The scope’s internal `FetchPolicy` maps a fetch to its effective priority. A speculative scope lowers the priority while preserving the subscription. An existing-only scope accepts no hints and can only subscribe to work already in flight. Promotion preserves each fetch’s response obligation.

A format describes a read with `IoRequest::new(target, intent)`. Placement and retention are explicit. A direct inbox assigns a correlation ID at submission. A batch delivers its original placed keys in slot order, so the worker, both probes and Merge need no parallel vector of request IDs or keys.

A format stages a wave with `IoContext::submit_batch`. The context publishes the dependencies before returning a `FormatBatch`. Its borrowed scope authorizes replacements only in the generation that staged the wave. Clearing a scope rotates the generation before withdrawing the old interests. `IoResponse` carries the logical request ID and result. A `PhysicalReadResult` supplies transport bytes and an optional object length. One `ReadBatch` owns the unfilled slots and the wave's hints. Failure closes producer access before withdrawing dependencies. A poller sees the error only after the batch has withdrawn its remaining interests. Passing it to a different worker moves the claim. A producer has a weak sink, so holding the delivery list cannot extend demand. A single settlement collects the affected consumers, closes failed batches and withdraws their siblings and hints. It drains any newly unfunded subscribers before releasing buffers and notifying waiters. Canceling an execution uses one settlement across the root and its children. A parked host or steal queue owns a `WaitRegistration` only until resumption, cancellation or handoff. Async hosts can use `waiter.wait().await`. An already advanced waiter lets the host retry after driving I/O, including a self-waking Split operation. Direct fetches belong to the session inbox, while explicit host announcements belong to the scope. The host publishes batches with `IoScope::submit_batch` and obtains raw inbox wakeups through `IoScope::inbox_waiter`, which flushes before checking readiness. Each stripe indexes dispatchable requests by priority and insertion order. An offer temporarily owns a `SeedKey` during admission. It can restore the key only while the corresponding request still names it. Withdrawal, priority changes and coalescing remove old keys immediately, so every position in the lookahead window represents live demand. The scheduler reconciles a stripe's readiness and priority while holding its demand lock. Global and session drains share a bounded round-robin traversal. Selecting a stripe leaves every other session’s work visible. Releasing an object slot triggers a recheck of current demand. Each retention interest identifies its scope and normalized target. A shared host slab carries one charge until its final alias leaves. An object registration fixes the first known length, keeping suffix resolution stable.

A fetch carries one live-consumer charge through retries. Existing-only subscribers cannot initiate a queued transfer, change its alignment or fund dispatch for their session. They can still consume an issued transfer if the original sponsor leaves. The range index stores membership. Transfer alignment comes from the current sponsors and is checked again after funding. The physical reservation stays with the scheduler through acknowledgment, even when the final consumer leaves. Retirement never implies that hardware has stopped.

Object IDs are local to one scheduler. `SharedIoPump::try_new`, `SyncArrayScanner::try_new`, custom route registration and direct `drive_sync` or `drive_async` calls reject incompatible drivers before accepting work. A runtime router and its exposed memory and local drivers retain weak bindings. An expired binding is an error. Standalone drivers default to no binding. Wrappers must forward `HostIoDriver::scheduler_owner`. Hosts issuing raw descriptors call `validate_scheduler` before draining the queue, since a descriptor alone cannot identify its issuing scheduler.

Host drivers use `issue_reads` for scoped work and `issue_owned_reads` when moving an operation to an independent task. Each issued batch owns its unstarted tail. Each started operation carries a single `ReadCompletion` bound to the issuing scheduler. Dropping either cancels the corresponding reads. A transport must stop accessing the resource before it releases the acknowledgement, including during unwinding. A detached transport must carry the acknowledgement through termination. Dropping its join handle alone cannot provide that guarantee. Raw `take_reads` callers must uphold the same protocol manually.

The Tokio object-store adapter reads an already-open local file synchronously in the receiving poll, sharing the positional reader with the local driver. This can block its polling thread during the syscall. It avoids a detached file read surviving cancellation of the task holding the grant. A backend owns its private work before returning the file or stream, including open and metadata calls.

Each poll of a format operation must complete, signal a retry, or register a wakeup. A child session or a flight leader can provide the wakeup. Historical fetch counts and unrelated scheduler activity cannot. Scandal checks this contract at the node boundary. A retained waker alone cannot guarantee a well-behaved plug-in will eventually wake it.

#### Reusable probe reads and catalog ownership

Random and sorted probes share `ProbeCache`. Its scheduler defines the namespace of every `ReadTarget`. Rebinding that cache to another scheduler is an error even if the two schedulers share a budget. A metered index registers for reclamation and holds aliases of the physical transfer. Cache weight controls replacement. It creates no second charge. Structural reads validate hits as well as fresh results before exposing them to a parser.

DuckDB scans, probes and resident images follow the same catalog cursor. The cursor requests missing physical blocks. Only `open_cached` publishes structural reads into the probe cache. An execution-funded open releases the header before submitting the next batch, skips whole-file and speculative tail reads, and owns the verified payloads until its last alias drops. A file with such payloads cannot enter `FileMetadataSink`. Deferred row groups and evidence share parsed column descriptors. A metered continuation owns its own missing raw inputs and can drop them on cancellation without modifying a reusable root. Parsed Rust descriptors and allocator overhead remain outside the host payload budget.

### 4.2 Relaxed Segment-Only `SegmentBudget` & `IoLimits`
A expansion permit limits discovery and descendant work. A `PhysicalReadReservation` limits outstanding host operations through acknowledgement. When host I/O is metered, its `ActiveBytesPermit` passes into the returned allocation. The allocation stays active through fan-out and then becomes resident under a `ResidentBytesPermit`. Its final byte alias returns the grant, even after cache eviction, execution teardown or a zero-copy export. A `ByteRead::Range` carries `byte_offset` and `len_bytes`. A suffix resolves its offset from `object_len_bytes`. A short suffix conservatively holds the admitted length. Metered reads are planned for in-place delivery. A stronger requirement arriving during a transfer can use an already aligned pointer. If a new alignment cannot be satisfied, all required members of that slab return to admission before any alias escapes. A compatible sibling could otherwise pin the entire slab while awaiting its replacement. This can cost another read. A malformed exact response cannot authorize another attempt.

The budget counts active plus resident payload bytes once. Metered imports adopt unique native Vortex allocations only within the requested payload plus normal alignment padding. Other driver views are copied into the funded payload. The Vortex allocator may add up to the larger of the requested alignment and its 256-byte preferred alignment per allocation. Allocator padding and private driver storage sit outside the payload ledger. The scheduler reports cache index weight separately. Removing an index entry only permits a retry. Another alias may still hold the bytes. An isolated required read may cross the soft capacity when no active transfer remains. A host accountant can refuse it. A refusal is terminal only for a request still required by the same pull, after giving active producers, runnable consumers and racing refunds a chance to return credit. A batch may itself own the bytes preventing completion.

With a host accountant, a worker claims a successful payload when it can advance the continuation. Hard pressure may release unclaimed host slots, including partial results in a blocked wave. Each such slot retains its original placed request. Pending reads and failures keep their original semantics. On claim, a wave that lost a slot returns its remaining host aliases and stages its exact host set again. A surviving slice could still pin the old coalesced allocation. Each physical read acquires its own grant. A retry that joins an older, wider read waits for an exact transfer. When reclaiming for worker input, the driver preserves the oldest intact partial retry it can finish. Unissued requests hold no credit. A direct consumer can displace even that retry. A cooperative CPU continuation keeps its input runnable across a yield. Returning output releases the pull and wakes idle peers. Ordered workers defer claiming later payloads until the delivery head advances. Reclamation cannot issue I/O. It cannot take carried inputs, issued compute or exported results. Direct `IoScope` batches always represent demand. Under hard accounting each inbox completion needs an independent backing. Worker, format and direct batches may each share a dense backing across their own required slots. An optional neighbor cannot enlarge that backing. Wake-only subscriptions and cache hints can still share larger reads because their results remain revocable. Once the caller takes the result vector, retaining any slice can pin its entire allocation. The scheduler checks coverage before admission and again when late subscribers or cancellation change the live owners.

All unclaimed worker inputs remain in shared deques. The producer and its peers check the same ordering constraints when claiming or sponsoring work. A worker parked for input can sponsor eligible stealable reads anywhere in the scan. A suspended format task carries weak references to its blocked inputs through child scopes and worker handoff. Only its current worker can sponsor those dependencies. A paused worker can still receive paid lookahead. A host suspending a runnable worker or returning buffered output calls `ScanWorker::pause`. A new pull registers new interest. Issued compute belongs to its recipient until completion, abandonment or worker retirement.

A completed replacement gets a chance to be claimed before a competing batch can displace it. The competing batch must observe the denial and park again. Each repeated loss adds one such opportunity. Only a claim of a damaged wave spends a retry, even if many slots were lost. A suspended consumer can be indistinguishable from a slow one. After eight exact retries, continuing hard pressure produces a terminal memory error for that operation on claim. This bounds repeated physical reads under adversarial polling. A transport error takes precedence. No successful payload already claimed by the caller can be revoked.

Runtime block widening acquires the extra transfer window and a separate full-block grant. Only asynchronous storage routes consult persistent block KV, independent of how the pump drives the route. A KV probe reserves the expected block span, copies directly into the admitted response and releases that value before awaiting the next block. L1 promotion uses independent credit. Cache references, exported slices and reusable raw format metadata remain charged for their actual lifetimes. Device reservations cover transfers and retained cache references. Device exports belong to the external allocator. Private driver allocations, decoded data, the bounded KV writer queue and ordered output estimates are separate from the host segment total. The KV writer admits a job by estimate, encodes outside the queue lock and charges the actual encoded length before publication. Only independent bytes can enter the queue. One permit follows them through backend completion or cancellation. Codec scratch remains outside that limit. These measures do not establish a process memory bound.

| Storage Preset | `IoLimits.in_flight_bytes` (BDP) | `CoalesceConfig.max_gap_bytes` | `CoalesceConfig.max_span_bytes` | Execution Notes |
|---|---|---|---|---|
| **In-Memory / `mmap`** | `0` | `0` | `64 KiB` | Sync zero-copy slices |
| **PostgreSQL `ReadStream`** | `2–4 MiB` | `64 KiB` | `128 KiB` | `0`-pin unpack under `CurrentResourceOwner` |
| **Local NVMe SSD** | `8–16 MiB` | `64–128 KiB` | `2 MiB` | Low concurrency saturation, small read gaps |
| **Cloud Object Store (S3/GCS)** | `32–128 MiB` | `1–2 MiB` | `16 MiB` | High TTFB (`30–80ms`), aggressive `Announce` coalescing |

The table records the design targets. The shipped presets are `CoalesceConfig::{in_memory, point_probe, nvme, object_store}` (`kernel/coalesce.rs`: `0`/`64 KiB`, `32 KiB`/`2 MiB`, `16 KiB`/`2 MiB` with a `4 KiB` unconditional gap, `1 MiB`/`16 MiB` with a `128 KiB` `unconditional_gap_bytes` threshold) and `IoLimits::{nvme, object_storage}` (unlimited on NVMe, `64 MiB` in flight and `128` concurrent reads on object storage). Hosts may override them; `scandal-datafusion` uses a `256 KiB` gap on object storage. Each registered object also carries an `ObjectLatencyProfile` (round trip, bandwidth), inferred from its coalesce gap unless set explicitly, which feeds the late-materialization gate (Stage 4).

### 4.3 Interpreting live diagnostics

`scan.resource_snapshot()` samples the scan’s `active_expansion_permits`, `peak_expansion_permits` and `buffered_output_bytes`. Permit counts stay zero when the limit is disabled. Buffered output includes pending segments and reordered batches. The shared host budget reports `active_segment_bytes` and `resident_segment_bytes` independently. Another worker may publish or release backing between those samples.

`scheduler.resource_snapshot()` counts logical seeds in `queued_logical_reads` and `queued_logical_bytes`. Physical reads and their reserved spans appear in `in_flight_reads` and `in_flight_bytes`. The scheduler's `reclaimable_host_bytes` counts references that may overlap resident backing. Adding it to resident bytes can double count memory.

In `worker.stats()`, `offered_filter_bytes`, `morsels_offered_fused_reads` and `morsels_with_deferred_reads` describe decisions before admission. Measure actual transfers and round trips at the host.

During scalar aggregation, `aggregate_zones_pruned` counts evidence rejections, `nodes_answered_from_metadata` counts complete lazy nodes and `zones_answered_from_metadata` counts live zones answered in full. `zones_with_residual_rows` counts live zones still owing rows for any slot. Evidence can require I/O. The pump reports dispatched reads as `physical_gets` and returned bytes as `bytes_read`. These can include cache hits and concurrent users. Top-K hydration measures the interval from probe open through batch delivery, after address planning. For mean wake lag, divide the sum of `wake_to_dispatch_ns_sum` by the total `pump_wakes`. Track `wake_to_dispatch_ns_max` separately.

---

## 5. Format Lowerings (Zero Format Changes Today) & Future Evolutions

| Target Format | Concrete `Plan` Tree & Plug-Ins | Format-Specific Traps Eliminated |
|---|---|---|
| **Vortex** (`core2025.05+`, `scandal-vortex`) | `PartitionSequence`, `Zoned` (zone maps), `Struct(FieldSource)`, `Dict` (`CanonicalSlots`), `List`, `Selected`, `Leaf` | Lazy `FileStatistics` indexed $O(K)$ by projected column; raised FlatBuffers `VerifierOptions`; per-chunk `variant_get` before `Chunked(Variant)` concat; `Chunking::Aligned` output slicing. |
| **Parquet** (v1/v2, `scandal-parquet`) | `Concat[RowGroups]` → `Zoned (row group)` + optional `Indexed (SBBF Bloom)` → `Struct(FieldSource)` → optional `Zoned (ColumnIndex)` → `ParquetColumnChunk` / `Dict` / `ShreddedPack` | **`ShreddedPack`** shares imported list offsets and validity among sibling projections from the same pack and window in one `ColumnCache`; `FloatOrder::Ieee754` pruning restored without `NanCount`; `Plan::Dict` gated strictly on `encoding_stats` proving 100% dict pages; `seekable_granularity = RowGroup` when `OffsetIndex` absent; eager decode for `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, nullable `PLAIN`. |
| **Iceberg** (v2/v3, `scandal-iceberg`) | `Lazy(Snapshot)` → **Phase 1 `expand()` DELETES metadata only** → Min/Max prune data → pre-loaded `RowSet` OR lazy `Plan::Deleted { data, deletes }` | Pruned files trigger **0 delete I/O**; v3 Puffin DVs parsed (8B header + CRC-32); v2 position deletes resolved by data-file path and row position; v3 `initial-default` masks inside null parent structs; **equality deletes rejected in v1**. |
| **DuckDB `.duckdb`** (`scandal-duckdb-format`, experimental) | `Lazy`, `PartitionSequence`, `Struct`, `Zoned` (row-group min/max), `Leaf`, and `Deleted` for delete vectors | Pure-Rust reader of DuckDB's storage format; 1-RTT pipelined open on object storage. |
| **PostgreSQL** *(prototyped, removed)* | `PartitionSequence` with a sparse TID row space → `Zoned(BRIN lower and upper bounds)` → Zero-pin `LeafNode` | Leaf-only `C_exists` prevents sparse TID `COUNT(*)` corruption even on `all_visible` pages; skips `LP_REDIRECT`; packs external TOAST into 18B `ToastRef` detoasted post-filter; `UnlockReleaseBuffer()` immediately under `CurrentResourceOwner`. |
| **Lance v2** *(Stretch, not built)* | `Concat[Fragments]` → `Deleted` → `Struct(FieldSource)` → mini-block / full-zip `LeafNode`s | Competitive benchmark vs. native `lance` reader on sparse indexed `RowSet` random-access hydration, `FixedSizeList<f32, 1536>` vector skipping (`S5`), and late-materializing large blob columns via `IoIntent::Hint(ReadHint::Announce)` + `Detach-on-Retain`. |
| **RocksDB / LSM `.sst`** *(Stretch, not built)* | `Concat[SSTs]` → `Indexed(Index + Bloom)` → sorted key-block `LeafNode` (`probe_sorted`) | Multi-driver proof outside columnar analytics: showcases `SortedProbe` (`ZoneGallop` + block `probe_sorted`) and `Merge` (LSM compaction with zero-decode `PassthroughZone`) over `IoScheduler`. |

**Optional Post-v1 Vortex Layout Evolutions** (zero requirement for v1, clean plug-ins later): `VariantLayout` (typed shredded sub-layouts + per-path zone maps), optional `ElementIndex` sidecar on `Plan::List` (1-RTT large-list element pruning), column-indexed `FileStatistics` FlatBuffer table, per-chunk uncompressed size metadata.

---

## 6. Complete Adversarial Red-Team Risk Register (`R1`–`R20`)

| ID | Sev | Domain | Verified Failure Mode (`vortex-data/vortex` refs) | Hardened Zero-Format-Change Fix |
|---|---|---|---|---|
| **R1** | **FATAL** | Concurrency | Worker 2 hitting `FlightTable`, empty `Frontier`, or budget stall has 0 local reads → ClickHouse hangs; DuckDB `native_io.rs` sleeps in `10ms` `Latch` loop; bolted `KeyStream` bloats `Scan`. | Shared Core + 3 access patterns (`Scan` `ScanWorkerProgress`, `SortedProbe` `SortedProbeProgress`, `Merge` `MergeProgress`); waiter-refcounted `FlightTable` (`vortex-io/src/segments/slot.rs:88`); epoch-checked `Waiter::register_scoped(waker)`. |
| **R2** | **FATAL** | Concurrency | Dense `seq: u64` breaks in `RowOrdered` under out-of-order lazy discovery, 0-row pruned morsels lacking tombstones, micro-subdivision, and premature `RowLimit` decrements. | Key `OrderBuffer` by `Range<u64>`; publish empty intervals only for proven skips, decrement `RowLimit` strictly at `next_delivery_row`. |
| **R3** | **FATAL** | Budget | Budgeting arbitrary decompressed `ArrayRef`s (`CORE_2026_08_3` lacks uncompressed sizes — `vortex-file/src/tests.rs:1897`) creates cross-pool deadlocks; `32 × 4 MiB` per-worker floors deadlock small budgets. | **Relaxed Segment-Only `SegmentBudget`** (`active_bytes` + `resident_bytes`); Pioneer priority and speculative ceilings limit competition under pressure; `Chunking::Aligned { max_rows }` caps huge runs. |
| **R4** | **FATAL** | Memory | Verified in `vortex-io/src/segments/read/request.rs:214`, `vortex-buffer/src/buffer.rs:490`, `vortex-cuda/src/device_buffer.rs:48`, unbounded `vortex-duckdb/src/exporter/cache.rs:19-33`, & `DemandEntryState::Held` (`#12594`): retaining a 4 KiB slice pins 16 MiB! | **Detach-on-Retain** (`slice.len() * 4 < backing.capacity()`) before retaining in `DemandEntryState::Held`, `SegmentCache`, or LRU-capped host caches; compact `VarBinView < 50%`. |
| **R5** | **FATAL** | Formats | Parquet lacks offsets/validity segments, `num_values != N_elem`, and `OffsetIndex` uses `0..N_parent`. | Vortex exposes `Plan::List`. Parquet uses `Plan::Leaf` with `ShreddedPack` in `0..N_parent`, sharing Dremel offsets via `ColumnCache`. |
| **R6** | **FATAL** | Formats | `with_non_nan_guards` in `vortex-expr/src/stats/rewrite/builtins.rs:281-352` disables **100% of Parquet float pruning**; truncated strings, `±0.0`, `null_count > 0`, and `MAX` self-pruning corrupt results. | `FloatOrder::Ieee754` `falsify` without `NanCount` (`==, <, <=, >, >=` vs non-NaN) + `±0.0` widen; strict 4-part `ExactConstant` for `satisfy`; homogeneous extremal check for `MIN`/`MAX` self-prune. |
| **R7** | **FATAL** | Formats | Expanding data before `DELETES` corrupts exact zone aggregates; loading all files' deletes OOMs; v2 pos-deletes span many files; eq-deletes are multi-GB anti-joins. | Two-phase `LazyNode::expand()` (`DELETES` metadata first), prune data before `DeleteSource`; pre-loaded `RowSet` or lazy `DeleteSource`; eq-deletes rejected. |
| **R8** | **FATAL** | Formats *(PostgreSQL prototype removed)* | Postgres 225× sparse TIDs break `COUNT(*)`; `Buffer` pins block `VACUUM`; `ereport(ERROR)` `siglongjmp` skips Rust `Drop`; `LP_REDIRECT` double-counts HOT tuples. | A sparse row space + leaf-only `C_exists`; BRIN lower and upper bounds; zero-pin-across-yield unpack under `CurrentResourceOwner` + lazy 18B `ToastRef` + parallel `WorkSource`. |
| **R9** | **FATAL** | Sorted probe | Overlapping files deadlock `KeyOrdered`; lazy discovery resets across epochs; cross-batch duplicate keys lose their input positions; 1-key skew blows up `Frontier`. | Separate `SortedProbe` driver: RLE `KeyStream` (holds trailing run), persistent `FileCursor`, global `seek_row_hint`, bounded wave `KeyOrdered`. |
| **R10** | **FATAL** | Sorted probe | `search_sorted` hardcodes `ASC+NULLS FIRST`; ALP stores `-0.0` in patches & dummy fill at patch slots; FoR subtracts without clamping; FSST isn't order-preserving! | Explicit `SortOrder` + null-only zone handling; ALP patch exclusion & `±0.0` patch probe; FoR range clamp; FSST sparse scalar or dense L1 decode to `VarBinView`. |
| **R11** | **FATAL** | Host Export | Mixed `ChunkedArray` inside `StructArray` hard-crashes `vortex-cuda` (`No CUDA kernel for encoding vortex.chunked`) & disables DuckDB `ReusableDict`. | `Chunking::Aligned`: local union of projected columns' chunk cuts within each macro-morsel eliminates nested `ChunkedArray`s. |
| **R12** | **FATAL** | Wide / IR | `try_join_all` polls $O(C^2)$; `vortex-scan/src/plan/optimize/mod.rs` forces 5,000 `VTable` plans in $O(C^2)$ restarts; eager `FileStatistics`; FlatBuffers limits; 5,000 CUDA streams. | Concrete `enum Plan` (no VTables), lazy `FieldSource` ($O(K)$), single-alloc `ReadBatch` ($O(1)$ wake), raised FlatBuffers limits, bounded CUDA stream pool. |
| **R13** | **HIGH** | Aggs | Vortex `SumV2` (`i64`, overflow→`NULL`) breaks DuckDB (`i128`), Spark ANSI, ClickHouse; `Min`/`Max` `skip_nans` breaks DuckDB/PG; `FIRST`/`LAST` (`vtable.rs:200`) non-commutative. | Parameterize `Sum` & `Min`/`Max` per host semantics (exact partial or fallback to data); wrap `FIRST`/`LAST` partials with `(row_ordinal, val)`. |
| **R14** | **HIGH** | Dict/Variant | Fallible pushdown to unreferenced `Dict` values crashes; `Shared` dict wrapper blocks `LIKE` kernels (`#12625`); mixed-shred `Variant` falls back to `execute_scalar` (`variant_get/mod.rs:182`). | Push only null-strict infallible single-col exprs to `Dict::values` + sparse-take `< D/16` + **`CanonicalSlots` (`#12625`)**; per-chunk `variant_get` before concat. |
| **R15** | **HIGH** | Concurrency | Two split atomics lose steals/double-claim; flat 2-bit zone grid breaks misaligned Parquet `ColumnIndex` pages. | Pack `(claimed_idx: u32, end_idx: u32)` in **ONE `AtomicU64` `Cursor` CAS** (Loom-verified); per-conjunct `RowSet` `Evidence`. |
| **R16** | **HIGH** | Outputs | Missing uncompressed sizes in `CORE_2026_08_3` allow 100 KiB `RunEnd`/Zstd compression bombs to allocate 655 MiB during export. | Slice compressed `ArrayRef`s to `Chunking::Aligned { max_rows }` (inspecting `RunEnd`/page headers) *before* canonicalization/export. |
| **R18** | **HIGH** | Formats | Parquet chunks switch dict→plain mid-chunk; mapping Parquet `DELTA_BINARY_PACKED` onto FastLanes `DeltaArray` is structurally wrong. | Lower Parquet to `Plan::Dict` only when `encoding_stats` proves 100% dict; eagerly decode `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, nullable `PLAIN`. |
| **R19** | **MEDIUM** | I/O | `StripeDemand` FIFO lets prefetches starve Pioneer; `Instant::now()` inside core breaks deterministic tests. | Key `SeedQueue` by `(DispatchPriority::{Pioneer, Demand, Speculative}, seq)`; keep clocks out of the core (explicit host timestamps, declarative `ObjectLatencyProfile`s; `ScanWorker::step` takes no time argument); reuse `CoalesceConfig` + `IoLimits`. |
| **R20** | **MEDIUM** | State/RAII | Loose `bool`+`Option` flags hide illegal coroutine transitions; dropping `ScanWorker` mid-morsel leaks permits & hangs `RowOrdered`. | Enforce explicit `enum` state machines (`MorselContinuation`, `WorkerTask`, `SortedProbeState`, `MergeState`); `ScanWorker::Drop` frees permits, `FlightTable` waiters, `IoScope`, and `Morsel`s. |

---

## 7. `spiraldb/scandal` Repository Setup, Coding Standards, Benchmarking & `S0`–`S9` Gates

### 7.1 Workspace Structure & Tooling Config
The [workspace manifest](../Cargo.toml) lists the Rust 2024 crates. Build the excluded `scandal-duckdb` extension from its own manifest.

To follow a scan, start at the [operator API](../crates/scandal/src/operator/scan.rs) and [driver](../crates/scandal/src/scan/driver.rs). Use the following boundaries to decide where a change belongs.

| Question | Start here |
| --- | --- |
| What can the file expose, and which reads are prerequisites? | [Format contracts](../crates/scandal/src/format/mod.rs) and [physical node traits](../crates/scandal/src/plan/traits.rs). Keep reusable file facts separate from request-specific expansion. |
| Which evidence is valid for this selection? | [Planner](../crates/scandal/src/scan/planner/mod.rs). Bind proofs against the current subtree and keep a fallback for optional work. |
| Which legal work is worth doing now? | [Scan scheduling](../crates/scandal/src/scan/scheduling.rs) ranks optional work. The [I/O scheduler](../crates/scandal/src/io/scheduler/mod.rs) funds and coalesces physical reads. |
| What happens when a worker resumes? | Follow `step` and `complete` in the [worker](../crates/scandal/src/scan/worker/mod.rs). The host executes [compute tasks](../crates/scandal/src/scan/compute/mod.rs) and returns the result to the issuing worker. |
| When should a scan keep a dictionary? | The format establishes whether codes and values can be read separately. The [request policy](../crates/scandal/src/format/request/dictionary.rs) weighs those facts against the projection and access pattern. |
| How are sorted keys matched? | [Key decoding](../crates/scandal/src/kernel/sorted_array/parsed.rs) and [search](../crates/scandal/src/kernel/sorted_array/gallop.rs) operate on resident data. Formats expose encoded values. The [segment decision](../crates/scandal/src/kernel/sorted_array/segment.rs) checks bounds before requesting a validity proof. |
| How do probes avoid expanding compressed rows? | The [Vortex leaf](../crates/scandal-vortex/src/leaf/probe.rs) exposes physical buffers and visible runs. The [indexed kernels](../crates/scandal/src/kernel/sorted_array/indexed.rs) follow dictionary codes at search positions and map matching runs to rows. The [compressed probe module](../crates/scandal/src/kernel/probe/mod.rs) also covers numeric encodings and FSST strings. |
| How are winning rows assembled? | The [merge recipe](../crates/scandal/src/merge/combine/recipe.rs) tracks stream positions. [Column assembly](../crates/scandal/src/merge/combine/mod.rs) dispatches by physical representation. |
| How do I check a change? | [Correctness gates](SCAN_TESTING.md) and [paired worker measurements](WORKER_PERFORMANCE.md). Check physical work alongside elapsed time. |

```text
scandal/
├── AGENTS.md                       # Enforced engineering standards (§7.2)
├── Cargo.toml                      # Workspace members, pinned vortex rev, shared lints & profiles (incl. samply & bench_assert)
├── rustfmt.toml / clippy.toml      # Edition 2024 formatting; disallowed std HashMap/HashSet, Mutex/RwLock, Result::and, available_parallelism
├── crates/
│   ├── scandal/                    # Core. features: default = [vortex-io, probe, merge], tokio, loom
│   │   └── src/
│   │       ├── format/             # DirectorySnapshot, ExpansionRequest, ExpandedFile and file metadata
│   │       ├── plan/               # enum Plan, the format traits, Dict, List, SubtreeDemand
│   │       ├── compile/            # ScanProgram: conjunct split (falsify/satisfy/eval), masks, dict pushdown
│   │       ├── kernel/             # Pure sync zero-I/O kernels: row_set, gallop, probe, key_runs, loser_tree,
│   │       │                       #   evidence, cursor, coalesce, late_mat, row_key
│   │       ├── io/                 # Owned IoScheduler, IoSession, IoScope, ObjectSpec, ReadBatch
│   │       ├── budget/             # SegmentBudget (Pioneer, Detach-on-Retain), SegmentCache, S3FifoCache
│   │       ├── cache/              # Reusable scan results, fingerprints and write policy
│   │       ├── sync/               # FlightTable, Waiter, OrderBuffer, OrderedSpanCompletion
│   │       ├── morsel/             # CanonicalSlots, ColumnCache, ConjunctEwmaTable
│   │       ├── operator/           # Public scan, probe and merge APIs
│   │       ├── scan/               # Scan, Frontier, ScanWorker, steal, agg / group_by / unnest emits
│   │       ├── probe/              # sorted/ (SortedProbe, sorted keys) and random/ (RandomProbe, row addresses)
│   │       ├── merge/              # Merge (K-way LoserTree + disjoint pass-through, Combine)
│   │       ├── split/              # Splitter (explicit SplitterState -> Vec<Split>)
│   │       └── host/               # Host adapters: HostIoDriver, SyncPullScanner, telemetry
│   ├── scandal-vortex/             # Format lowerers
│   ├── scandal-parquet/
│   ├── scandal-iceberg/
│   ├── scandal-duckdb-format/
│   ├── scandal-lance-file/         # Lance v2 file layout and decoding
│   ├── scandal-lance-table/        # Fragment and deletion metadata
│   ├── scandal-lance-bench/        # Lance reader comparisons
│   ├── scandal-tokio/              # ScanRuntime, shared I/O pump and async streams
│   ├── scandal-datafusion-adapter/ # DataFusion execution and optimizer rules
│   ├── scandal-datafusion/         # Bundled readers and SQL table functions
│   ├── scandal-datafusion-consumer/ # Example using independent readers
│   ├── scandal-ffi/                # C ABI (cdylib/staticlib, include/scandal.h)
│   ├── scandal-duckdb/             # excluded from the workspace (links DuckDB)
│   └── scandal-bench/              # Benchmarks and simulators
│       ├── src/                    # sim_s3.rs (virtual-clock GET/byte assertions), throttled_store.rs, http_proxy.rs, gen.rs, tpch_gen.rs
│       └── benches/                # standalone_vs_native, parquet_vs_native, sim_cloud, tier2_scale, datafusion_tpch_clickbench, ...
├── scripts/
│   └── toxiproxy.sh                # Local HTTP Range server behind toxiproxy latency/jitter/faults
└── .github/workflows/ci.yml        # fmt, clippy -D warnings, tests, Loom
```

**Workspace Config Snippets (Aligned with Vortex)**:
- **`rustfmt.toml`**: `style_edition = "2024"`, `group_imports = "StdExternalCrate"`, `imports_granularity = "Item"`, `use_field_init_shorthand = true`, `normalize_comments = true`.
- **`Cargo.toml` Profiles**: `[profile.release]` (`codegen-units = 1`, `lto = "thin"`), `[profile.bench]`, `[profile.samply]` (`inherits = "release"`, `codegen-units = 1`, `debug = "full"`, `lto = false`), `[profile.bench_assert]` (`inherits = "bench"`, `debug-assertions = true`).
- **`clippy.toml` & `[workspace.lints.clippy]`**: Disallow `std::collections::{HashMap, HashSet}` (use fast `ahash`/`rustc-hash`/`vortex_utils::aliases`), `std::sync::{Mutex, RwLock}` (use `parking_lot`), `std::result::Result::and`, `std::thread::available_parallelism`; deny `unwrap_used`, `expect_used`, `panic`, `clone_on_ref_ptr`, `redundant_clone`, `cast_possible_truncation`, `tests_outside_test_module`.

### 7.2 Enforced Coding Standards (`AGENTS.md`)
The standards live in [`AGENTS.md`](../AGENTS.md) and are not repeated here: a concrete `enum Plan` with the format traits and no VTables; methods over naked functions; explicit state-machine `enum`s; pure, separately tested `kernel/` modules; high-signal tests only (differential kernel tests, `S0`–`S9` fault tests, Loom tests for `Cursor`, `FlightTable` and `Waiter`); and focused files.

### 7.3 Standalone Native-Reader Benchmarking & 3-Rung Object-Store Ladder
Keep host query engines **completely out of the loop** until `scandal` standalone clearly beats native Rust readers emitting Arrow `RecordBatch`es:

| Format | Standalone Native Opponent | Why `vortex-scandal` Wins (Especially on Object Storage) |
|---|---|---|
| **Parquet** | **`parquet-rs`** (`ParquetRecordBatchStreamBuilder` + `RowFilter` + page index) | Cross-RG/cross-file `IoScheduler` + `IoIntent::Hint(ReadHint::Announce)`; dynamic EWMA conjunct reordering + `satisfy` (`FloatOrder::Ieee754` pruning without `NanCount`); exact zone aggregates without payload decoding; shared Dremel offsets via `ColumnCache`; intra-file `Cursor` Bisect-on-Steal. |
| **Vortex** | **`vortex-file` V1 & V2** | `ReadBatch` ($O(1)$ wake), `CanonicalSlots` without dict-blocking overhead, `SegmentBudget` Pioneer + Detach-on-Retain, concrete `enum Plan`. |
| **Iceberg** | **`iceberg-rust`** | Metadata-first `DELETES` expand → 0 delete I/O on pruned data files; v2 position deletes resolved by data-file path and row position. |

- **Fast Iteration Tiers**:
  - **Tier 0 (`divan`, 1–5s)**: Pure `kernel/` microbenches (`--sample-count 5 --sample-size 10`, explicit `sample_size = 64` for sub-microsecond ops, `divan::AllocProfiler`, return computed values past the timer, `black_box` inputs).
  - **Tier 1 (Coarse Standalone, 3–15s)**: Low-SF slices (**TPC-H SF=0.1**, **ClickBench 1M rows**, **StatPopGen 5K rows**, 1K-col wide, mixed `Variant`, Parquet encoded with Zstd level 3 + 64 KiB dicts + page index) with `--warmup 1 --iters 3` until GET counts, RSS, and throughput are ballpark.
  - **Tier 2 (Full Validation, 1–5m)**: Full **TPC-H SF=1/10**, **ClickBench 100M**, full **StatPopGen** & **PolarSignals**, 10K-col wide — only *after* Tier 1 hits target ballpark.
- **3-Rung Object-Storage Emulation Ladder**:
  1. **Rung 1 (`< 1–10s`, In-Process)**: `SimObjectStore` (virtual-clock GET/byte assertions) + **`ThrottledObjectStore`** (`Arc<dyn ObjectStore>` with configurable TTFB + token-bucket bandwidth) so `scandal` and `parquet-rs` race on the exact same `ObjectStore`.
  2. **Rung 2 (`5–30s`, `toxiproxy` TCP/HTTP)**: **`toxiproxy`** in front of a local HTTP Range / S3-compatible server (Axum range server or MinIO/Garage) injecting `30 ms` latency, jitter, bandwidth limits, and `reset_peer`/`timeout` toxics to measure real TCP/HTTP multiplexing and test fault recovery.
  3. **Rung 3 (`1–5m`, Real NVMe / S3 + Host Engines)**: Real cloud buckets, followed by wiring DuckDB / DataFusion / ClickHouse host drivers in Phase 3.

### 7.4 Profiling, `samply`, Hardware Counters & Cachegrind Playbook
1. Identify bottleneck class first from coarse benches & `ThrottledObjectStore` metrics (I/O GET count / amplification vs allocator vs CPU).
2. Capture flamegraphs with `--profile samply` (`RUSTFLAGS="-C force-frame-pointers=yes"`, `samply record --save-only`). Look for `malloc`/`memmove` plateaus, `Arc` atomic churn, or unpushed decoding before touching micro-code.
3. On bare-metal Linux, read PMU counters (`perf stat -e cycles:u,instructions:u,branches:u,branch-misses:u,L1-dcache-loads:u,L1-dcache-load-misses:u,LLC-loads:u,LLC-load-misses:u`):
   - `IPC < 0.9` → stalled on memory latency or branch mispredicts (fix memory layout/masking before reducing instructions).
   - `branch-misses > 1%` → convert per-row branches into SIMD `RowSet`/mask operations or batch before probing.
   - `L1/LLC-load-misses` → shrink chunk slice (2K–4K rows), eliminate pointer chasing, pad shared atomics (`Cursor`!) with `#[repr(align(64))]`.
4. **In virtualized VMs without PMU access** (`perf_event_paranoid = 2`), use **`valgrind --tool=cachegrind --cache-sim=yes --branch-sim=yes`** + `cg_annotate` for deterministic, zero-noise instruction, L1/LLC cache-miss, and branch-miss counts alongside `divan::AllocProfiler`.

### 7.5 Day-1 Adversarial Stress-Test & Chaos Harness (`S0`–`S9`)

| ID | Category | Workload / Chaos Scenario | Hard Pass/Fail Gate |
|---|---|---|---|
| **S0** | **Kernel Chaos** | **Loom** model-check on `AtomicU64` `Cursor` + `FlightTable` Initiator-Abort + tight `SegmentBudget` (`2 MiB`, 16 workers, `RowOrdered`) | 0 deadlocks, 0 lost `Waiter` wakeups, 0 `Range<u64>` gaps, bit-identical to 1-thread reference. |
| **S1** | **Dict & Variant** | Nullable/unreferenced `Plan::Dict` pushdown, `LIKE` over FSST/OnPair (`CanonicalSlots`), sparse-take `< D/16`, mixed-shredded `Variant` (`> 32` dicts) | 0 row-by-row `execute_scalar` regressions; 0 `codes` I/O on `all_false` mask; valid Arrow Variant export. |
| **S2** | **Ultra-Wide** | 1,000 → 10,000 → 100,000 columns (`StructListOfInts` / `PublicBI`), projecting $K=5$ over `ThrottledObjectStore` 30 ms S3 | Open + `FieldSource` + `ReadBatch` scales $O(K)$, not $O(N)$; 0 FlatBuffer limits; $O(1)$ wakes. |
| **S3** | **Deep Nullable Structs** | 4 → 16 nesting levels with 1%/50%/99% parent nulls (`GHArchive`/`RealNest`) + Iceberg v3 `initial-default` | Exact null propagation across all depths; 0 non-null defaults inside `NULL` parents. |
| **S4** | **Large & Nested Lists** | `StatPopGen` (4,151 elems/row), `PolarSignals` (`List<Struct<List>>`), Parquet `List<Struct<50>>` + Unnest-and-Broadcast | `ListReadState` drops offsets permit before `NeedElements`; 50 projections from one Parquet pack reuse imported offsets and validity after decoding. |
| **S5** | **Maps & Vectors** | `Map<Utf8, List<f64>>` + filtered `FixedSizeList<f32, 1536>` (1%–50% selectivity) | run or index selection skips unmatching vectors before decode; exact row alignment. |
| **S6** | **Iceberg Pos-Deletes & Eq-Reject** | 0.01%–99% positional deletes (pre-loaded `RowSet` vs lazy post-pruning `DeleteSource`) + multi-file v2 pos-deletes + v2 equality delete manifest detection | Pruned data files issue 0 delete I/O; 1 read per v2 pos-delete file; clean rejection of eq deletes. |
| **S7** | **Mixed Formats & Semantics** | Single query spanning Vortex + Parquet (truncated strings, NaNs, dict fallback, no `OffsetIndex`) | Bit-identical aggregate semantics across DuckDB/DataFusion/ClickHouse/Postgres configs. |
| **S8** | **S3, `toxiproxy`, `LIMIT` & `SortedProbe`** | `ThrottledObjectStore` & `toxiproxy` (`reset_peer` + 30 ms TTFB), `LIMIT 100` (`RowOrdered`), dynamic filters, `SortedProbe` (dup runs, ALP `-0.0`, FoR, FSST) | Minimal `PhysicalRead`s via `CoalesceConfig`; exact `RowOrdered` `LIMIT`; 0 false positives/negatives in `CompressedProbe`. |
| **S9** | **Slice Pinning & RunEnd Caps** | 655 MiB `RunEnd`/Zstd + 4,000× `ByteBuffer`/`DemandEntryState::Held` slice pinning + mixed `ChunkedArray` export | Account for active and resident allocations once, including oversize progress exceptions; 0 pinned 16 MiB backings; 0 nested `ChunkedArray`s under `Chunking::Aligned`. |

### 7.6 Phased Implementation Roadmap on `develop`
1. **Phase 0 (Foundation & Kernel Chaos)** — *done*: workspace, `AGENTS.md`, `enum Plan` + plug-in traits, `kernel/`, `IoScheduler` + `SegmentBudget`, morsel execution, `Scan`, Loom `S0`, `SimObjectStore`, and `ThrottledObjectStore`.
2. **Phase 1 (Beat `parquet-rs` & `vortex-file` Standalone)** — *done*: `scandal-vortex` and `scandal-parquet` (`ParquetColumnChunk`, `ShreddedPack`, `Plan::Dict`, float/string stats), `Chunking::Aligned`, standalone head-to-head benches.
3. **Phase 2 (`SortedProbe` + Iceberg Pos-Deletes)** — *done*: `SortedProbe`, Iceberg v2/v3 positional deletes and Puffin deletion vectors, Tier-2 full-scale validation. `RandomProbe` was added alongside.
4. **Phase 3 (Host Engine Drivers, PostgreSQL & `Merge`)** — *partly done*: DataFusion (`scandal-datafusion`), DuckDB (`scandal-duckdb`) and a C ABI (`scandal-ffi`) exist; `Merge` supports composite keys and `Combine` and feeds the Vortex passthrough writer; the `.duckdb` format reader was added. ClickHouse and CUDA hosts are not built; an early PostgreSQL heap-page prototype was removed.
5. **Stretch Goals (Competitive & Multi-Driver Showcase)** — *not started*: **Lance v2** (head-to-head vs. native `lance` on sparse indexed `RowSet` vector/blob hydration and late materialization) and **RocksDB / LSM `.sst`** (showcasing `SortedProbe` + `Merge` zero-decode `PassthroughZone` on a non-columnar sorted key-value format).
