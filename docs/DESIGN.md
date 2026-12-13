# ScanDAL design: architecture, core API, risk register and test gates

> **Document purpose**: the design of the ScanDAL scan core ([`crates/scandal`](../crates/scandal)): the decisions it was built on, the `Plan` IR and plug-in traits, the execution pipeline, I/O scheduling and memory budgeting, the format lowerings, the adversarial risk register (`R1`–`R20`) and the stress gates (`S0`–`S9`). It began as the implementation handoff for this repository and was reconciled with the code at `f5a1577`. The API sketches (§2), the workspace layout (§7.1) and the status notes use the code's type, trait and module names; elsewhere some terms (`ExactConstant`, `DefinitelyTrue`, …) name design concepts rather than types. Rows marked *not built* are design only. Code comments cite this document by section (`§0.7`, `§1`, `§4.1`, …) and by risk/gate ID, so section numbers and IDs are stable. For capability status see [`CAPABILITIES.md`](CAPABILITIES.md); for measured numbers see [`BENCHMARKS.md`](BENCHMARKS.md).

---

## 0. Locked Engineering Decisions

These decisions were fixed before implementation and still hold unless noted:

1. **Target Repository & Branch**: Build directly on `develop` in [`spiraldb/scandal`](https://github.com/spiraldb/scandal).
2. **Vortex Dependency & `IoScheduler` Strategy**: Depend on a pinned `vortex-data/vortex` `develop` commit (currently [`f76cabae`](https://github.com/vortex-data/vortex/commit/f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f), set in the workspace `Cargo.toml`) for array, expression, scalar, mask, layout, row, and file crates. Own our hardened `IoScheduler` directly inside `scandal::io` (borrowing the design from PR [`#12594`](https://github.com/vortex-data/vortex/pull/12594) and hardening `DemandEntryState::Held` + Pioneer priority) so `scandal` is never coupled to unmerged rebases.
3. **Standalone Reader Benchmarks First — Defer Host Query Engines**: Host crates were to wait until `scandal` standalone (emitting Arrow `RecordBatch` / Vortex `ArrayRef`) matched or beat native Rust readers (`parquet-rs`, `vortex-file`, `orc-rust`, `iceberg-rust`) on NVMe, in-process throttled object stores, and `toxiproxy`. The standalone benches came first (`parquet_vs_native`, `standalone_vs_native` in `scandal-bench`); the DataFusion, DuckDB and C ABI hosts were added after them (§7.1). ClickHouse and PostgreSQL hosts are not built.
4. **No `VTable` Pattern**: Replace all `VTable` / `PlanSlots` / downcast rule registries with a concrete `enum Plan` (matched directly in Rust) paired with **7 plain dyn-compatible traits** strictly at format/storage plug-in seams (`LeafNode`, `LazyNode`, `PartitionSource`, `EvidenceSource`, `FieldTable`, `NestedNode`, `DeleteSource`; `crates/scandal/src/plan/traits.rs`).
5. **No Naked Public Functions**: Public entry points live as inherent constructors or methods on their owning struct/enum, or on extension traits. A few module-level helpers remain (`scan/group_by.rs`, `compile/mask.rs`); new code should not add more.
6. **Explicit `enum` State Machines Only**: No loose `bool` + `Option<T>` + counter flag combinations. Every stateful phase (`MorselResumePoint`, `WorkerTask`, `FlightState`, `SortedProbeState`, `RandomProbeState`, `MergeState`, `SplitterState`) is a Rust `enum` stepped via exhaustive `match`.
7. **Relaxed Segment-Only `SegmentBudget`**: Track **only** `active_bytes + resident_bytes` for raw segments — drop decompressed-array pool tracking, upgrade deadlocks, and host-vector FFI drop guards, while retaining Global Pioneer, Detach-on-Retain, and `Chunking::Aligned { max_rows }` output run slicing.
8. **Iceberg v1 Scope**: Positional deletes work as either pre-loaded per-file `RowSet`s or lazy post-pruning `DeleteSource`s (data min/max pruning runs *before* reading delete bytes). **Equality deletes are explicitly out of scope for v1**: `scandal-iceberg` rejects equality-delete manifests with an error.
9. **Zero Disk Format Changes (v1)**: Read unmodified Vortex (`core2025.05+`), Parquet v1/v2, ORC, Apache Iceberg v2/v3, and DuckDB `.duckdb` files.
10. **Sans-IO Execution Core**: Async Rust `Future`s are used strictly as state-machine sugar inside workers; zero syscalls, blocking locks across waits, runtime spawns, or `Instant::now()` calls exist inside `scandal`'s core. The core never reads a clock: time enters only as explicit host-supplied nanosecond timestamps (`IoScheduler::observe_transfer_sample_ns`), and latency assumptions come from declarative `ObjectLatencyProfile`s (§4.2). Clocks live in host code (`host/shared_pump.rs`).

---

## 1. High-Level Architecture: Shared Core + 3 Finite Access Patterns

A common failure mode is bolting incompatible control loops onto one scan abstraction (`KeyStream` / `NeedInput` onto normal scans, then $K$-way merging for compaction). Equally bad is writing separate engines per file format.

Instead, ScanDAL separates **one shared columnar execution core** from a **finite set of 3 access patterns** (`Scan`, probes, `Merge`). Why is the set finite? Because a storage access engine executes only single-pass, bounded-memory access patterns governed by physical orderings already stored on disk (anything requiring arbitrary hash partitioning or spilling belongs in a host query engine):

| Driver | What Drives Control Flow | Input Constraint on `Plan` | Output Ordering | Progress Return Enum |
|---|---|---|---|---|
| **1. `Scan`** (`scan/`) | **Ordinal `0..N` `Frontier`**: `Cursor` Bisect-on-Steal + evidence (`falsify`/`satisfy`) + non-blocking `DynamicFilter` / `DynamicExpression` | Any `Plan` | `ScanOrder::{Unordered, WorkerOrdered, RowOrdered, Reverse}` | `ScanWorker::poll` → **`WorkerStep`**: `Batch \| Compute(IssuedCompute) \| Blocked(Waiter) \| Done`; `ScanWorker::step` → **4-arm `WorkerProgress`**: `Batch \| Yield \| Blocked(Waiter) \| Done` |
| **2a. `SortedProbe`** (`probe/sorted/`) | **External monotonic `KeyStream`**: `FileCursor` + `ZoneGallop` + `LeafNode::probe_sorted`; `MatchMode::{Include, Exclude}` (semi/anti-join) | Sorted `Plan` (or runs) + `SortOrder` | `SortedProbeOrderMode` | **5-arm `SortedProbeProgress`**: `Batch \| Yield \| NeedInput \| Blocked(Waiter) \| Done` |
| **2b. `RandomProbe`** (`probe/random/`) | **Caller-supplied point waves** (`RandomProbeWave`: row IDs or composite keys) over an `S3FifoCache` | Plans with exact file extents | Wave order | **5-arm `RandomProbeProgress`**: `Batch \| Yield \| NeedInput \| Blocked(Waiter) \| Done` |
| **3. `Merge`** (`merge/`, `Merge<K>`) | **$K$ sorted runs**: key-only `LoserTree` tournament resolving `DuplicateKeyPolicy` (`KeepAll`, `LastWriteWins`, `Combine`) before late-materializing payload | $K$ sorted `Plan`s; keys are primitives, strings, bytes, or composite `RowKey`s | Strictly key-ordered | **5-arm `MergeProgress`**: `PassthroughZone \| Batch \| Yield \| Blocked(Waiter) \| Done` |

*(The original design argued point lookups need no driver of their own — just a `Scan` over a caller-supplied `RowSet::Indices`. That still works, but cached, routed point waves for key-value and vector hydration grew into `RandomProbe`.)* `Merge` is implemented and benchmarked from Rust (`scandal-bench`), but no query-engine host calls it yet.

```text
┌─────────────────────────────────────────────────────────────────────────────┐
│                       SHARED CORE (crates/scandal)                          │
│                                                                             │
│  • Plan IR & 7 Traits: enum Plan + LeafNode / LazyNode / PartitionSource /  │
│                        EvidenceSource / FieldTable / NestedNode /           │
│                        DeleteSource                                         │
│  • Query Compiler:     ScanProgram (conjunct split falsify/satisfy/eval),     │
│                        ColMask, Dict pushdown, CanonicalSlots, Chunking     │
│  • Pure Kernels (kernel/): RowSet, ZoneGallop, CompressedProbe, KeyRuns,    │
│                        LoserTree, Evidence, Cursor, Coalescer, RowKey,      │
│                        LateMatCostGate                                      │
│  • MorselRunner:       summary pruning, adaptive residual filters,          │
│                        ColumnCache, Dict share, ListPack, Project / Agg     │
│  • I/O & Coordination: IoScheduler, IoSession, IoScope, SegmentBudget       │
│                        (Detach-on-Retain + Pioneer), FlightTable, Waiter,   │
│                        OrderBuffer + explicit spans, ScanRuntime            │
└──────────────────┬───────────────────────────┬──────────────────────────────┘
                   │                           │
     ┌─────────────▼─────────────┐ ┌───────────▼────────────┐ ┌───────────────┐
     │ 1. Scan (0..N Frontier)   │ │ 2. Probe               │ │ 3. Merge (LSM)│
     │ • Frontier + Cursor       │ │ • Sorted: KeyStream,   │ │ • K LoserTree │
     │ • DynamicFilter           │ │   FileCursor + Gallop  │ │ • 0-decode    │
     │ • OrderBuffer             │ │ • Random: point waves, │ │   passthrough │
     │ • WorkerStep / WorkerProgress         │ │   S3-FIFO, wave cache │ │ • Late fetch  │
     └───────────────────────────┘ └────────────────────────┘ └───────────────┘
```

### Why `DynamicFilter` Belongs in `Scan` While `KeyStream` Does Not
- **`DynamicFilter`** (`ArcSwap<FilterSnapshot>` stamped with a monotonic `generation`) is **advisory and non-blocking**: `Scan` never stalls waiting for it, keeps `WorkerProgress` to 4 clean variants, never invalidates already-emitted rows, and re-checks zone evidence (`EvidenceSource`) only before expensive steps when the snapshot `generation` advances.
- **`KeyStream`** is **control-flow-defining**: the driver must emit `NeedInput` when probe keys drain, hold back trailing duplicate key runs across batch boundaries, and advance persistent `FileCursor`s in key space. Separating `SortedProbe` keeps `Scan` dead simple while sharing almost every line of execution, caching, and I/O code through `MorselRunner`.

### `open()` Work-Stealing vs. `Scan::splitter(n)` Distributed Partitions
- **`Scan::open(plan, request, order_mode)`**: Returns a `Scan` of `plan` for a `ScanRequest` (a shared program, schema, requirements, hints and deletes) whose `Scan::worker()` hands out $W$ `Send` `ScanWorker`s stealing from one `Frontier` (ideal for standalone multi-core scans, DuckDB, DataFusion $N$-worker streams, ClickHouse).
- **`Scan::splitter(plan, n)`** (`split/`): Returns an explicit `Splitter` state machine (`SplitterProgress::{Blocked(Waiter), Done(Vec<Split>)}`) that expands only the minimal metadata hierarchy (manifests → files → row-group boundaries) required to balance $n$ serializable `Split`s for distributed executors (Spark / Trino / Ray), embedding pre-fetched metadata slices inside each `Split`.

---

## 2. Core Plan IR, Hybrid `RowSet`, & Complete Idiomatic Rust API Sketch

### 2.1 Writing a format

The [format module](../crates/scandal/src/format/mod.rs) defines how files open.
The [physical nodes](../crates/scandal/src/plan/mod.rs) and
[extension traits](../crates/scandal/src/plan/traits.rs) define what a format can return.
See the [ORC adapter](../crates/scandal-orc/src/format/mod.rs) for a small implementation.

**Opening and binding.** Keep the object description and immutable metadata in the
opened file. Register the object with the current scheduler when expanding it.
A directory can freeze reusable metadata into a `Layout`. Bind the compiled
query with `Layout::prepare`. Use `plan.start(scheduler)` for default settings or
`plan.builder(scheduler).with_file_metadata_sink(cache).start()` to retain opened files.
The builder configures workers, limits and host resources before the scan creates
its frontier. Use `map_options` to change one setting while retaining inherited
options. A running scan can accept dynamic filter updates and cancellation.
Configure shared metadata caches when constructing the scheduler. Use
`Directory::resolving(table_dtype)` to bind files by name against one declared
schema. Both `into_plan` and `into_layout` check opened files immediately.
Deferred files undergo the same check when their metadata arrives.

**Run membership.** A host that will start workers lazily reserves a
`ScanLease` with `scan.acquire_lease()` before publishing a partition.
The lease can span a gap with no workers. A worker registers its deque
on entry and returns capacity only after handing off unfinished work. Use
`scan.try_worker(cap)` for bounded admission. When the final worker and
lease leave, core cancels any backlog. A bare scan supports manual
replacement workers until the caller cancels or drops it. An empty frontier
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

Use `ScandalObjectEntry::from_object_meta` for a listed revision. Each GET
uses the supplied version or ETag and checks the returned metadata. A custom
`with_version` token is a caller guarantee of immutable contents. Unversioned
entries must stay stable during use. Their registrations belong to one table
snapshot and their blocks cannot enter the persistent cache. By default,
versioned entries can share cache keys across clones of one store. To reuse
them across processes, supply a stable `StoreNamespace::named` that uniquely
identifies the store, including the bucket and any path prefix. The v2
fingerprint deliberately misses entries written with the previous scope rules.

**I/O scopes.** Create a scope with `scheduler.scope()`, a session with
`scope.session()` and a format context with `NodeIo::new(&scope, &mut session)`.
`io.submit_fetch(targets, priority)` publishes immediately. Await `batch.wait()`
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

**Query views.** The compiled program assigns a slot to each predicate.
For an expansion, the planner captures the current dynamic inputs and selects
the remaining slots after applying ancestor proofs. The view offered to
`LazyNode::prune` and the open proofs used by `LazyNode::expand` share that
snapshot, even across a cache wait. A format can narrow a view through a field
or list boundary. Such a projection changes coordinates and cannot supply
proofs back to the parent by matching expressions or positions.

**Partitions.** Build horizontal partitions with `Plan::try_from_partitions(dtype, children)?`.
The constructor checks physical types and overflow. It computes boundaries once
when all child extents are known. Use `Plan::Empty` for a known empty result.
An unopened file with an estimate of zero still requires discovery. Both stored and
on-demand children use `Plan::RowSequence`. Use `Plan::from_partition_source`
with a `PartitionSource` for a virtual layout with known partition boundaries.
Use `RowSequence::selected` to seek to the partitions touched by a row mask.
The returned rows are child-local. Each span stays in parent coordinates even
when a child is pruned.

**Addresses.** Keep original physical positions across pruning and deletes.
Queries that require row addresses must preserve positions. The core validates
the extent of each part and checks that sparse locators cover all requested
ordinals. A format that cannot map file-relative deletes must return an error.
See the [mapping tests](../crates/scandal/src/format/parts/tests.rs).

**Columns.** Use `FieldTable::fields` for independent columns. Use a
`FieldGroup` for a packed leaf that returns one non-nullable struct. Its names,
order, types and row count must match the parent mapping. The parent supplies
validity. The core checks both the declaration and the decoded array.

**Optional evidence.** Describe zones in the same physical coordinates as the
data they cover. Incomplete coverage must leave the ordinary scan available.
Only attach whole-file answers when lowering retained every row in file order.
After pruning, derive answers from surviving partitions or decline the request.
A source with only statistics needs no secondary-index implementation.

**Testing.** Compare projected values and physical positions with a full decode.
Include leading and interior empty groups, a pruned prefix, sparse duplicate
addresses, nullable parents, a delete at a group boundary and a restart with a
different scheduler. [ORC](../crates/scandal-orc/src/format/tests/scan.rs)
exercises both direct and deferred opens. The [host matrix](../crates/scandal/tests/worker_matrix.rs)
exercises two scheduling models without embedding a query engine.

### 2.2 Hybrid `RowSet` Representation (Replacing Pointer-Chasing Interval Trees)

Evidence and selection masks represent **subsets of `0..N`**, not overlapping intervals. A single dense bitmap allocates **527 KiB of zeros** for 2 lists across 4.2M elements in StatPopGen, whereas runs alone allocate **512 KiB** on a 50% random filter over 64K 2-element lists. Hybrid adaptive representation solves every regime cleanly:

```rust
pub enum RowSet {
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

At every `LeafNode`, `rows.slice_to_mask(chunk_lo..chunk_hi)` skips disjoint chunks in $O(\log R)$ with zero allocation and materializes chunk-local `vortex_mask::Mask`s only for live chunks.

### 2.3 Public Driver APIs & Explicit `enum` State Machines

Abridged from `scan/driver.rs`, `scan/worker/mod.rs`, `scan/compute/mod.rs`, `probe/` and `merge/`:

```rust
pub struct Waiter { /* epoch-checked */ }
impl Waiter {
    /// Hold the registration while suspended. None means the epoch advanced.
    pub fn register_scoped(&self, waker: Waker) -> Option<WaitRegistration>;
}

// --- Driver 1: Scan (ordinal 0..N frontier, DynamicFilter) ---
pub enum ScanOrder { Unordered, WorkerOrdered, RowOrdered, Reverse }

impl ScanBuilder {
    pub fn with_options(self, options: ScanOptions) -> Self;
    pub fn map_options(self, update: impl FnOnce(ScanOptions) -> ScanOptions) -> Self;
    pub fn with_row_limit(self, limit: u64) -> Self;
    pub fn start(self) -> Scan;
}

impl Scan {
    pub fn open(plan: Arc<Plan>, request: ScanRequest, order_mode: ScanOrder) -> VortexResult<Self>;
    pub fn builder(plan: Arc<Plan>, request: ScanRequest, order_mode: ScanOrder) -> VortexResult<ScanBuilder>;
    pub fn splitter(plan: Arc<Plan>, n: usize) -> Splitter;
    pub fn worker(&self) -> ScanWorker;
    pub fn scheduler(&self) -> &Arc<IoScheduler>;
    pub fn has_dynamic_filters(&self) -> bool;
}

/// Host-facing step: CPU work is handed back to the host instead of run inline.
pub enum WorkerStep { Batch(ArrayRef), Compute(IssuedCompute), Blocked(Waiter), Done }
/// Convenience step for simple synchronous callers.
pub enum WorkerProgress { Batch(ArrayRef), Yield, Blocked(Waiter), Done }

impl ScanWorker {
    pub fn poll(&mut self) -> VortexResult<WorkerStep>;
    pub fn complete(&mut self, result: ComputeResult) -> VortexResult<Option<ArrayRef>>;
    pub fn drive(&mut self, exec_ctx: &mut ExecutionCtx, exec: &mut impl WorkerExecutor) -> VortexResult<WorkerProgress>;
    pub fn step(&mut self) -> VortexResult<WorkerProgress>;          // poll + inline execute + complete
}

// --- Driver 2a: SortedProbe (sorted key stream -> FileCursor -> ZoneGallop -> MorselRunner) ---
pub enum SortedProbeProgress { Batch(ArrayRef), Yield, NeedInput, Blocked(Waiter), Done }

impl<K: ProbeKey> SortedProbe<K> {
    pub fn open(plan: Arc<Plan>, key_col: FieldId, proj_cols: ColMask, order: SortOrder,
                order_mode: SortedProbeOrderMode, scheduler: Arc<IoScheduler>) -> Self;
    pub fn push_input(&mut self, keys: &[K]) -> VortexResult<()>; // RLE-collapses runs; holds trailing run
    pub fn finish_input(&mut self);                               // flushes final held run
    pub fn step(&mut self) -> VortexResult<SortedProbeProgress>;
}

// --- Driver 2b: RandomProbe (point waves over S3-FIFO) ---
pub enum RandomProbeProgress { Batch(RandomProbeBatch), Yield, NeedInput, Blocked(Waiter), Done }

impl RandomProbe {
    pub fn open(plan: Arc<Plan>, proj_cols: ColMask, scheduler: Arc<IoScheduler>) -> Self;
    pub fn push_input(&mut self, wave: RandomProbeWave) -> VortexResult<()>;
    pub fn finish_input(&mut self);
    pub fn step(&mut self) -> VortexResult<RandomProbeProgress>;
}

// --- Driver 3: Merge (K-way key-only LoserTree for LSM compaction / MoR) ---
pub enum MergeProgress {
    PassthroughZone { source_idx: usize, plan: Arc<Plan>, source_row_range: Range<u64> }, // zero-decode segment copy
    Batch(ArrayRef),
    Yield,
    Blocked(Waiter),
    Done,
}

impl<K: MergeKey> Merge<K> {
    pub fn open_runs(runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>)>, key_col: FieldId,
                     proj_cols: ColMask, order: SortOrder, duplicate_key_policy: DuplicateKeyPolicy, scheduler: Arc<IoScheduler>) -> Self;
    // Merge<RowKey>::open_composite_runs(runs, key_spec: CompositeKeySpec, proj_cols, duplicate_key_policy, scheduler) for composite keys
    pub fn step(&mut self) -> VortexResult<MergeProgress>;
}

// List read progression (schematic)
pub enum ListReadState {
    NeedOffsets { parent_rows: RowSet, offsets_permit: Option<ActiveBytesPermit> },
    NeedElements { parent_rows: RowSet, elem_rows: RowSet },
    Done,
}
```

---

## 3. End-to-End 5-Stage Compilation & Execution Pipeline

### Stage 1: Query Normalization (`ScanRequest::new`, Pure AST, Zero I/O)
1. Split filter predicates into conjuncts `[C_0 .. C_{m-1}]`.
2. Compile **three symbolic forms** per conjunct `C_i`:
   - **`falsify(C_i)`**: Expression over `EvidenceSource` zone statistics proving **`DefinitelyFalse`** (prunes zones/files in 0 data I/O!). Under IEEE-754 `CompareMode::Float`, `==, <, <=, >, >=` against a non-NaN literal are **100% sound WITHOUT `NanCount`** (unlocking Parquet/ORC float pruning currently blocked by `with_non_nan_guards` in `vortex-expr/src/stats/rewrite/builtins.rs:281-352`, after widening signed zeros: `min == +0.0 → -0.0`, `max == -0.0 → +0.0`). `NanCount == Some(0)` remains mandatory for `!=`, `TotalOrder`, and all `satisfy` proofs. Also note: `falsify(A OR B) = falsify(A) AND falsify(B)`.
   - **`satisfy(C_i)`**: Proves **`DefinitelyTrue`** across every row in a zone — requires strict **`ExactConstant`** (**all four**: `Exact` non-truncated bounds & non-deprecated v1 stats, `min == max`, `null_count == Some(0)`, `nan_count == Some(0)`). Unlocks: (a) skipping `C_i`'s data columns in that zone, (b) skipping sibling `B` inside `A OR B` when `A` is satisfied, and (c) zero-I/O aggregate partials!
   - **`eval(C_i)`**: Exact residual expression over leaf arrays.
3. Extract minimal field masks: `filter_cols[i]`, `project_cols`, and `total_cols`.

### Stage 2: Top-Down Subtree Pruning & Special Layouts ($O(K)$ on 10K-Col Tables)
- **`Plan::Struct`**: Calls `FieldTable::fields(&masks)` so unprojected columns are never constructed or deserialized.
- **`Plan::Selected { data, restriction }`** intersects physical candidates with the live rows. Both `RowRestriction::Include` and `Exclude` use the exact local coordinates of `data`. Neither discharges residual predicates. Vortex window selections and Parquet page candidates use this wrapper. Stored visibility uses `Plan::Deleted`, even when the source lists live positions. Windows and splits rebase each mask separately. Both preserve safe bounds and invalidate whole-input exact aggregates. Restricted query results bypass the persisted result cache.
- **`Plan::Indexed { data, evidence }`**: Splits cleanly per usage — pruning sub-plan keeps **only `evidence`**, projection sub-plan keeps **only `data`**, and aggregate sub-plan keeps **both** (`evidence` zero-I/O fast path → `data` fallback).
- **Full `Plan::Dict` Handling (`codes: 0..N` vs `values: 0..D`)**:
  1. **Dual domains & caching**: `values` is fetched/cached once per `share_id` via `FlightTable` + `SegmentCache` (Detach-on-Retain!) and registered in **`CanonicalSlots`** (PR `#12625`) on `LeafDecodeContext` rather than wrapped in a `Shared` encoding — keeping compressed execute-parent kernels (`LIKE` over FSST/OnPair) vectorized while `DuckDB ReusableDict` still hits across batches.
  2. **Pushing expressions onto `values` (matching `vortex-scan/src/plan/builtins/take/mod.rs:182-265`)**: Push single-column sub-expressions `f(x)` onto `values (0..D)` **only when `f` is null-strict and infallible** (because nullable `codes` bypass `values`, and unreferenced garbage in `values` when `all_values_referenced == false` would crash fallible checked division/`CAST`!).
  3. **Runtime sparse-take escape hatch**: When prior conjuncts narrow `live_rows` so `live_rows.len() * 16 < D`, skip decoding all `D` values — gather `values.take(codes[live_rows])` first and evaluate `f` on the tiny slice.
  4. **Zero-`codes`-I/O short-circuits**: Evaluate pushed `C_i` on `values (0..D)` → `D`-bit mask. If `all_false()`, mark the whole range **`DefinitelyFalse`** (0 `codes` I/O!); if `all_true()` and `codes` are non-null, mark **`DefinitelyTrue`** (0 `codes` I/O!).
  5. **Struct-valued dicts (`Dict<Struct<a, b, c>>`)**: Project `total_cols` *through `Dict` into `values`* before caching (`vortex-layout/src/layouts/dict/mod.rs:123-128`).
  6. **`Dict` Aggregates & Parquet Lowering**: Answer `MIN`/`MAX`/`COUNT(DISTINCT)` directly from `values` in 0 `codes` I/O iff `all_values_referenced && unfiltered`; fold `SUM`/`GROUP BY` via a `D`-sized code histogram (with an explicit `null_code` slot). Parquet chunks lower to `Plan::Dict` *only* when `encoding_stats` proves 100% dictionary pages.
- **Nested Domains (`Plan::List` / `ListPack` vs `Plan::Nested`: `ShreddedPack`, `OrcGroup`)**:
  - Do not force Dremel or ORC through Vortex's `ListPack`. `ListPack` handles Vortex (`0..N_parent → 0..N_elem`), stepping `ListReadState` (`NeedOffsets` → translate parent `RowSet` to element `RowSet` → **drop offsets permit** → `NeedElements`), plus **Unnest-and-Broadcast (`#9062`)** pushing element filters/aggs down into `0..N_elem` and repeating parent scalars via `RunEnd`.
  - **List regimes** (zero-I/O fanout $f = N_{\text{elem}} / N_{\text{parent}}$): Small ($f \le 8$: 1-RTT prefetch + `Bitmap`), Large ($10 < f \le 10{,}000$ like StatPopGen $f=4{,}151$: element-budgeted ~512K-elem parent morsels + strict 2-RTT + `Runs`), Giant ($f \gg 10{,}000$: 1 parent row + sub-chunk stream).
  - **Cross-domain list pruning**: Existential (`list_contains`/`list_any`) short-circuits `True` on first matching zone or `False` if all zones `False`; Universal (`list_all`) is the exact dual; global `SUM(LIST_SUM(L))` over non-null intervals reduces to 0-data `SUM(elements)` over `[off[r0]..off[r1])` (and excludes null/dead parent rows *before* mapping elements!).
  - **`ShreddedPack`** (Parquet) and **`OrcGroup`** (ORC) stay strictly in `0..N_parent` (sharing decoded Dremel `offsets`/`validity` in `ColumnCache`).

### Stage 3. Physical visits and ordered delivery

A proven-empty root needs no work. A nonempty `RowSequence` starts as a `PartitionRun`. For other roots the frontier queues a `PendingSubtree` containing its plan, subtree context, predicate proofs and optional selection. A selection can cover every row and still carry earlier folds or opaque deletes. The worker follows one path through directories, indexes, masks and lazy expansion. A `Morsel` pairs the terminal plan with its live physical rows. The worker creates `MorselExecution` only for payload execution. A `PendingMorselReads` holds the execution and a `MorselResumePoint` while a read batch is outstanding. Scan and probe both use `DecodeCache` for columns, nested arrays and resolved lists.

A `ReadyCompute` carries a `MorselTask` or an `AggregatePartialTask`. The former owns a per-dispatch `ComputeSnapshot`, the execution, read buffers and a `MorselOperation`. Workers can transfer ready tasks. Only handing an `IssuedCompute` to the host creates a completion obligation. Its ticket travels with the local `ComputeOutput` in the `ComputeResult` returned to the issuing worker.

Each claimed visit holds the right to publish descendants until it retires, publishes new work or transfers to payload execution. This hold moves with pending work when a worker leaves. A separate file permit can be shared by many descendants and remains charged through the last one. Metadata completions rejoin admission so the scheduler can rank them. A failed speculative open releases its permit and leaves a demand retry.

`PartitionRun` maps a claim to a physical child. The child validates the layout boundaries before a proof can skip materialization. `Placement` distinguishes an unresolved extent, positions local to a subtree, and positions traceable to the root. Only the last can bind a root sidecar. Retained evidence and row IDs use forward coordinates. A ranked window keeps its owner's origin. Ordered admission, sparse gaps and retirement use delivery ranges derived from placement. Reverse order reflects those ranges and reverses each delivered batch. A pruned child retires its original span, even if expansion returns zero rows.

For ordered delivery the frontier holds one next ordinal per open run alongside ready visits, keyed by delivery start. A claim publishes its successor from the current validated end and any proven gap before materialization. Workers can overlap reads while the earliest outstanding row stays reachable under backpressure. This rule applies with and without a limit. Independent runs can instead split on steal. A lazy node declares its physical boundary through `LazyLayout`. A directory holds temporary capacity until it publishes independently admitted children. An opaque operation retains its file permit through payload execution. A file descriptor and the file it opens share one permit with all in-file work. A directory's conservative `may_open_files` hint can reserve a slot before materialization. It cannot revoke the parent file's permit or start a new lifetime at an arbitrary split.

A split run holds its file permit and speculative scope only while it has outstanding claims. The last claim takes both. A retired cursor cannot keep either alive. Exact empty children retire before materialization, and adjacent empty intervals in the reorder buffer coalesce.

### Compute ownership and delivery

Internal work can move between workers until dispatch. At handoff to the host a worker issues a unique ticket. Executing the work moves its ticket into the result. Only the issuing worker can accept it. A worker cannot finish while required tickets are outstanding. An independent reduction can pipeline several computations. A sequential fold must wait for its prefix. A host can use `ScanWorker::poll` and `complete` for offload or `drive` and the `before_compute` hook for inline execution. Losing a required ticket or retiring its issuer fails the execution and wakes peers. Explicit cancellation and a satisfied LIMIT permit discarding unnecessary work. The host bounds the number and working set of computations it takes. A worker owns its queue registrations for one park, including waits for a sequential fold. Claims and retries consume a bounded turn so that even a self-waking format returns control to the I/O driver. A retiring worker holds the frontier open across transfer, including synchronous wakeups during deque removal.

Every worker and computation uses the same execution bindings. The execution owns dictionary values, evaluations and masks. Cancellation, failure or input closure seals cache publication before removing entries. A late decode can finish with private values. An input error cannot discard an ordered prefix that already covers LIMIT. Coverage stops at a gap or an unfinished page unless its available rows suffice.

An ordered region retires when the worker commits its batch or explicitly proves the interval empty. Dropping a suspended operation publishes nothing. For ordered UNNEST, a morsel that spans multiple pages waits for its delivery position before reading elements. It streams intermediate pages against the shared LIMIT while retaining the original interval. Only its last page retires the interval. This bounds decoded output behind an earlier sibling. A resolvable physical list keeps its cursor across predicate changes. If a residual needs the parent, projection carries that purpose through reads and list resolution. The worker checks the resulting proofs against the current generation before resuming offsets at the last completed page. Page retirement or replay discards the entire decode cache, including format-owned entries. A field-free residual can use the row count alone on a non-struct root. The order buffer retains each page, its byte charge and its slice cursor until the last slice leaves. Workers claim slices and debit LIMIT together. A head page covering the remaining LIMIT closes input while its committed slices remain available to any worker. Retiring workers return undispatched work, uncollected aggregate contributions and pending unordered batches to the frontier.

### Stage 4. Incremental evidence and execution

A format can supply three different guarantees from resident metadata.

- `exact_summary(&AggRequest)` returns a partial for the live rows. The execution still checks its merge law. A zone table instead stores nullable results, where null means the result is unavailable.
- `value_bound(&ValueBound)` encloses the non-null, non-NaN values on one side. A truncated prefix can survive deletes as a lower bound. It cannot answer an exact minimum. A sorted probe asks for both directions and exact counts together using `MetadataRequest`. DataFusion's ordering proof asks for exact extrema.
- `ranking_hint`, `zone_ranking_hints` and `partition_ranking_hints` influence scheduling only. A hint may describe a superset or a leading zone. The default file hint asks the corresponding budgeted method, which declines unless the format implements it. Neither budgeted method opens children.

`PruningEvidence` tracks regional proofs. Its `PruningResult` distinguishes candidate rows from live zones and attributes each rejected zone once. Only `PruneDecision::CannotMatch` authorizes skipping a lazy fragment before expansion.

1. **Bind proofs to a region.** The planner binds each residual predicate to the root or a field in its current dynamic snapshot. A nullable ancestor or dynamic generation can weaken an exact index to candidates. Only a static proof can remove the residual permanently. A `ProofBatch` binds static Vortex statistics once per batch of proofs and checks the zone count on both synchronous and asynchronous cache hits.
2. **Choose and resume work.** Scheduling prices optional probes against outstanding work and the cost of reading the filter column. A whole or selected visit can race a bounded filter read with an outstanding probe. The worker owns the suspended `NodeTask` and its I/O session. Completed probes survive a wait. `PruningEvidence` intersects their answers with the current selection, including restrictions from deletes and sibling predicates. A speculative read can supply bytes but cannot establish a proof.
3. **Reduce whole zones.** `ZoneAggregateCoverage` checks that a format's zones partition the physical domain and selects whole zones covered by surviving rows and predicate proofs. An evidence source returns one state or a missing value per requested ordinal in `ZoneSelection` order. A sparse request therefore requires no placeholders for unrelated zones. The worker batches Vortex aggregate requests by field, retaining query slot order. Independent aggregates may use different partitions. Group keys and measures must agree on their boundaries. Each scalar measure owes one contribution per surviving row. A lazy summary can retire an entire measure. Region and field evidence can retire individual zones. Children inherit only the residual selections, rebased to their coordinates. A zone crossing an already consumed row cannot contribute a second time. Expressions sharing physical inputs decode their union once and evaluate on their own remaining rows. A cache entry must cover the complete requested tuple. Functions such as `First` require complete coverage before metadata can replace a region, because an earlier decode must precede a later partial. Scandal can mix an i64 sum with decoded rows if the minimum and maximum of every surviving zone establish nonnegative inputs and a total upper bound that fits. Unknown functions default to complete coverage. Hosts can declare commutative merges with `ScanRequest::with_reorderable_aggregates` when the bound function preserves results and overflow semantics under arbitrary merge order. When scalar measures require merge order, a worker retires its current contribution before it claims another visit. Even a metadata claim can change the order in which opened children reach execution. This limits overlap until visits can retire independently of completion. Parallel reductions still combine worker states in host-defined order.
4. **Dynamic Conjunct Ordering (Never Baked Into Plan Tree!)**: At each step, pick the cheapest `Unknown` conjunct by lock-free EWMA `cost / selectivity` (keyed by `(conjunct_id, plan_shape_hash)` so shredded vs unshredded `Variant` chunks track accurately), stage `IoIntent::Fetch` (+ `IoIntent::Hint(ReadHint::Announce)` for sibling projected columns) in a single-alloc `ReadBatch`; on high-latency objects `LateMatCostGate` (`kernel/late_mat.rs`) may fuse the payload columns into the same wave when a second round trip would cost more than the bytes the filter saves ($O(1)$ completion wake on 5,000-column tables!), evaluate via `CanonicalSlots`, intersect `active`, and cache in `ColumnCache` keyed by `(SlotId, RowSet)`.
5. **Terminal Sink**: Materialize remaining `project_cols` (or compute aggregate partials) over final `active`, slice to `Chunking::{Aligned, Unaligned}`, emit.

### Stage 5: Parameterized Aggregates & `SortedProbe`
- **Cross-Engine Pushdown Aggregates**:
  - `SUM`: parameterized by `(accum_type, overflow, empty, nan_policy)`. Non-overflowing `vortex.sum` stats answer DuckDB (`i128`), Spark ANSI (`i64` error), and ClickHouse (`wrap + 0 empty`) in 0 I/O; overflowed zones fall back to data (`None`).
  - `MIN`/`MAX`: parameterized by `FloatOrder` (`SkipNaN` vs DuckDB/Postgres `TotalOrderNaNHigh` requiring `nan_count == 0`). Self-pruning activates only if *all* aggregates are extremal on the *same* column.
  - `FIRST`/`LAST`: wrapped with `(row_ordinal, val)` for commutative merge across out-of-order workers.
  - `GROUP BY`: `DictArray` reserves an explicit `null_code` slot and normalizes `-0.0 → +0.0`; `ExactConstant` key zones answer whole groups in 0 I/O.
- **Driver 2a (`SortedProbe`) Protocol & Compressed Probing**:
  - `KeyStream::push_keys()` RLE-collapses duplicate probe keys `(unique_key, probe_start, probe_count)` and holds back the trailing run across batch boundaries; the probe exposes the minimum physical row hint across files through `cursor().seek_row_hint` and the borrowed key bound through `seek_key_hint()`; persistent `FileCursor`s survive key epochs; `SortedProbeOrderMode` bounds overlap waves ($K_{\max}$).
  - Explicit `SortOrder { direction, nulls, collation, null_eq, nan_eq }` + null-only zone handling; **`ALP`** excludes patch indices + probes patches on `±0.0` (`ALP` stores `-0.0` in patches!); **`FoR`** clamps keys before subtraction to prevent underflow; **`FSST`** is *not* order-preserving (sparse scalar decode or dense L1 decode to `VarBinView`); **`Dict`/`RunEnd`/`BitPacked`** probe encoded representations directly.

---

## 4. I/O Scheduling, Relaxed `SegmentBudget`, & V2 I/O Branch Review

### 4.1 Evaluation of `vortex-data/vortex` Experimental I/O Branches
From inspecting PR [`#12594` (`ngates/io-scheduler`)](https://github.com/vortex-data/vortex/pull/12594), `ngates/scan-worker-prototype` (`vortex-duckdb/src/native_io.rs`), and PR [`#12625` (`ngates/scan-canonical-slots`)](https://github.com/vortex-data/vortex/pull/12625):

- **Borrow Directly**:
  1. `vortex-io`'s declarative demand separation (`IoScheduler::take_reads` + `complete`), `ObjectSpec { identity, open, concurrency, coalesce, len }`, per-object `ObjectShard` locking, packed `PhysicalReadId`, and `IoScope` RAII interest cleanup.
  2. `IoIntent::Hint(ReadHint::Announce)` (coalescing interest that never initiates its own read) + `IoSession` swap-buffer staging (cut V1 allocations from 9 to 2.9/req) + batched `deliver()` wakes.
  3. Query-scoped `IoScheduler` with `open: None` for host-owned file handles & clean query cancellation.
  4. `CanonicalSlots` (`#12625`) on `LeafDecodeContext` keeping compressed `LIKE` kernels fast without `Shared` wrapper indirection (2× speedup & 2× lower peak memory on ClickBench q20–q22).
- **Adopt & Harden (3 Gaps Closed)**:
  1. **Detach-on-Retain on `DemandEntryState::Held`**: In `vortex-io/src/request/scheduler.rs`, `EntryState::Held` retains slices cut from coalesced 8–16 MiB `ByteBuffer`s (`member_bytes`), letting a 4 KiB held/announced slice pin an entire 16 MiB buffer! We detach whenever `slice.len() * 4 < backing.capacity()`.
  2. **Pioneer priority in `StripeDemand::seeds`**: Key seeds by `(DispatchPriority, seq)` in the order `Pioneer`, `Demand`, `Speculative`, and pair with `IoLimits { in_flight_bytes, concurrency }`.
  3. **Epoch-Checked `Waiter` Instead of `10ms` `Latch`**: Replaces `native_io.rs`'s `LATCH_WAIT = 10ms` polling fallback on blocked flights with zero-latency `Waiter::register_scoped(waker)`.
- **Leave Behind**: V2 `ScanDriver` (`vortex-scan/src/execution/driver.rs`, spawning Tokio per-chunk tasks + `mpsc` + `ordered` full-scan buffering) and `VTable`/`PlanSlots`.

### Consumer and transfer lifetimes

A fetch subscribes to a response. The scope's `FetchPolicy` determines whether the fetch can seed a read and at which `DispatchPriority`. A speculative scope lowers its priority while preserving the response. A join-only miss fails locally. To migrate a legacy fetch with prefetch priority, use `IoIntent::Fetch(FetchPriority::Normal)` to preserve ordinary demand. Neither hint receives a response. Of the two, only `ReadHint::Prefetch` can seed a read.

The scheduler prices the offered range under `TransferPolicy`. An enlargement that includes a speculative neighbor must fit the speculative ceiling. If funding fails, the scheduler retries the original seed under its own policy and rechecks live subscribers before dispatch. A refusal can affect one subscriber while others continue. A transport failure on the exact read reaches every live subscriber.

A format describes a read with `IoRequest::new(target, intent)`. Placement and retention are explicit. A direct inbox assigns a correlation ID at submission. The host returns one `PhysicalReadResult` or an error. Each subscribed inbox receives its own `IoResponse`. A batch delivers its original placed keys in slot order, so the worker, probe drivers and Merge need no parallel vector of request IDs or keys.

A format stages a wave with `NodeIo::submit_batch`. The context publishes the dependencies before returning a `FormatBatch`. Its borrowed scope authorizes replacements only in the generation that staged the wave. Clearing a scope rotates the generation before withdrawing the old interests. One `ReadBatch` owns the unfilled slots and the wave's hints. Failure closes producer access before withdrawing dependencies. A poller sees the error only after the batch has withdrawn its remaining interests. Passing it to a different worker moves the claim. A producer has a weak sink, so holding the `ReadFanout` cannot extend demand. A `PendingNotifications` value collects the affected consumers, closes failed batches and withdraws their siblings and hints. It drains any newly unfunded subscribers before releasing buffers and notifying waiters. Canceling an execution uses one such value across the root and its children. A parked host or steal queue owns a `WaitRegistration` only until resumption, cancellation or handoff. Async hosts can use `waiter.wait().await`. An already advanced waiter lets the host retry after driving I/O, including a self-waking Split operation. Direct fetches belong to the session inbox, while explicit host announcements belong to the scope. The host publishes batches with `IoScope::submit_batch` and obtains raw inbox wakeups through `IoScope::inbox_waiter`, which flushes before checking readiness. Each stripe indexes dispatchable requests by priority and insertion order. An offer temporarily owns a seed key during admission. It can restore the seed key only while the corresponding request still names it. Withdrawal, priority changes and coalescing remove old seed keys immediately, so every position in the lookahead window represents live demand. The scheduler reconciles a stripe's readiness and priority while holding its demand lock. Global and session drains share a bounded round-robin traversal. Selecting a stripe leaves every other session’s work visible. Releasing an object slot triggers a recheck of current demand. Each cache grant identifies its scope and normalized target. A shared host slab carries one charge until its final alias leaves. An object registration fixes the first known length, keeping suffix resolution stable.

A fetch carries one live-consumer charge through retries. Existing-only subscribers cannot initiate a queued transfer, change its alignment or fund dispatch for their session. They can still consume an issued transfer if the original sponsor leaves. The range index stores membership. Transfer alignment comes from the current sponsors and is checked again after funding. The physical reservation stays with the scheduler through acknowledgment, even when the final consumer leaves. Retirement never implies that hardware has stopped.

Host drivers use `issue_reads` for scoped work and `issue_owned_reads` when moving an operation to an independent task. Each issued batch owns its unstarted tail. Each started operation carries a single `ReadCompletion` bound to the issuing scheduler. Dropping either cancels the corresponding reads. A transport must stop accessing the resource before it releases the acknowledgement, including during unwinding. A detached transport must carry the acknowledgement through termination. Dropping its join handle alone cannot provide that guarantee. Raw `take_reads` callers must uphold the same protocol manually.

The Tokio object-store adapter reads an already-open local file synchronously in the receiving poll, sharing the positional reader with the local driver. This can block its polling thread during the syscall. It avoids a detached file read surviving cancellation of the task holding the grant. A backend owns its private work before returning the file or stream, including open and metadata calls.

Each poll of a format operation must complete, signal a retry, or register a wakeup. A child session or a flight leader can provide the wakeup. Historical fetch counts and unrelated scheduler activity cannot. Scandal checks this contract at the node boundary. A retained waker alone cannot guarantee a well-behaved plug-in will eventually wake it.

#### Reusable probe reads and catalog ownership

Random and sorted probes share `ProbeCache`. Its scheduler defines the namespace of every `ReadTarget`. Rebinding that cache to another scheduler is an error even if the two schedulers share a budget. A metered index registers for reclamation and holds aliases of the physical transfer. Cache weight controls replacement. It creates no second charge. Structural reads validate hits as well as fresh results before exposing them to a parser.

DuckDB scans, probes and resident images follow the same catalog cursor. The cursor requests missing physical blocks. Only `open_cached` publishes structural reads into the probe cache. An execution-funded open releases the header before submitting the next batch, skips whole-file and speculative tail reads, and owns the verified payloads until its last alias drops. A file with such payloads cannot enter `FileMetadataSink`. Deferred row groups and evidence share parsed column descriptors. A metered continuation owns its own missing raw inputs and can drop them on cancellation without modifying a reusable root. Parsed Rust descriptors and allocator overhead remain outside the host payload budget.

### 4.2 Relaxed Segment-Only `SegmentBudget` & `IoLimits`
A file permit limits discovery and descendant work. A physical reservation limits outstanding host operations through acknowledgement. When host I/O is metered, its segment permit passes into the returned allocation. The allocation stays active through fan-out and then becomes resident. Its final byte alias returns the grant, even after cache eviction, execution teardown or a zero-copy export. A short suffix conservatively holds the admitted length. Metered reads are planned for in-place delivery. A stronger requirement arriving during a transfer can use an already aligned pointer. If a new alignment cannot be satisfied, all required members of that slab return to admission before any alias escapes. A compatible sibling could otherwise pin the entire slab while awaiting its replacement. This can cost another read. A malformed exact response cannot authorize another attempt.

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

The table records the design targets. The shipped presets are `CoalesceConfig::{in_memory, point_probe, nvme, object_store}` (`kernel/coalesce.rs`: `0`/`64 KiB`, `32 KiB`/`2 MiB`, `16 KiB`/`2 MiB` with a `4 KiB` unconditional gap, `1 MiB`/`16 MiB` with a `128 KiB` unconditional gap) and `IoLimits::{nvme, object_storage}` (unlimited on NVMe, `64 MiB` in flight and `128` concurrent reads on object storage). Hosts may override them; `scandal-datafusion` uses a `256 KiB` gap on object storage. Each registered object also carries an `ObjectLatencyProfile` (round trip, bandwidth), inferred from its coalesce gap unless set explicitly, which feeds the late-materialization gate (Stage 4).

### 4.3 Interpreting live diagnostics

A scan samples its own `active_file_permits`, `peak_file_permits` and `buffered_output_bytes`. Permit counts stay zero when the limit is disabled. Buffered output includes pending segments and reordered batches. The shared host budget reports `active_segment_bytes` and `resident_segment_bytes` independently. Another worker may publish or release backing between those samples.

A scheduler counts logical seeds in `queued_logical_reads` and `queued_logical_bytes`. Physical reads and their reserved spans appear in `in_flight_reads` and `in_flight_bytes`. The scheduler's `reclaimable_host_bytes` counts references that may overlap resident backing. Adding it to resident bytes can double count memory. Filter offers and fused or deferred read decisions precede admission. Measure actual transfers and round trips at the host.

During scalar aggregation, `aggregate_zones_pruned` counts evidence rejections, `nodes_answered_from_metadata` counts complete lazy nodes and `zones_answered_from_metadata` counts live zones answered in full. `zones_with_residual_rows` counts live zones still owing rows for any slot. DataFusion preserves the historical `zones_folded_zero_io` label for the sum of the first three counts. Units differ and evidence may itself require I/O. Use the individual counters for attribution and physical reads for traffic.

---

## 5. Format Lowerings (Zero Format Changes Today) & Future Evolutions

| Target Format | Concrete `Plan` Tree & Plug-Ins | Format-Specific Traps Eliminated |
|---|---|---|
| **Vortex** (`core2025.05+`, `scandal-vortex`) | `RowSequence`, `Indexed` (zone maps), `Struct(FieldTable)`, `Dict` (`CanonicalSlots`), `List`, `Selected`, `Nested`, `Leaf` | Lazy `FileStatistics` indexed $O(K)$ by projected column; raised FlatBuffers `VerifierOptions`; per-chunk `variant_get` before `Chunked(Variant)` concat; `Chunking::Aligned` output slicing. |
| **Parquet** (v1/v2, `scandal-parquet`) | `RowSequence[RowGroups]` → `Indexed(ParquetZoneSource: ColumnIndex + SBBF Bloom)` → `Struct(FieldTable)` → `ParquetColumnChunk` / `Dict` / `ShreddedPack` | **`ShreddedPack`** (`0..N_parent`) caches Dremel offsets/validity once in `ColumnCache`; `CompareMode::Float` pruning restored without `NanCount`; `Plan::Dict` gated strictly on `encoding_stats` proving 100% dict pages; `seekable_granularity = RowGroup` when `OffsetIndex` absent; eager decode for `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, nullable `PLAIN`. |
| **ORC** (`scandal-orc`, experimental) | Stripes → `RowIndex` stats → `OrcGroup` (`NestedNode`) / compressed streams | **1-RTT** coalesced `StripeFooter + IndexStreams`; `(+ compressionBlockSize + 3)` span covering misaligned 256 KiB compression blocks cached by `(ObjectId, stream_id, block_off)` in detached `SegmentCache`; `OrcGroup` direct seek via `RowIndex`. |
| **Iceberg** (v2/v3, `scandal-iceberg`) | `Lazy(Snapshot)` → **Phase 1 `expand()` DELETES metadata only** → Min/Max prune data → pre-loaded `RowSet` OR lazy `Plan::Deleted(data, DeleteSource)` | Pruned files trigger **0 delete I/O**; v3 Puffin DVs parsed (8B header + CRC-32); v2 position deletes resolved by data-file path and row position; v3 `initial-default` masks inside null parent structs; **equality deletes rejected in v1**. |
| **DuckDB `.duckdb`** (`scandal-duckdb-format`, experimental) | `Lazy`, `RowSequence`, `Struct`, `Indexed` (row-group min/max), `Leaf`, and `Deleted` for delete vectors | Pure-Rust reader of DuckDB's storage format; 1-RTT pipelined open on object storage. |
| **PostgreSQL** *(prototyped, removed)* | `RowSequence` with a sparse TID row space → `Indexed(BRIN BoundedMin/Max)` → Zero-pin `LeafNode` | Leaf-only `C_exists` prevents sparse TID `COUNT(*)` corruption even on `all_visible` pages; skips `LP_REDIRECT`; packs external TOAST into 18B `ToastRef` detoasted post-filter; `UnlockReleaseBuffer()` immediately under `CurrentResourceOwner`. |
| **Lance v2** *(Stretch, not built)* | `RowSequence[Fragments]` → `Deleted` → `Struct(FieldTable)` → mini-block / full-zip `LeafNode`s | Competitive benchmark vs. native `lance` reader on sparse `RowSet::Indices` random-access hydration, `FixedSizeList<f32, 1536>` vector skipping (`S5`), and late-materializing large blob columns via `IoIntent::Hint(ReadHint::Announce)` + `Detach-on-Retain`. |
| **RocksDB / LSM `.sst`** *(Stretch, not built)* | `RowSequence[SSTs]` → `Indexed(Index + Bloom)` → sorted key-block `LeafNode` (`probe_sorted`) | Multi-driver proof outside columnar analytics: showcases Driver 2a `SortedProbe` (`ZoneGallop` + block `probe_sorted`) and Driver 3 `Merge` (LSM compaction with zero-decode `PassthroughZone`) over `IoScheduler`. |

**Optional Post-v1 Vortex Layout Evolutions** (zero requirement for v1, clean plug-ins later): `VariantLayout` (typed shredded sub-layouts + per-path zone maps), optional `ElementIndex` sidecar on `ListPack` (1-RTT large-list element pruning), column-indexed `FileStatistics` FlatBuffer table, per-chunk uncompressed size metadata.

---

## 6. Complete Adversarial Red-Team Risk Register (`R1`–`R20`)

| ID | Sev | Domain | Verified Failure Mode (`vortex-data/vortex` refs) | Hardened Zero-Format-Change Fix |
|---|---|---|---|---|
| **R1** | **FATAL** | Concurrency | Worker 2 hitting `FlightTable`, empty `Frontier`, or budget stall has 0 local reads → ClickHouse hangs; DuckDB `native_io.rs` sleeps in `10ms` `Latch` loop; bolted `KeyStream` bloats `Scan`. | Shared Core + 3 access patterns (`Scan` `WorkerStep`/`WorkerProgress`, `SortedProbe` `SortedProbeProgress`, `Merge` `MergeProgress`); waiter-refcounted `FlightTable` (`vortex-io/src/segments/slot.rs:88`); epoch-checked `Waiter::register_scoped(waker)`. |
| **R2** | **FATAL** | Concurrency | Dense `seq: u64` breaks in `RowOrdered` under out-of-order `Scout`, 0-row pruned morsels lacking tombstones, micro-subdivision, and premature `AtomicRowLimit` decrements. | Key `OrderBuffer` by `Range<u64>`; publish empty intervals only for proven skips, decrement `RowLimit` strictly at `next_delivery_row`. |
| **R3** | **FATAL** | Budget | Budgeting arbitrary decompressed `ArrayRef`s (`CORE_2026_08_3` lacks uncompressed sizes — `vortex-file/src/tests.rs:1897`) creates cross-pool deadlocks; `32 × 4 MiB` per-worker floors deadlock small budgets. | **Relaxed Segment-Only `SegmentBudget`** (`active_bytes` + `resident_bytes`); Global Pioneer evicts cache; `Prefetch` declines `> 75%`; `Chunking::Aligned { max_rows }` caps huge runs. |
| **R4** | **FATAL** | Memory | Verified in `vortex-io/src/segments/read/request.rs:214`, `vortex-buffer/src/buffer.rs:490`, `vortex-cuda/src/device_buffer.rs:48`, unbounded `vortex-duckdb/src/exporter/cache.rs:19-33`, & `DemandEntryState::Held` (`#12594`): retaining a 4 KiB slice pins 16 MiB! | **Detach-on-Retain** (`slice.len() * 4 < backing.capacity()`) before retaining in `DemandEntryState::Held`, `SegmentCache`, or LRU-capped host caches; compact `VarBinView < 50%`. |
| **R5** | **FATAL** | Formats | Parquet lacks offsets/validity segments, `num_values != N_elem`, and `OffsetIndex` uses `0..N_parent`; ORC `RowIndex` seeks 10K-parent strides directly. | Keep `ListPack` for Vortex; add `ShreddedPack` (Parquet) and `OrcGroup` (`NestedNode`) strictly in `0..N_parent`, sharing Dremel offsets via `ColumnCache`. |
| **R6** | **FATAL** | Formats | `with_non_nan_guards` in `vortex-expr/src/stats/rewrite/builtins.rs:281-352` disables **100% of Parquet/ORC float pruning**; truncated strings, `±0.0`, `null_count > 0`, and `MAX` self-pruning corrupt results. | `CompareMode::Float` `falsify` without `NanCount` (`==, <, <=, >, >=` vs non-NaN) + `±0.0` widen; strict 4-part `ExactConstant` for `satisfy`; homogeneous extremal check for `MIN`/`MAX` self-prune. |
| **R7** | **FATAL** | Formats | Expanding data before `DELETES` corrupts exact zone aggregates; loading all files' deletes OOMs; v2 pos-deletes span many files; eq-deletes are multi-GB anti-joins. | Two-phase `LazyNode::expand()` (`DELETES` metadata first), prune data before `DeleteSource`; pre-loaded `RowSet` or lazy `DeleteSource`; eq-deletes rejected. |
| **R8** | **FATAL** | Formats *(PostgreSQL prototype removed)* | Postgres 225× sparse TIDs break `COUNT(*)`; `Buffer` pins block `VACUUM`; `ereport(ERROR)` `siglongjmp` skips Rust `Drop`; `LP_REDIRECT` double-counts HOT tuples. | A sparse row space + leaf-only `C_exists`; BRIN `BoundedMin`/`Max`; zero-pin-across-yield unpack under `CurrentResourceOwner` + lazy 18B `ToastRef` + parallel `WorkSource`. |
| **R9** | **FATAL** | SortedProbe | Overlapping files deadlock `KeyOrdered`; `Scout` resets across epochs; cross-batch dup keys break `FilterOnly`/`WithProbeOrdinal`; 1-key skew blows up `Frontier`. | Separate `SortedProbe` driver: RLE `KeyStream` (holds trailing run), persistent `FileCursor`, global `seek_row_hint`, bounded wave `KeyOrdered`. |
| **R10** | **FATAL** | SortedProbe | `search_sorted` hardcodes `ASC+NULLS FIRST`; ALP stores `-0.0` in patches & dummy fill at patch slots; FoR subtracts without clamping; FSST isn't order-preserving! | Explicit `SortOrder` + null-only zone handling; ALP patch exclusion & `±0.0` patch probe; FoR range clamp; FSST sparse scalar or dense L1 decode to `VarBinView`. |
| **R11** | **FATAL** | Host Export | Mixed `ChunkedArray` inside `StructArray` hard-crashes `vortex-cuda` (`No CUDA kernel for encoding vortex.chunked`) & disables DuckDB `ReusableDict`. | `Chunking::Aligned`: local union of projected columns' chunk cuts within each macro-morsel eliminates nested `ChunkedArray`s. |
| **R12** | **FATAL** | Wide / IR | `try_join_all` polls $O(C^2)$; `vortex-scan/src/plan/optimize/mod.rs` forces 5,000 `VTable` plans in $O(C^2)$ restarts; eager `FileStatistics`; FlatBuffers limits; 5,000 CUDA streams. | Concrete `enum Plan` (no VTables), lazy `FieldTable` ($O(K)$), single-alloc `ReadBatch` ($O(1)$ wake), raised FlatBuffers limits, bounded CUDA stream pool. |
| **R13** | **HIGH** | Aggs | Vortex `SumV2` (`i64`, overflow→`NULL`) breaks DuckDB (`i128`), Spark ANSI, ClickHouse; `Min`/`Max` `skip_nans` breaks DuckDB/PG; `FIRST`/`LAST` (`vtable.rs:200`) non-commutative. | Parameterize `Sum` & `Min`/`Max` per host semantics (exact partial or fallback to data); wrap `FIRST`/`LAST` partials with `(row_ordinal, val)`. |
| **R14** | **HIGH** | Dict/Variant | Fallible pushdown to unreferenced `Dict` values crashes; `Shared` dict wrapper blocks `LIKE` kernels (`#12625`); mixed-shred `Variant` falls back to `execute_scalar` (`variant_get/mod.rs:182`). | Push only null-strict infallible single-col exprs to `Dict::values` + sparse-take `< D/16` + **`CanonicalSlots` (`#12625`)**; per-chunk `variant_get` before concat. |
| **R15** | **HIGH** | Concurrency | Two split atomics lose steals/double-claim; flat 2-bit zone grid breaks misaligned Parquet `ColumnIndex` pages. | Pack `(claimed_idx: u32, end_idx: u32)` in **ONE `AtomicU64` `Cursor` CAS** (Loom-verified); per-conjunct `RowSet` `Evidence`. |
| **R16** | **HIGH** | Outputs | Missing uncompressed sizes in `CORE_2026_08_3` allow 100 KiB `RunEnd`/Zstd compression bombs to allocate 655 MiB during export. | Slice compressed `ArrayRef`s to `Chunking::Aligned { max_rows }` (inspecting `RunEnd`/page headers) *before* canonicalization/export. |
| **R17** | **HIGH** | Formats | ORC 10K strides land mid-256 KiB compression block; sequential `StripeFooter → IndexStreams → Data` adds extra S3 RTTs. | 1-RTT coalesced `StripeFooter + IndexStreams`; extend stride span by `(+ blockSize + 3)` and cache decompressed blocks by `(ObjectId, stream_id, block_off)`. |
| **R18** | **HIGH** | Formats | Parquet chunks switch dict→plain mid-chunk; mapping Parquet `DELTA_BINARY_PACKED` onto FastLanes `DeltaArray` is structurally wrong. | Lower Parquet to `Plan::Dict` only when `encoding_stats` proves 100% dict; eagerly decode `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, nullable `PLAIN`. |
| **R19** | **MEDIUM** | I/O | `IoScheduler::StripeDemand::seeds` FIFO lets prefetches starve Pioneer; `Instant::now()` inside core breaks deterministic tests. | Key `StripeDemand::seeds` by `(DispatchPriority, seq)`; keep clocks out of the core (explicit host timestamps, declarative `ObjectLatencyProfile`s; `ScanWorker::poll`/`step` take no time argument); reuse `CoalesceConfig` + `IoLimits`. |
| **R20** | **MEDIUM** | State/RAII | Loose `bool`+`Option` flags hide illegal coroutine transitions; dropping `ScanWorker` mid-morsel leaks permits & hangs `RowOrdered`. | Enforce explicit `enum` state machines (`MorselResumePoint`, `WorkerTask`, `SortedProbeState`, `MergeState`); `ScanWorker::Drop` frees permits, `FlightTable` waiters, `IoScope`, and `Morsel`s. |

---

## 7. `spiraldb/scandal` Repository Setup, Coding Standards, Benchmarking & `S0`–`S9` Gates

### 7.1 Workspace Structure & Tooling Config
The workspace started with **2 crates** (`crates/scandal` + `crates/scandal-bench`) on Rust **Edition 2024** and now has 12. Workspace members build with `cargo test --workspace`. `scandal-duckdb` and `vortex-duckdb` are excluded and build from their own manifests; the vendored `vortex-datafusion` is excluded from the member list but builds as a path dependency of `scandal-datafusion`.

```text
scandal/
├── AGENTS.md                       # Enforced engineering standards (§7.2)
├── Cargo.toml                      # Workspace members, pinned vortex rev, shared lints & profiles (incl. samply & bench_assert)
├── rustfmt.toml / clippy.toml      # Edition 2024 formatting; disallowed std HashMap/HashSet, Mutex/RwLock, Result::and, available_parallelism
├── crates/
│   ├── scandal/                    # Core. features: default = [vortex-io, probe, merge], arrow, loom
│   │   └── src/
│   │       ├── plan/               # enum Plan, the 7 plug-in traits, Dict, List, LayoutDemand
│   │       ├── compile/            # ScanProgram: conjunct split (falsify/satisfy/eval), masks, dict pushdown
│   │       ├── kernel/             # Pure sync zero-I/O kernels: row_set, gallop, probe, key_runs, loser_tree,
│   │       │                       #   evidence, cursor, coalesce, late_mat, row_key
│   │       ├── io/                 # Owned IoScheduler, IoSession, IoScope, ObjectSpec, ReadBatch
│   │       ├── budget/             # SegmentBudget (Pioneer, Detach-on-Retain), SegmentCache, S3FifoCache
│   │       ├── runtime/            # ScanRuntime: shared scheduler, block cache, I/O router
│   │       ├── sync/               # FlightTable, Waiter, OrderBuffer, OrderedSpanCompletion
│   │       ├── morsel/             # CanonicalSlots, ColumnCache, ConjunctEwmaTable
│   │       ├── scan/               # Driver 1: Scan, Frontier, ScanWorker, steal, agg / group_by / unnest emits
│   │       ├── probe/              # Driver 2: sorted/ (SortedProbe) and random/ (RandomProbe, row addresses)
│   │       ├── merge/              # Driver 3: Merge (K-way LoserTree + disjoint pass-through, Combine)
│   │       ├── split/              # Splitter (explicit SplitterState -> Vec<Split>)
│   │       └── host/               # Host adapters: HostIoDriver, SharedIoPump, SyncPullScanner, streams, telemetry
│   ├── scandal-vortex/             # Format lowerers
│   ├── scandal-parquet/
│   ├── scandal-iceberg/
│   ├── scandal-orc/
│   ├── scandal-duckdb-format/
│   ├── scandal-datafusion/         # Hosts
│   ├── scandal-ffi/                # C ABI (cdylib/staticlib, include/scandal.h)
│   ├── scandal-duckdb/             # excluded from the workspace (links DuckDB)
│   ├── vortex-duckdb/              # excluded: vendored DuckDB C++ bridge
│   ├── vortex-datafusion/          # vendored DataFusion bridge for Vortex (path dependency, not a member)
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
The standards live in [`AGENTS.md`](../AGENTS.md) and are not repeated here: a concrete `enum Plan` with the 7 plug-in traits and no VTables; methods over naked functions; explicit state-machine `enum`s; pure, separately tested `kernel/` modules; high-signal tests only (differential kernel tests, `S0`–`S9` fault tests, Loom tests for `Cursor`, `FlightTable` and `Waiter`); and focused files.

### 7.3 Standalone Native-Reader Benchmarking & 3-Rung Object-Store Ladder
Keep host query engines **completely out of the loop** until `scandal` standalone clearly beats native Rust readers emitting Arrow `RecordBatch`es:

| Format | Standalone Native Opponent | Why `vortex-scandal` Wins (Especially on Object Storage) |
|---|---|---|
| **Parquet** | **`parquet-rs`** (`ParquetRecordBatchStreamBuilder` + `RowFilter` + page index) | Cross-RG/cross-file `IoScheduler` + `IoIntent::Hint(ReadHint::Announce)`; dynamic EWMA conjunct reordering + `satisfy` (`CompareMode::Float` pruning without `NanCount`); 0-I/O exact zone aggregates; shared Dremel offsets via `ColumnCache`; intra-file `Cursor` Bisect-on-Steal. |
| **Vortex** | **`vortex-file` V1 & V2** | `ReadBatch` ($O(1)$ wake), `CanonicalSlots` without dict-blocking overhead, `SegmentBudget` Pioneer + Detach-on-Retain, concrete `enum Plan`. |
| **ORC** | **`orc-rust`** | 1-RTT coalesced `StripeFooter + IndexStreams`, 256 KiB aligned block cache, dynamic conjuncts. |
| **Iceberg** | **`iceberg-rust`** | Metadata-first `DELETES` expand → 0 delete I/O on pruned data files; v2 position deletes resolved by data-file path and row position. |

- **Fast Iteration Tiers**:
  - **Tier 0 (`divan`, 1–5s)**: Pure `kernel/` microbenches (`--sample-count 5 --sample-size 10`, explicit `sample_size = 64` for sub-microsecond ops, `divan::AllocProfiler`, return computed values past the timer, `black_box` inputs).
  - **Tier 1 (Coarse Standalone, 3–15s)**: Low-SF slices (**TPC-H SF=0.1**, **ClickBench 1M rows**, **StatPopGen 5K rows**, 1K-col wide, mixed `Variant`, Parquet encoded with Zstd level 3 + 64 KiB dicts + page index) with `--warmup 1 --iters 3` until GET counts, RSS, and throughput are ballpark.
  - **Tier 2 (Full Validation, 1–5m)**: Full **TPC-H SF=1/10**, **ClickBench 100M**, full **StatPopGen** & **PolarSignals**, 10K-col wide — only *after* Tier 1 hits target ballpark.
- **3-Rung Object-Storage Emulation Ladder**:
  1. **Rung 1 (`< 1–10s`, In-Process)**: `SimObjectStore` (virtual-clock GET/byte assertions) + **`ThrottledObjectStore`** (`Arc<dyn ObjectStore>` with configurable TTFB + token-bucket bandwidth) so `scandal` and `parquet-rs`/`orc-rust` race on the exact same `ObjectStore`.
  2. **Rung 2 (`5–30s`, `toxiproxy` TCP/HTTP)**: **`toxiproxy`** in front of a local HTTP Range / S3-compatible server (Axum range server or MinIO/Garage) injecting `30–60ms` latency, jitter, bandwidth limits, and `reset_peer`/`timeout` toxics to measure real TCP/HTTP multiplexing and test fault recovery.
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
| **S2** | **Ultra-Wide** | 1,000 → 10,000 → 100,000 columns (`StructListOfInts` / `PublicBI`), projecting $K=5$ over `ThrottledObjectStore` 50ms S3 | Open + `FieldTable` + `ReadBatch` scales $O(K)$, not $O(N)$; 0 FlatBuffer limits; $O(1)$ wakes. |
| **S3** | **Deep Nullable Structs** | 4 → 16 nesting levels with 1%/50%/99% parent nulls (`GHArchive`/`RealNest`) + Iceberg v3 `initial-default` | Exact null propagation across all depths; 0 non-null defaults inside `NULL` parents. |
| **S4** | **Large & Nested Lists** | `StatPopGen` (4,151 elems/row), `PolarSignals` (`List<Struct<List>>`), Parquet `List<Struct<50>>` + Unnest-and-Broadcast | `ListReadState` drops offsets permit before `NeedElements`; Parquet offsets/validity decoded **once** across 50 leaves. |
| **S5** | **Maps & Vectors** | `Map<Utf8, List<f64>>` + filtered `FixedSizeList<f32, 1536>` (1%–50% selectivity) | `RowSet::Runs`/`Indices` skips unmatching vectors before decode; exact row alignment. |
| **S6** | **Iceberg Pos-Deletes & Eq-Reject** | 0.01%–99% positional deletes (pre-loaded `RowSet` vs lazy post-pruning `DeleteSource`) + multi-file v2 pos-deletes + v2 equality delete manifest detection | Pruned data files issue 0 delete I/O; 1 read per v2 pos-delete file; clean rejection of eq deletes. |
| **S7** | **Mixed Formats & Semantics** | Single query spanning Vortex + Parquet (truncated strings, NaNs, dict fallback, no `OffsetIndex`) + ORC (256 KiB blocks) | Bit-identical aggregate semantics across DuckDB/DataFusion/ClickHouse/Postgres configs. |
| **S8** | **S3, `toxiproxy`, `LIMIT` & `SortedProbe`** | `ThrottledObjectStore` & `toxiproxy` (`reset_peer` + 50ms TTFB), `LIMIT 100` (`RowOrdered`), `DynamicFilter`, Driver 2a `SortedProbe` (dup runs, ALP `-0.0`, FoR, FSST) | Minimal `PhysicalRead`s via `CoalesceConfig`; exact `RowOrdered` `LIMIT`; 0 false positives/negatives in `CompressedProbe`. |
| **S9** | **Slice Pinning & RunEnd Caps** | 655 MiB `RunEnd`/Zstd + 4,000× `ByteBuffer`/`DemandEntryState::Held` slice pinning + mixed `ChunkedArray` export | Cached/held bytes strictly `<= SegmentBudget + 1 Pioneer`; 0 pinned 16 MiB backings; 0 nested `ChunkedArray`s under `Chunking::Aligned`. |

### 7.6 Phased Implementation Roadmap on `develop`
1. **Phase 0 (Foundation & Kernel Chaos)** — *done*: workspace, `AGENTS.md`, `enum Plan` + plug-in traits, `kernel/`, `IoScheduler` + `SegmentBudget`, `MorselRunner`, Driver 1 (`Scan`), Loom `S0`, `SimObjectStore`, and `ThrottledObjectStore`.
2. **Phase 1 (Beat `parquet-rs` & `vortex-file` Standalone)** — *done*: `scandal-vortex` and `scandal-parquet` (`ParquetColumnChunk`, `ShreddedPack`, `Plan::Dict`, float/string stats), `Chunking::Aligned`, standalone head-to-head benches.
3. **Phase 2 (`SortedProbe` + Iceberg Pos-Deletes & ORC Standalone)** — *done*: `SortedProbe`, Iceberg v2/v3 positional deletes and Puffin deletion vectors, experimental ORC (`OrcGroup`), Tier-2 full-scale validation. `RandomProbe` was added alongside.
4. **Phase 3 (Host Engine Drivers, PostgreSQL & Driver 3 `Merge`)** — *partly done*: DataFusion (`scandal-datafusion`), DuckDB (`scandal-duckdb`, `vortex-duckdb`) and a C ABI (`scandal-ffi`) exist; `Merge` is implemented (composite keys, `Combine`) but has no host; the `.duckdb` format reader was added. ClickHouse and CUDA hosts are not built; an early PostgreSQL heap-page prototype was removed.
5. **Stretch Goals (Competitive & Multi-Driver Showcase)** — *not started*: **Lance v2** (head-to-head vs. native `lance` on sparse `RowSet::Indices` vector/blob hydration and late materialization) and **RocksDB / LSM `.sst`** (showcasing `SortedProbe` + `Merge` zero-decode `PassthroughZone` on a non-columnar sorted key-value format).
