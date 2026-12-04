# `vortex-scandal`: Complete Architecture, API, Red-Team Audit & Repo/Benchmark Plan

> **Document Purpose**: Self-contained engineering specification and implementation handoff for [`spiraldb/scandal`](https://github.com/spiraldb/scandal). Consolidates every finalized architectural decision, the concrete IR and trait API sketch, full dictionary (`Plan::Dict`) and nested-domain semantics, the 5-stage filter/projection/aggregate/semi-join execution pipeline, evaluation of `vortex-data/vortex` experimental I/O branches, all 20 adversarial red-team fixes, standalone native-reader benchmarking (`parquet-rs`, `vortex-file`, `orc-rust`, `iceberg-rust`), `toxiproxy` object-store emulation, profiler methodology, and Day-1 chaos/stress gates (`S0`–`S9`).

---

## 0. Session Handoff & Locked Engineering Decisions

Drop this document directly into `spiraldb/scandal` (e.g., `docs/DESIGN.md`) or a fresh session attached to `spiraldb/scandal`. Every open fork has already been decided:

1. **Target Repository & Branch**: Build directly on `develop` in [`spiraldb/scandal`](https://github.com/spiraldb/scandal). Commit author / DCO sign-off: `Nicholas Gates <1928052+gatesn@users.noreply.github.com>`.
2. **Vortex Dependency & `IoScheduler` Strategy**: Depend on a pinned `vortex-data/vortex` `develop` commit (verified baseline: [`abf3b3aaf`](https://github.com/vortex-data/vortex/commit/abf3b3aaf7e5978f3d8700039669816aadf6632a)) for array, expression, scalar, mask, layout, and file crates. Own our hardened `IoScheduler` directly inside `scandal::io` (borrowing the design from PR [`#12594`](https://github.com/vortex-data/vortex/pull/12594) and hardening `EntryState::Held` + Pioneer priority) so `scandal` is never coupled to unmerged rebases.
3. **Standalone Reader Benchmarks First — Defer Host Query Engines**: Do **not** build DuckDB / DataFusion / ClickHouse / PostgreSQL driver crates until `scandal` standalone (emitting Arrow `RecordBatch` / Vortex `ArrayRef`) decisively matches or beats native Rust readers (`parquet-rs`, `vortex-file`, `orc-rust`, `iceberg-rust`) on NVMe, in-process throttled object stores, and `toxiproxy`.
4. **No `VTable` Pattern**: Replace all `VTable` / `PlanSlots` / downcast rule registries with a concrete `enum Plan` (matched directly in Rust) paired with **only 6 plain dyn-compatible traits** strictly at format/storage plug-in seams (`LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource`).
5. **No Naked Public Functions**: Zero module-level `pub fn foo(...)` across `scandal`. Every public entry point lives as an inherent constructor or method on its owning struct/enum.
6. **Explicit `enum` State Machines Only**: No loose `bool` + `Option<T>` + counter flag combinations. Every stateful phase (`WorkerState`, `MorselState`, `ListReadState`, `FlightState`, `SemiJoinState`, `MergeState`, `SplitState`) is a data-carrying Rust `enum` stepped via exhaustive `match`.
7. **Relaxed Segment-Only `SegmentBudget`**: Track **only** `in_use_bytes + cached_bytes` for raw segments — drop decompressed-array pool tracking, upgrade deadlocks, and host-vector FFI drop guards, while retaining Global Pioneer, Detach-on-Retain, and `Chunking::Aligned { max_rows }` output run slicing.
8. **Iceberg v1 Scope**: Positional deletes work as either pre-loaded per-file `RowSet`s or lazy post-pruning `DeleteSource`s (data min/max pruning runs *before* reading delete bytes). **Equality deletes are explicitly out of scope for v1** (return `Error::Unsupported` or attach `Residual::AntiJoin`).
9. **Zero Disk Format Changes (v1)**: First cut must read unmodified Vortex (`core2025.05+`), Parquet v1/v2, ORC, and Apache Iceberg v2/v3 files.
10. **Sans-IO Execution Core**: Async Rust `Future`s are used strictly as state-machine sugar inside workers; zero syscalls, blocking locks across waits, runtime spawns, or `Instant::now()` calls exist inside `scandal`'s core. Time is passed explicitly via `now_ns: u64`.

---

## 1. High-Level Architecture: Shared Core + 3 Finite Drivers

A common failure mode is bolting incompatible control loops onto one scan abstraction (`KeyStream` / `NeedKeys` onto normal scans, then $K$-way merging for compaction). Equally bad is writing separate engines per file format.

Instead, `vortex-scandal` separates **one shared columnar execution core (~85% of the crate)** from a **finite set of 3 peer access drivers**. Why is the driver set finite? Because a storage access engine executes only single-pass, bounded-memory access patterns governed by physical orderings already stored on disk (anything requiring arbitrary hash partitioning or spilling belongs in a host query engine):

| Driver | What Drives Control Flow | Input Constraint on `Plan` | Output Ordering | Progress Return Enum |
|---|---|---|---|---|
| **1. `Scan`** *(Phase 0)* | **Ordinal `0..N` `Frontier`**: `Cursor` Bisect-on-Steal + `Evidence` (`falsify`/`satisfy`) + non-blocking `DynamicFilter` | Any `Plan` (`RowSpace::Dense` or `Sparse`) | `Unordered`, `WorkerOrdered`, `RowOrdered` | **4-arm `Progress`**: `Batch \| Yield \| Blocked(Waiter) \| Done` |
| **2. `SemiJoin`** *(Phase 2)* | **External monotonic `KeyStream`**: `FileCursor` + `ZoneGallop` + `LeafNode::probe_sorted` → feeds matched `(range, RowSet)` to **`MorselRunner`** | Sorted `Plan` + `SortOrder` | `Unordered`, `KeyOrdered` (bounded overlap wave) | **5-arm `ProbeProgress`**: `Batch \| Yield \| NeedKeys { seek_hint } \| Blocked(Waiter) \| Done` |
| **3. `Merge`** *(Phase 3 / Future)* | **$K$ synchronized `FileCursor`s**: key-only `LoserTree` tournament resolving `MergePolicy` (`KeepAll`, `LastWriteWins`, `Combine`) before late-materializing payload via **`MorselRunner`** | $K$ sorted `Plan`s + `SortOrder` | Strictly `KeyOrdered` (streamed in bounded key windows) | **5-arm `MergeProgress`**: `PassthroughZone \| Batch \| Yield \| Blocked(Waiter) \| Done` |

*(Point lookups and vector-search hydration need no 4th driver — they are just `Scan` initialized with a caller-supplied `RowSet::Indices` / `Bitmap` selection!)*

```text
┌─────────────────────────────────────────────────────────────────────────────┐
│                   SHARED CORE (~85% of crates/scandal)                      │
│                                                                             │
│  • Plan IR & 6 Traits: enum Plan + LeafNode / LazyNode / ZoneSource /       │
│                        FieldTable / NestedNode / DeleteSource               │
│  • Query Compiler:     conjunct split (falsify/satisfy/eval), ColMask,      │
│                        Dict pushdown, CanonicalSlots (#12625), Chunking     │
│  • Pure Kernels (kernel/): RowSet, ZoneGallop, CompressedProbe, KeyRuns,    │
│                            LoserTree, Evidence, Cursor, Coalescer           │
│  • MorselRunner:       summary pruning, adaptive residual filters,          │
│                        ColumnCache, Dict share, ListPack, Project / Agg     │
│  • I/O & Coordination: IoScheduler, IoSession, IoScope, SegmentBudget       │
│                        (Detach-on-Retain + Pioneer), FlightTable, Waiter,   │
│                        OrderBuffer + RAII SpanGuard                         │
└──────────────────┬───────────────────────────┬──────────────────────────────┘
                   │                           │
     ┌─────────────▼─────────────┐ ┌───────────▼────────────┐ ┌───────────────┐
     │ 1. Scan (0..N Frontier)   │ │ 2. SemiJoin (KeyStream)│ │ 3. Merge (LSM)│
     │ • Frontier + Cursor       │ │ • RLE KeyStream        │ │ • K LoserTree │
     │ • DynamicFilter (ArcSwap) │ │ • FileCursor + Gallop  │ │ • 0-decode    │
     │ • OrderBuffer             │ │ • probe_sorted()       │ │   passthrough │
     │ • 4-arm Progress          │ │ • 5-arm ProbeProgress  │ │ • Late fetch  │
     └───────────────────────────┘ └────────────────────────┘ └───────────────┘
```

### Why `DynamicFilter` Belongs in `Scan` While `KeyStream` Does Not
- **`DynamicFilter`** (`ArcSwap<FilterSnapshot>` stamped with monotonic `gen: u64`) is **advisory and non-blocking**: `Scan` never stalls waiting for it, keeps `Progress` to 4 clean variants, never invalidates already-emitted rows, and re-checks `ZoneSource::eval_stat_expr` only before expensive steps when `gen` advances.
- **`KeyStream`** is **control-flow-defining**: the driver must emit `NeedKeys { seek_hint }` when probe keys drain, hold back trailing duplicate key runs across batch boundaries, and advance persistent `FileCursor`s in key space. Separating `SemiJoin` keeps `Scan` dead simple while sharing almost every line of execution, caching, and I/O code through `MorselRunner`.

### `open()` Work-Stealing vs. `Scan::splitter(n)` Distributed Partitions
- **`Scan::open(...)`**: Returns `Arc<Scan>` backing $W$ `Send` `Worker`s stealing from one `Frontier` (ideal for standalone multi-core scans, DuckDB, DataFusion $N$-worker streams, ClickHouse).
- **`Scan::splitter(plan, n)`**: Returns an explicit `Splitter` state machine (`SplitProgress::{Blocked(Waiter), Done(Vec<Split>)}`) that expands only the minimal metadata hierarchy (manifests → files → row-group boundaries) required to balance $n$ serializable `Split`s for distributed executors (Spark / Trino / Ray), embedding pre-fetched metadata slices inside each `Split`.

---

## 2. Core Plan IR, Hybrid `RowSet`, & Complete Idiomatic Rust API Sketch

### 2.1 `RowSpace`, `Chunking`, `enum Plan`, & the 6 Plain Plug-In Traits

```rust
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::task::Waker;

use futures::future::BoxFuture;
use roaring::RoaringTreemap;
use vortex_array::ArrayRef;
use vortex_array::CanonicalSlots;
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_io::request::{CoalesceConfig, IoIntent, IoRequest, IoScheduler, ObjectSpec};
use vortex_mask::Mask;

/// Ordinal row-addressing density over `[0..row_count)`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum RowSpace {
    /// Every ordinal in `0..N` is one logical pre-filter row (Vortex, Parquet, ORC, Iceberg).
    /// Enables 0-I/O `COUNT(*)` whenever live_rows equals `[lo..hi)`.
    Dense,
    /// Conservative monotonic upper bound (PostgreSQL `blkno * MaxHeapTuplesPerPage + offnum`).
    /// Injects mandatory leaf-only `C_exists`: `VisibilityMap::all_visible` proves only `C_mvcc`,
    /// never existence — preventing sparse dead/empty TIDs from corrupting aggregates.
    Sparse { stride: u64 },
}

/// Output chunk boundary contract for emitted batches.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Chunking {
    /// Slice `StructArray` fields to the local union of projected columns' chunk cuts within a morsel,
    /// and sub-slice giant compressed runs (e.g., `RunEnd`) to `max_rows` before canonicalization.
    /// Zero nested `ChunkedArray`s (prevents `vortex-cuda` crashes & preserves DuckDB `ReusableDict`).
    Aligned { max_rows: usize },
    /// Fixed target batch size (ideal for 5,000-column ultra-wide Arrow scans where chunk unions fragment).
    Unaligned { target_rows: usize },
}

/// Concrete physical plan IR: pattern-matched directly with plain Rust `match` (zero VTable downcasts!).
pub enum Plan {
    Concat  { row_count: u64, row_space: RowSpace, dtype: DType, children: Vec<Arc<Plan>> },
    Struct  { row_count: u64, fields: Arc<dyn FieldTable> },
    Zoned   { data: Arc<Plan>, zones: Arc<dyn ZoneSource> },
    Dict    { codes: Arc<Plan>, values: Arc<Plan>, all_values_referenced: bool, share_id: ShareId },
    Deleted { data: Arc<Plan>, deletes: Arc<dyn DeleteSource> },
    Nested(Arc<dyn NestedNode>),
    Lazy(Arc<dyn LazyNode>),
    Leaf(Arc<dyn LeafNode>),
}

// --- The ONLY 6 traits in the entire engine (strictly at format/storage plug-in seams) ---

pub trait LeafNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn dtype(&self) -> &DType;
    fn seekable_granularity(&self) -> SeekGranularity { SeekGranularity::Row }
    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>);
    fn decode(&self, rows: &RowSet, bufs: &ReadBuffers, cx: &mut EvalCx<'_>) -> VortexResult<ArrayRef>;
    /// Optional compressed/sorted key probe returning surviving row ordinals within this leaf.
    fn probe_sorted(&self, keys: &KeySlice, order: &SortOrder, bufs: &ReadBuffers) -> Option<VortexResult<RowSet>> { None }
}

pub trait LazyNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn row_space(&self) -> RowSpace { RowSpace::Dense }
    fn dtype(&self) -> &DType;
    fn summarize(&self, query: &SummaryQuery) -> Summary { Summary::Fallback }
    fn expand(&self, cols: &ColMask, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<Arc<Plan>>>;
}

pub trait ZoneSource: Send + Sync + fmt::Debug + 'static {
    /// Supports both fixed Vortex `zone_len` and ragged Parquet `ColumnIndex` page spans!
    fn zone_bounds(&self) -> ZoneBounds;
    fn eval_stat_expr(&self, expr: &StatExpr, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<ZoneMask>>;
    fn eval_aggregate(&self, agg: &AggSpec, live_zones: &ZoneMask, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<Vec<Summary>>>;
}

pub trait FieldTable: Send + Sync + fmt::Debug + 'static {
    fn dtype(&self) -> &DType;
    /// Build ONLY projected field plans lazily (strictly O(K), never O(N) on 10,000-column tables!).
    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>>;
}

pub trait NestedNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn dtype(&self) -> &DType;
    fn execute(&self, rows: &RowSet, cols: &ColMask, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<ArrayRef>>;
}

pub trait DeleteSource: Send + Sync + fmt::Debug + 'static {
    /// Pre-loaded selection mask if already in memory (0 I/O), else lazy post-pruning fetch.
    fn initial_mask(&self) -> Option<&RowSet> { None }
    fn fetch_deleted(&self, surviving: &RowSet, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<RowSet>>;
}
```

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

### 2.3 Public Driver APIs & Explicit `enum` State Machines (Zero Naked `pub fn`s)

```rust
pub struct Waiter { /* epoch-checked */ }
impl Waiter {
    /// Registers host `Waker`; returns `true` immediately if state already advanced since creation.
    pub fn register(&self, waker: Waker) -> bool { /* ... */ false }
}

// --- Driver 1: Scan (ordinal 0..N frontier, DynamicFilter, 4-arm Progress) ---
pub enum Progress {
    Batch(Batch),
    Yield,
    Blocked(Waiter),
    Done,
}

impl Scan {
    pub fn open(plan: &Arc<Plan>, query: &CompiledQuery, opts: ScanOptions) -> VortexResult<Arc<Self>> { /* ... */ }
    pub fn splitter(plan: &Arc<Plan>, target_splits: usize) -> Splitter { /* ... */ }
    pub fn worker(self: &Arc<Self>) -> scan::Worker { /* ... */ }
    pub fn scheduler(&self) -> &Arc<IoScheduler> { /* ... */ }
    pub fn dynamic_filter(&self) -> &DynamicFilter { /* ... */ }
}
impl scan::Worker {
    pub fn step(&mut self, now_ns: u64) -> VortexResult<Progress> { /* ... */ }
}

// --- Driver 2: SemiJoin (sorted key stream -> FileCursor -> ZoneGallop -> MorselRunner) ---
pub enum ProbeProgress {
    Batch(Batch),
    Yield,
    NeedKeys { seek_hint: Option<Scalar> },
    Blocked(Waiter),
    Done,
}

impl SemiJoin {
    pub fn open(plan: &Arc<Plan>, order: SortOrder, query: &CompiledQuery, opts: SemiJoinOptions) -> VortexResult<Arc<Self>> { /* ... */ }
    pub fn push_keys(&self, sorted_keys: ArrayRef) -> VortexResult<()> { /* RLE-collapses runs; holds trailing run */ }
    pub fn finish_keys(&self) { /* flushes final held run */ }
    pub fn worker(self: &Arc<Self>) -> semi_join::Worker { /* ... */ }
    pub fn scheduler(&self) -> &Arc<IoScheduler> { /* ... */ }
}
impl semi_join::Worker {
    pub fn step(&mut self, now_ns: u64) -> VortexResult<ProbeProgress> { /* ... */ }
}

// --- Driver 3: Merge (future K-way key-only LoserTree for LSM compaction / MoR) ---
pub enum MergeProgress {
    PassthroughZone { plan: Arc<Plan>, range: Range<u64> }, // zero-decode segment copy!
    Batch(Batch),
    Yield,
    Blocked(Waiter),
    Done,
}

impl Merge {
    pub fn open(runs: Vec<Arc<Plan>>, order: SortOrder, policy: MergePolicy, opts: MergeOptions) -> VortexResult<Arc<Self>> { /* ... */ }
    pub fn step(&mut self, now_ns: u64) -> VortexResult<MergeProgress> { /* ... */ }
}

// --- Explicit enum state machines (ZERO loose bool+Option flag combinations!) ---
pub enum ListReadState {
    NeedOffsets { parent_rows: RowSet, slot: IoSlot },
    NeedElements { offsets: ArrayRef, elem_rows: RowSet, slot: IoSlot },
    Ready(ArrayRef),
}

pub enum MorselState {
    Pending { range: Range<u64>, evidence: Evidence },
    FetchingSummary { range: Range<u64>, batch: ReadBatch },
    EvaluatingFilter { range: Range<u64>, active: RowSet, remaining_conjuncts: ConjunctQueue, col_cache: ColumnCache },
    FetchingProject { range: Range<u64>, active: RowSet, batch: ReadBatch, col_cache: ColumnCache },
    Ready(Option<Batch>),
}
```

---

## 3. End-to-End 5-Stage Compilation & Execution Pipeline

### Stage 1: Query Normalization (`QueryPlan::compile`, Pure AST, Zero I/O)
1. Split filter predicates into conjuncts `[C_0 .. C_{m-1}]`.
2. Compile **three symbolic forms** per conjunct `C_i`:
   - **`falsify(C_i)`**: Expression over `ZoneSource` statistics proving **`DefinitelyFalse`** (prunes zones/files in 0 data I/O!). Under IEEE-754 `CompareMode::Float`, `==, <, <=, >, >=` against a non-NaN literal are **100% sound WITHOUT `NanCount`** (unlocking Parquet/ORC float pruning currently blocked by `with_non_nan_guards` in `vortex-expr/src/stats/rewrite/builtins.rs:281-352`, after widening signed zeros: `min == +0.0 → -0.0`, `max == -0.0 → +0.0`). `NanCount == Some(0)` remains mandatory for `!=`, `TotalOrder`, and all `satisfy` proofs. Also note: `falsify(A OR B) = falsify(A) AND falsify(B)`.
   - **`satisfy(C_i)`**: Proves **`DefinitelyTrue`** across every row in a zone — requires strict **`ExactConstant`** (**all four**: `Exact` non-truncated bounds & non-deprecated v1 stats, `min == max`, `null_count == Some(0)`, `nan_count == Some(0)`). Unlocks: (a) skipping `C_i`'s data columns in that zone, (b) skipping sibling `B` inside `A OR B` when `A` is satisfied, and (c) zero-I/O aggregate partials!
   - **`eval(C_i)`**: Exact residual expression over leaf arrays.
3. Extract minimal field masks: `filter_cols[i]`, `project_cols`, and `total_cols`.

### Stage 2: Top-Down Subtree Pruning & Special Layouts ($O(K)$ on 10K-Col Tables)
- **`Plan::Struct`**: Calls `FieldTable::fields(&total_cols)` so unprojected columns are never constructed or deserialized.
- **`Plan::Zoned { data, zones }`**: Splits cleanly per usage — pruning sub-plan keeps **only `zones`**, projection sub-plan keeps **only `data`**, and aggregate sub-plan keeps **both** (`zones` zero-I/O fast path → `data` fallback).
- **Full `Plan::Dict` Handling (`codes: 0..N` vs `values: 0..D`)**:
  1. **Dual domains & caching**: `values` is fetched/cached once per `share_id` via `FlightTable` + `SegmentCache` (Detach-on-Retain!) and registered in **`CanonicalSlots`** (PR `#12625`) on `EvalCx` rather than wrapped in a `Shared` encoding — keeping compressed execute-parent kernels (`LIKE` over FSST/OnPair) vectorized while `DuckDB ReusableDict` still hits across batches.
  2. **Pushing expressions onto `values` (matching `vortex-scan/src/plan/builtins/take/mod.rs:182-265`)**: Push single-column sub-expressions `f(x)` onto `values (0..D)` **only when `f` is null-strict and infallible** (because nullable `codes` bypass `values`, and unreferenced garbage in `values` when `all_values_referenced == false` would crash fallible checked division/`CAST`!).
  3. **Runtime sparse-take escape hatch**: When prior conjuncts narrow `live_rows` so `live_rows.len() * 16 < D`, skip decoding all `D` values — gather `values.take(codes[live_rows])` first and evaluate `f` on the tiny slice.
  4. **Zero-`codes`-I/O short-circuits**: Evaluate pushed `C_i` on `values (0..D)` → `D`-bit mask. If `all_false()`, mark the whole range **`DefinitelyFalse`** (0 `codes` I/O!); if `all_true()` and `codes` are non-null, mark **`DefinitelyTrue`** (0 `codes` I/O!).
  5. **Struct-valued dicts (`Dict<Struct<a, b, c>>`)**: Project `total_cols` *through `Dict` into `values`* before caching (`vortex-layout/src/layouts/dict/mod.rs:123-128`).
  6. **`Dict` Aggregates & Parquet Lowering**: Answer `MIN`/`MAX`/`COUNT(DISTINCT)` directly from `values` in 0 `codes` I/O iff `all_values_referenced && unfiltered`; fold `SUM`/`GROUP BY` via a `D`-sized code histogram (with an explicit `null_code` slot). Parquet chunks lower to `Plan::Dict` *only* when `encoding_stats` proves 100% dictionary pages.
- **Nested Domains (`Plan::Nested`: `ListPack` vs `ShreddedPack` vs `OrcGroup`)**:
  - Do not force Dremel or ORC through Vortex's `ListPack`. `ListPack` handles Vortex (`0..N_parent → 0..N_elem`), stepping `ListReadState` (`NeedOffsets` → translate parent `RowSet` to element `RowSet` → **drop offsets permit** → `NeedElements`), plus **Unnest-and-Broadcast (`#9062`)** pushing element filters/aggs down into `0..N_elem` and repeating parent scalars via `RunEnd`.
  - **List regimes** (zero-I/O fanout $f = N_{\text{elem}} / N_{\text{parent}}$): Small ($f \le 8$: 1-RTT prefetch + `Bitmap`), Large ($10 < f \le 10{,}000$ like StatPopGen $f=4{,}151$: element-budgeted ~512K-elem parent morsels + strict 2-RTT + `Runs`), Giant ($f \gg 10{,}000$: 1 parent row + sub-chunk stream).
  - **Cross-domain list pruning**: Existential (`list_contains`/`list_any`) short-circuits `True` on first matching zone or `False` if all zones `False`; Universal (`list_all`) is the exact dual; global `SUM(LIST_SUM(L))` over non-null intervals reduces to 0-data `SUM(elements)` over `[off[r0]..off[r1])` (and excludes null/dead parent rows *before* mapping elements!).
  - **`ShreddedPack`** (Parquet) and **`OrcGroup`** (ORC) stay strictly in `0..N_parent` (sharing decoded Dremel `offsets`/`validity` in `ColumnCache`).

### Stage 3: Coarse Frontier, Single-`AtomicU64` Bisect-on-Steal, & `RowOrdered`
- **Two-Scale Allocation**: Coarse lock-amortized `Frontier` holds `Scout`s (back — metadata opens) and pruned `Lease`s (front — DFS priority for TTFB/`LIMIT`). Workers execute sequentially inside their owned `Lease` with zero lock contention.
- **Single-`AtomicU64` `Cursor`**: Packs `(claimed_idx: u32, end_idx: u32)` in one `AtomicU64`. When `Frontier` empties, an idle worker bisects `end_idx` via a single `compare_exchange` (disabled when `seekable_granularity == RowGroup`, e.g., Parquet lacking `OffsetIndex`) — Loom-linearizable.
- **Interval `OrderBuffer` + Contiguous `RowLimit`**: Keys out-of-order completions by **`Range<u64>`**. Every `Lease` carries an RAII **`SpanGuard`** emitting `Empty(Range<u64>)` on prune/drop/error so pruned morsels never hang `RowOrdered`. Workers check an advisory `speculative_cutoff_row`, while `OrderBuffer` decrements `remaining_limit` strictly at `next_expected_row`.

### Stage 4: `MorselRunner` Adaptive Execution Loop
1. **0-I/O Summary & `Evidence`**: Check `falsify` & `satisfy` per conjunct (`Evidence` stored per-conjunct as `RowSet`, not flat 2-bit grids that break on Parquet's per-column `ColumnIndex` boundaries!). Re-check if `DynamicFilter.gen` bumped.
2. **Apply `DeleteSource`**: Run `initial_mask()` or lazy post-pruning `fetch_deleted()` *only* on surviving unpruned zones.
3. **0-I/O Aggregate Fast Path**: When summarizing aggregates and all conjuncts are `DefinitelyTrue` under `RowSpace::Dense`, call `ZoneSource::eval_aggregate` → zones returning `Summary::Exact` emit in 0 data I/O; remaining `Summary::Fallback` zones fall through to data.
4. **Dynamic Conjunct Ordering (Never Baked Into Plan Tree!)**: At each step, pick the cheapest `Unknown` conjunct by lock-free EWMA `cost / selectivity` (keyed by `(conjunct_id, plan_shape_hash)` so shredded vs unshredded `Variant` chunks track accurately), stage `IoIntent::Fetch` (+ `IoIntent::Announce` for sibling projected columns) in a single-alloc `ReadBatch` ($O(1)$ completion wake on 5,000-column tables!), evaluate via `CanonicalSlots`, intersect `active`, and cache in `ColumnCache` keyed by `(ColId, RowSet)`.
5. **Terminal Sink**: Materialize remaining `project_cols` (or compute aggregate partials) over final `active`, slice to `Chunking::{Aligned, Unaligned}`, emit.

### Stage 5: Parameterized Aggregates & Sorted `SemiJoin`
- **Cross-Engine Pushdown Aggregates**:
  - `SUM`: parameterized by `(accum_type, overflow, empty, nan_policy)`. Non-overflowing `vortex.sum` stats answer DuckDB (`i128`), Spark ANSI (`i64` error), and ClickHouse (`wrap + 0 empty`) in 0 I/O; overflowed zones emit `Summary::Fallback`.
  - `MIN`/`MAX`: parameterized by `FloatOrder` (`SkipNaN` vs DuckDB/Postgres `TotalOrderNaNHigh` requiring `nan_count == 0`). Self-pruning activates only if *all* aggregates are extremal on the *same* column.
  - `FIRST`/`LAST`: wrapped with `(row_ordinal, val)` for commutative merge across out-of-order workers.
  - `GROUP BY`: `DictArray` reserves an explicit `null_code` slot and normalizes `-0.0 → +0.0`; `ExactConstant` key zones answer whole groups in 0 I/O.
- **Driver 2 (`SemiJoin`) Protocol & Compressed Probing**:
  - `KeyStream::push()` RLE-collapses duplicate probe keys `(unique_key, probe_start, probe_count)` and holds back the trailing run across batch boundaries; tracks global `seek_hint = min(next_unscanned_key)` across all files; persistent `FileCursor`s survive key epochs and emit 4–16 lazy `Lease`s; `OrderMode::KeyOrdered` bounds overlap waves ($K_{\max}$).
  - Explicit `SortOrder { direction, nulls, collation, null_eq, nan_eq }` + null-only zone handling; **`ALP`** excludes patch indices + probes patches on `±0.0` (`ALP` stores `-0.0` in patches!); **`FoR`** clamps keys before subtraction to prevent underflow; **`FSST`** is *not* order-preserving (sparse scalar decode or dense L1 decode to `VarBinView`); **`Dict`/`RunEnd`/`BitPacked`** probe encoded representations directly.

---

## 4. I/O Scheduling, Relaxed `SegmentBudget`, & V2 I/O Branch Review

### 4.1 Evaluation of `vortex-data/vortex` Experimental I/O Branches
From inspecting PR [`#12594` (`ngates/io-scheduler`)](https://github.com/vortex-data/vortex/pull/12594), `ngates/scan-worker-prototype` (`vortex-duckdb/src/native_io.rs`), and PR [`#12625` (`ngates/scan-canonical-slots`)](https://github.com/vortex-data/vortex/pull/12625):

- **Borrow Directly**:
  1. `vortex-io`'s declarative demand separation (`IoScheduler::take_reads` + `complete`), `ObjectSpec { identity, open, concurrency, coalesce, len }`, per-object `ObjectShard` locking, packed `PhysicalReadId`, and `IoScope` RAII interest cleanup.
  2. `IoIntent::Announce` (coalescing interest that never initiates its own read) + `IoSession` swap-buffer staging (cut V1 allocations from 9 to 2.9/req) + batched `deliver()` wakes.
  3. Query-scoped `IoScheduler` with `open: None` for host-owned file handles & clean query cancellation.
  4. `CanonicalSlots` (`#12625`) on `EvalCx` keeping compressed `LIKE` kernels fast without `Shared` wrapper indirection (2× speedup & 2× lower peak memory on ClickBench q20–q22).
- **Adopt & Harden (3 Gaps Closed)**:
  1. **Detach-on-Retain on `EntryState::Held`**: In `vortex-io/src/request/scheduler.rs`, `EntryState::Held` retains slices cut from coalesced 8–16 MiB `ByteBuffer`s (`member_bytes`), letting a 4 KiB held/announced slice pin an entire 16 MiB buffer! We detach whenever `slice.len() * 4 < backing.capacity()`.
  2. **Pioneer Priority in `Demand::seeds`**: Key seeds by `(Priority::{Pioneer, Demand, Prefetch}, seq)` instead of FIFO `u64` alone, and pair with `IoLimits { in_flight_bytes, concurrency }`.
  3. **Epoch-Checked `Waiter` Instead of `10ms` `Latch`**: Replaces `native_io.rs`'s `LATCH_WAIT = 10ms` polling fallback on blocked flights with zero-latency `Waiter::register(waker)`.
- **Leave Behind**: V2 `ScanDriver` (`vortex-scan/src/execution/driver.rs`, spawning Tokio per-chunk tasks + `mpsc` + `ordered` full-scan buffering) and `VTable`/`PlanSlots`.

### 4.2 Relaxed Segment-Only `SegmentBudget` & `IoLimits`
Tracking **only in-use and cached raw segments** removes decoded-array accounting deadlocks while keeping RSS bounded:
- **`in_use_bytes`**: Segments currently in flight or actively referenced (plus buffered `OrderBuffer` segments in `RowOrdered`).
- **`cached_bytes`**: LRU-evictable retained segments (footers, zone maps, dictionaries, Puffin DVs, ORC blocks, `EntryState::Held`).
- **3 Simple Guarantees**: (1) Single Global Pioneer (lowest `(row_start, depth)`) evicts `cached_bytes` and can overshoot to prevent deadlocks, while `Prefetch` declines above 75%; (2) **Detach-on-Retain** prevents 4,000× slice pinning in `Held` / `SegmentCache` / host caches; (3) **`Chunking::Aligned { max_rows }`** slices giant compressed outputs before canonicalization.

| Storage Preset | `IoLimits.in_flight_bytes` (BDP) | `CoalesceConfig.distance` | `CoalesceConfig.max_size` | Execution Notes |
|---|---|---|---|---|
| **In-Memory / `mmap`** | `0` | `0` | `64 KiB` | Sync zero-copy slices |
| **PostgreSQL `ReadStream`** | `2–4 MiB` | `64 KiB` | `128 KiB` | `0`-pin unpack under `CurrentResourceOwner` |
| **Local NVMe SSD** | `8–16 MiB` | `64–128 KiB` | `2 MiB` | Low concurrency saturation, small read gaps |
| **Cloud Object Store (S3/GCS)** | `32–128 MiB` | `1–2 MiB` | `16 MiB` | High TTFB (`30–80ms`), aggressive `Announce` coalescing |

---

## 5. Format Lowerings (Zero Format Changes Today) & Future Evolutions

| Target Format | Concrete `Plan` Tree & Plug-Ins | Format-Specific Traps Eliminated |
|---|---|---|
| **Vortex** (`core2025.05+`) | `Zoned` / `Struct(FieldTable)` / `Dict` (`CanonicalSlots`) / `ListPack` / `VariantFlatLeaf` | Lazy `FileStatistics` indexed $O(K)$ by projected `ColId`; raised FlatBuffers `VerifierOptions`; per-chunk `variant_get` before `Chunked(Variant)` concat; `Chunking::Aligned` output slicing. |
| **Parquet** (v1/v2) | `Concat[RowGroups]` → `Zoned(ColumnIndex + Bloom)` → `Struct(FieldTable)` → `ParquetColumnChunk` / `Dict` / `ShreddedPack` | **`ShreddedPack`** (`0..N_parent`) caches Dremel offsets/validity once in `ColumnCache`; `CompareMode::Float` pruning restored without `NanCount`; `Plan::Dict` gated strictly on `encoding_stats` proving 100% dict pages; `seekable_granularity = RowGroup` when `OffsetIndex` absent; eager decode for `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, nullable `PLAIN`. |
| **ORC** | `Concat[Stripes]` → `Zoned(10K RowIndex)` → `OrcGroup` / compressed streams | **1-RTT** coalesced `StripeFooter + IndexStreams`; `(+ compressionBlockSize + 3)` span covering misaligned 256 KiB compression blocks cached by `(ObjectId, stream_id, block_off)` in detached `SegmentCache`; `OrcGroup` direct seek via `RowIndex`. |
| **Iceberg** (v2/v3) | `Lazy(Snapshot)` → **Phase 1 `expand()` DELETES metadata only** → Min/Max prune data → pre-loaded `RowSet` OR lazy `Plan::Deleted(data, DeleteSource)` | Pruned files trigger **0 delete I/O**; v3 Puffin DVs parsed (8B header + CRC-32); v2 multi-file pos-deletes extracted in one sorted `SemiJoin` wave; v3 `initial-default` masks inside null parent structs; **equality deletes deferred in v1** (`Unsupported` or `Residual::AntiJoin`). |
| **PostgreSQL** *(Phase 3)* | `Concat(RowSpace::Sparse { stride })` → `Zoned(BRIN BoundedMin/Max)` → Zero-pin `LeafNode` | Leaf-only `C_exists` prevents sparse TID `COUNT(*)` corruption even on `all_visible` pages; skips `LP_REDIRECT`; packs external TOAST into 18B `ToastRef` detoasted post-filter; `UnlockReleaseBuffer()` immediately under `CurrentResourceOwner`. |
| **Lance v2** *(Stretch)* | `Concat[Fragments]` → `Deleted` → `Struct(FieldTable)` → mini-block / full-zip `LeafNode`s | Competitive benchmark vs. native `lance` reader on sparse `RowSet::Indices` random-access hydration, `FixedSizeList<f32, 1536>` vector skipping (`S5`), and late-materializing large blob columns via `IoIntent::Announce` + `Detach-on-Retain`. |
| **RocksDB / LSM `.sst`** *(Stretch)* | `Concat[SSTs]` → `Zoned(Index + Bloom)` → sorted key-block `LeafNode` (`probe_sorted`) | Multi-driver proof outside columnar analytics: showcases Driver 2 `SemiJoin` (`ZoneGallop` + block `probe_sorted`) and Driver 3 `Merge` (LSM compaction with zero-decode `PassthroughZone`) over `IoScheduler`. |

**Optional Post-v1 Vortex Layout Evolutions** (zero requirement for v1, clean plug-ins later): `VariantLayout` (typed shredded sub-layouts + per-path zone maps), optional `ElementIndex` sidecar on `ListPack` (1-RTT large-list element pruning), column-indexed `FileStatistics` FlatBuffer table, per-chunk uncompressed size metadata.

---

## 6. Complete Adversarial Red-Team Risk Register (`R1`–`R20`)

| ID | Sev | Domain | Verified Failure Mode (`vortex-data/vortex` refs) | Hardened Zero-Format-Change Fix |
|---|---|---|---|---|
| **R1** | **FATAL** | Concurrency | Worker 2 hitting `FlightTable`, empty `Frontier`, or budget stall has 0 local reads → ClickHouse hangs; DuckDB `native_io.rs` sleeps in `10ms` `Latch` loop; bolted `KeyStream` bloats `Scan`. | Shared Core + 3 Drivers (`Scan` 4-arm `Progress`, `SemiJoin` `ProbeProgress`, `Merge`); waiter-refcounted `FlightTable` (`vortex-io/src/segments/slot.rs:88`); epoch-checked `Waiter::register(waker)`. |
| **R2** | **FATAL** | Concurrency | Dense `seq: u64` breaks in `RowOrdered` under out-of-order `Scout`, 0-row pruned morsels lacking tombstones, micro-subdivision, and premature `AtomicRowLimit` decrements. | Key `OrderBuffer` by `Range<u64>`; RAII `SpanGuard` emits `Empty(Range<u64>)` on prune/drop; decrement `RowLimit` strictly at `next_expected_row`. |
| **R3** | **FATAL** | Budget | Budgeting arbitrary decompressed `ArrayRef`s (`CORE_2026_08_3` lacks uncompressed sizes — `vortex-file/src/tests.rs:1897`) creates cross-pool deadlocks; `32 × 4 MiB` per-worker floors deadlock small budgets. | **Relaxed Segment-Only `SegmentBudget`** (`in_use_bytes` + `cached_bytes`); Global Pioneer evicts cache; `Prefetch` declines `> 75%`; `Chunking::Aligned { max_rows }` caps huge runs. |
| **R4** | **FATAL** | Memory | Verified in `vortex-io/src/segments/read/request.rs:214`, `vortex-buffer/src/buffer.rs:490`, `vortex-cuda/src/device_buffer.rs:48`, unbounded `vortex-duckdb/src/exporter/cache.rs:19-33`, & `EntryState::Held` (`#12594`): retaining a 4 KiB slice pins 16 MiB! | **Detach-on-Retain** (`slice.len() * 4 < backing.capacity()`) before retaining in `EntryState::Held`, `SegmentCache`, or LRU-capped host caches; compact `VarBinView < 50%`. |
| **R5** | **FATAL** | Formats | Parquet lacks offsets/validity segments, `num_values != N_elem`, and `OffsetIndex` uses `0..N_parent`; ORC `RowIndex` seeks 10K-parent strides directly. | Keep `ListPack` for Vortex; add `ShreddedPack` (Parquet) and `OrcGroup` (`NestedNode`) strictly in `0..N_parent`, sharing Dremel offsets via `ColumnCache`. |
| **R6** | **FATAL** | Formats | `with_non_nan_guards` in `vortex-expr/src/stats/rewrite/builtins.rs:281-352` disables **100% of Parquet/ORC float pruning**; truncated strings, `±0.0`, `null_count > 0`, and `MAX` self-pruning corrupt results. | `CompareMode::Float` `falsify` without `NanCount` (`==, <, <=, >, >=` vs non-NaN) + `±0.0` widen; strict 4-part `ExactConstant` for `satisfy`; homogeneous extremal check for `MIN`/`MAX` self-prune. |
| **R7** | **FATAL** | Formats | Expanding data before `DELETES` corrupts `Summary::Exact`; loading all files' deletes OOMs; v2 pos-deletes span many files; eq-deletes are multi-GB anti-joins. | Two-phase `LazyNode::expand()` (`DELETES` metadata first), prune data before `DeleteSource`; pre-loaded `RowSet` or lazy `Evidence`; eq-deletes deferred (`Unsupported`/`Residual::AntiJoin`). |
| **R8** | **FATAL** | Formats | Postgres 225× sparse TIDs break `COUNT(*)`; `Buffer` pins block `VACUUM`; `ereport(ERROR)` `siglongjmp` skips Rust `Drop`; `LP_REDIRECT` double-counts HOT tuples. | `RowSpace::Sparse` + leaf-only `C_exists`; BRIN `BoundedMin`/`Max`; zero-pin-across-yield unpack under `CurrentResourceOwner` + lazy 18B `ToastRef` + parallel `WorkSource`. |
| **R9** | **FATAL** | SemiJoin | Overlapping files deadlock `KeyOrdered`; `Scout` resets across epochs; cross-batch dup keys break `FilterOnly`/`WithProbeOrdinal`; 1-key skew blows up `Frontier`. | Separate `SemiJoin` driver: RLE `KeyStream` (holds trailing run), persistent `FileCursor`, global `seek_hint`, lazy 4–16 `Lease`s, bounded wave `KeyOrdered`. |
| **R10** | **FATAL** | SemiJoin | `search_sorted` hardcodes `ASC+NULLS FIRST`; ALP stores `-0.0` in patches & dummy fill at patch slots; FoR subtracts without clamping; FSST isn't order-preserving! | Explicit `SortOrder` + null-only zone handling; ALP patch exclusion & `±0.0` patch probe; FoR range clamp; FSST sparse scalar or dense L1 decode to `VarBinView`. |
| **R11** | **FATAL** | Host Export | Mixed `ChunkedArray` inside `StructArray` hard-crashes `vortex-cuda` (`No CUDA kernel for encoding vortex.chunked`) & disables DuckDB `ReusableDict`. | `Chunking::Aligned`: local union of projected columns' chunk cuts within each macro-morsel eliminates nested `ChunkedArray`s. |
| **R12** | **FATAL** | Wide / IR | `try_join_all` polls $O(C^2)$; `vortex-scan/src/plan/optimize/mod.rs` forces 5,000 `VTable` plans in $O(C^2)$ restarts; eager `FileStatistics`; FlatBuffers limits; 5,000 CUDA streams. | Concrete `enum Plan` (no VTables), lazy `FieldTable` ($O(K)$), single-alloc `ReadBatch` ($O(1)$ wake), raised FlatBuffers limits, bounded CUDA stream pool. |
| **R13** | **HIGH** | Aggs | Vortex `SumV2` (`i64`, overflow→`NULL`) breaks DuckDB (`i128`), Spark ANSI, ClickHouse; `Min`/`Max` `skip_nans` breaks DuckDB/PG; `FIRST`/`LAST` (`vtable.rs:200`) non-commutative. | Parameterize `Sum` & `Min`/`Max` per host semantics (`Summary::{Exact, Fallback}`); wrap `FIRST`/`LAST` partials with `(row_ordinal, val)`. |
| **R14** | **HIGH** | Dict/Variant | Fallible pushdown to unreferenced `Dict` values crashes; `Shared` dict wrapper blocks `LIKE` kernels (`#12625`); mixed-shred `Variant` falls back to `execute_scalar` (`variant_get/mod.rs:182`). | Push only null-strict infallible single-col exprs to `Dict::values` + sparse-take `< D/16` + **`CanonicalSlots` (`#12625`)**; per-chunk `variant_get` before concat. |
| **R15** | **HIGH** | Concurrency | Two split atomics lose steals/double-claim; flat 2-bit zone grid breaks misaligned Parquet `ColumnIndex` pages. | Pack `(claimed_idx: u32, end_idx: u32)` in **ONE `AtomicU64` `Cursor` CAS** (Loom-verified); per-conjunct `RowSet` `Evidence`. |
| **R16** | **HIGH** | Outputs | Missing uncompressed sizes in `CORE_2026_08_3` allow 100 KiB `RunEnd`/Zstd compression bombs to allocate 655 MiB during export. | Slice compressed `ArrayRef`s to `Chunking::Aligned { max_rows }` (inspecting `RunEnd`/page headers) *before* canonicalization/export. |
| **R17** | **HIGH** | Formats | ORC 10K strides land mid-256 KiB compression block; sequential `StripeFooter → IndexStreams → Data` adds extra S3 RTTs. | 1-RTT coalesced `StripeFooter + IndexStreams`; extend stride span by `(+ blockSize + 3)` and cache decompressed blocks by `(ObjectId, stream_id, block_off)`. |
| **R18** | **HIGH** | Formats | Parquet chunks switch dict→plain mid-chunk; mapping Parquet `DELTA_BINARY_PACKED` onto FastLanes `DeltaArray` is structurally wrong. | Lower Parquet to `Plan::Dict` only when `encoding_stats` proves 100% dict; eagerly decode `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, nullable `PLAIN`. |
| **R19** | **MEDIUM** | I/O | `IoScheduler::Demand::seeds` FIFO lets prefetches starve Pioneer; `Instant::now()` inside core breaks deterministic tests. | Key `Demand::seeds` by `(Priority::{Pioneer, Demand, Prefetch}, seq)`; pass explicit `now_ns: u64` into `step()`; reuse `CoalesceConfig` + `IoLimits`. |
| **R20** | **MEDIUM** | State/RAII | Loose `bool`+`Option` flags hide illegal coroutine transitions; dropping `Worker` mid-lease leaks permits & hangs `RowOrdered`. | Enforce explicit `enum` state machines (`MorselState`, `ListReadState`, `SemiJoinState`, `MergeState`); `Worker::Drop` frees permits, `FlightTable` waiters, `IoScope`, and `Lease`s. |

---

## 7. `spiraldb/scandal` Repository Setup, Coding Standards, Benchmarking & `S0`–`S9` Gates

### 7.1 Workspace Structure & Tooling Config
Start cleanly with **2 crates** (`crates/scandal` + `crates/scandal-bench`) on Rust **Edition 2024**:

```text
scandal/
├── AGENTS.md                       # Enforced invariants (zero VTables, zero naked pub fns, explicit state enums)
├── Cargo.toml                      # Workspace members, shared lints & profiles (incl. samply & bench_assert)
├── rustfmt.toml                    # Edition 2024, StdExternalCrate imports, Item granularity
├── clippy.toml                     # Disallows std HashMap/HashSet, std Mutex/RwLock, Result::and, available_parallelism
├── crates/
│   ├── scandal/
│   │   ├── Cargo.toml              # features: default=[], vortex, parquet, orc, iceberg, postgres, loom
│   │   ├── benches/                # Tier-0 Divan pure-kernel microbenches
│   │   │   ├── row_set.rs
│   │   │   ├── sorted_probe.rs     # ALP, FoR, FSST, RunEnd, Dict binary/gallop kernels
│   │   │   ├── loser_tree.rs
│   │   │   ├── coalesce.rs
│   │   │   └── scheduler.rs
│   │   └── src/
│   │       ├── lib.rs              # Types + 6 plug-in traits ONLY (zero naked pub fns!)
│   │       ├── plan/               # enum Plan + dict.rs + zoned.rs + traits
│   │       ├── compile/            # conjunct split (falsify/satisfy/eval), ColMask, Blueprint
│   │       ├── kernel/             # Pure sync zero-I/O kernels: row_set, gallop, probe, key_runs, loser_tree, evidence, cursor, coalesce
│   │       ├── io/                 # Owned hardened IoScheduler, IoSession, IoScope, Coalescer, ReadBatch
│   │       ├── budget/             # SegmentBudget (in_use_bytes, cached_bytes, Pioneer, Detach-on-Retain)
│   │       ├── sync/               # FlightTable, Waiter, OrderBuffer, SpanGuard
│   │       ├── morsel/             # MorselRunner + explicit MorselState / ListReadState enums
│   │       ├── scan/               # Driver 1: Scan (0..N Frontier, DynamicFilter, 4-arm Progress)
│   │       ├── semi_join/          # Driver 2: SemiJoin (KeyStream, FileCursor, ProbeProgress)
│   │       ├── merge/              # Driver 3: Merge (K-way LoserTree + disjoint pass-through)
│   │       ├── split/              # Splitter (explicit SplitState -> Vec<Split>)
│   │       └── formats/            # Feature-gated: vortex, parquet, orc, iceberg, postgres
│   └── scandal-bench/
│       ├── Cargo.toml
│       ├── src/
│       │   ├── sim_s3.rs           # Virtual-clock GET/byte amplification assertions
│       │   ├── throttled_store.rs  # Arc<dyn ObjectStore> (TTFB + bandwidth cap) shared apples-to-apples
│       │   ├── gen.rs              # Coarse low-SF dataset generator (Parquet Zstd-3 + 64K dict + Vortex)
│       │   └── lib.rs
│       └── benches/                # Standalone reader head-to-head benches (no host query engines!)
│           ├── standalone_vs_native.rs # vs parquet-rs, vortex-file, orc-rust, iceberg-rust
│           └── sim_cloud.rs        # Deterministic S3 & toxiproxy latency, coalescing, LIMIT, SemiJoin
├── scripts/
│   └── toxiproxy.sh                # Local HTTP Range / S3 server behind toxiproxy latency/jitter/faults
└── .github/workflows/ci.yml        # fmt, clippy -D warnings, nextest, Loom, Divan compile check
```

**Workspace Config Snippets (Aligned with Vortex)**:
- **`rustfmt.toml`**: `style_edition = "2024"`, `group_imports = "StdExternalCrate"`, `imports_granularity = "Item"`, `use_field_init_shorthand = true`, `normalize_comments = true`.
- **`Cargo.toml` Profiles**: `[profile.release]` (`codegen-units = 1`, `lto = "thin"`), `[profile.bench]`, `[profile.samply]` (`inherits = "release"`, `codegen-units = 1`, `debug = "full"`, `lto = false`), `[profile.bench_assert]` (`inherits = "bench"`, `debug-assertions = true`).
- **`clippy.toml` & `[workspace.lints.clippy]`**: Disallow `std::collections::{HashMap, HashSet}` (use fast `ahash`/`rustc-hash`/`vortex_utils::aliases`), `std::sync::{Mutex, RwLock}` (use `parking_lot`), `std::result::Result::and`, `std::thread::available_parallelism`; deny `unwrap_used`, `expect_used`, `panic`, `clone_on_ref_ptr`, `redundant_clone`, `cast_possible_truncation`, `tests_outside_test_module`.

### 7.2 Enforced Coding Standards (`AGENTS.md`)
1. **Concrete `enum Plan` + 6 Plug-In Traits ONLY**: Never introduce VTables, downcast registries, or traits for internal structs (`Scan`, `MorselRunner`, `SegmentBudget`, `RowSet`, etc.).
2. **No Naked Public Functions**: All public functionality belongs on an `impl Type` block.
3. **Explicit State Machine `enum`s Only**: All phase state lives inside variant payloads transitioned by exhaustive `match`.
4. **Isolated Pure `kernel/` Modules**: Every bitset, binary-search, compression-probe, loser-tree, and coalescing algorithm sits in synchronous zero-I/O code in `crates/scandal/src/kernel/` for direct differential testing and Divan benchmarking.
5. **High-Signal Testing Only (Zero Superfluous Tests)**: Ban trivial getter tests, mock tautologies, and duplicate happy-path cases. Require: (a) differential property tests on `kernel/` against brute-force oracles across skewed selectivities (`0%`, `0.1%`, `50%`, `99.9%`, `100%`), (b) explicit state-machine + `S0`–`S9` edge-case fault tests, and (c) Loom tests for `Cursor`, `FlightTable`, and `Waiter`.
6. **File Hygiene**: ~150–400 LOC files, module-level `use` imports only, promote `foo.rs` to `foo/mod.rs` + `foo/tests.rs` as tests grow.

### 7.3 Standalone Native-Reader Benchmarking & 3-Rung Object-Store Ladder
Keep host query engines **completely out of the loop** until `scandal` standalone clearly beats native Rust readers emitting Arrow `RecordBatch`es:

| Format | Standalone Native Opponent | Why `vortex-scandal` Wins (Especially on Object Storage) |
|---|---|---|
| **Parquet** | **`parquet-rs`** (`ParquetRecordBatchStreamBuilder` + `RowFilter` + page index) | Cross-RG/cross-file `IoScheduler` + `IoIntent::Announce`; dynamic EWMA conjunct reordering + `satisfy` (`CompareMode::Float` pruning without `NanCount`); 0-I/O `Summary::Exact`; shared Dremel offsets via `ColumnCache`; intra-file `Cursor` Bisect-on-Steal. |
| **Vortex** | **`vortex-file` V1 & V2** | `ReadBatch` ($O(1)$ wake), `CanonicalSlots` without dict-blocking overhead, `SegmentBudget` Pioneer + Detach-on-Retain, concrete `enum Plan`. |
| **ORC** | **`orc-rust`** | 1-RTT coalesced `StripeFooter + IndexStreams`, 256 KiB aligned block cache, dynamic conjuncts. |
| **Iceberg** | **`iceberg-rust`** | Metadata-first `DELETES` expand → 0 delete I/O on pruned data files; single-pass `SemiJoin` extraction over multi-file v2 pos-deletes. |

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
| **S6** | **Iceberg Pos-Deletes & Eq-Reject** | 0.01%–99% positional deletes (pre-loaded `RowSet` vs lazy post-pruning `DeleteSource`) + multi-file v2 pos-deletes + v2 equality delete manifest detection | Pruned data files issue 0 delete I/O; 1 read per v2 pos-delete file; clean `Unsupported`/`Residual::AntiJoin` on eq deletes. |
| **S7** | **Mixed Formats & Semantics** | Single query spanning Vortex + Parquet (truncated strings, NaNs, dict fallback, no `OffsetIndex`) + ORC (256 KiB blocks) | Bit-identical aggregate semantics across DuckDB/DataFusion/ClickHouse/Postgres configs. |
| **S8** | **S3, `toxiproxy`, `LIMIT` & `SemiJoin`** | `ThrottledObjectStore` & `toxiproxy` (`reset_peer` + 50ms TTFB), `LIMIT 100` (`RowOrdered`), `DynamicFilter`, Driver 2 `SemiJoin` (dup runs, ALP `-0.0`, FoR, FSST) | Minimal `PhysicalRead`s via `CoalesceConfig`; exact `RowOrdered` `LIMIT`; 0 false positives/negatives in `CompressedProbe`. |
| **S9** | **Slice Pinning & RunEnd Caps** | 655 MiB `RunEnd`/Zstd + 4,000× `ByteBuffer`/`EntryState::Held` slice pinning + mixed `ChunkedArray` export | Cached/held bytes strictly `<= SegmentBudget + 1 Pioneer`; 0 pinned 16 MiB backings; 0 nested `ChunkedArray`s under `Chunking::Aligned`. |

### 7.6 Phased Implementation Roadmap on `develop`
1. **Phase 0 (Foundation & Kernel Chaos)**: Workspace setup, `AGENTS.md`, `rustfmt.toml`, `clippy.toml`, `enum Plan` + 6 traits, `kernel/` (`RowSet`, `ZoneGallop`, `CompressedProbe`, `KeyRunEncoder`, `LoserTree`, `Evidence`, `Cursor`, `Coalescer`), `IoScheduler` + `SegmentBudget`, `MorselRunner`, Driver 1 (`Scan`), Loom `S0`, `divan` microbenches, `SimObjectStore`, and `ThrottledObjectStore`.
2. **Phase 1 (Beat `parquet-rs` & `vortex-file` Standalone)**: `vortex` & `parquet` (`ParquetColumnChunk`, `ShreddedPack`, `Plan::Dict`, float/string stats), `Chunking::Aligned`, standalone coarse head-to-head (`TPC-H SF=0.1`, `ClickBench 1M`, `StatPopGen 5K`, 1K-col wide, mixed `Variant`) across NVMe, `ThrottledObjectStore`, and `toxiproxy`.
3. **Phase 2 (Driver 2 `SemiJoin` + Iceberg Pos-Deletes & ORC Standalone)**: `SemiJoin`, Iceberg v2/v3 positional deletes (vs `iceberg-rust`), ORC (`OrcGroup` vs `orc-rust`), Tier-2 full-scale standalone validation.
4. **Phase 3 (Host Engine Drivers, PostgreSQL & Driver 3 `Merge`)**: Wire DuckDB / DataFusion / ClickHouse / CUDA host drivers once standalone wins, add PostgreSQL (`RowSpace::Sparse`, zero-pin unpack, `ToastRef`), and add `Merge` (key-only `LoserTree` + disjoint zone pass-through).
5. **Stretch Goals (Competitive & Multi-Driver Showcase)**: Add **Lance v2** (head-to-head vs. native `lance` on sparse `RowSet::Indices` vector/blob hydration and late materialization) and **RocksDB / LSM `.sst`** (showcasing Driver 2 `SemiJoin` + Driver 3 `Merge` zero-decode `PassthroughZone` on a non-columnar sorted key-value format).
