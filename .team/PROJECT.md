# Project: vortex-scandal

> Shared-core, sans-IO columnar access engine (`enum Plan` + 6 plug-in traits) targeting standalone native-reader performance parity/superiority (`parquet-rs`, `vortex-file`, and Phase 2 `orc-rust`/`iceberg-rust`), implemented in `/home/antigravity/gatesn/scandal` on branch `develop` (DCO `-s` sign-off: `Nicholas Gates <1928052+gatesn@users.noreply.github.com>`).
> **Coordination Note**: Teamwork metadata (`PROJECT.md`, `TEST_INFRA.md`, `TEST_READY.md`, and subagent folders) lives under `/home/antigravity/.agents/teamwork/` so `/home/antigravity/gatesn/scandal` stays clean of agent coordination files. Repo-facing `AGENTS.md` and `docs/DESIGN.md` live inside `/home/antigravity/gatesn/scandal`.

## Architecture

### Core Principles & Locked Decisions
1. **Shared Core (~85%) + 3 Finite Drivers**:
   - **Driver 1 `Scan`** *(Phase 0–1 primary focus)*: Ordinal `0..N` `Frontier` (`Scout` back / pruned `Lease` front), single-`AtomicU64` `Cursor` Bisect-on-Steal, advisory non-blocking `DynamicFilter` (`ArcSwap` + `gen: u64`), interval `OrderBuffer` + RAII `SpanGuard` + contiguous `RowLimit`, 4-arm `Progress::{Batch, Yield, Blocked(Waiter), Done}`, plus `Scan::splitter(plan, n)` -> `Splitter`.
   - **Driver 2 `SemiJoin`** *(Phase 0 contract/core proof -> Phase 2 full execution)*: Sorted `KeyStream` (`KeyRunEncoder` RLE + held trailing run), persistent `FileCursor`, `ZoneGallop`, `LeafNode::probe_sorted`, global `seek_hint`, 5-arm `ProbeProgress::{Batch, Yield, NeedKeys { seek_hint }, Blocked(Waiter), Done}`.
   - **Driver 3 `Merge`** *(Phase 0 contract/core proof -> Phase 3 / continuation)*: $K$ synchronized cursors, key-only `LoserTree` (`KeepAll`, `LastWriteWins`, `Combine`), disjoint zero-decode `PassthroughZone`, 5-arm `MergeProgress::{PassthroughZone, Batch, Yield, Blocked(Waiter), Done}`.
2. **Concrete `enum Plan` + 6 Plain Dyn-Compatible Traits ONLY**: Zero `VTable`s, zero `PlanSlots`, zero downcast registries, zero traits on internal structs (`Scan`, `MorselRunner`, `SegmentBudget`, `RowSet`, etc.).
3. **Zero Naked Public Functions**: Zero module-level `pub fn foo(...)` anywhere in `crates/scandal` (`lib.rs` exports types, enums, and the 6 traits only; all public entry points are inherent constructors/methods on owning structs/enums).
4. **Explicit `enum` State Machines Only**: `WorkerState`, `MorselState`, `ListReadState`, `FlightState`, `SemiJoinState`, `MergeState`, `SplitState` transitioned via exhaustive `match` (zero loose `bool` + `Option<T>` flag combos).
5. **Sans-IO Execution Core**: Async `BoxFuture`s inside `LazyNode`/`ZoneSource`/`NestedNode`/`DeleteSource` are state-machine sugar only; zero syscalls, blocking locks across waits, runtime spawns, or `Instant::now()` inside core (explicit `now_ns: u64` passed into `step()`).
6. **Pinned Vortex `abf3b3aaf` & Owned Components**:
   - Pin `vortex-*` git crates to `vortex-data/vortex` rev `abf3b3aaf7e5978f3d8700039669816aadf6632a` with `default-features = false` (avoiding `wasm-bindgen`). Use `CARGO_NET_GIT_FETCH_WITH_CLI=true` for git fetch.
   - `vortex-dtype` and `vortex-scalar` do NOT exist as standalone crates in `abf3b3aaf`; use `vortex_array::{dtype, scalar}`.
   - Omit `parking_lot`'s `nightly` feature on stable `rustc 1.100.0`.
   - **Own hardened `IoScheduler` inside `scandal::io`** (PR `#12594` is unmerged): `ObjectSpec`, `ByteRead`, `IoSession`, `IoScope`, `ReadBatch` ($O(1)$ wake), `(Priority::{Pioneer, Demand, Prefetch}, seq)` `Demand::seeds`, `IoLimits`, and **Detach-on-Retain** (`slice_len * 4 < parent_len`) executed inside `scandal::io` when slicing coalesced physical read buffers into `EntryState::Held` / `SegmentCache` (since `vortex_buffer::Buffer::backing` is `pub(crate)`).
   - **Own `CanonicalSlots` inside `scandal`** (PR `#12625` is unmerged): keyed by `ShareId` / `ArrayRef::addr()` at `scandal`'s `EvalCx` / `Plan::Dict` / `ColumnCache` boundary, running compressed `ScalarFn` kernels (`execute_parent`) directly on bare `values` before consulting/caching canonical `values`.
   - **Relaxed Segment-Only `SegmentBudget`**: Track ONLY `in_use_bytes + cached_bytes` for raw segments; Global Pioneer (lowest `(row_start, depth)`) evicts `cached_bytes` and can overshoot; `Prefetch` declines `> 75%`; `Chunking::Aligned { max_rows }` slices giant `RunEnd`/compressed runs before canonicalization.
7. **Tooling & Verification Efficiency**:
   - Stable `rustfmt.toml` (`style_edition = "2024"`, `use_field_init_shorthand = true`; omit nightly options `group_imports`/`imports_granularity`/`normalize_comments` which warn/fail on `rustfmt 1.11.0-stable`).
   - Do NOT configure `-fuse-ld=mold` or `-fuse-ld=lld` in `.cargo/config.toml` (not installed in VM); keep `-C force-frame-pointers=yes` if helpful.
   - Configure `clippy.toml` and `[workspace.lints.clippy]` for CI parity, but **skip local `cargo clippy` runs** and avoid superfluous getter/boilerplate unit tests; invest testing in `kernel/` differential property tests (`0%..100%`), Loom `S0` checks, `S0`–`S9` chaos/stress gates, and Divan / standalone benchmarks (`cargo test` / `cargo bench`; use `valgrind --tool=cachegrind` + `cg_annotate` for CPU/cache profiling; build/use Go or Rust fault proxy for Rung-2 since `toxiproxy`/`samply`/`nextest` are not preinstalled).
   - Defer Phase 3 host engine drivers (DuckDB, DataFusion, ClickHouse, CUDA) and PostgreSQL (`RowSpace::Sparse` hooks already supported in core IR) until standalone wins.

### Data Flow (5-Stage Pipeline)
1. **Stage 1 (`compile/`)**: Split filter -> conjuncts `[C_0..C_{m-1}]` -> compile symbolic `falsify(C_i)` (with IEEE-754 `CompareMode::Float` without `NanCount` + `±0.0` widen), strict 4-part `satisfy(C_i)` (`ExactConstant`), and `eval(C_i)` + $O(K)$ `ColMask`s + `Dict` pushdown rules -> immutable `CompiledQuery`/`Blueprint`.
2. **Stage 2 (`plan/` + `formats/`)**: Top-down subtree pruning (`FieldTable::fields(&total_cols)` $O(K)$ on 10K-col tables; `Zoned` split; `Dict` `Struct` projection pushdown into `values`; two-phase `LazyNode::expand()` reading `DELETES` metadata before data).
3. **Stage 3 (`scan/` + `sync/`)**: `Frontier` (`Scout` back / pruned `Lease` front) + `Cursor` (`AtomicU64` Bisect-on-Steal, locked on `SeekGranularity::RowGroup`) + `OrderBuffer` (`Range<u64>`, RAII `SpanGuard`, `RowLimit`).
4. **Stage 4 (`morsel/` + `io/` + `budget/`)**: `MorselRunner` checks per-conjunct `RowSet` `Evidence` (+ `DynamicFilter.gen`), applies `DeleteSource`, tries 0-I/O `ZoneSource::eval_aggregate`, orders `Unknown` conjuncts by EWMA `cost / selectivity` (`(conjunct_id, shape_hash)`), stages `ReadBatch` (`Fetch` + `Announce`) in `IoSession`, evaluates via `CanonicalSlots` + `ColumnCache`, sinks projection/aggregates under `Chunking`.
5. **Stage 5 (Formats & Benchmarks)**: Unmodified Vortex (`core2025.05+`), Parquet (v1/v2 with `ParquetMetaDataPushDecoder` + `ParquetPushDecoder` + `ShreddedPack` + `StatisticsConverter` guards), and Phase 2 Iceberg v2/v3 pos-deletes + ORC (`OrcGroup`) emitting Arrow `RecordBatch` / Vortex `ArrayRef`.

## Code Layout

```text
/home/antigravity/gatesn/scandal/
├── AGENTS.md                       # Enforced invariants (zero VTables, zero naked pub fns, explicit state enums)
├── Cargo.toml                      # Workspace (crates/scandal, crates/scandal-bench), profiles (release, bench, samply, bench_assert), lints
├── .cargo/config.toml              # Unix frame pointers (NO -fuse-ld=mold!)
├── rustfmt.toml                    # Stable Edition 2024 formatting options
├── clippy.toml                     # Disallowed std types/methods for CI parity
├── docs/DESIGN.md                  # Copy of /home/antigravity/vortex_scandal_complete_design.md
├── scripts/toxiproxy.sh            # Rung-2 local HTTP Range server + TCP/HTTP fault/latency proxy harness
├── .github/workflows/ci.yml        # fmt, clippy -D warnings, test, loom, divan compile check
└── crates/
    ├── scandal/
    │   ├── Cargo.toml              # features: default=[], vortex, parquet, orc, iceberg, postgres, loom
    │   ├── benches/                # Tier-0 Divan pure-kernel & scheduler microbenches
    │   │   ├── row_set.rs
    │   │   ├── sorted_probe.rs
    │   │   ├── loser_tree.rs
    │   │   ├── coalesce.rs
    │   │   └── scheduler.rs
    │   ├── tests/                  # S0-S9 integration & Loom chaos tests
    │   └── src/
    │       ├── lib.rs              # Re-exports public types, enums & 6 plug-in traits ONLY (zero naked pub fns!)
    │       ├── plan/               # mod.rs, dict.rs, zoned.rs, traits.rs (RowSpace, Chunking, Plan, 6 traits, descriptors)
    │       ├── compile/            # mod.rs, conjunct.rs, stats_expr.rs, dict_pushdown.rs, mask.rs, blueprint.rs
    │       ├── kernel/             # mod.rs, row_set.rs, evidence.rs, cursor.rs, coalesce.rs, gallop.rs, probe.rs, key_runs.rs, loser_tree.rs
    │       ├── io/                 # mod.rs, scheduler.rs, session.rs, scope.rs, read_batch.rs, object.rs, types.rs
    │       ├── budget/             # mod.rs, segment_budget.rs, segment_cache.rs
    │       ├── sync/               # mod.rs, waiter.rs, flight.rs, order_buffer.rs
    │       ├── morsel/             # mod.rs, runner.rs, state.rs, col_cache.rs, canonical_slots.rs, chunking.rs, list_pack.rs, agg.rs
    │       ├── scan/               # mod.rs, driver.rs, frontier.rs, dynamic_filter.rs, worker.rs
    │       ├── split/              # mod.rs, splitter.rs
    │       ├── semi_join/          # mod.rs, driver.rs, key_stream.rs, file_cursor.rs, state.rs
    │       ├── merge/              # mod.rs, driver.rs, state.rs
    │       └── formats/            # mod.rs, vortex/{mod,stats,field_table,list_pack,variant,leaf}.rs, parquet/{mod,metadata,stats,bloom,chunk,shredded_pack}.rs, orc/, iceberg/, postgres/ (feature-gated)
    └── scandal-bench/
        ├── Cargo.toml              # Standalone bench & dataset harness (parquet-rs, vortex-file)
        ├── src/
        │   ├── lib.rs
        │   ├── sim_s3.rs           # SimObjectStore (virtual clock, GET/byte amp assertions)
        │   ├── throttled_store.rs  # ThrottledObjectStore (Arc<dyn ObjectStore>: TTFB + token-bucket BW)
        │   └── gen.rs              # Coarse Tier-1 & chaos fixture generator (TPC-H SF=0.1, ClickBench 1M, StatPopGen 5K, 1K-col, Variant, S1-S9)
        └── benches/
            ├── standalone_vs_native.rs  # Head-to-head vs parquet-rs & vortex-file V1/V2
            └── sim_cloud.rs             # Deterministic S3 & Rung-2 latency/coalescing/LIMIT/SemiJoin
```

## Feature Inventory

Every Survey feature (`Survey 1 F1–F57`) is mapped cleanly below; **zero unassigned features**.

| # | Feature | Description (incl. Survey `F1–F57` & `R1–R20` coverage) | Milestone | Source |
|---|---|---|---|---|
| **F1** | Workspace, Tooling, `develop` Git & Public Surface | Init `gatesn/scandal` on `develop` (DCO `-s`); workspace `Cargo.toml` (Edition 2024, resolver 3, pinned Vortex `abf3b3aaf` `default-features=false`, `vortex_array::{dtype,scalar}`, `arrow-*`/`parquet` `60.2.0`, `object_store` `0.14.2`, `parking_lot` w/o `nightly`), profiles, `.cargo/config.toml` (no `mold`), stable `rustfmt.toml`, `clippy.toml`, `AGENTS.md`, `docs/DESIGN.md`, `ci.yml`, zero naked `pub fn`s in `lib.rs` (Survey `F1–F6`). | `M0` | ORIG_REQ; Design §0, §7.1–7.2; Survey 1–3 |
| **F2** | Concrete `enum Plan` & Six Plug-In Traits IR | `RowSpace::{Dense, Sparse}`, `Chunking::{Aligned, Unaligned}`, 8-variant `enum Plan`, 6 dyn-compatible traits (`LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource`), descriptor types, `Zoned` sub-plan splitting & `Dict` struct pushdown helpers (Survey `F7–F11`; `R5,R7,R8,R12`). | `M0` | Design §0.4, §2.1, §3.2 |
| **F3** | Pure Sync Selection & Ordering Kernels | 6-variant hybrid `RowSet` + $O(\log R)$ `slice_to_mask`, per-conjunct `RowSet` `Evidence` + `DynamicFilter.gen`, `#[repr(align(64))]` single-`AtomicU64` `Cursor` (RowGroup lock), bidirectional aligned `Coalescer`, + Tier-0 Divan benches `row_set`, `coalesce` (Survey `F18–F21`, `F52`; `R15,S0,S5`). | `M0` | Design §2.2, §3.3–3.4, §4.1, §7.1, §7.4 |
| **F4** | Pure Sync Sorted & Merge Kernels | `ZoneGallop`, `CompressedProbe` (`SortOrder`, null-only zones, `ALP` patch exclusion + `±0.0`, `FoR` clamp, `FSST` sparse/L1 `VarBinView`, `Dict`/`RunEnd`/`BitPacked`), `KeyRunEncoder`, $K$-way `LoserTree` (`KeepAll`/`LastWriteWins`/`Combine` + passthrough), + Tier-0 Divan benches `sorted_probe`, `loser_tree` (Survey `F22–F25`, `F52`; `R9,R10,S8`). | `M0` | Design §1, §3.5, §7.1 |
| **F5** | Query Compilation & Symbolic Stat Pruning | Conjunct split, $O(K)$ `ColMask`, 3-form `falsify`/`satisfy`/`eval` (incl. `falsify(A OR B)` & `Sparse` `C_exists`), `CompareMode::Float` pruning without `NanCount` + `±0.0` widen, strict 4-part `ExactConstant`, null-strict infallible `Plan::Dict` pushdown rules, `Blueprint`/`CompiledQuery` (Survey `F12–F17`; `R6,R12,R14`). | `M0` | Design §3.1–3.2 |
| **F6** | Hardened Sans-IO `IoScheduler`, `IoSession`, `IoScope` & `ReadBatch` | Owned `scandal::io`: `ObjectSpec`, `ObjectShard`, packed `PhysicalReadId`, `ByteRead`, `IoIntent::{Fetch, Prefetch, Announce}`, swap-buffer `IoSession` + batched `deliver()`, RAII `IoScope`, Detach-on-Retain (`slice_len * 4 < parent_len`) in `scandal::io` when slicing coalesced reads into `EntryState::Held`/`SegmentCache`, `(Priority::{Pioneer, Demand, Prefetch}, seq)` seeds + `IoLimits`, single-alloc `ReadBatch` ($O(1)$ wake), `scheduler` Divan bench, `SimObjectStore` (Survey `F26–F30`, `F52`, `F53`; `R4,R12,R19,S2,S9`). | `M1` | Design §0.2, §4.1–4.2; PR `#12594`; Survey 2–3 |
| **F7** | Relaxed Segment-Only `SegmentBudget` & `SegmentCache` | Tracks ONLY `in_use_bytes + cached_bytes` for raw segments; Global Pioneer (lowest `(row_start, depth)`) evicts `cached_bytes` and can overshoot; `Prefetch` declines `> 75%`; LRU `SegmentCache` storing detached segments (Survey `F31`; `R3,R4,S0,S9`). | `M1` | Design §0.7, §4.2 |
| **F8** | Concurrency & Ordered Delivery (`Waiter`, `FlightTable`, `OrderBuffer`) | Epoch-checked `Waiter::register`, waiter-refcounted `FlightTable` (with initiator-abort handling), `Range<u64>` `OrderBuffer` + RAII `SpanGuard` (`Empty(Range<u64>)`) + contiguous `RowLimit` (`speculative_cutoff_row` + `next_expected_row` decrement), Loom `S0` + tight `2 MiB` 16-worker chaos (Survey `F32–F34`, `S0`; `R1,R2,R15,R20`). | `M1` | Design §2.3, §3.3, §4.1, §7.5 |
| **F9** | `MorselRunner`, `ColumnCache`, `CanonicalSlots`, `Chunking` & `ListPack` | Explicit `MorselState`/`ListReadState` enums, 5-stage adaptive loop with EWMA `(conjunct_id, shape_hash)` ordering, `(ColId, RowSet)` `ColumnCache`, owned `CanonicalSlots` (`ArrayRef::addr()` + `ShareId`) + `< D/16` sparse-take + 0-`codes` short-circuit, `Chunking::Aligned` (local union cuts + `RunEnd`/page cap) & `Unaligned`, `ListPack` Small/Large/Giant + Unnest-and-Broadcast + cross-domain list pruning (Survey `F35–F40`; `R5,R11,R14,R16,R20`). | `M2` | Design §2.3, §3.2, §3.4; PR `#12625`; Survey 2–3 |
| **F10** | Parameterized Pushdown Aggregates & `Worker::Drop` RAII | `SUM(accum_type, overflow, empty, nan_policy)`, `MIN/MAX(FloatOrder)` with single-col extremal self-prune, `FIRST/LAST` `(row_ordinal, val)`, `GROUP BY` (`null_code` + `-0.0 -> +0.0`), `Dict` 0-`codes` aggs & `D`-histogram; `Worker::Drop` deterministic release of permits, `FlightTable` waiters, `IoScope`, and `Lease`/`SpanGuard` (Survey `F41–F42`; `R13,R20`). | `M2` | Design §3.2, §3.5, `R13`, `R20` |
| **F11** | Driver 1 `Scan` (`Frontier`, `DynamicFilter`), `Splitter` & `ThrottledObjectStore` | `Scan::open`, `Frontier` (`Scout` back / pruned `Lease` front), `Worker::step(now_ns)` -> `Progress`, `OrderMode::{Unordered, WorkerOrdered, RowOrdered}`, `DynamicFilter` (`ArcSwap` + `gen: u64`), point-lookup `RowSet::{Indices, Bitmap}`, `Scan::splitter(plan, n)` -> `Splitter` (`SplitState`, `SplitProgress`), `ThrottledObjectStore` (Survey `F43–F45`, `F53`; `R1,R2,R19`). | `M2` | Design §1, §2.3, §3.3, §7.3 |
| **F12** | Multi-Driver Core Proof: `SemiJoin` & `Merge` Drivers | Compile-ready contracts & working drivers over shared core (`Plan` + 6 traits + `kernel/` + `MorselRunner`): `SemiJoin` (`open`, `push_keys`/`finish_keys`, `ProbeProgress`, `SemiJoinState`, persistent `FileCursor`, global `seek_hint`, 4–16 lazy `Lease`s, `KeyOrdered`) and `Merge` (`open`, `step`, `MergeProgress::{PassthroughZone, Batch, Yield, Blocked, Done}`, `MergeState`, `MergePolicy`), proved on in-memory/Vortex sorted `Plan`s in `M2` and full file E2E in `M5` (Survey `F46`; `R1,R9,R10,S8`). | `M2` (`M5` full) | Design §1, §2.3, §3.5; ORIG_REQ |
| **F13** | Vortex (`core2025.05+`) Format Lowering | Lowers Vortex files onto `Plan::Zoned / Struct(FieldTable) / Dict / ListPack / VariantFlatLeaf / LeafNode`: $O(K)$ lazy `FileStatistics`, raised FlatBuffers `VerifierOptions`, per-chunk `variant_get` before `Chunked(Variant)` concat (>32 dicts), `Chunking::Aligned`, Arrow `RecordBatch` + Vortex `ArrayRef` export (Survey `F47`; `R11,R12,R14,S1–S5,S9`). | `M3` | Design §5; Survey 3 |
| **F14** | Parquet (v1/v2) Format Lowering & `ShreddedPack` | Sans-IO two-phase `ParquetMetaDataPushDecoder` + `ParquetPushDecoder` driven via `scandal::io` (`PushBuffers` exact non-coalesced `Range<u64>` slicing); `StatisticsConverter` (`missing_null_counts_as_zero(false)`, `column_orders`, `old_format`/`±0.0`/`NaN`/empty-`OffsetIndex` guards); `Sbbf`/`ArrowSbbf`; `Plan::Dict` gated on `page_encoding_stats` 100% dict; `SeekGranularity::RowGroup` when `OffsetIndex` absent; eager decode (`DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, nullable `PLAIN`); `ShreddedPack` (`0..N_parent`, shared Dremel offsets/validity across 50 leaves, `FixedSizeList` skip); `variant_experimental` + `arrow_canonical_extension_types` (Survey `F48–F50`; `R5,R6,R15,R18,S1–S5,S7`). | `M3` | Design §5; Survey 3 |
| **F15** | Tier-1 Dataset Gen & Standalone Head-to-Head Benchmarks | `gen.rs` (TPC-H SF=0.1, ClickBench 1M, StatPopGen 5K, 1K-col wide, mixed `Variant`, `S1–S5`/`S7`/`S9` fixtures); `standalone_vs_native.rs` (`scandal` vs `parquet-rs` `ParquetRecordBatchStreamBuilder`+`RowFilter`+page index & `vortex-file` V1 + V2 `ScanFile` on NVMe and `ThrottledObjectStore`); `sim_cloud.rs`; profiling & optimization until `scandal` matches/beats opponents (Survey `F54–F55`). | `M4` | Design §0.3, §7.1, §7.3; Survey 3 |
| **F16** | Rung-2 Network Fault Proxy & Cachegrind Profiling (`S8`) | `scripts/toxiproxy.sh` (local HTTP Range server behind latency/jitter/BW/`reset_peer`/`timeout` proxy built/adapted cleanly with Go `1.24.3` or Rust proxy since `toxiproxy` binary is absent); `valgrind --tool=cachegrind --cache-sim=yes --branch-sim=yes` + `cg_annotate` profiling pass; `S8` recovery + `LIMIT 100` + `DynamicFilter` (Survey `F56`, `F57` Rung-2/`S8`). | `M4` | Design §7.1, §7.3–7.5; Survey 2 |
| **F17** | Phase 2 Format Extensions: Iceberg Pos-Deletes (`S6`) & ORC (`OrcGroup`) | `formats/iceberg` (`Lazy(Snapshot)` metadata-first `DELETES` expand -> prune data -> pre-loaded `RowSet` / lazy `DeleteSource`, v3 Puffin DV 8B+CRC-32, v2 pos-delete `SemiJoin`, v3 `initial-default` null-parent masking, eq-deletes rejected with `Unsupported`/`Residual::AntiJoin`, `S6`); `formats/orc` (`Concat[Stripes] -> Zoned(10K RowIndex) -> OrcGroup`, 1-RTT `StripeFooter+IndexStreams`, `(+ blockSize + 3)` span + detached `(ObjectId, stream_id, block_off)` `SegmentCache`, `S7-ORC`); optional `scandal-bench` Arrow-bridged `orc-rust`/`iceberg-rust` compare. *(Phase 3 host engines & PG explicitly deferred per D6)* (Survey `F51`; `R7,R17,S6,S7`). | `M5` | Design §0.8, §5, §7.6; Survey 2 |
| **F18** | Adversarial Stress/Chaos Gates (`S0–S9`) & Full E2E Tiers 1–5 | `S0` Loom & tight budget (`M1`), `S1–S5`/`S7`/`S9` format & memory chaos (`M3`/`M4`), `S8` Rung-2/SemiJoin (`M4`/`M5`), `S6` Iceberg (`M5`), culminating in **Final Milestone**: 100% E2E pass across Tiers 1–4 (`TEST_READY.md`) + Tier 5 Challenger-initiated white-box coverage hardening (Survey `F57`). | `M6` (incremental `M1–M5`) | Design §7.2.5, §7.5, Dual Track |

## Milestones

> Target: 7 milestones (`M0`–`M6`), each delegated to a sub-orchestrator (compound milestones decompose recursively per Step 1 -> 2A). Commit with DCO `-s` and push to `origin/develop` upon every milestone gate pass.

| # | Name | Scope | Dependencies | Status |
|---|---|---|---|---|
| **M0** | Foundation Bootstrap, Core IR, Kernels & Query Compiler *(compound)* | `F1–F5`: Init `develop` branch + workspace + `AGENTS.md` + `docs/DESIGN.md` + `enum Plan` + 6 traits (`M0a`); `kernel/` + `compile/` + 4 pure-kernel Divan benches + differential prop tests (`M0b`). | none | IN_PROGRESS (65837a6f95cb2e725c2356fc6845a94a) |
| **M1** | Hardened `IoScheduler`, `SegmentBudget`, `Sync` & `S0` Chaos | `F6–F8`, `F18` (`S0`, core `S9`): `io/` (owned hardened `IoScheduler`, Detach-on-Retain, Pioneer priority, `ReadBatch`), `budget/` (`SegmentBudget` + `SegmentCache`), `sync/` (`Waiter`, `FlightTable`, `OrderBuffer`, `SpanGuard`, `RowLimit`), `scheduler` Divan bench, `SimObjectStore`, Loom `S0` + tight `2 MiB` 16-worker chaos. | `M0` | PLANNED |
| **M2** | Execution Engine (`MorselRunner`, `Scan`, `Splitter`, `SemiJoin`/`Merge`) *(compound)* | `F9–F12`: `morsel/` (`MorselRunner`, `ColumnCache`, owned `CanonicalSlots`, `Chunking::Aligned`, `ListPack`, parameterized aggs, `Worker::Drop`), `scan/` (`Scan`, `Frontier`, `DynamicFilter`), `split/` (`Splitter`), `ThrottledObjectStore`, + working `semi_join/` & `merge/` core drivers proving all 3 drivers compose cleanly on shared core. | `M1` | PLANNED |
| **M3** | Phase 1 Format Lowerings: Vortex & Parquet *(compound)* | `F13–F14`, `F18` (`S1–S5`, `S7` Vortex+Parquet parity, `S9`): `formats/vortex` (`M3a`) and `formats/parquet` (`M3b`) lowered onto `Plan` + 6 traits + Arrow `RecordBatch` / Vortex `ArrayRef` emission; verified on synthetic & real fixtures. | `M2` | PLANNED |
| **M4** | Standalone Benchmarks (`parquet-rs`, `vortex-file`), Rung-2 Proxy & Tuning | `F15–F16`, `F18` (`S8` Scan/Rung-2): `scandal-bench` `gen.rs`, `standalone_vs_native.rs` (`parquet-rs`, `vortex-file` V1 & V2 on NVMe + `ThrottledObjectStore`), `sim_cloud.rs`, Rung-2 HTTP Range fault proxy (`scripts/toxiproxy.sh`), `valgrind --tool=cachegrind` profiling + optimization pass until `scandal` matches/beats opponents. | `M3` | PLANNED |
| **M5** | Phase 2 Expansion: `SemiJoin` Full E2E, Iceberg Pos-Deletes (`S6`) & ORC *(compound)* | `F12` (full `SemiJoin`), `F17`, `F18` (`S6`, `S7-ORC`, `S8-SemiJoin`): `formats/iceberg` v2/v3 pos-deletes + eq-delete rejection, `formats/orc` (`OrcGroup` + 1-RTT + block cache), sorted-file `SemiJoin` E2E verification, optional Arrow-bridged `orc-rust`/`iceberg-rust` benchmarks. | `M4` | PLANNED |
| **M6** | Final Milestone: E2E Test Pass (Tiers 1–4) + Tier 5 Adversarial Hardening | `F18`: **Phase 1**: Poll `/home/antigravity/.agents/teamwork/TEST_READY.md`, execute E2E Tiers 1 -> 2 -> 3 -> 4 sequentially until 100% pass; **Phase 2**: Tier 5 Challenger-initiated white-box gap analysis & adversarial hardening loop. | `M5` + `TEST_READY.md` | PLANNED |

## Interface Contracts

### `plan` <-> `formats/*`, `compile`, `morsel`, `scan`, `semi_join`, `merge`
- **`enum Plan`**: `Concat { row_count: u64, row_space: RowSpace, dtype: DType, children: Vec<Arc<Plan>> }`, `Struct { row_count: u64, fields: Arc<dyn FieldTable> }`, `Zoned { data: Arc<Plan>, zones: Arc<dyn ZoneSource> }`, `Dict { codes: Arc<Plan>, values: Arc<Plan>, all_values_referenced: bool, share_id: ShareId }`, `Deleted { data: Arc<Plan>, deletes: Arc<dyn DeleteSource> }`, `Nested(Arc<dyn NestedNode>)`, `Lazy(Arc<dyn LazyNode>)`, `Leaf(Arc<dyn LeafNode>)`.
- **6 Plug-In Traits** (`Send + Sync + fmt::Debug + 'static`, `vortex_array::ArrayRef`, `vortex_array::dtype::DType`, `vortex_error::VortexResult`):
  - `LeafNode`: `row_count(&self) -> u64`, `dtype(&self) -> &DType`, `seekable_granularity(&self) -> SeekGranularity`, `reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>)`, `decode(&self, rows: &RowSet, bufs: &ReadBuffers, cx: &mut EvalCx<'_>) -> VortexResult<ArrayRef>`, `probe_sorted(&self, keys: &KeySlice, order: &SortOrder, bufs: &ReadBuffers) -> Option<VortexResult<RowSet>>`.
  - `LazyNode`: `row_count(&self) -> u64`, `row_space(&self) -> RowSpace`, `dtype(&self) -> &DType`, `summarize(&self, query: &SummaryQuery) -> Summary`, `expand(&self, cols: &ColMask, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<Arc<Plan>>>`.
  - `ZoneSource`: `zone_bounds(&self) -> ZoneBounds`, `eval_stat_expr(&self, expr: &StatExpr, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<ZoneMask>>`, `eval_aggregate(&self, agg: &AggSpec, live_zones: &ZoneMask, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<Vec<Summary>>>`.
  - `FieldTable`: `dtype(&self) -> &DType`, `fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>>` ($O(K)$ only!).
  - `NestedNode`: `row_count(&self) -> u64`, `dtype(&self) -> &DType`, `execute(&self, rows: &RowSet, cols: &ColMask, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<ArrayRef>>`.
  - `DeleteSource`: `initial_mask(&self) -> Option<&RowSet>`, `fetch_deleted(&self, surviving: &RowSet, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<RowSet>>`.
- **Error & Density**: `RowSpace::Sparse { stride }` disables 0-I/O `COUNT(*)` and injects mandatory leaf-only `C_exists`. Unsupported operations (e.g., Iceberg equality deletes without `Residual::AntiJoin`) return `VortexError` cleanly.

### `kernel` <-> `compile`, `io`, `sync`, `morsel`, `scan`, `semi_join`, `merge`
- **`RowSet`**: 6-variant adaptive subset of `0..N` (`Empty`, `Range(Range<u64>)`, `Runs(Arc<[Range<u64>]>)`, `Bitmap { base: u64, mask: Mask }`, `Roaring(Arc<RoaringTreemap>)`, `Indices(Arc<[u64]>)`); provides inherent methods `len`, `is_empty`, `intersect`, `union`, `difference`, `slice_to_mask(Range<u64>) -> Option<Mask>` ($O(\log R)$ skip on disjoint chunks).
- **`Cursor`**: `#[repr(align(64))]` packing `(claimed_idx: u32, end_idx: u32)` in one `AtomicU64`; `claim_next()`, `try_split()` (returns `None` when `SeekGranularity::RowGroup`).
- **`Coalescer`**: Pure sync `Coalescer::coalesce` / `coalesce_into` returning coalesced `(Range<u64>, Alignment, Vec<usize> members)` bounded by `CoalesceConfig { distance, max_size }`.

### `io` & `budget` <-> `morsel`, `scan`, `semi_join`, `merge`, `formats/*`
- **Owned `IoScheduler`**: `ObjectId`, `ObjectSpec { identity, open, concurrency, coalesce, len }`, `ByteRead { Range { offset, len, alignment }, Suffix { len } }`, `IoIntent { Fetch, Prefetch, Announce }`, `IoRequest`, `IoBatch`, `ReadBatch`, `IoSession`, `IoScope`, `PhysicalReadId`, `PhysicalRead`, `ReadResult`, `Completion`, `IoLimits { in_flight_bytes, concurrency }`, `Priority { Pioneer, Demand, Prefetch }`.
- **Detach-on-Retain Seam (`Survey 3`)**: Because `vortex_buffer::Buffer::backing` is `pub(crate)`, `scandal::io` MUST perform Detach-on-Retain (`slice.len() * 4 < parent_len`) when slicing coalesced physical read buffers into `EntryState::Held` or `SegmentCache`.
- **`SegmentBudget`**: Tracks ONLY `in_use_bytes + cached_bytes` for raw segments; Global Pioneer (`lowest (row_start, depth)`) evicts `cached_bytes` and may overshoot; `Prefetch` rejected above 75%.

### `sync` & `morsel` <-> `scan`, `semi_join`, `merge`, `formats/*`
- **`Waiter`**: `Waiter::register(&self, waker: Waker) -> bool` (atomic epoch-checked; returns `true` if already advanced).
- **`FlightTable`**: Waiter-refcounted deduplication keyed by shared flight key; handles initiator drop/abort cleanly without hanging waiters.
- **`OrderBuffer` + `SpanGuard` + `RowLimit`**: Out-of-order completions keyed by `Range<u64>`; RAII `SpanGuard` emits `Empty(Range<u64>)` on prune/error/drop; `RowLimit` decrements strictly at `next_expected_row`.
- **Owned `CanonicalSlots` Seam (`Survey 2–3`)**: Keyed by `ShareId` / `ArrayRef::addr()` inside `EvalCx` / `Plan::Dict` / `ColumnCache`; evaluates compressed `ScalarFn` kernels (`execute_parent`) directly on bare `values` before populating/reading canonical cache.

### `formats/{vortex, parquet}` Seams (`Survey 2–3`)
- **Vortex (`abf3b3aaf`)**: `default-features = false` on `vortex-file`/`vortex-layout`; use `vortex_array::{dtype, scalar}`; raise FlatBuffers limits on wide schemas; lazy $O(K)$ `FileStatistics` lookup; benchmark against both V1 (`VortexFile::scan()`) and V2 (`VortexFile::scan_file()` + `ScanDriver`).
- **Parquet (`60.2.0`)**: Enable `variant_experimental` & `arrow_canonical_extension_types`; drive sans-IO `ParquetMetaDataPushDecoder` + `ParquetPushDecoder` via `scandal::io` (slicing coalesced reads to exact requested `Range<u64>`s in `PushBuffers`); configure `StatisticsConverter` with `with_missing_null_counts_as_zero(false)` + `with_column_orders(...)`, plus explicit `is_min_max_deprecated()` / `ColumnOrder::UNDEFINED` / `NaN` / `±0.0` / empty-`page_locations` guards; lower `Plan::Dict` ONLY when `page_encoding_stats` proves 100% dict pages; share Dremel offsets/validity once across struct leaves in `ShreddedPack` via `ColumnCache`.

### Drivers Public API (`crates/scandal/src/lib.rs`, Zero Naked `pub fn`s)
- `Scan::{open, splitter, worker, scheduler, dynamic_filter}`, `scan::Worker::step(now_ns) -> VortexResult<Progress>`, `Splitter::step(now_ns) -> VortexResult<SplitProgress>`.
- `SemiJoin::{open, push_keys, finish_keys, worker, scheduler}`, `semi_join::Worker::step(now_ns) -> VortexResult<ProbeProgress>`.
- `Merge::{open, step(now_ns) -> VortexResult<MergeProgress>}`.

## Red-Team Risk Register & Adversarial Gates (`R1`–`R20`, `S0`–`S9`)
- Every milestone sub-orchestrator MUST verify its applicable `R1`–`R20` invariants and `S0`–`S9` gates (as detailed in `/home/antigravity/vortex_scandal_complete_design.md` §6 & §7.5 and `/home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/handoff.md`).
- **Mandatory Binary Veto**: Any Forensic Auditor `INTEGRITY VIOLATION` fails the milestone gate immediately without exception.
