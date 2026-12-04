# Specification Mining Handoff — `vortex-scandal`

**Handoff Type**: Hard  
**Author**: Survey Agent 1 (Spec Miner)  
**Date (UTC)**: 2026-12-04T03:49:00Z  
**State Folder**: `/home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/`  

---

## 1. Observation

### 1.0 Authoritative Sources Examined

1. **`/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md`** (32 lines, 3,034 bytes) — User prompt, confirmed repo/branch setup, efficiency directives, and verified VM/Vortex baseline notes.
2. **`/home/antigravity/vortex_scandal_complete_design.md`** (symlink to `/home/antigravity/upload/vortex_scandal_complete_design.md`, 509 lines, 55,803 bytes) — Complete `vortex-scandal` architecture, concrete Plan IR & 6-trait API sketch, 5-stage pipeline, I/O scheduler & relaxed segment budget design, format lowerings, 20-item red-team risk register (`R1`–`R20`), repo/coding/benchmark plan, and `S0`–`S9` adversarial gates.
3. **Local Repository & Environment State** (read-only checks):
   - `/home/antigravity/gatesn/scandal`: initialized empty git repo (`On branch main`, `No commits yet`, `origin` = `https://github.com/gatesn/scandal.git`, private repo verified via `gh repo view gatesn/scandal`).
   - `/home/antigravity/.gitconfig`: `user.name = Nicholas Gates`, `user.email = 1928052+gatesn@users.noreply.github.com`.
   - Toolchain verified in PATH: `rustc 1.100.0 (0ef1bc386 2026-11-09)`, `cargo 1.100.0 (3acc79c0c 2026-11-05)` (includes `cargo-miri`), `rustfmt 1.11.0-stable (0ef1bc3860 2026-11-09)`, `valgrind`, `gh` (logged in as `gatesn`). Confirmed `rustfmt 1.11.0-stable` accepts `unstable_features=true`, `style_edition=2024`, `group_imports=StdExternalCrate`, `imports_granularity=Item`, `use_field_init_shorthand=true`, `normalize_comments=true` with exit code 0 and zero warnings.
   - Tools **absent** from PATH: `toxiproxy` / `toxiproxy-server`, `samply`, `cargo-nextest`.
4. **Upstream Vortex Baseline Verified Read-Only via `gh api`**:
   - Pinned revision: `vortex-data/vortex` commit `abf3b3aaf7e5978f3d8700039669816aadf6632a`.
   - Vortex root `Cargo.toml` at `abf3b3aaf` uses `edition = "2024"`, `resolver = "3"`, `parking_lot = { version = "0.12.3", features = ["nightly"] }`, `arc-swap = "1.9"`, `roaring = "0.11.4"`, `object_store = { version = "0.14.2", default-features = false }`, `parquet = "60.1.0"`, `parquet-variant = "60.1.0"`, `parquet-variant-compute = "60.1.0"`, `divan = { package = "codspeed-divan-compat", version = "6.0.0" }`, `rustc-hash = "2.1.1"`, `smallvec = "1.15.2"`.
   - **PR `#12594` (`ngates/io-scheduler`, OPEN, NOT in `abf3b3aaf`)**: Adds `IoScheduler`, `IoSession`, `IoScope`, `ObjectId`, `ObjectIdentity`, `ObjectSpec`, `ObjectRegistration`, `ByteRead`, `ReadTarget`, `ReadResult`, `Completion`, `IoOwnerId`, `PhysicalRead`, `PhysicalReadId`, `coalesce` in `vortex-io/src/request/`. At `abf3b3aaf`, `vortex-io/src/request/mod.rs` only has `IoRequestId`, `IoTarget { segment: SegmentId }`, `IoIntent`, `IoRequest`, `IoBatch`, `IoSlot` (and `vortex-io/src/read_at.rs` has `CoalesceConfig { distance: u64, max_size: u64 }`).
   - **PR `#12625` (`ngates/scan-canonical-slots`, OPEN, NOT in `abf3b3aaf`)**: Adds `CanonicalSlots`, `WeakArrayRef`, `ArrayRef::downgrade()`, `ArrayRef::has_weak_refs()`, and `ExecutionCtx::with_canonical_slots` in `vortex-array`. At `abf3b3aaf`, `vortex-array` lacks `CanonicalSlots`, `WeakArrayRef`, and `ExecutionCtx::canonical_slots`, though `ArrayRef::addr(&self) -> usize` IS `pub fn` (`vortex-array/src/array/erased.rs:131`).
   - Verified `vortex-expr/src/stats/rewrite/builtins.rs:281-352` at `abf3b3aaf`: `compare_falsify` wraps every comparison (`Eq`, `NotEq`, `Gt`, `Gte`, `Lt`, `Lte`) in `with_non_nan_guards::<P>([lhs, rhs], ...)`.
   - Verified `vortex-io/src/segments/slot.rs` at `abf3b3aaf`: waiter-refcounted slot pattern (`Slot` + `Weak<Slot>` `Completer` + `generation: AtomicU64`).
   - Verified `vortex-scan/src/plan/builtins/take/mod.rs:182-265` and `vortex-layout/src/layouts/dict/mod.rs:123-128` at `abf3b3aaf`: strict/infallible pushdown onto `Dict::values` and keeping `Struct` values bare so field selection pushes through `Dict`.

---

### 1.1 Deliverable 1 — Locked Engineering Decisions & User Overrides

Reconciliation between `/home/antigravity/vortex_scandal_complete_design.md` (`Design`) and `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md` (`User`):

| # | Decision Area | Design Doc (`vortex_scandal_complete_design.md`) | User Override / Verification (`ORIGINAL_REQUEST.md`) | Locked Spec Decision |
|---|---|---|---|---|
| **D1** | Repository, Branch & DCO | `spiraldb/scandal`, branch `develop`, DCO `Nicholas Gates <1928052+gatesn@users.noreply.github.com>` (§0.1, line 11) | Repo `/home/antigravity/gatesn/scandal` (`gatesn/scandal.git`); initialize and commit/push on branch `develop`; feature branches/worktrees permitted (`ORIGINAL_REQUEST.md:15,18,24-25,31`) | Target repo **`gatesn/scandal`**, primary branch **`develop`** (must switch from unborn `main` to `develop`), all commits signed off (`git commit -s`) as `Nicholas Gates <1928052+gatesn@users.noreply.github.com>`. |
| **D2** | Driver & Benchmark Focus | 3 drivers (`Scan` Phase 0, `SemiJoin` Phase 2, `Merge` Phase 3) + standalone benchmarks vs `parquet-rs`, `vortex-file`, `orc-rust`, `iceberg-rust` (§1, §7.3, §7.6) | Focus implementation & comparisons on **`Scan`** and standalone **`parquet-rs` / `vortex-file`**, while keeping shared core / `enum Plan` + 6 traits cleanly supporting `Scan`, `SemiJoin`, `Merge` (`ORIGINAL_REQUEST.md:11,29`) | Implement **shared core + `Scan` + `Splitter` + `vortex` & `parquet` formats + `parquet-rs`/`vortex-file` standalone benchmarks** first (Phase 0 -> Phase 1), keeping `semi_join/`, `merge/`, `orc`, `iceberg`, `postgres` cleanly decoupled behind contracts/feature flags and ready for Phase 2/3. |
| **D3** | Execution Continuity | Phased roadmap Phase 0 -> Phase 3 (§7.6) | "keep working through the plan until I say to stop" (`ORIGINAL_REQUEST.md:13,29`) | Do not stop prematurely after Phase 0; proceed continuously Phase 0 -> Phase 1 -> Phase 2 unless explicitly halted. |
| **D4** | Local Tooling & Test Efficiency | `clippy.toml`, `[workspace.lints.clippy]`, `.github/workflows/ci.yml` with `clippy -D warnings`, high-signal tests only (§7.1, §7.2.5) | "no point running clippy or things locally, or writing more unit tests than you need for your prototyping as well write fuzz tests later on" (`ORIGINAL_REQUEST.md:15,30`) | **Configure** `clippy.toml`, `rustfmt.toml`, and workspace lints for CI/standards parity, **skip local `cargo clippy` invocations** during iteration, and write **only high-signal tests** (`kernel/` differential props, `S0`–`S9` state-machine/chaos gates, `S0` Loom), avoiding superfluous getter/boilerplate unit tests. |
| **D5** | Vortex Baseline & Owned Crates/Components | Pin Vortex `abf3b3aaf`; own hardened `IoScheduler` inside `scandal::io`; sketch imported `vortex_array::CanonicalSlots` & `vortex_io::request::IoScheduler` (§0.2, §2.1:87,91) | Verified `abf3b3aaf7e5978f3d8700039669816aadf6632a`; BOTH PR `#12594` (`ngates/io-scheduler`) and PR `#12625` (`ngates/scan-canonical-slots`) are OPEN/unmerged -> **own BOTH hardened `IoScheduler` AND `CanonicalSlots` directly inside `scandal`**; avoid `parking_lot` `nightly` feature on stable Rust; use `CARGO_NET_GIT_FETCH_WITH_CLI=true` if libgit2 fails (`ORIGINAL_REQUEST.md:27`) | Pin `vortex-*` crates to rev `abf3b3aaf7e5978f3d8700039669816aadf6632a`; implement **both** hardened `IoScheduler` (`scandal::io`) and `CanonicalSlots` (`scandal::morsel` / `EvalCx`) natively inside `scandal`; omit `parking_lot/nightly`. |
| **D6** | Host Query Engines | Defer DuckDB / DataFusion / ClickHouse / PostgreSQL driver crates until standalone `scandal` beats native Rust readers (§0.3, §7.3, line 13) | Aligned (`ORIGINAL_REQUEST.md:29`) | Strictly emit Arrow `RecordBatch` / Vortex `ArrayRef` in Phase 0–2; zero host query engine crates before standalone wins. |
| **D7** | No `VTable` Pattern | Replace `VTable` / `PlanSlots` / downcast registries with concrete `enum Plan` + 6 plain dyn-compatible traits (`LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource`) (§0.4, §2.1) | Aligned (`ORIGINAL_REQUEST.md:29`) | Hard architectural invariant across all crates. |
| **D8** | No Naked Public Functions | Zero module-level `pub fn foo(...)`; all public entry points are inherent constructors/methods on owning structs/enums (§0.5, §7.2.2) | Aligned | Hard architectural invariant (`crates/scandal/src/lib.rs` exports types/traits only). |
| **D9** | Explicit State Machines | No loose `bool` + `Option<T>` + counter combinations; every stateful phase is a data-carrying `enum` transitioned via exhaustive `match` (§0.6, §2.3, `R20`) | Aligned | Enforced on `WorkerState`, `MorselState`, `ListReadState`, `FlightState`, `SemiJoinState`, `MergeState`, `SplitState`. |
| **D10** | Relaxed Segment-Only `SegmentBudget` | Track ONLY `in_use_bytes + cached_bytes` for raw segments; drop decompressed-array pool tracking & host FFI drop guards; retain Global Pioneer, Detach-on-Retain, and `Chunking::Aligned { max_rows }` (§0.7, §4.2, `R3`) | Aligned | Hard architectural invariant (`budget/` + `io/` + `morsel/`). |
| **D11** | Iceberg v1 Scope | Positional deletes (pre-loaded `RowSet` or lazy post-pruning `DeleteSource`); equality deletes explicitly out of scope (`Error::Unsupported` or `Residual::AntiJoin`) (§0.8, `R7`) | Deferred to Phase 2 (`§7.6`) | Maintain `DeleteSource` seam in Phase 0/1; implement Iceberg v2/v3 pos-deletes + eq-delete rejection in Phase 2 (`S6`). |
| **D12** | Zero Disk Format Changes | Read unmodified Vortex (`core2025.05+`), Parquet v1/v2, ORC, Iceberg v2/v3 (§0.9) | Aligned | No custom disk format or Vortex format forks required for v1. |
| **D13** | Sans-IO Execution Core | Futures used only as state-machine sugar inside workers; zero syscalls, blocking locks across waits, runtime spawns, or `Instant::now()` inside core; explicit `now_ns: u64` (§0.10, `R19`) | Aligned | All `step(&mut self, now_ns: u64)` methods are pure sans-IO state transitions. |

---

### 1.2 Deliverable 2 — Complete Feature Inventory & Edge Cases

#### Features Discovered

Priority / Phase tags: `P0` = Phase 0 (Foundation & Kernel Chaos), `P1` = Phase 1 (Vortex & Parquet Standalone `Scan` + Benchmarks), `P2` = Phase 2 (`SemiJoin`, Iceberg Pos-Deletes, ORC, Tier-2), `P3` = Phase 3 (Host Engines, PostgreSQL, `Merge`).

| # | Category / Target Module | Feature | Phase / Priority | Description | Inputs | Outputs | Error Behavior | Discovered Via |
|---|---|---|---|---|---|---|---|---|
| **F1** | Workspace (`Cargo.toml`) | Workspace & Profiles Setup | `P0` | 2-crate workspace (`crates/scandal`, `crates/scandal-bench`), Edition 2024, resolver 3, pinned `vortex-*` git rev `abf3b3aaf7e5978f3d8700039669816aadf6632a` (with `CARGO_NET_GIT_FETCH_WITH_CLI=true` note), `parking_lot` without `nightly`, profiles `release` (`codegen-units=1, lto="thin"`), `bench`, `samply` (`inherits="release", debug="full", lto=false`), `bench_assert` (`inherits="bench", debug-assertions=true`), `[workspace.lints.rust]`. | Workspace manifests | Compilable workspace & reproducible profiles | Build fails if `parking_lot/nightly` pulled on stable `1.100.0` | Design §7.1 (402–452); ORIG_REQ:27 |
| **F2** | Workspace (`crates/scandal/Cargo.toml`) | Crate Feature Flags & Divan Targets | `P0` | Feature gates `default=[]`, `vortex`, `parquet`, `orc`, `iceberg`, `postgres`, `loom`; Tier-0 Divan `[[bench]]` harness=false entries (`row_set`, `sorted_probe`, `loser_tree`, `coalesce`, `scheduler`). | Cargo `--features` | Conditional compilation of format backends & Loom model checks | Compile-time errors on incompatible/missing feature gates | Design §7.1 (412–419) |
| **F3** | Tooling (`rustfmt.toml`) | Formatting Configuration | `P0` | `style_edition="2024"`, `group_imports="StdExternalCrate"`, `imports_granularity="Item"`, `use_field_init_shorthand=true`, `normalize_comments=true`, `unstable_features=true`. | Rust source files | Deterministic formatting via `rustfmt 1.11.0-stable` | Format check diff on CI mismatch | Design §7.1 (408,449); verified `rustfmt` |
| **F4** | Tooling (`clippy.toml`, `Cargo.toml`) | Lint Policy Configuration | `P0` | Configure `clippy.toml` & `[workspace.lints.clippy]`: disallow `std::collections::{HashMap, HashSet}`, `std::sync::{Mutex, RwLock}`, `std::result::Result::and`, `std::thread::available_parallelism`; deny `unwrap_used`, `expect_used`, `panic`, `clone_on_ref_ptr`, `redundant_clone`, `cast_possible_truncation`, `tests_outside_test_module`. | CI clippy pass (not run locally per user override) | Enforced lint rules in CI | CI failure on lint violation | Design §7.1 (409,451); ORIG_REQ:15,30 |
| **F5** | Docs & CI (`AGENTS.md`, `docs/DESIGN.md`, `.github/workflows/ci.yml`) | Repo Standards, Design Archive & CI | `P0` | `AGENTS.md` codifying invariants (zero VTables, zero naked `pub fn`s, explicit state enums, isolated `kernel/`, high-signal tests, ~150–400 LOC files, module-level imports); `docs/DESIGN.md` verbatim spec; `ci.yml` (`fmt`, `clippy -D warnings`, `nextest`, `Loom`, Divan compile check). | Design doc + repo setup | Enforced agent/CI guardrails | CI blocks non-conforming PRs | Design §0, §7.1–7.2 (9,406,445,453–460) |
| **F6** | Crate Root (`src/lib.rs`) | Clean Public Surface | `P0` | Exports public types, drivers (`Scan`, `SemiJoin`, `Merge`, `Splitter`), progress/state enums, and the 6 plug-in traits ONLY; zero module-level `pub fn`s. | Crate consumer imports | Clean type-centric API | Compile error if naked `pub fn` added | Design §0.5, §7.1 (15,420) |
| **F7** | Plan IR (`src/plan/`) | `RowSpace` Density Contract | `P0` | `enum RowSpace { Dense, Sparse { stride: u64 } }`: `Dense` enables 0-I/O `COUNT(*)` when `live_rows == lo..hi`; `Sparse` injects mandatory leaf-only `C_exists` so `all_visible` never proves tuple existence. | Format metadata | Density rule for compiler & `MorselRunner` | `COUNT(*)` returns fallback/leaf evaluation under `Sparse` | Design §2.1 (95–104) |
| **F8** | Plan IR (`src/plan/`) | `Chunking` Output Contract | `P0` | `enum Chunking { Aligned { max_rows: usize }, Unaligned { target_rows: usize } }`: `Aligned` slices `StructArray` fields to local union of projected chunk cuts and caps giant compressed runs before canonicalization; `Unaligned` targets fixed batch size for ultra-wide Arrow scans. | Output config + projected chunks | Valid `ArrayRef`/`RecordBatch` without nested `ChunkedArray`s | Invalid/oversized `max_rows` rejected (`VortexResult`) | Design §2.1 (106–115), `R11`, `R16` |
| **F9** | Plan IR (`src/plan/`) | Concrete `enum Plan` (8 Variants) | `P0` | `Concat`, `Struct`, `Zoned`, `Dict`, `Deleted`, `Nested`, `Lazy`, `Leaf` matched directly with exhaustive Rust `match`; zero VTables or downcast registries. | Format lowerings | Typed physical plan tree | Exhaustive match / `VortexError` on invalid plan invariants | Design §0.4, §2.1 (14,117–127) |
| **F10** | Plan IR (`src/plan/`) | Six Dyn-Compatible Plug-In Traits | `P0` | `LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource` + descriptor types (`SeekGranularity`, `ZoneBounds`, `ZoneMask`, `StatExpr`, `AggSpec`, `SummaryQuery`, `Summary`, `ReadBuffers`, `IoCx`, `EvalCx`, `FieldId`, `ShareId`, `KeySlice`, `SortOrder`). | Storage/format implementations | Uniform plug-in seam for Vortex, Parquet, ORC, Iceberg, Postgres | `VortexResult` / `Option` on unsupported probes or I/O errors | Design §0.4, §2.1 (131–173) |
| **F11** | Plan IR (`src/plan/{zoned,dict}.rs`) | `Zoned` Splitting & `Dict` Structural Helpers | `P0` | `Zoned` sub-plan splitting (pruning keeps `zones` only, projection keeps `data` only, aggregates keep both); `Dict` dual-domain metadata (`codes: 0..N`, `values: 0..D`, `all_values_referenced`, `share_id`) + struct projection pushdown through `Dict` into `values`. | `Plan::Zoned`, `Plan::Dict`, `ColMask` | Minimal sub-plans without reading unused branches | `VortexResult` on missing/mismatched fields | Design §3.2 (289–296) |
| **F12** | Query Compilation (`src/compile/`) | Conjunct Splitting & $O(K)$ `ColMask` Extraction | `P0` | Splits filter predicates into conjuncts `[C_0..C_{m-1}]`, computes minimal `filter_cols[i]`, `project_cols`, `total_cols` as `ColMask`s in $O(K)$ time on 10K–100K column schemas. | Filter AST + projected fields + schema | Ordered conjunct list + `ColMask` sets | `VortexError` on invalid column references/types | Design §3.1 (279–285), `R12` |
| **F13** | Query Compilation (`src/compile/`) | 3-Form Symbolic Compilation (`falsify`/`satisfy`/`eval`) | `P0` | Per conjunct `C_i`, builds `falsify(C_i)` (with `falsify(A OR B) = falsify(A) AND falsify(B)`), `satisfy(C_i)`, and `eval(C_i)` residual, plus mandatory `C_exists` leaf-only conjunct when `RowSpace::Sparse`. | Conjunct AST + `RowSpace` | Symbolic zone stat expressions & leaf eval AST | Safe fallback (`None` stat proof -> `Unknown`) | Design §3.1 (281–284) |
| **F14** | Query Compilation (`src/compile/`) | IEEE-754 `CompareMode::Float` Pruning + `±0.0` Widening | `P0/P1` | `falsify` for `==, <, <=, >, >=` against non-NaN literals WITHOUT requiring `NanCount`, after widening signed zeros (`min == +0.0 -> -0.0`, `max == -0.0 -> +0.0`). Requires `NanCount == Some(0)` for `!=`, `TotalOrder`, and all `satisfy` proofs. | Float comparison predicate + zone min/max | Sound Parquet/ORC/Vortex float pruning `StatExpr` | Never falsifies if literal is NaN or operator is `!=` without `NanCount==0` | Design §3.1 (282), `R6` |
| **F15** | Query Compilation (`src/compile/`) | Strict 4-Part `ExactConstant` Rule | `P0/P1` | Proves `DefinitelyTrue` (`satisfy`) ONLY when all 4 hold: (1) `Exact` non-truncated bounds & non-deprecated v1 stats, (2) `min == max`, (3) `null_count == Some(0)`, (4) `nan_count == Some(0)`. Unlocks skipping `C_i` data cols, skipping `B` in `A OR B`, and 0-I/O aggregate partials. | Zone stat metadata | `DefinitelyTrue` zone classification | Falls back to `Unknown` if any of 4 conditions missing/truncated | Design §3.1 (283), `R6` |
| **F16** | Query Compilation (`src/compile/`) | `Plan::Dict` Pushdown Compiler Rules | `P1` | Push single-column sub-expressions `f(x)` onto `Dict::values (0..D)` ONLY if `f` is null-strict and infallible (prevents crashes from null `codes` or unreferenced garbage when `!all_values_referenced`); keep `DynamicComparison` above `Dict`; project `Struct` fields into `values`. | `Eval` expression over `Plan::Dict` | Rewritten `Dict` pushdown metadata / sub-exprs | Stays above `Dict` if fallible or non-null-strict with nullable codes | Design §3.2 (292,295), `R14` |
| **F17** | Query Compilation (`src/compile/`) | `Blueprint` & `CompiledQuery` | `P0` | Immutable compiled query bundle consumed by drivers & `MorselRunner`: conjuncts, `ColMask`s, `AggSpec`s (parameterized host semantics), `Chunking`, `OrderMode`, `RowLimit`, `(conjunct_id, shape_hash)` EWMA slots. | User query (`filter`, `projection`, `aggs`, `limit`, `order`, `chunking`) | `CompiledQuery` / `Blueprint` | `VortexResult` validation error on unsupported query shapes | Design §2.3 (215,235), §3.4 (312), §7.1 (422) |
| **F18** | Pure Kernels (`src/kernel/row_set.rs`) | Hybrid 6-Variant `RowSet` | `P0` | `Empty`, `Range(Range<u64>)`, `Runs(Arc<[Range<u64>]>)`, `Bitmap { base, mask }`, `Roaring(Arc<RoaringTreemap>)`, `Indices(Arc<[u64]>)`; adaptive set algebra (`intersect`, `union`, `difference`, `len`, `is_empty`) + $O(\log R)$ `slice_to_mask(chunk_lo..chunk_hi)` yielding chunk-local `vortex_mask::Mask`. | Row ranges / bitmaps / indices / Roaring DVs | Compact `RowSet` + chunk-local `Mask` (skipping disjoint chunks in 0 allocs) | Validated sorted/disjoint invariants (debug asserts + prop tests) | Design §2.2 (175–196), `S5` |
| **F19** | Pure Kernels (`src/kernel/evidence.rs`) | Per-Conjunct `Evidence` | `P0` | Tracks `DefinitelyTrue`, `DefinitelyFalse`, `Unknown` **per conjunct as `RowSet`** (never flat 2-bit zone grid), supporting misaligned ragged Parquet `ColumnIndex` page spans + `DynamicFilter` generation invalidation. | `ZoneMask`s + `ZoneBounds` + conjunct index + `gen` | Combined active/remaining conjunct masks per morsel | Re-checks stats safely if `gen` advances; conservative `Unknown` on fallback | Design §3.4 (309), `R15` |
| **F20** | Pure Kernels (`src/kernel/cursor.rs`) | `#[repr(align(64))]` Single-`AtomicU64` `Cursor` | `P0` | Packs `(claimed_idx: u32, end_idx: u32)` into one cache-line-padded `AtomicU64`; supports lock-free sequential `claim_next()` and single-CAS Bisect-on-Steal `try_split()` (disabled when `SeekGranularity::RowGroup`). | Atomic cursor state + granularity | Non-overlapping `(claimed_idx, end_idx)` sub-slices | `None` when exhausted or `RowGroup`-locked | Design §3.3 (305), §7.4 (486), `R15`, `S0` |
| **F21** | Pure Kernels (`src/kernel/coalesce.rs`) | Range `Coalescer` Kernel | `P0` | Pure synchronous `coalesce` / `coalesce_into`: grows seed range bidirectionally over sorted `(Range<u64>, Alignment)` within `CoalesceConfig { distance, max_size }`, aligns start down, skips oversized neighbors without halting growth. | Seed index, sorted `(Range<u64>, Alignment)` slice, `CoalesceConfig` | Coalesced `(Range<u64>, Alignment, Vec<usize> members)` | Bounded by `max_size`; handles `saturating_add`/`sub` | Design §4.1 (333), §7.1 (423); PR `#12594` |
| **F22** | Pure Kernels (`src/kernel/gallop.rs`) | `ZoneGallop` Monotonic Search | `P0` (`P2` driver) | Monotonic galloping binary search advancing across sorted zone bounds and key intervals in $O(\log \Delta)$ per step without resetting to index 0. | Sorted bounds + search key / slice | Matching zone/interval index range | Empty range if key out of bounds | Design §1 (33), §7.1 (423) |
| **F23** | Pure Kernels (`src/kernel/probe.rs`) | `CompressedProbe` Sorted Encoding Probes | `P0` (`P2` driver) | Direct probes over sorted encodings with `SortOrder { direction, nulls, collation, null_eq, nan_eq }` + null-only zone handling: `ALP` (excludes patch indices + probes patches for `±0.0`), `FoR` (clamps keys before subtracting min to avoid underflow), `FSST` (sparse scalar decode or dense L1 decode to `VarBinView`), `Dict`/`RunEnd`/`BitPacked` (direct encoded probe). | `KeySlice`, `SortOrder`, encoded chunk buffers | `VortexResult<RowSet>` of matching row ordinals | `VortexError` on corrupt encoding/type mismatch; zero false pos/neg | Design §3.5 (323), `R10`, `S8` |
| **F24** | Pure Kernels (`src/kernel/key_runs.rs`) | `KeyRunEncoder` | `P0` (`P2` driver) | RLE-collapses sorted incoming key batches into `(unique_key, probe_start, probe_count)` runs, holding back the trailing key run across batch boundaries until next key or `finish_keys()`. | Sorted `ArrayRef` key batches | Complete `KeyRun` slices + held tail state | `VortexError` if keys unsorted or schema mismatch | Design §3.5 (322), `R9` |
| **F25** | Pure Kernels (`src/kernel/loser_tree.rs`) | Key-Only $K$-Way `LoserTree` | `P0` (`P3` driver) | Pure $O(\log K)$ tournament tree comparing keys across $K$ sorted streams under `MergePolicy::{KeepAll, LastWriteWins, Combine}` and detecting disjoint-key passthrough zones. | $K$ stream key cursors + `SortOrder` + `MergePolicy` | Winning stream index / resolved key tuple | Handles exhausted streams cleanly; panic-free bounds | Design §1 (34), §7.1 (423) |
| **F26** | I/O (`src/io/`) | Owned Hardened `IoScheduler` | `P0` | Sans-IO multi-object read scheduler owned in `scandal::io` (adapted from PR `#12594`): `ObjectId`, `ObjectIdentity`, `ObjectSpec { identity, open, concurrency, coalesce, len }`, `ObjectRegistration`, per-object `ObjectShard` locks, packed `PhysicalReadId(object<<32 \| read)`, `PhysicalRead`, `ByteRead::{Range, Suffix}`, `IoRequestId`, `IoIntent::{Fetch, Prefetch, Announce}`, `IoRequest`, `IoBatch`, `IoOwnerId`, `ReadResult`, `Completion`, `IoSlot`, `take_reads()`, `complete()`. | `IoSession` flushes + host I/O completions | `PhysicalRead`s to execute + routed `Completion`s | Failed read fails affected fetches & clears failed `Held` entries; panic-safe `member_bytes`/align unwind capture | Design §0.2, §4.1 (12,330–340); PR `#12594` |
| **F27** | I/O (`src/io/`) | `IoSession` & RAII `IoScope` | `P0` | `IoSession` swap-buffer staging (`submit`, `withdraw`, `flush`, `release`, `poll_completions`) achieving zero-alloc steady-state + batched `deliver()` wakes per mailbox run; `IoScope` RAII drops all `Prefetch`/`Announce` interest across `touched` objects on drop/abort. | Worker read intents + cancellation | Staged/flushed demand + `Completion`s | `VortexError` if scheduler dropped or object unregistered | Design §4.1 (333–335), `R20` |
| **F28** | I/O (`src/io/`) | Hardened `EntryState::Held` Detach-on-Retain | `P0` | Detaches slice (`slice.len() * 4 < backing.capacity()`) out of large 8–16 MiB coalesced `ByteBuffer`s before storing in `EntryState::Held`, `SegmentCache`, or host caches; compacts `VarBinView` buffers `< 50%` utilized. | Coalesced `ByteBuffer` + member slice | Independent compact `ByteBuffer` | Eliminates 4,000× memory pinning | Design §4.1 (338), §4.2 (347), `R4`, `S9` |
| **F29** | I/O (`src/io/`) | Pioneer Priority `Demand::seeds` & `IoLimits` | `P0` | Keys `Demand::seeds` by `(Priority::{Pioneer, Demand, Prefetch}, seq)` instead of FIFO `u64` alone; enforces `IoLimits { in_flight_bytes, concurrency }` with storage presets (In-Memory/mmap, PG ReadStream, NVMe SSD, S3/GCS). | `IoIntent` + worker Pioneer status + `IoLimits` | Priority-ordered `PhysicalRead` formation | Declines `Prefetch` when over budget threshold; Pioneer never starved | Design §4.1 (339), §4.2 (349–354), `R19` |
| **F30** | I/O (`src/io/read_batch.rs`) | Single-Alloc `ReadBatch` ($O(1)$ Wake) | `P0` | Groups multi-column `IoIntent::Fetch` + sibling `IoIntent::Announce` requests into one allocation tracked by one owner/batch state, avoiding `try_join_all` $O(C^2)$ polling on 5,000–10,000 column scans. | Projected/filter `IoRequest`s | Batched `ReadBuffers` readiness & $O(1)$ completion wake | Surfaces first read error cleanly; releases remaining fetches on drop | Design §3.4 (312), `R12`, `S2` |
| **F31** | Budget (`src/budget/`) | Relaxed Segment-Only `SegmentBudget` & `SegmentCache` | `P0` | Tracks ONLY `in_use_bytes + cached_bytes` for raw segments (in-flight, actively referenced, `OrderBuffer` buffered segments + LRU-evictable `SegmentCache` footers/zones/dicts/DVs/ORC blocks/`Held`); single Global Pioneer (lowest `(row_start, depth)`) evicts `cached_bytes` and can overshoot; `Prefetch` declines `> 75%`. | Segment byte allocations, worker Pioneer rank | Permit grant / eviction / `BlockedBudget` | Never deadlocks on cross-pool decoded arrays; rejects `Prefetch` `> 75%` | Design §0.7, §4.2 (17,343–347), `R3`, `S0`, `S9` |
| **F32** | Sync (`src/sync/waiter.rs`) | Epoch-Checked `Waiter` | `P0` | `Waiter::register(&self, waker: Waker) -> bool` checks atomic epoch/state under race-free ordering, returning `true` immediately if already advanced; replaces 10ms `Latch` polling. | Host `Waker` + target epoch | Immediate readiness bool or registered wake target | 0 lost wakeups (Loom verified) | Design §2.3 (200–204), §4.1 (340), `R1`, `S0` |
| **F33** | Sync (`src/sync/flight.rs`) | Waiter-Refcounted `FlightTable` | `P0` | Deduplicates concurrent shared reads/expands (footers, dicts, zone maps, metadata) using explicit `FlightState` + waiter refcounting (`slot.rs:88` model); handles initiator abort/drop by promoting/restarting for remaining waiters. | Shared flight key + caller identity | Shared `Arc` result or `Waiter` on `InFlight` | Error propagated or cleanly restarted if initiator dropped | Design §3.2 (291), `R1`, `R20`, `S0` |
| **F34** | Sync (`src/sync/order_buffer.rs`) | Interval `OrderBuffer`, RAII `SpanGuard` & `RowLimit` | `P0` | Out-of-order batch reorder buffer keyed by **`Range<u64>`**; **`SpanGuard`** emits `Empty(Range<u64>)` automatically on prune/error/drop; workers check advisory `speculative_cutoff_row`, while `OrderBuffer` decrements `remaining_limit` strictly at `next_expected_row`. | Completed `(Range<u64>, Option<Batch>)` + `RowLimit` | Strictly `RowOrdered` batches + early stop past `LIMIT` | 0 hangs on pruned/aborted leases; exact `LIMIT` determinism | Design §3.3 (306), `R2`, `S0`, `S8` |
| **F35** | Execution (`src/morsel/`) | Explicit `MorselState` & `ListReadState` Enums | `P0` | `MorselState::{Pending, FetchingSummary, EvaluatingFilter, FetchingProject, Ready}` & `ListReadState::{NeedOffsets, NeedElements, Ready}` stepped via exhaustive `match`; zero loose `bool`+`Option` flags. | Current state + `ReadBuffers` / `IoSlot` | Next state + `IoBatch` / `Option<Batch>` | Clean error return + RAII drop | Design §0.6, §2.3 (260–272), `R20` |
| **F36** | Execution (`src/morsel/`) | `MorselRunner` 5-Stage Adaptive Loop | `P0` | Per morsel: (1) 0-I/O `Evidence` (`falsify`/`satisfy`) + `DynamicFilter` re-check on `gen` bump; (2) `DeleteSource` on surviving zones only; (3) 0-I/O `ZoneSource::eval_aggregate` (`Exact`/`Fallback`); (4) EWMA conjunct reordering keyed by `(conjunct_id, plan_shape_hash)` + `ReadBatch` (`Fetch` + `Announce`) + `ColumnCache`; (5) terminal sink project/agg + `Chunking`. | `Lease`, `CompiledQuery`, `DynamicFilter`, `IoSession`, `SegmentBudget` | `MorselState` progression -> `Option<Batch>` | `VortexResult` error; `SpanGuard` emits empty span | Design §3.4 (308–313) |
| **F37** | Execution (`src/morsel/`) | `ColumnCache` `(ColId, RowSet)` | `P0` | Per-morsel cache keyed by `(ColId, RowSet)` retaining decoded columns between filter conjuncts and projection, sharing Dremel offsets/validity across multi-leaf structs, and holding `Dict` codes. | `(ColId, RowSet)` + decoded `ArrayRef` | Cached `ArrayRef` hits (0 duplicate I/O or decode) | Bounded to morsel lifetime; dropped cleanly on `Ready`/`Drop` | Design §3.4 (312), §3.2 (301), `R5`, `S4` |
| **F38** | Execution (`src/morsel/`) | Owned `CanonicalSlots` & `Plan::Dict` Execution | `P0/P1` | Owned `CanonicalSlots` on `EvalCx` (keyed by `ArrayRef::addr()` + cache/liveness, since PR `#12625` is not in `abf3b3aaf`), preserving compressed `execute_parent` kernels (e.g. `LIKE` over FSST/OnPair) before fallback canonicalization; runtime sparse-take escape hatch when `live_rows.len() * 16 < D`; 0-`codes`-I/O short-circuit on `values` mask (`all_false` -> `DefinitelyFalse`, `all_true` + non-null codes -> `DefinitelyTrue`). | `Plan::Dict`, `RowSet`, `EvalCx` | Evaluated mask / taken `ArrayRef` | Never pushes fallible/non-strict exprs onto unreferenced `values` | Design §3.2 (291–296), `R14`, `S1`; ORIG_REQ:27 |
| **F39** | Execution (`src/morsel/`) | `Chunking::Aligned` Slicing & RunEnd Caps | `P0/P1` | Slices `StructArray` fields to local union of projected columns' chunk cuts within a macro-morsel (0 nested `ChunkedArray`s) and sub-slices giant compressed runs (`RunEnd`/page headers) to `max_rows` *before* canonicalization/export. Supports `Unaligned { target_rows }`. | Projected `ArrayRef`s + `Chunking` | Uniform `StructArray` / `RecordBatch` / Vortex `ArrayRef` | Rejects / splits >`max_rows` before 655 MiB OOM | Design §2.1 (108–115), `R11`, `R16`, `S9` |
| **F40** | Execution (`src/morsel/`) | `ListPack` Regimes & Unnest-and-Broadcast | `P1` | Fanout $f = N_{\text{elem}}/N_{\text{parent}}$: Small ($f \le 8$: 1-RTT prefetch + `Bitmap`), Large ($10 < f \le 10{,}000$: ~512K-elem parent morsels + strict 2-RTT + `Runs` + drop offsets permit before `NeedElements`), Giant ($f \gg 10{,}000$: 1 row + sub-chunk stream); Unnest-and-Broadcast (`#9062`) pushing element filters/aggs down + `RunEnd` parent scalar broadcast; cross-domain `list_contains`/`list_any`/`list_all` & 0-data `SUM(LIST_SUM(L))` (excluding null/dead parents before mapping elements). | `Plan::Nested(ListPack)`, parent `RowSet`, `IoCx` | Filtered/projected list `ArrayRef` | Drops offsets permit before element fetch (`S4`) | Design §3.2 (298–300), `R5`, `S4` |
| **F41** | Execution (`src/morsel/`) | Parameterized Cross-Engine Pushdown Aggregates | `P1` | `SUM(accum_type, overflow, empty, nan_policy)` (`Summary::Exact` vs `Fallback`); `MIN/MAX(FloatOrder::{SkipNaN, TotalOrderNaNHigh})` with single-col extremal self-pruning; `FIRST/LAST` wrapped with `(row_ordinal, val)`; `GROUP BY` (`DictArray` explicit `null_code` slot + `-0.0 -> +0.0` normalization + 0-I/O `ExactConstant` zones); `Dict` 0-`codes` `MIN/MAX/COUNT(DISTINCT)` (when `all_values_referenced && unfiltered`) & `D`-sized `SUM`/`GROUP BY` histogram. | `AggSpec`s + `ZoneSource` / leaf arrays + `RowSet` | Per-morsel / per-zone aggregate partials | Overflow/NaN ambiguity emits `Summary::Fallback` | Design §3.2 (296), §3.5 (316–320), `R13`, `S7` |
| **F42** | Execution/Driver (`src/morsel/`, `src/scan/`) | `Worker::Drop` RAII Cleanup | `P0` | Dropping a `Worker` mid-lease deterministically frees `SegmentBudget` permits, removes/wakes `FlightTable` waiter slots, drops `IoScope` (cancelling uncommitted prefetch/announce interests), and drops `Lease`/`SpanGuard` (emitting `Empty(Range<u64>)` into `OrderBuffer`). | Dropped `Worker` | Cleanly released permits, scopes, waiters, tombstones | Zero leaks or `RowOrdered` hangs on early `LIMIT` or cancel | Design `R2`, `R20`, `S0`, `S8` |
| **F43** | Driver 1 (`src/scan/`) | `Scan`, `Frontier`, `Worker`, `Progress` | `P0` | `Scan::open(plan, query, opts)` -> `Arc<Scan>`; `Frontier` deque (`Scout`s at back, pruned `Lease`s at front for TTFB/`LIMIT` DFS); per-worker `Lease` with `Cursor` Bisect-on-Steal; `WorkerState` enum; `Worker::step(now_ns: u64) -> VortexResult<Progress>` (`Batch \| Yield \| Blocked(Waiter) \| Done`); `OrderMode::{Unordered, WorkerOrdered, RowOrdered}`; supports point lookup/vector hydration via caller-supplied `RowSet::{Indices, Bitmap}`. | `Arc<Plan>`, `CompiledQuery`, `ScanOptions`, `now_ns: u64` | `Progress` stream of `Batch`es | `VortexResult::Err`; RAII `SpanGuard` prevents ordering hang | Design §1 (32,36,68–69), §2.3 (207–223), §3.3 (304–306) |
| **F44** | Driver 1 (`src/scan/`) | Lock-Free `DynamicFilter` | `P0` | `ArcSwap<FilterSnapshot>` stamped with monotonic `gen: u64`; advisory & non-blocking (`Scan` never stalls waiting for it, never invalidates already-emitted rows); `MorselRunner` re-runs `ZoneSource::eval_stat_expr` before expensive steps only when `gen` advances. | Runtime join/limit pushdown snapshot | Atomic snapshot publish + incremental zone pruning | Invalid/stale `gen` safely ignored; never panics | Design §1 (65), §2.3 (219), §3.4 (309), `S8` |
| **F45** | Distributed Split (`src/split/`) | `Splitter` State Machine | `P0` | `Scan::splitter(plan, target_splits)` -> `Splitter` (`SplitState` enum) stepped via `SplitProgress::{Blocked(Waiter), Done(Vec<Split>)}`; expands ONLY minimal metadata hierarchy (manifests -> files -> row-group boundaries) to balance `target_splits` serializable `Split`s embedding pre-fetched metadata slices. | `Arc<Plan>`, `target_splits: usize` | `Vec<Split>` ready for distributed workers | `VortexResult::Err` on metadata I/O failure | Design §1 (70), §7.1 (431) |
| **F46** | Driver 2 & 3 (`src/semi_join/`, `src/merge/`) | `SemiJoin` & `Merge` Contracts / Scaffolding | `P2/P3` (contracts `P0`) | Clean design contracts & compile-checked trait/API scaffolding (without blocking Phase 0/1 `Scan` priority): `SemiJoin` (`open`, `push_keys`, `finish_keys`, `worker`, `scheduler`, `ProbeProgress::{Batch, Yield, NeedKeys { seek_hint }, Blocked(Waiter), Done}`, `SemiJoinState`, persistent `FileCursor`, global `seek_hint`, 4–16 lazy `Lease`s, bounded-wave `KeyOrdered`) and `Merge` (`open`, `step`, `MergeProgress::{PassthroughZone, Batch, Yield, Blocked(Waiter), Done}`, `MergeState`, `MergePolicy::{KeepAll, LastWriteWins, Combine}`). | Sorted `Plan`(s), `SortOrder`, probe keys / `MergePolicy` | Compile-ready contracts in Phase 0/1; full execution in Phase 2/3 | Explicit `Unsupported`/unimplemented guard only if called before Phase 2/3 | Design §1 (33–34,55–66), §2.3 (225–257), §3.5 (321–323), `R9`, `R10`; ORIG_REQ:11,29 |
| **F47** | Format (`src/formats/vortex/`) | Vortex (`core2025.05+`) Lowering | `P1` | Lowers Vortex files to `Plan::Zoned / Struct(FieldTable) / Dict / ListPack / VariantFlatLeaf / LeafNode`: lazy `FileStatistics` indexed $O(K)$ by projected `ColId`, raised FlatBuffers `VerifierOptions` (10K–100K cols), per-chunk `variant_get` before `Chunked(Variant)` concat (>32 shredded dicts), `Chunking::Aligned` slicing, Arrow `RecordBatch` + Vortex `ArrayRef` emission. | Vortex file `ObjectSpec` + `vortex-file`/`layout` metadata | `Arc<Plan>` + Arrow/Vortex batches | `VortexError` on corrupt footer/schema/FlatBuffer | Design §5 (362), `R11`, `R12`, `R14`, `S1`–`S5` |
| **F48** | Format (`src/formats/parquet/`) | Parquet (v1/v2) Lowering | `P1` | Lowers Parquet files to `Concat[RowGroups] -> Zoned(ColumnIndex + BloomFilter) -> Struct(FieldTable) -> ParquetColumnChunk / Dict / ShreddedPack`, reading via `IoScheduler` + `IoIntent::Announce`, outputting Arrow `RecordBatch` / Vortex `ArrayRef`. | Parquet file `ObjectSpec` + footer | `Arc<Plan>` + Arrow/Vortex batches | `VortexError` on invalid Parquet metadata/pages | Design §5 (363), §7.3 (466) |
| **F49** | Format (`src/formats/parquet/`) | Parquet Stats, Dict Gating, Seek & Encodings | `P1` | Restores `CompareMode::Float` pruning without `NanCount` (`±0.0` widen); respects truncated string & deprecated v1 stats (`ExactConstant` guard); gates `Plan::Dict` strictly on `encoding_stats` proving 100% dict pages (else non-dict fallback); sets `seekable_granularity = RowGroup` when `OffsetIndex` absent; eager decode for `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, and nullable `PLAIN`. | Parquet row-group/page metadata & pages | Sound pruning, dict lowering, and exact decoded arrays | Falls back safely (no false pruning, no wrong dict, no invalid bisects) | Design §5 (363), `R6`, `R15`, `R18`, `S7` |
| **F50** | Format (`src/formats/parquet/`) | Parquet `ShreddedPack` Nested Dremel | `P1` | Implements `NestedNode` strictly in `0..N_parent` for Parquet `List`, deep nullable `Struct` (4–16 levels, 1%–99% parent nulls), `Map<K, V>`, and `FixedSizeList<f32, 1536>`; decodes Dremel rep/def offsets & validity **once** across 50+ struct leaves via `ColumnCache`, and skips unmatching `FixedSizeList` vectors via `RowSet::Runs`/`Indices` before decode. | Parent `RowSet`, projected `ColMask`, leaf page buffers | Aligned nested `ArrayRef` in `0..N_parent` | Exact null propagation; 0 off-by-one rep/def shifts | Design §3.2 (301), §5 (363), `R5`, `S3`–`S5` |
| **F51** | Formats (`src/formats/{orc,iceberg,postgres}/`) | Phase 2/3 Format Plug-In Hooks | `P2/P3` | Feature-gated (`orc`, `iceberg`, `postgres`) plug-in contracts: ORC (`Concat[Stripes] -> Zoned(10K RowIndex) -> OrcGroup`, 1-RTT `StripeFooter+IndexStreams`, `(+ blockSize + 3)` span + detached `(ObjectId, stream_id, block_off)` `SegmentCache`), Iceberg v2/v3 (`Lazy(Snapshot)` metadata-only `DELETES` expand -> prune data -> pre-loaded `RowSet` / lazy `DeleteSource`, Puffin DV 8B+CRC-32, v2 pos-delete `SemiJoin`, v3 `initial-default` null-parent masking, explicit `Unsupported`/`Residual::AntiJoin` on eq-deletes), PostgreSQL (`RowSpace::Sparse`, leaf `C_exists`, BRIN `BoundedMin/Max`, zero-pin unpack, 18B `ToastRef`, `LP_REDIRECT` skip). | Format objects / PG buffers | `Arc<Plan>` plug-ins | Eq-deletes return `Error::Unsupported` / `Residual::AntiJoin` | Design §0.8, §5 (364–366), `R7`, `R8`, `R17`, `S6`, `S7` |
| **F52** | Benches (`crates/scandal/benches/`) | Tier-0 Divan Pure-Kernel Microbenches | `P0` | 5 Divan microbenches (`row_set.rs`, `sorted_probe.rs`, `loser_tree.rs`, `coalesce.rs`, `scheduler.rs`) with `--sample-count 5 --sample-size 10`, `sample_size = 64` for sub-us ops, `divan::AllocProfiler`, `black_box` inputs, returning computed outputs past timer. | Synthetic skewed inputs (`0%..100%`) | Latency & allocation profiles | Benchmarks compile & run cleanly in 1–5s | Design §7.1 (413–419), §7.3 (472) |
| **F53** | Bench Harness (`crates/scandal-bench/src/`) | Rung-1 `SimObjectStore` & `ThrottledObjectStore` | `P0` | `sim_s3.rs`: virtual-clock deterministic store asserting exact GET counts, byte amplification, and RTTs; `throttled_store.rs`: `Arc<dyn ObjectStore>` with configurable TTFB + token-bucket bandwidth cap shared apples-to-apples by `scandal` and `parquet-rs`/`vortex-file`. | `ByteRead` / `object_store` Range GETs | Bytes + deterministic I/O telemetry counters | Deterministic virtual errors (`UnexpectedEof`, injected faults) | Design §7.1 (436–437), §7.3 (476) |
| **F54** | Bench Data (`crates/scandal-bench/src/gen.rs`) | Tier-1 Coarse Dataset & Chaos Fixture Generator | `P1` | Generates paired Parquet (Zstd-3 + 64 KiB dicts + page index) and Vortex datasets: **TPC-H SF=0.1**, **ClickBench 1M rows**, **StatPopGen 5K rows** (4,151 elems/row), **1K-col wide**, **mixed `Variant`** (>32 dicts), plus `S3`/`S5`/`S9` fixtures (deep nullable structs, `Map`, `FixedSizeList<f32, 1536>`, giant `RunEnd`/Zstd, Parquet lacking `OffsetIndex`). | Deterministic RNG seeds | On-disk / in-memory Parquet & Vortex benchmark suites | Clean I/O `Result` if fixture path unwritable | Design §7.1 (438), §7.3 (473), §7.5 |
| **F55** | Benches (`crates/scandal-bench/benches/`) | `standalone_vs_native.rs` & `sim_cloud.rs` | `P1` | Head-to-head standalone reader benchmarks (emitting Arrow `RecordBatch`, zero host query engines): `scandal` vs `parquet-rs` (`ParquetRecordBatchStreamBuilder` + `RowFilter` + page index) and `scandal` vs `vortex-file` V1/V2 across NVMe, `ThrottledObjectStore`, and `sim_cloud.rs` (`--warmup 1 --iters 3`); Phase 2 extends to `orc-rust`/`iceberg-rust` & Tier-2 full SF. | Tier-1 datasets + query specs | Throughput, TTFB, GET count, byte amp, peak RSS | Fails gate if `scandal` regresses behind native readers or corrupts output | Design §0.3, §7.1 (440–442), §7.3 (462–478) |
| **F56** | Rung-2 & Profiling (`scripts/toxiproxy.sh`) | Local HTTP Range/S3 + `toxiproxy` + Cachegrind/Samply | `P1/P2` | `scripts/toxiproxy.sh` spinning up local HTTP Range / S3 server behind `toxiproxy` injecting 30–60ms TTFB, jitter, bandwidth caps, `reset_peer`, `timeout` (`S8`); profiling runbook with `--profile samply` / `valgrind --tool=cachegrind --cache-sim=yes --branch-sim=yes` + `cg_annotate`. | HTTP Range / bench binaries | Real TCP multiplexing telemetry + fault recovery + cache/branch profiles | Test fails on `reset_peer`/`timeout` hang or corrupt rows (note: `toxiproxy`/`samply` require install in VM) | Design §7.1 (444), §7.3 (477), §7.4 (480–487) |
| **F57** | Verification (`tests/` across crates) | `S0`–`S9` Chaos/Stress Gates & Differential Tests | `P0–P2` | `S0`–`S9` adversarial gates mapped to phases (`P0`: `S0`, kernel diff props across `0%, 0.1%, 50%, 99.9%, 100%`, core `S9`; `P1`: `S1`–`S5`, `S7` Vortex+Parquet parity, `S8` S3/`toxiproxy`/`LIMIT`/`DynamicFilter`, `S9` full; `P2`: `S6` Iceberg pos-deletes/eq-reject, `S7` ORC, `S8` `SemiJoin`). | Chaos configs & synthetic/Tier-1 inputs | Bit-identical parity vs 1-thread reference + hard RSS/GET/panic invariants | Any deadlock, wakeup loss, `Range<u64>` gap, OOM, or mismatch fails gate | Design §7.2.5 (458), §7.5 (489–502) |

---

#### Edge Cases Discovered

| # | Feature | Input / Scenario | Observed / Required Spec Behavior |
|---|---|---|---|
| **E1** | `IoScheduler` (`F28`, `F29`) | 4 KiB `ByteBuffer` slice retained in `EntryState::Held` / `SegmentCache` from a coalesced 16 MiB read | **Detach-on-Retain** triggers whenever `slice.len() * 4 < backing.capacity()`, copying the 4 KiB slice into its own buffer so the 16 MiB backing drops immediately (`R4`, `S9`). |
| **E2** | `IoScheduler` + `SegmentBudget` (`F29`, `F31`) | Prefetch flood while budget > 75% OR tight `2 MiB` budget with 16 concurrent `RowOrdered` workers | `Prefetch` declines above 75% utilization; `Demand::seeds` orders `(Priority::{Pioneer, Demand, Prefetch}, seq)` so Global Pioneer (lowest `(row_start, depth)`) evicts `cached_bytes` and can overshoot budget without deadlocking (`R3`, `R19`, `S0`). |
| **E3** | `FlightTable` (`F33`) | Initiator worker drops/aborts/cancels mid-flight while N secondary workers await `Waiter` | Waiter-refcounted `FlightTable` promotes or cleanly restarts the flight and wakes waiting `Waiter`s; zero hangs and zero lost wakeups (`R1`, `S0`). |
| **E4** | `OrderBuffer` + `RowLimit` (`F34`) | `RowOrdered` scan with `LIMIT 100`, out-of-order `Scout`s, and 0-row pruned morsels | RAII `SpanGuard` emits `Empty(Range<u64>)` on prune/drop/error; workers check advisory `speculative_cutoff_row`; `OrderBuffer` decrements `remaining_limit` strictly at `next_expected_row` (`R2`, `S8`). |
| **E5** | `Cursor` + Parquet (`F20`, `F49`) | Parquet RowGroup without `OffsetIndex` under idle worker steal | `LeafNode::seekable_granularity()` returns `SeekGranularity::RowGroup`; `Cursor` Bisect-on-Steal is disabled so workers never split non-seekable row groups (`R15`, `S7`). |
| **E6** | Float Stats Pruning (`F14`) | `x == +0.0`, `x < 5.0`, `x != 5.0`, or `x < NaN` over Parquet/ORC missing `NanCount` | `==, <, <=, >, >=` against non-NaN literals widen bounds (`min == +0.0 -> -0.0`, `max == -0.0 -> +0.0`) and prune soundly **without `NanCount`**; `!=`, `TotalOrder`, and all `satisfy` require `NanCount == Some(0)` (`R6`, `S7`). |
| **E7** | `ExactConstant` & `MIN/MAX` (`F15`, `F41`) | Truncated Parquet string bounds, `min == max` with `null_count > 0`, or multi-aggregate `SELECT MIN(a), MAX(b)` | Truncated/deprecated bounds or `null_count > 0` or `nan_count != Some(0)` forbid `ExactConstant` (`satisfy`); extremal self-pruning activates ONLY if *all* aggregates are extremal on the *same* column (`R6`, `R13`). |
| **E8** | `Plan::Dict` Pushdown (`F16`, `F38`) | Fallible expr (checked div / `CAST`) pushed onto `Dict::values` with `!all_values_referenced`, or nullable `codes`, or `< D/16` live rows | Reject pushdown onto `values` unless `f` is null-strict & infallible; when `live_rows.len() * 16 < D`, skip full `values` decode and run `values.take(codes[live_rows])` then `f`; `all_false` values mask yields `DefinitelyFalse` in 0 `codes` I/O (`R14`, `S1`). |
| **E9** | Mixed `Variant` & `ChunkedArray` (`F39`, `F47`) | `Chunked(Variant)` with >32 shredded dicts across chunks; `StructArray` with mismatched child chunk boundaries | Run `variant_get` **per-chunk before concat** (preventing `execute_scalar` cliff); `Chunking::Aligned` slices `StructArray` fields to local union of projected chunk cuts so zero nested `ChunkedArray`s reach CUDA/DuckDB (`R11`, `R14`, `S1`, `S9`). |
| **E10** | Giant `RunEnd` / Zstd (`F39`) | 100 KiB compressed `RunEnd`/Zstd chunk expanding to 655 MiB | Sub-slice compressed `ArrayRef`s to `Chunking::Aligned { max_rows }` (inspecting `RunEnd`/page headers) *before* canonicalization/export (`R16`, `S9`). |
| **E11** | Large/Nested Lists (`F40`, `F50`) | `StatPopGen` (4,151 elems/row), 2 lists across 4.2M elems, 50% random filter over 64K 2-elem lists, Parquet `List<Struct<50>>` | `RowSet` chooses `Runs` (16B/run vs 527 KiB zeros) or `Bitmap` (1 bit/row vs 512 KiB runs); `ListReadState` drops offsets permit before `NeedElements`; `ShreddedPack` caches Dremel offsets/validity once across all 50 leaves; `SUM(LIST_SUM(L))` excludes null/dead parent rows before mapping elements (`§2.2`, `§3.2`, `R5`, `S4`). |
| **E12** | Parquet Dictionary Fallback (`F49`) | Row-group column chunk switches `RLE_DICTIONARY` -> `PLAIN` mid-chunk | `encoding_stats` check sees non-dict data pages -> does NOT lower to `Plan::Dict`; falls back to `ParquetColumnChunk` (`R18`, `S7`). |
| **E13** | Ultra-Wide Tables (`F10`, `F12`, `F30`) | 1,000 -> 10,000 -> 100,000 columns, projecting `K=5` | `FieldTable::fields(&total_cols)` constructs only `K` fields ($O(K)$); `FileStatistics` indexed $O(K)$; raised FlatBuffers `VerifierOptions`; `ReadBatch` wakes $O(1)$ (`R12`, `S2`). |
| **E14** | `CompressedProbe` (`F23`) | `ALP` with `-0.0` in patches, `FoR` key `< min`, `FSST` string probe | `ALP` excludes patch indices during main binary search and explicitly probes patches for `±0.0`; `FoR` clamps keys to `[min..max]` before subtracting `min`; `FSST` never probes compressed bytes directly (sparse scalar or dense L1 decode to `VarBinView`) (`R10`, `S8`). |
| **E15** | `SemiJoin` Dup Keys & Skew (`F24`, `F46`) | Duplicate probe key split across batches; 1-key skew matching millions of rows | `KeyStream::push()` RLE-collapses runs and holds back the trailing run until next distinct key or `finish_keys()`; `FileCursor` emits 4–16 lazy `Lease`s instead of materializing all matches (`R9`, `S8`). |
| **E16** | `toxiproxy` Faults (`F56`, `F57`) | `reset_peer` / TCP timeout mid-GET on Rung-2 S3 server | Retry/failover or clean bounded error propagation with zero worker hang, zero permit leak (`Worker::Drop` + `SpanGuard`), exact results on retry (`S8`). |

---

### 1.3 Deliverable 3 — Exact Trait, Type & State Machine Contracts

#### A. Verbatim Signatures from `vortex_scandal_complete_design.md` (§2.1–§2.3, §4.1–§4.2)

*(Note: Imports in §2.1:86,91 wrote `vortex_array::CanonicalSlots` and `vortex_io::request::{..., IoScheduler, ...}`, which MUST be replaced by `scandal`-owned `CanonicalSlots` and `IoScheduler` per Deliverable 1 `D5`.)*

```rust
pub enum RowSpace {
    Dense,
    Sparse { stride: u64 },
}

pub enum Chunking {
    Aligned { max_rows: usize },
    Unaligned { target_rows: usize },
}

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

// --- The ONLY 6 traits in the entire engine ---
pub trait LeafNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn dtype(&self) -> &DType;
    fn seekable_granularity(&self) -> SeekGranularity { SeekGranularity::Row }
    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>);
    fn decode(&self, rows: &RowSet, bufs: &ReadBuffers, cx: &mut EvalCx<'_>) -> VortexResult<ArrayRef>;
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
    fn zone_bounds(&self) -> ZoneBounds;
    fn eval_stat_expr(&self, expr: &StatExpr, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<ZoneMask>>;
    fn eval_aggregate(&self, agg: &AggSpec, live_zones: &ZoneMask, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<Vec<Summary>>>;
}

pub trait FieldTable: Send + Sync + fmt::Debug + 'static {
    fn dtype(&self) -> &DType;
    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>>;
}

pub trait NestedNode: Send + Sync + fmt::Debug + 'static {
    fn row_count(&self) -> u64;
    fn dtype(&self) -> &DType;
    fn execute(&self, rows: &RowSet, cols: &ColMask, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<ArrayRef>>;
}

pub trait DeleteSource: Send + Sync + fmt::Debug + 'static {
    fn initial_mask(&self) -> Option<&RowSet> { None }
    fn fetch_deleted(&self, surviving: &RowSet, io: &mut IoCx<'_>) -> BoxFuture<'_, VortexResult<RowSet>>;
}

pub enum RowSet {
    Empty,
    Range(Range<u64>),
    Runs(Arc<[Range<u64>]>),
    Bitmap { base: u64, mask: Mask },
    Roaring(Arc<RoaringTreemap>),
    Indices(Arc<[u64]>),
}

pub struct Waiter { /* epoch-checked */ }
impl Waiter {
    pub fn register(&self, waker: Waker) -> bool;
}

// Driver 1: Scan
pub enum Progress { Batch(Batch), Yield, Blocked(Waiter), Done }
impl Scan {
    pub fn open(plan: &Arc<Plan>, query: &CompiledQuery, opts: ScanOptions) -> VortexResult<Arc<Self>>;
    pub fn splitter(plan: &Arc<Plan>, target_splits: usize) -> Splitter;
    pub fn worker(self: &Arc<Self>) -> scan::Worker;
    pub fn scheduler(&self) -> &Arc<IoScheduler>;
    pub fn dynamic_filter(&self) -> &DynamicFilter;
}
impl scan::Worker {
    pub fn step(&mut self, now_ns: u64) -> VortexResult<Progress>;
}

// Driver 2: SemiJoin
pub enum ProbeProgress { Batch(Batch), Yield, NeedKeys { seek_hint: Option<Scalar> }, Blocked(Waiter), Done }
impl SemiJoin {
    pub fn open(plan: &Arc<Plan>, order: SortOrder, query: &CompiledQuery, opts: SemiJoinOptions) -> VortexResult<Arc<Self>>;
    pub fn push_keys(&self, sorted_keys: ArrayRef) -> VortexResult<()>;
    pub fn finish_keys(&self);
    pub fn worker(self: &Arc<Self>) -> semi_join::Worker;
    pub fn scheduler(&self) -> &Arc<IoScheduler>;
}
impl semi_join::Worker {
    pub fn step(&mut self, now_ns: u64) -> VortexResult<ProbeProgress>;
}

// Driver 3: Merge
pub enum MergeProgress { PassthroughZone { plan: Arc<Plan>, range: Range<u64> }, Batch(Batch), Yield, Blocked(Waiter), Done }
impl Merge {
    pub fn open(runs: Vec<Arc<Plan>>, order: SortOrder, policy: MergePolicy, opts: MergeOptions) -> VortexResult<Arc<Self>>;
    pub fn step(&mut self, now_ns: u64) -> VortexResult<MergeProgress>;
}

// State Machines (Explicit Enums)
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

#### B. Additional Contracts & Enums Named in Spec (Required in `PROJECT.md`)

1. **Remaining Explicit State Machine Enums**:
   - `SplitProgress { Blocked(Waiter), Done(Vec<Split>) }` & `SplitState` (metadata expansion phases for `Splitter::step(now_ns)` -> `SplitProgress`).
   - `WorkerState` (inside `scan::Worker`: e.g., `Stealing`, `RunningMorsel(MorselRunner)`, `WaitingBudget`, `Done`, dropped via RAII `Worker::Drop`).
   - `FlightState` (inside `FlightTable`: e.g., `InFlight { waiters, generation }`, `Completed(SharedVortexResult<T>)`, `Abandoned`).
   - `SemiJoinState` & `MergeState` (state enums backing Driver 2 & Driver 3 steps).
2. **Supporting Descriptor & Kernel Types**:
   - `SeekGranularity { Row, RowGroup }`
   - `ZoneBounds` (uniform fixed `zone_len` OR ragged Parquet page row `Range<u64>` spans)
   - `ZoneMask` (per-zone `DefinitelyTrue` / `DefinitelyFalse` / `Unknown` evaluation result), `Summary { Exact(Scalar/Stats), Fallback }`, `SummaryQuery`, `StatExpr`, `AggSpec`
   - `ColMask` (compact sparse/bitfield column index set supporting $O(K)$ projection on 100K cols), `FieldId`, `ShareId`
   - `OrderMode { Unordered, WorkerOrdered, RowOrdered }` (`Scan`) and `KeyOrdered { max_overlap: usize }` (`SemiJoin`)
   - `SortOrder { direction, nulls, collation, null_eq, nan_eq }` & `KeySlice`
   - `MergePolicy { KeepAll, LastWriteWins, Combine }`
   - `DynamicFilter` (`ArcSwap<FilterSnapshot>` + `gen: u64`, methods `update(...)`, `snapshot()`, `gen()`)
   - `Cursor` (`#[repr(align(64))]`, single `AtomicU64` packing `(claimed_idx: u32, end_idx: u32)`)
   - `EvalCx` (wraps Vortex `ExecutionCtx` + owned `CanonicalSlots` keyed by `ArrayRef::addr()`)
3. **Owned `io/` Contracts (adapted from Vortex PR `#12594` + 3 Hardenings)**:
   - Public types (methods on `impl` blocks only, zero naked `pub fn`s): `ObjectId(pub u32)`, `ObjectIdentity { location, version, scope }`, `ObjectSpec { identity, open, concurrency, coalesce, len }`, `ObjectRegistration`, `ByteRead { Range { offset, len, alignment }, Suffix { len } }`, `IoRequestId(pub u32)`, `IoIntent { Fetch, Prefetch, Announce }`, `IoRequest { intent, request, read }`, `IoBatch`, `IoOwnerId(pub u64)`, `ReadResult { bytes, object_len }`, `Completion { owner, request, result }`, `IoSlot`, `PhysicalReadId(pub u64)`, `PhysicalRead { id, identity, open, read }`, `IoLimits { in_flight_bytes, concurrency }`, `Priority { Pioneer, Demand, Prefetch }`, `Coalescer` (inherent `coalesce` / `coalesce_into` methods), `IoScheduler`, `IoSession`, `IoScope`, `ReadBatch`.
   - Hardenings over `#12594`:
     1. `EntryState::Held`: Detach-on-Retain whenever `slice.len() * 4 < backing.capacity()`.
     2. `Demand::seeds`: Keyed by `(Priority, seq)` rather than FIFO `u64` alone, bounded by `IoLimits`.
     3. `Waiter::register(waker)` instead of `10ms` `Latch` polling.
4. **Architectural Invariants (Mandatory Everywhere)**:
   - Zero `VTable`s, zero `PlanSlots`, zero downcast registries, zero traits on internal components.
   - Zero module-level `pub fn`s across `scandal`.
   - Exhaustive `enum` state machines only; zero loose `bool` + `Option` + counter flags.
   - Sans-IO execution core: zero syscalls, blocking locks across waits, runtime spawns, or `Instant::now()` inside `scandal` core (explicit `now_ns: u64`).
   - Deterministic RAII cleanup (`Worker::Drop`, `SpanGuard::Drop`, `IoScope::Drop`, `IoSession::Drop`, `ObjectRegistration::Drop`).

---

### 1.4 Deliverable 4 — Red-Team Risk Register Mapping (`R1`–`R20`)

| Risk | Sev | Domain | Failure Mode (Design §6) | Code Invariants & Feature IDs | Test / Gate |
|---|---|---|---|---|---|
| **R1** | FATAL | Concurrency | Worker hitting `FlightTable`, empty `Frontier`, or budget stall has 0 local reads -> hangs or sleeps in `10ms` `Latch`; bolted `KeyStream` bloats `Scan`. | Shared core + separate `Scan` (`Progress`), `SemiJoin` (`ProbeProgress`), `Merge` (`MergeProgress`); waiter-refcounted `FlightTable` (`F33`); epoch-checked `Waiter::register` (`F32`, `F43`, `F46`). | `S0` (Loom + tight budget) |
| **R2** | FATAL | Concurrency | Dense `seq: u64` breaks `RowOrdered` under out-of-order `Scout`s, 0-row pruned morsels, micro-subdivision, and premature `AtomicRowLimit` decrements. | `OrderBuffer` keyed by `Range<u64>`; RAII `SpanGuard` emits `Empty(Range<u64>)` on prune/drop/error; `RowLimit` decrements strictly at `next_expected_row` (`F34`, `F42`). | `S0`, `S8` (`LIMIT 100`) |
| **R3** | FATAL | Budget | Cross-pool decoded-array budgeting deadlocks (`CORE_2026_08_3` lacks uncompressed sizes); `32 × 4 MiB` floors deadlock small budgets. | Relaxed segment-only `SegmentBudget` (`in_use_bytes + cached_bytes`); Global Pioneer evicts cache & can overshoot; `Prefetch` declines `> 75%`; `Chunking::Aligned { max_rows }` (`F29`, `F31`, `F39`). | `S0` (`2 MiB`, 16 workers), `S9` |
| **R4** | FATAL | Memory | Retaining a 4 KiB slice from coalesced 16 MiB `ByteBuffer` pins 16 MiB (`EntryState::Held`, `SegmentCache`, host caches). | **Detach-on-Retain** (`slice.len() * 4 < backing.capacity()`) before storing in `EntryState::Held`, `SegmentCache`, or host caches; compact `VarBinView < 50%` (`F28`, `F31`). | `S9` (4,000× slice pinning) |
| **R5** | FATAL | Formats | Parquet lacks offsets/validity segments (`num_values != N_elem`); `OffsetIndex` uses `0..N_parent`; ORC `RowIndex` seeks 10K-parent strides. | Keep `ListPack` for Vortex (`F40`); `ShreddedPack` (Parquet `F50`) and `OrcGroup` (`F51`) execute strictly in `0..N_parent`, sharing Dremel offsets once in `ColumnCache` (`F37`). | `S4` (`List<Struct<50>>`) |
| **R6** | FATAL | Formats | `with_non_nan_guards` disables 100% of Parquet/ORC float pruning; truncated strings, `±0.0`, `null_count > 0`, and `MAX` self-pruning corrupt results. | `CompareMode::Float` `falsify` without `NanCount` (`==, <, <=, >, >=` vs non-NaN) + `±0.0` widen (`F14`); strict 4-part `ExactConstant` for `satisfy` (`F15`); homogeneous single-col extremal check for `MIN/MAX` self-prune (`F41`, `F49`). | `S7` |
| **R7** | FATAL | Formats | Expanding data before `DELETES` corrupts `Summary::Exact`; loading all deletes OOMs; v2 pos-deletes span files; eq-deletes are multi-GB anti-joins. | Two-phase `LazyNode::expand()` (`DELETES` metadata first); prune data before `DeleteSource`; pre-loaded `RowSet` or lazy `fetch_deleted`; eq-deletes deferred (`Unsupported`/`Residual::AntiJoin`) (`F10`, `F36`, `F51`). | `S6` (Phase 2) |
| **R8** | FATAL | Formats | PG 225× sparse TIDs break `COUNT(*)`; `Buffer` pins block `VACUUM`; `siglongjmp` skips Rust `Drop`; `LP_REDIRECT` double-counts HOT tuples. | `RowSpace::Sparse` + leaf-only `C_exists` (`F7`, `F13`); BRIN `BoundedMin/Max`; zero-pin unpack under `CurrentResourceOwner` + 18B `ToastRef` + parallel `WorkSource` (`F51`). | Phase 3 PG test suite |
| **R9** | FATAL | SemiJoin | Overlapping files deadlock `KeyOrdered`; `Scout` resets across epochs; cross-batch dup keys break ordinals; 1-key skew blows up `Frontier`. | Separate `SemiJoin` driver: RLE `KeyRunEncoder` holds trailing run (`F24`); persistent `FileCursor`; global `seek_hint`; 4–16 lazy `Lease`s; bounded wave `KeyOrdered` (`F46`). | `S8` (`SemiJoin`, Phase 2) |
| **R10** | FATAL | SemiJoin | `search_sorted` hardcodes `ASC+NULLS FIRST`; ALP stores `-0.0` in patches & dummy fills; FoR underflows; FSST isn't order-preserving. | Explicit `SortOrder` + null-only zones; ALP patch exclusion & `±0.0` patch probe; FoR range clamp; FSST sparse scalar or dense L1 `VarBinView` decode (`F23`). | `S8` (`CompressedProbe`, Phase 0/2) |
| **R11** | FATAL | Host Export | Mixed `ChunkedArray` inside `StructArray` crashes `vortex-cuda` & disables DuckDB `ReusableDict`. | `Chunking::Aligned`: local union of projected columns' chunk cuts within each macro-morsel eliminates nested `ChunkedArray`s (`F8`, `F39`, `F47`). | `S9` |
| **R12** | FATAL | Wide / IR | `try_join_all` polls $O(C^2)$; 5,000 VTable plans take $O(C^2)$ restarts; eager `FileStatistics`; FlatBuffers limits; 5,000 CUDA streams. | Concrete `enum Plan` (`F9`), $O(K)$ `FieldTable` (`F10`), $O(K)$ `FileStatistics` + raised FlatBuffers limits (`F47`), single-alloc `ReadBatch` $O(1)$ wake (`F30`), bounded CUDA streams (Phase 3). | `S2` (1K -> 10K -> 100K cols) |
| **R13** | HIGH | Aggs | Vortex `SumV2` (`i64`, overflow->NULL) breaks DuckDB (`i128`), Spark ANSI, ClickHouse; `Min/Max` `skip_nans` breaks DuckDB/PG; `FIRST/LAST` non-commutative. | Parameterize `SUM` & `MIN/MAX` per host semantics (`Summary::{Exact, Fallback}`); wrap `FIRST/LAST` with `(row_ordinal, val)` (`F41`). | `S7` |
| **R14** | HIGH | Dict / Variant | Fallible pushdown to unreferenced `Dict` values crashes; `Shared` blocks `LIKE` kernels; mixed-shred `Variant` hits `execute_scalar`. | Push only null-strict infallible single-col exprs to `Dict::values` (`F16`); sparse-take `< D/16` + owned `CanonicalSlots` (`F38`); per-chunk `variant_get` before concat (`F47`). | `S1` |
| **R15** | HIGH | Concurrency | Two split atomics lose steals/double-claim; flat 2-bit grid breaks ragged Parquet `ColumnIndex` pages. | Pack `(claimed_idx: u32, end_idx: u32)` in single `#[repr(align(64))]` `AtomicU64` `Cursor` (`F20`); per-conjunct `RowSet` `Evidence` (`F19`). | `S0`, `S7` |
| **R16** | HIGH | Outputs | Missing uncompressed sizes allow 100 KiB `RunEnd`/Zstd chunk to allocate 655 MiB during export. | Slice compressed `ArrayRef`s to `Chunking::Aligned { max_rows }` inspecting `RunEnd`/page headers before canonicalization/export (`F8`, `F39`). | `S9` |
| **R17** | HIGH | Formats | ORC 10K strides land mid-256 KiB compression block; sequential `StripeFooter -> IndexStreams -> Data` adds S3 RTTs. | 1-RTT coalesced `StripeFooter + IndexStreams`; extend stride span `(+ blockSize + 3)` and cache decompressed blocks by `(ObjectId, stream_id, block_off)` (`F51`). | `S7` (Phase 2) |
| **R18** | HIGH | Formats | Parquet chunks switch dict->plain mid-chunk; mapping `DELTA_BINARY_PACKED` to FastLanes `DeltaArray` is structurally wrong. | Gate `Plan::Dict` strictly on `encoding_stats` 100% dict; eagerly decode `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, nullable `PLAIN` (`F49`). | `S7` |
| **R19** | MEDIUM | I/O | `Demand::seeds` FIFO lets prefetches starve Pioneer; `Instant::now()` inside core breaks deterministic tests. | Key `Demand::seeds` by `(Priority::{Pioneer, Demand, Prefetch}, seq)` (`F29`); pass explicit `now_ns: u64` into `step()` (`D13`); `CoalesceConfig` + `IoLimits`. | `S0`, `S8` |
| **R20** | MEDIUM | State / RAII | Loose `bool`+`Option` flags hide illegal transitions; dropping `Worker` mid-lease leaks permits & hangs `RowOrdered`. | Explicit `enum` state machines (`F35`, `F43`, `F45`, `F46`); `Worker::Drop` frees permits, `FlightTable` waiters, `IoScope`, and `Lease`/`SpanGuard` (`F42`). | `S0`, `S8` |

---

## 2. Logic Chain

1. **Upstream Pin & Owned Components (`D5`)**: Inspecting `vortex-data/vortex` at `abf3b3aaf` confirms neither PR `#12594` (`ngates/io-scheduler`) nor PR `#12625` (`ngates/scan-canonical-slots`) is merged, and Vortex's workspace `Cargo.toml` enables `parking_lot/nightly`. Therefore `scandal` cannot import `vortex_io::request::IoScheduler` or `vortex_array::CanonicalSlots` (despite the sketch imports in §2.1:87,91); both must live inside `scandal`, built on `ArrayRef::addr()` (confirmed `pub fn` in `abf3b3aaf`) and stable `parking_lot`.
2. **Scope vs Architecture Decoupling (`D2`, `D3`)**: User instructions prioritize `Scan` and standalone `parquet-rs` / `vortex-file` benchmarks while insisting `Scan`, `SemiJoin`, and `Merge` remain cleanly supportable on one shared core. By locking `enum Plan` + the 6 plug-in traits (`F9`, `F10`) and placing pure sync kernels (`ZoneGallop`, `CompressedProbe`, `KeyRunEncoder`, `LoserTree`: `F22`–`F25`) in `kernel/` during Phase 0, `Scan` (`F43`) advances immediately without coupling, while `SemiJoin`/`Merge` (`F46`) remain first-class contract consumers for Phase 2/3.
3. **Efficiency & High-Signal Verification (`D4`)**: Because local `cargo clippy` runs and boilerplate unit tests slow prototyping, `clippy.toml`/lints (`F4`) are configured in repo metadata for CI (`F5`) while local verification concentrates strictly on mathematical/concurrency invariants: differential kernel property tests (`kernel/`), Loom model checks (`S0`), and `S1`–`S9` stress/benchmark gates (`F57`).
4. **Dependency-Driven Layering (`M0` -> `M5`)**:
   - Workspace, lint/fmt configs, and `enum Plan` + 6 traits (`M0`) must precede all modules so zero VTables, zero naked `pub fn`s, and explicit enums hold from commit 1.
   - Pure zero-I/O `kernel/` and AST `compile/` (`M1`) have no I/O or concurrency dependencies and immediately validate `RowSet`, `Cursor`, `Coalescer`, `CompareMode::Float`, `ExactConstant`, and `Dict` pushdown rules via property tests + Tier-0 Divan benches.
   - `io/`, `budget/`, and `sync/` (`M2`) compose `kernel/coalesce` and `kernel/cursor` into the sans-IO `IoScheduler` + `SegmentBudget` + `FlightTable` + `OrderBuffer` + `SimObjectStore`, enabling Loom `S0` chaos verification before executing real formats.
   - `morsel/`, `scan/`, `split/` (`M3`) connect `compile/` + `io/`/`budget/`/`sync/` into `MorselRunner`, `Scan`, `Splitter`, and `ThrottledObjectStore` (plus compile-checked `semi_join/`/`merge/` scaffolding).
   - `formats/vortex` + `formats/parquet` (`M4`) lower real unmodified files onto the `Plan` + 6 traits, unblocking `scandal-bench` Tier-1 datasets, `parquet-rs`/`vortex-file` head-to-head racing, `S1`–`S5`/`S7`–`S9`, and Rung-2 HTTP/`toxiproxy` profiling (`M5`).

---

## 3. Caveats

1. **Unmerged Vortex PR `#12625` Adaptation Detail**: In PR `#12625`, `CanonicalSlots` hooks directly inside `vortex_array::ArrayRef::execute_until` via `WeakArrayRef` (`ArrayRef::downgrade` / `has_weak_refs`) and `ExecutionCtx::with_canonical_slots`. Because `abf3b3aaf` lacks those internal hooks, `scandal`'s owned `CanonicalSlots` (`F38`) must operate at the `scandal` `EvalCx` / `Plan::Dict` / `ColumnCache` boundary (keyed by `ArrayRef::addr()` or `ShareId`, using `execute_parent` / compressed `ScalarFn` kernels first before consulting/filling the canonical cache for `Dict::values`). This architectural boundary should be pinned explicitly in `PROJECT.md` during Milestone 0/3.
2. **Specified-by-Name Types Needing Rust Signature Finalization in `PROJECT.md`**: While `vortex_scandal_complete_design.md` specifies exact Rust blocks for `RowSpace`, `Chunking`, `Plan`, the 6 traits, `RowSet`, `Waiter`, `Scan`, `SemiJoin`, `Merge`, `Progress`, `ProbeProgress`, `MergeProgress`, `ListReadState`, and `MorselState`, the following named types have behavioral contracts but require exact field/method definitions during Milestone 0–3: `SeekGranularity`, `ZoneBounds`, `ZoneMask`, `StatExpr`, `AggSpec`, `SummaryQuery`, `Summary`, `ReadBuffers`, `IoCx`, `EvalCx`, `ColMask`, `FieldId`, `ShareId`, `KeySlice`, `SortOrder`, `Batch`, `ScanOptions`, `SemiJoinOptions`, `MergeOptions`, `MergePolicy`, `DynamicFilter`, `Blueprint`, `CompiledQuery`, `ReadBatch`, `SegmentBudget`, `FlightTable`, `OrderBuffer`, `SpanGuard`, `RowLimit`, `ColumnCache`, `Splitter`, `Split`, `SplitState`, `SplitProgress`, `WorkerState`, `FlightState`, `SemiJoinState`, `MergeState`.
3. **VM Tooling Gaps**: Verified `toxiproxy`/`toxiproxy-server`, `samply`, and `cargo-nextest` are NOT pre-installed in VM `PATH` (`valgrind`, `rustc 1.100.0`, `cargo 1.100.0`, `rustfmt 1.11.0-stable`, `gh` ARE installed). Rung-2 `toxiproxy` testing (`F56`) and `cargo-nextest`/`samply` runs will require either installing those binaries or using Rust-native TCP/HTTP fault-injection proxy + `valgrind --tool=cachegrind` (`§7.4.4`).
4. **`vortex` Dependency `parking_lot` Feature Resolution**: Vortex's own workspace `Cargo.toml` at `abf3b3aaf` declares `parking_lot = { version = "0.12.3", features = ["nightly"] }`. While Cargo ignores root `[workspace.dependencies]` of git dependencies, verify during `M0` `cargo check` that no depended-on Vortex crate turns on `parking_lot/nightly` unconditionally on `rustc 1.100.0` stable (use `CARGO_NET_GIT_FETCH_WITH_CLI=true` if libgit2 fails).
5. **Phase 2/3 Format & Driver Scope**: Per `ORIGINAL_REQUEST.md:11,29`, `orc`, `iceberg`, `postgres`, `SemiJoin` execution, `Merge` execution, and host engine integrations (`DuckDB`, `DataFusion`, `ClickHouse`, `CUDA`) are scoped after Phase 1 `Scan` + `parquet-rs`/`vortex-file` benchmarks succeed.

---

## 4. Conclusion — Deliverable 5: Recommended Milestone Decomposition & E2E Testing Track

### 4.1 Recommended 6-Milestone Plan (Phase 0 -> Phase 1 -> Phase 2 Readiness)

| Milestone | Scope & Features | Dependencies | Single-Cycle Exit Criteria |
|---|---|---|---|
| **M0: Repo, Tooling & Core IR** | Switch `gatesn/scandal` to `develop` (DCO `-s`); `Cargo.toml` workspace/profiles/features (`vortex` pinned `abf3b3aaf`, no `parking_lot/nightly`), `rustfmt.toml`, `clippy.toml`, `AGENTS.md`, `docs/DESIGN.md`, `.github/workflows/ci.yml`, `src/lib.rs` (zero naked `pub fn`s), `plan/` (`RowSpace`, `Chunking`, `enum Plan`, 6 plug-in traits + descriptors, `Zoned`/`Dict` helpers). **Features**: `F1`–`F11`. | None | `cargo check --workspace` passes on `rustc 1.100.0`; `rustfmt --check` passes; `lib.rs` compiles with 0 VTables & 0 naked `pub fn`s; initial commit pushed to `develop`. |
| **M1: Pure Sync Kernels, Query Compiler & Tier-0 Divan** | `kernel/` (`RowSet` 6-variant, `Evidence`, `Cursor`, `Coalescer`, `ZoneGallop`, `CompressedProbe`, `KeyRunEncoder`, `LoserTree`), `compile/` (conjunct split, `falsify`/`satisfy`/`eval`, `CompareMode::Float` without `NanCount` + `±0.0` widen, `ExactConstant`, `O(K)` `ColMask`, `Dict` pushdown rules, `Blueprint`/`CompiledQuery`), Tier-0 Divan microbenches. **Features**: `F12`–`F25`, `F52`. | `M0` | Kernel differential property tests pass across `0%..100%` selectivities (`ALP ±0.0`, `FoR`, `FSST`, `RunEnd`, `RowSet` vs oracle); Divan Tier-0 microbenches compile & run in 1–5s. |
| **M2: Hardened `IoScheduler`, `SegmentBudget`, `Sync` & `S0` Chaos** | Owned `io/` (`IoScheduler`, `IoSession`, `IoScope`, `ReadBatch`, `EntryState::Held` Detach-on-Retain, Pioneer `(Priority, seq)` seeds, `IoLimits`), `budget/` (`SegmentBudget` raw-segment-only, Global Pioneer, 75% prefetch cap, `SegmentCache`), `sync/` (`Waiter`, `FlightTable`, `OrderBuffer`, `SpanGuard`, `RowLimit`), `SimObjectStore`. **Features**: `F26`–`F34`, `F53` (Part 1), `S0`. | `M1` | Loom `S0` passes (`Cursor`, `FlightTable` initiator-abort, `Waiter`, tight `2 MiB` budget / 16 workers / `RowOrdered` with 0 deadlocks, 0 lost wakes, 0 `Range<u64>` gaps); `S9` slice-pinning unit gate passes. |
| **M3: `MorselRunner`, `Scan` Driver, `Splitter` & `Phase 2/3` Contracts** | `morsel/` (`MorselRunner`, `MorselState`, `ListReadState`, EWMA conjunct ordering, `ColumnCache`, owned `CanonicalSlots`, `Chunking::Aligned`/`Unaligned`, `ListPack`, parameterized aggs, `Worker::Drop` RAII), `scan/` (`Scan`, `Frontier`, `DynamicFilter`, `Worker`, 4-arm `Progress`), `split/` (`Splitter`, `SplitState`, `SplitProgress`), compile-checked `semi_join/` & `merge/` contracts/scaffolding, `ThrottledObjectStore`. **Features**: `F35`–`F46`, `F53` (Part 2). | `M2` | In-memory mock-leaf E2E `Scan` tests pass `Unordered`/`WorkerOrdered`/`RowOrdered`, `LIMIT`, `DynamicFilter`, `Splitter`, `Worker::Drop`, `ListPack` regime selection, parameterized aggs, and `CanonicalSlots`. |
| **M4: Phase 1 Format Lowerings (Vortex & Parquet)** | `formats/vortex` (`FileStatistics` $O(K)$, raised FlatBuffers limits, `Zoned`, `Struct(FieldTable)`, `Dict`, `ListPack`, `VariantFlatLeaf` per-chunk `variant_get`, `Chunking::Aligned`, Arrow/Vortex export) and `formats/parquet` (`ParquetColumnChunk`, `ShreddedPack` Dremel shared offsets, `ColumnIndex`/`Bloom`/`OffsetIndex`, `Plan::Dict` gated by `encoding_stats`, float/truncated-string stats, eager decode `DELTA_BINARY_PACKED`/`BYTE_STREAM_SPLIT`/`INT96`/BE-Decimal/nullable `PLAIN`, `SeekGranularity::RowGroup` without `OffsetIndex`). **Features**: `F47`–`F50`. | `M3` | Real unmodified Vortex & Parquet fixtures pass `S1`–`S5`, `S7` (Vortex+Parquet parity), `S9` (no nested `ChunkedArray`s, RunEnd cap) against 1-thread/native reference outputs. |
| **M5: Standalone Benchmarks (`parquet-rs`, `vortex-file`), `S1`–`S5`/`S7`–`S9` & Phase 2 Prep** | `scandal-bench/src/gen.rs` (TPC-H SF=0.1, ClickBench 1M, StatPopGen 5K, 1K-col wide, mixed `Variant`), `standalone_vs_native.rs` (`scandal` vs `parquet-rs` & `vortex-file` on NVMe + `ThrottledObjectStore`), `sim_cloud.rs`, Rung-2 HTTP/`toxiproxy` (`scripts/toxiproxy.sh`), `valgrind --tool=cachegrind` profiling pass; then proceed into Phase 2 (`F46` `SemiJoin`, `F51` Iceberg pos-deletes + ORC, `S6`, Tier-2) until user stops. **Features**: `F51`, `F54`–`F57`. | `M4` | All Phase 1 `S1`–`S5`, `S7`–`S9` gates pass; `scandal` matches or beats `parquet-rs` & `vortex-file` GET counts/RSS/throughput on Tier-1 NVMe, Rung-1 `ThrottledObjectStore`, and Rung-2 HTTP latency/fault tests. |

### 4.2 E2E Testing & Verification Track Breakdown

| Track Stage | Gate IDs | Target Scope | Primary Harness / Tools |
|---|---|---|---|
| **Track T0: Pure Kernel & Microbenches** | Diff props + `Tier 0` | `kernel/` (`RowSet`, `ZoneGallop`, `CompressedProbe`, `KeyRunEncoder`, `LoserTree`, `Evidence`, `Cursor`, `Coalescer`), `compile/` | Differential prop tests across `0%, 0.1%, 50%, 99.9%, 100%` selectivity; `cargo bench -p scandal` (Divan + `AllocProfiler`, 1–5s). |
| **Track T1: Concurrency & Memory Chaos** | `S0`, Core `S9` | `Cursor`, `FlightTable`, `Waiter`, `IoScheduler`, `SegmentBudget`, `OrderBuffer` + `SpanGuard` + `RowLimit` | `cargo test --features loom` (`S0`), `SimObjectStore` deterministic GET/byte assertions, `2 MiB` 16-worker tight-budget `RowOrdered`, 4,000× slice-pinning & 655 MiB `RunEnd` cap (`S9`). |
| **Track T2: Phase 1 Format & Standalone Head-to-Head** | `S1`–`S5`, `S7`–`S9`, `Tier 1`, `Rung 1` | Vortex (`core2025.05+`) + Parquet (v1/v2) `Scan` emitting Arrow `RecordBatch` | `scandal-bench` `gen.rs` + `standalone_vs_native.rs` vs `parquet-rs` & `vortex-file` on NVMe and `ThrottledObjectStore`; strict bit-identical aggregate/row parity across DuckDB/DataFusion/ClickHouse/PG semantics (`S7`). |
| **Track T3: Network Faults & Hardware/Cache Profiling** | `S8`, `Rung 2` | `reset_peer`, timeout, 30–60ms TTFB, jitter, `LIMIT 100`, `DynamicFilter` | `scripts/toxiproxy.sh` (or Rust Axum HTTP Range + fault proxy if `toxiproxy` absent); `valgrind --tool=cachegrind --cache-sim=yes --branch-sim=yes` + `cg_annotate` (`S8`). |
| **Track T4: Phase 2 Expansion** | `S6`, `S7` (ORC), `S8` (`SemiJoin`), `Tier 2` | `SemiJoin` (`ProbeProgress`), Iceberg v2/v3 pos-deletes + eq-delete rejection, ORC `OrcGroup` vs `orc-rust` | Full SF (TPC-H SF=1/10, ClickBench 100M, StatPopGen, PolarSignals, 10K-col wide) vs `orc-rust` & `iceberg-rust`. |

---

## 5. Verification Method

Independently verify every observation and contract in this handoff via:

1. **Source Specifications**:
   - Inspect `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md` lines `1–32`.
   - Inspect `/home/antigravity/vortex_scandal_complete_design.md` lines `1–509` (specifically: §0 lines `7–21`, §1 lines `24–71`, §2 lines `74–273`, §3 lines `277–324`, §4 lines `327–355`, §5 lines `358–369`, §6 `R1`–`R20` lines `372–396`, §7 lines `399–509`).
2. **Local Repo & Toolchain State**:
   ```bash
   git -C /home/antigravity/gatesn/scandal status
   git -C /home/antigravity/gatesn/scandal remote -v
   rustc --version && cargo --version && rustfmt --version
   echo 'use std::fmt;' | rustfmt --config unstable_features=true,style_edition=2024,group_imports=StdExternalCrate,imports_granularity=Item,use_field_init_shorthand=true,normalize_comments=true
   which valgrind gh toxiproxy samply cargo-nextest || true
   ```
3. **Upstream Vortex `abf3b3aaf` & Open PRs (`#12594`, `#12625`)**:
   ```bash
   gh pr view 12594 -R vortex-data/vortex --json number,state,headRefName
   gh pr view 12625 -R vortex-data/vortex --json number,state,headRefName
   gh api "repos/vortex-data/vortex/contents/vortex-io/src/request?ref=abf3b3aaf7e5978f3d8700039669816aadf6632a" --jq '.[].name'
   gh api "repos/vortex-data/vortex/contents/vortex-array/src/array/erased.rs?ref=abf3b3aaf7e5978f3d8700039669816aadf6632a" --jq .content | base64 -d | grep -n "fn addr"
   gh api "repos/vortex-data/vortex/contents/Cargo.toml?ref=abf3b3aaf7e5978f3d8700039669816aadf6632a" --jq .content | base64 -d | grep "parking_lot"
   ```
4. **Invalidation Conditions**:
   - If `vortex-data/vortex` pinned revision is updated past `abf3b3aaf` after merging PR `#12594` or `#12625`, revisit `D5` regarding owning `IoScheduler` / `CanonicalSlots`.
   - If `gatesn/scandal` receives external commits before `M0`, inspect `git log` / branches first before switching/initializing `develop`.
