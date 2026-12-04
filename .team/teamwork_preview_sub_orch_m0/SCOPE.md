# Milestone M0 Scope & Decomposition (`F1`–`F5`)

> **Compound Milestone M0** (Foundation Bootstrap, Core IR, Pure Sync Kernels & Query Compiler) is decomposed per Step 1 -> 2A into **two sequential single-cycle sub-milestones**: **`M0a`** -> **`M0b`**. Every sub-milestone MUST run a complete `Explorer -> Worker -> Parallel Verification Wave (2 Reviewers [only 1 runs full-suite tests] + 2 Challengers + 1 NON-SKIPPABLE Forensic Auditor) -> Gate` cycle, commit cleanly with DCO `-s` (`Nicholas Gates <1928052+gatesn@users.noreply.github.com>`), and push to `origin/develop`.

---

## 1. Architecture & Non-Negotiable Invariants

1. **Concrete `enum Plan` + 6 Plain Dyn-Compatible Traits ONLY** (`D7`, `R12`): Zero `VTable`s, zero `PlanSlots`, zero downcast registries, zero traits on internal structs (`RowSet`, `Cursor`, `Coalescer`, `Blueprint`, `CompiledQuery`, `MorselRunner`, `SegmentBudget`, etc.).
2. **Zero Naked Public Functions** (`D8`): Zero module-level `pub fn foo(...)` anywhere in `crates/scandal`. `crates/scandal/src/lib.rs` exports public types, enums, and the 6 plug-in traits ONLY. All public entry points live as inherent constructors or methods on owning structs/enums.
3. **Explicit `enum` State Machines Only** (`D9`, `R20`): Every stateful component/phase uses data-carrying Rust `enum`s transitioned via exhaustive `match`; zero loose `bool` + `Option<T>` + counter flag combinations.
4. **Sans-IO Execution Core** (`D13`, `R19`): Zero syscalls, blocking locks across waits, runtime spawns, or `Instant::now()` inside core; time is passed explicitly via `now_ns: u64`.
5. **Pinned Vortex `abf3b3aaf` & Owned Components** (`D5`, `Survey 2–3`):
   - Pin `vortex-*` git dependencies to `git = "https://github.com/vortex-data/vortex", rev = "abf3b3aaf7e5978f3d8700039669816aadf6632a"` with `default-features = false` (fetched with `CARGO_NET_GIT_FETCH_WITH_CLI=true`).
   - Use `vortex_array::{dtype, scalar}` (NO `vortex-dtype` or `vortex-scalar`).
   - Omit `parking_lot/nightly`.
   - Do NOT import `vortex_io::request::IoScheduler` (PR `#12594` unmerged) or `vortex_array::CanonicalSlots` (PR `#12625` unmerged); define clean owned seam types/stubs inside `scandal` (`io/` and `morsel/` or `plan/` seams) to be filled out in M1/M2.
6. **VM Tooling & Efficiency Constraints** (`D4`, `Survey 2`):
   - Stable `rustfmt.toml` (`style_edition = "2024"`, `use_field_init_shorthand = true` ONLY — NO nightly options like `group_imports`, `imports_granularity`, `normalize_comments`, `unstable_features`).
   - `.cargo/config.toml` frame pointers ONLY (`-C force-frame-pointers=yes` on unix) — NO `-fuse-ld=mold` or `-fuse-ld=lld`.
   - Configure `clippy.toml` and `[workspace.lints.clippy]` for CI parity, but **skip local `cargo clippy` invocations** during worker/verification checks and avoid superfluous getter/boilerplate unit tests.
   - Zero `.agents/teamwork/` metadata inside `/home/antigravity/gatesn/scandal`.

---

## 2. Feature & Risk Coverage Matrix (`F1`–`F5` + Applicable Survey `F1`–`F25`, `F52`, `R*`)

| M0 Feature | Survey Features | Risk Invariants | Sub-Milestone | Deliverables & Acceptance |
|---|---|---|---|---|
| **F1**: Workspace, Tooling, `develop` Git & Public Surface | `Survey F1–F6` | `D1, D4, D5, D8, R12` | **`M0a`** | Switch unborn `main` -> `develop`, remove `branch.main.*`; workspace `Cargo.toml` (Edition 2024, `rust-version = "1.95"`, resolver 3, profiles `release`, `bench`, `samply`, `bench_assert`, lints); `clippy.toml`; stable `rustfmt.toml`; `.cargo/config.toml`; `AGENTS.md`; `docs/DESIGN.md`; `.github/workflows/ci.yml`; `crates/scandal/Cargo.toml` (`default=[]`, `vortex`, `parquet`, `orc`, `iceberg`, `postgres`, `loom`); `crates/scandal-bench` skeleton; `crates/scandal/src/lib.rs` (types/enums/6 traits only, 0 naked `pub fn`s). |
| **F2**: Concrete `enum Plan` & Six Plug-In Traits IR | `Survey F7–F11` | `D7, D11, D13, R5, R7, R8, R12, R14, R15` | **`M0a`** | `crates/scandal/src/plan/`: `RowSpace::{Dense, Sparse { stride }}`, `Chunking::{Aligned { max_rows }, Unaligned { target_rows }}`, 8-variant `enum Plan` (`Concat`, `Struct`, `Zoned`, `Dict`, `Deleted`, `Nested`, `Lazy`, `Leaf`), 6 plain dyn-compatible traits (`LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource`), descriptor types (`SeekGranularity`, `ZoneBounds`, `ZoneMask`, `StatExpr`, `AggSpec`, `SummaryQuery`, `Summary`, `ReadBuffers`, `IoCx`, `EvalCx`, `FieldId`, `ShareId`, `KeySlice`, `SortOrder`, `ColMask`, `IoRequest`, `IoIntent`, `ByteRead`, `IoRequestId`, `IoScheduler`/`CanonicalSlots` seam stubs, `RowSet` core type or stub so `plan/` compiles cleanly), `Zoned` sub-plan splitting & `Dict` `Struct` projection pushdown helpers. |
| **F3**: Pure Sync Selection & Ordering Kernels | `Survey F18–F21, F52` | `D8, D9, R2, R15, S0, S5` | **`M0b`** | `crates/scandal/src/kernel/{row_set, evidence, cursor, coalesce}.rs`: 6-variant hybrid `RowSet` (`Empty`, `Range`, `Runs`, `Bitmap`, `Roaring`, `Indices`) + `len`, `is_empty`, `intersect`, `union`, `difference`, $O(\log R)$ `slice_to_mask` + diff prop tests across `0%, 0.1%, 50%, 99.9%, 100%`; per-conjunct `RowSet` `Evidence` + `DynamicFilter.gen`; `#[repr(align(64))]` single-`AtomicU64` `Cursor` (`claim_next`, `try_split` disabled on `RowGroup`); bidirectional aligned `Coalescer`; Tier-0 Divan benches `row_set.rs` & `coalesce.rs`. |
| **F4**: Pure Sync Sorted & Merge Kernels | `Survey F22–F25, F52` | `D8, R9, R10, S8` | **`M0b`** | `crates/scandal/src/kernel/{gallop, probe, key_runs, loser_tree}.rs`: `ZoneGallop`; `CompressedProbe` (`SortOrder`, null-only zones, `ALP` patch exclusion + `±0.0`, `FoR` clamp, `FSST` sparse scalar / L1 `VarBinView`, `Dict`/`RunEnd`/`BitPacked`) + diff prop tests `0%..100%`; `KeyRunEncoder` (RLE + held trailing run); $K$-way `LoserTree` (`KeepAll`, `LastWriteWins`, `Combine` + disjoint passthrough); Tier-0 Divan benches `sorted_probe.rs` & `loser_tree.rs`. |
| **F5**: Query Compilation & Symbolic Stat Pruning | `Survey F12–F17` | `D7, D8, D13, R6, R12, R14` | **`M0b`** | `crates/scandal/src/compile/{mod, conjunct, stats_expr, dict_pushdown, mask, blueprint}.rs`: conjunct split; $O(K)$ `ColMask`; 3-form symbolic `falsify`/`satisfy`/`eval` (incl. `falsify(A OR B)`); IEEE-754 `CompareMode::Float` pruning without `NanCount` + `±0.0` widen (`min==+0.0 -> -0.0`, `max==-0.0 -> +0.0`); strict 4-part `ExactConstant` (`Exact` non-truncated/non-deprecated, `min==max`, `null_count==Some(0)`, `nan_count==Some(0)`); null-strict infallible `Plan::Dict` pushdown rules; `Blueprint`/`CompiledQuery`; `RowSpace::Sparse` disables 0-I/O `COUNT(*)` & injects leaf-only `C_exists`. |

*(Cross-check: Every item in Parent Dispatch `M0a` + `M0b` and `PROJECT.md` Features `F1`–`F5` is assigned above with zero omissions.)*

---

## 3. Sub-Milestone Specifications & Interface Contracts

### Sub-Milestone `M0a`: Repo, Tooling, Workspace & Core Plan IR (`F1`–`F2`)
- **State Folder**: `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0a/`
- **Git / Branch**:
  - Switch unborn `/home/antigravity/gatesn/scandal` from `main` to `develop` (`git checkout -b develop`), unset/remove `branch.main.*` config entries.
  - Commit with DCO sign-off `git commit -s` (`Nicholas Gates <1928052+gatesn@users.noreply.github.com>`) and `git push -u origin develop` after Gate PASS.
- **Exact Dependencies & Features**:
  - Workspace root `Cargo.toml`: `edition = "2024"`, `rust-version = "1.95"`, `resolver = "3"`, `license = "Apache-2.0"`, members `["crates/scandal", "crates/scandal-bench"]`.
  - Profiles: `release` (`codegen-units = 1`, `lto = "thin"`), `bench`, `samply` (`inherits = "release"`, `codegen-units = 1`, `debug = "full"`, `lto = false`), `bench_assert` (`inherits = "bench"`, `debug-assertions = true`).
  - Vortex dependencies pinned at `git = "https://github.com/vortex-data/vortex", rev = "abf3b3aaf7e5978f3d8700039669816aadf6632a"` with `default-features = false` (`vortex-array`, `vortex-buffer`, `vortex-error`, `vortex-expr`, `vortex-functions`, `vortex-mask`, `vortex-io`, `vortex-layout`, `vortex-file`, `vortex-arrow`, `vortex-session`, `vortex-utils`, `vortex-parquet-variant`, plus codec crates needed in M0b like `vortex-alp`, `vortex-dict`, `vortex-fastlanes`, `vortex-fsst`, `vortex-runend` as optional/verified). Fetch with `CARGO_NET_GIT_FETCH_WITH_CLI=true`.
  - Never reference `vortex-dtype` or `vortex-scalar` (use `vortex_array::{dtype, scalar}`); never enable `parking_lot/nightly`.
  - Align `arrow-*` (`arrow-array`, `arrow-buffer`, `arrow-cast`, `arrow-data`, `arrow-ipc`, `arrow-ord`, `arrow-row`, `arrow-schema`, `arrow-select`) & `parquet` (`60.2`, features `variant_experimental`, `arrow_canonical_extension_types` wired for `parquet` feature), `object_store = { version = "0.14.2", default-features = false }`, `futures = { version = "0.3.31", default-features = false }`, `tokio = "1.52"`, `roaring = "0.11.4"`, `flatbuffers = "25.2.10"`, `bytes = "1.11.1"`, `rustc-hash = "2.1.1"`, `hashbrown = "0.17.1"`, `ahash = "0.8.15"`, `arc-swap = "1.9"`, `smallvec = "1.15.2"`, `loom = "0.7.3"`, `divan` (`divan = "0.1.21"` or `codspeed-divan-compat = "6.0"` — M0a Explorer must verify `AllocProfiler` API availability before pinning), `parking_lot = "0.12.5"`, `thiserror = "2.0.3"`, `tracing = { version = "0.1.41", default-features = false }`.
  - `crates/scandal/Cargo.toml`: features `default = []`, `vortex` (enables Vortex format dependencies), `parquet` (enables Arrow/Parquet + `variant_experimental` + `arrow_canonical_extension_types`), `orc = []`, `iceberg = []`, `postgres = []` (marker feature flags until M5 so `--all-features` compiles cleanly without Arrow 58/59 vs 60 conflict!), `loom` (optional `loom` dep). Note: core Vortex foundation crates (`vortex-array`, `vortex-buffer`, `vortex-error`, `vortex-mask`, `vortex-expr`, etc.) are required by `enum Plan` & the 6 traits (`ArrayRef`, `DType`, `Scalar`, `VortexResult`, `Mask`), so keep core `vortex-array`/`vortex-buffer`/`vortex-error`/`vortex-mask`/`vortex-expr` as non-optional dependencies with `default-features = false`, while `vortex-file`/`vortex-layout`/`vortex-arrow`/`vortex-io` (or `vortex` feature) gate format lowering!
- **Module Surface & Interface Contract Exported to `M0b`**:
  - `crates/scandal/src/lib.rs`: declares submodules (`pub mod plan; pub mod kernel; pub mod compile;` plus seam/forward modules `io`, `morsel`, etc. as needed) and re-exports public types, enums, and the 6 plug-in traits ONLY (ZERO naked `pub fn`s).
  - `crates/scandal/src/plan/`:
    - `traits.rs`: `LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource`, `SeekGranularity`, `ZoneBounds`, `ZoneMask`, `StatExpr`, `AggSpec`, `SummaryQuery`, `Summary`, `ReadBuffers`, `IoCx`, `EvalCx`, `FieldId`, `ShareId`, `KeySlice`, `SortOrder`, `IoRequest`, `IoIntent`, `ByteRead`, `IoRequestId`.
    - `mod.rs`: `RowSpace`, `Chunking`, `enum Plan` (all 8 variants matching `PROJECT.md` verbatim), re-exports.
    - `zoned.rs`: `Zoned` sub-plan splitting helpers (pruning keeps `zones`, projection keeps `data`, aggregates keep both — implemented as inherent methods on `Plan` or a `ZonedPlanSplit` struct, zero naked `pub fn`s!).
    - `dict.rs`: `Dict` structural & `Struct` projection pushdown helpers (projecting `ColMask` through `Plan::Dict` into `values`, `all_values_referenced`, `ShareId` — inherent methods only).
  - Minimal compilable `crates/scandal-bench` skeleton (`Cargo.toml`, `src/lib.rs`).
  - Minimal `kernel/` & `compile/` & `io/` & `morsel/` forward stubs (`RowSet`, `ColMask`, `IoScheduler`, `CanonicalSlots` placeholder structs/enums) so `plan/` compiles cleanly with `CARGO_NET_GIT_FETCH_WITH_CLI=true cargo check --workspace --all-features` (and `--no-default-features` / `--features vortex,parquet`) and `rustfmt --check`.
- **Gate Exit Criteria**:
  - `CARGO_NET_GIT_FETCH_WITH_CLI=true cargo check --workspace --all-features` passes cleanly on `rustc 1.100.0`.
  - `cargo fmt --all -- --check` passes cleanly with zero warnings.
  - Zero naked `pub fn`s, zero VTables, zero `.agents/teamwork/` inside `/home/antigravity/gatesn/scandal`.
  - Full `M0a` verification wave (2 Reviewers [only 1 runs workspace check/test], 2 Challengers, 1 Forensic Auditor) passes -> committed `-s` and pushed to `origin/develop` -> immediate intermediate notification to `b0de5239067c96dab9cf05b4457a8d2a`.

### Sub-Milestone `M0b`: Pure Sync Kernels, Query Compiler & Tier-0 Divan (`F3`–`F5`)
- **Dependencies**: Starts ONLY after `M0a` Gate PASS and push to `origin/develop`.
- **State Folder**: `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0b/`
- **Scope & Deliverables**:
  1. `crates/scandal/src/kernel/`:
     - `mod.rs` (zero naked `pub fn`s; re-exports types only)
     - `row_set.rs`: 6-variant hybrid `RowSet` (`Empty`, `Range(Range<u64>)`, `Runs(Arc<[Range<u64>]>)`, `Bitmap { base: u64, mask: Mask }`, `Roaring(Arc<RoaringTreemap>)`, `Indices(Arc<[u64]>)`), adaptive `len`, `is_empty`, `intersect`, `union`, `difference`, $O(\log R)$ `slice_to_mask(Range<u64>) -> Option<Mask>` + differential property tests vs brute-force reference oracle across `0%, 0.1%, 50%, 99.9%, 100%` selectivities (including StatPopGen & random-2-element-list skew cases).
     - `evidence.rs`: per-conjunct `RowSet` `Evidence` (`DefinitelyTrue`, `DefinitelyFalse`, `Unknown`), ragged Parquet `ColumnIndex` span integration, `DynamicFilter.gen` tracking.
     - `cursor.rs`: `#[repr(align(64))]` packing `(claimed_idx: u32, end_idx: u32)` in one `AtomicU64` (supporting `loom::sync::atomic::AtomicU64` under `cfg(feature = "loom")` if desired, or `std::sync::atomic::AtomicU64`), `claim_next()`, `try_split()` (returns `None` when `SeekGranularity::RowGroup`), multi-threaded disjointness/exhaustiveness checks.
     - `coalesce.rs`: `Coalescer` + `CoalesceConfig { distance, max_size }`, `coalesce` / `coalesce_into` bidirectional growth over sorted `(Range<u64>, Alignment)`, start alignment down, skipping oversized neighbors without halting growth.
     - `gallop.rs`: `ZoneGallop` monotonic $O(\log \Delta)$ binary/galloping search over sorted zone bounds & key intervals without index-0 resets.
     - `probe.rs`: `CompressedProbe` supporting `SortOrder { direction, nulls, collation, null_eq, nan_eq }` + null-only zone handling across `ALP` (patch index exclusion + explicit `±0.0` patch probing), `FoR` (key clamping before min subtraction to prevent underflow), `FSST` (sparse scalar decode or dense L1 decode to `VarBinView` — never direct compressed-byte order compare), `Dict`, `RunEnd`, `BitPacked` + differential tests vs scalar linear-scan oracle across `0%, 0.1%, 50%, 99.9%, 100%` selectivities (including `-0.0` in ALP patches, out-of-range FoR keys, unsorted/edge cases).
     - `key_runs.rs`: `KeyRunEncoder` RLE-collapsing sorted incoming batches `(unique_key, probe_start, probe_count)` and holding back trailing run across batch boundaries until next distinct key or `finish()`.
     - `loser_tree.rs`: key-only $K$-way `LoserTree` under `MergePolicy::{KeepAll, LastWriteWins, Combine}` + disjoint-key passthrough detection + differential tests vs brute-force $K$-way merge oracle.
  2. `crates/scandal/src/compile/`:
     - `mod.rs` (zero naked `pub fn`s)
     - `conjunct.rs`: splits filter predicate AST into conjuncts `[C_0..C_{m-1}]`; handles `RowSpace::Sparse { stride }` disabling 0-I/O `COUNT(*)` and injecting mandatory leaf-only `C_exists`.
     - `mask.rs`: $O(K)$ `ColMask` (`filter_cols[i]`, `project_cols`, `total_cols`) tested on 10K–100K column schemas to prove sublinear/O(K) scaling.
     - `stats_expr.rs`: 3-form symbolic `falsify(C_i)` / `satisfy(C_i)` / `eval(C_i)` compilation (incl. `falsify(A OR B) = falsify(A) AND falsify(B)`), IEEE-754 `CompareMode::Float` pruning without `NanCount` (`==, <, <=, >, >=` vs non-NaN literal) + `±0.0` widening (`min == +0.0 -> -0.0`, `max == -0.0 -> +0.0`), strict 4-part `ExactConstant` rule (`Exact` non-truncated/non-deprecated bounds, `min == max`, `null_count == Some(0)`, `nan_count == Some(0)`).
     - `dict_pushdown.rs`: null-strict infallible single-col `Plan::Dict` pushdown classifier & rewriter (refuses fallible checked ops / non-strict ops on nullable codes / `DynamicComparison` above `Dict`; supports `Struct` projection into `values`).
     - `blueprint.rs`: `Blueprint` & `CompiledQuery` immutable compiled query structure (`AggSpec` parameterized semantics, `Chunking`, `OrderMode`, `RowLimit`, EWMA `(conjunct_id, shape_hash)` slots), integrating cleanly with `plan/`.
  3. `crates/scandal/benches/`:
     - 4 Tier-0 Divan microbenches (`row_set.rs`, `sorted_probe.rs`, `loser_tree.rs`, `coalesce.rs`) wired in `crates/scandal/Cargo.toml` (`harness = false`), using `divan::AllocProfiler`, `black_box` inputs, returning computed outputs past timer, `sample_size = 64` for sub-us ops.
- **Gate Exit Criteria**:
  - `cargo test -p scandal` passes all differential property tests (`0%, 0.1%, 50%, 99.9%, 100%`) and compiler invariant tests (skip local `cargo clippy` per efficiency directive).
  - `cargo bench -p scandal -- --sample-count 5 --sample-size 10` compiles and completes cleanly.
  - `cargo fmt --all -- --check` passes cleanly.
  - Zero naked `pub fn`s, zero VTables, explicit `enum` state machines, zero `Instant::now()`, `now_ns: u64` sans-IO core.
  - Full `M0b` verification wave (2 Reviewers [only 1 runs full-suite tests/benches], 2 Challengers, 1 Forensic Auditor) passes -> committed `-s` and pushed to `origin/develop`.
