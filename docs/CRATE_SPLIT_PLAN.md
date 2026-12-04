# Wave 8 Format-Crate Extraction Plan (`scandal-{vortex,parquet,iceberg,orc,postgres}`)

This document specifies the exact public-API audit, dependency DAG, feature decoupling, and zero-surprise extraction sequence to split `crates/scandal/src/formats/{vortex,parquet,iceberg,orc,postgres}` into five standalone workspace crates in Wave 8 while keeping `scandal` (`core`) lean, fast-compiling, and format-agnostic.

---

## 1. Public Visibility Audit Across All 5 Format Modules

An automated AST/grep audit of all 36 source files (`25,250` LOC) under `crates/scandal/src/formats/*` against all 54 `pub(crate)` items in `scandal` core confirms:

- **Zero `pub(crate)` backdoors**: Every single `crate::` import used by `formats/vortex`, `formats/parquet`, `formats/iceberg`, `formats/orc`, and `formats/postgres` already resolves to a **`pub` item** on `scandal::{budget, compile, io, kernel, morsel, plan, scan, semi_join, split}`!
- Replacing `crate::` with `scandal::` (and `crate::formats::<fmt>::` with `crate::`) inside each extracted crate requires **zero visibility widening** in `scandal` core.

### Summary of Core Surface Consumed per Format

| Target Crate | Files / LOC | `scandal` Core Modules Consumed (`100% pub`) | Optional Driver Coupling |
| :--- | ---: | :--- | :--- |
| **`scandal-vortex`** | 7 files / `4,823` LOC | `budget::DetachPolicy`, `compile::{AggFloatOrder, AggKind, Blueprint, CompareMode, CompareOp, CompiledConjunct, FalsifyExpr, PredicateExpr, ZoneStats}`, `io::*`, `kernel::{Alp*, CompressedProbe, Fsst*, RowSet, SortedNullSpan, ZoneGallop}`, `morsel::{ListPack, ListRegime}`, `plan::*`, `scan::{OrderMode, Progress, Scan}` | None in `formats/vortex` (uses `kernel::CompressedProbe` directly via `LeafNode::probe_sorted`) |
| **`scandal-parquet`** | 19 files / `19,050` LOC | `compile::*`, `io::*`, `kernel::{CompressedProbe, NullsOrder, SortOrder, SortedNullSpan, ZoneGallop, ZoneKeySpan}`, `morsel::{CanonicalSlots, ColumnCache}`, `plan::*`, `scan::{OrderMode, Progress, Scan}`, `semi_join::{ProbeKey, SemiJoin, SemiJoinOrderMode}` | `ParquetPlanBuilder::{open_semi_join, build_semi_join, build_semi_join_with_schema_map}` & `ParquetStatsExtractor::extract_semi_join_spans*` |
| **`scandal-iceberg`** | 4 files / `492` LOC | `compile::Blueprint`, `io::{IoLimits, IoScheduler}`, `plan::{ColMask, DeleteSource, EvalCx, IoCx, LazyNode, LeafNode, Plan, ReadBuffers, RowSet, RowSpace}`, `scan::{OrderMode, Progress, Scan}` | None |
| **`scandal-orc`** | 5 files / `375` LOC | `budget::DetachPolicy`, `compile::{CompareMode, CompareOp, FalsifyExpr, PredicateExpr, ZoneStats}`, `io::*`, `plan::{AggSpec, ColMask, FieldId, IoCx, NestedNode, RowSet, StatExpr, Summary, ZoneBounds, ZoneMask, ZoneSource}` | None |
| **`scandal-postgres`** | 1 file / `510` LOC | `compile::{AggKind, Blueprint, CompareMode, CompareOp, PredicateExpr, ZoneStats}`, `io::{IoLimits, IoScheduler}`, `kernel::RowSet`, `plan::*`, `scan::{OrderMode, Progress, Scan, ScanAggState}`, `split::{SplitProgress, Splitter}` | None |

---

## 2. Reverse-Coupling & Feature-Gate Audit (`core` $\leftrightarrow$ `formats`)

To ensure strict acyclic crate boundaries (`scandal` core at the bottom, format crates above it, `scandal-datafusion` & `scandal-bench` at the top), four reverse references currently gated by `#[cfg(feature = "vortex")]` or `#[cfg(feature = "parquet")]` inside `crates/scandal/src/` must be relocated during Wave 8:

### A. Reverse References to `vortex` Inside `crates/scandal`
1. **`crates/scandal/src/host/vortex_zones.rs` (`VortexDynamicZones`)**:
   - Currently imports `crate::formats::vortex::{VortexLowerCx, VortexLowererRegistry, VortexSharedState}` and `vortex_file::Footer`.
   - **Wave 8 Move**: Move `vortex_zones.rs` into `crates/scandal-vortex/src/dynamic_zones.rs` (`pub use dynamic_zones::VortexDynamicZones;`). `scandal-vortex` already depends on `scandal` (`scandal::host::DynamicValue`), so `scandal-datafusion` simply imports `scandal_vortex::VortexDynamicZones`.
2. **`crates/scandal/src/semi_join/vortex_zones.rs` + `SemiJoin::open_vortex_file` + `Merge::open_vortex_runs` / `VortexMergeRun` (`merge/{driver,plan_io}.rs`)**:
   - Currently gated on `#[cfg(feature = "vortex")]` inside `semi_join` and `merge` to parse `vortex_file::Footer` `ZonedLayout` stats segments.
   - **Wave 8 Move**: Move `VortexZoneMetaFetch` / `VortexSemiJoinZones` into `crates/scandal-vortex/src/semi_join.rs` (gated on `scandal-vortex` feature `semi-join = ["scandal/semi-join"]`) and `VortexMergeRun` / `open_vortex_runs` helper into `crates/scandal-vortex/src/merge.rs` (gated on `merge = ["semi-join", "scandal/merge"]`), feeding pre-extracted zone spans or lazy zone-meta callbacks into format-agnostic `SemiJoin::open` / `Merge::new`.
3. **`crates/scandal/src/scan/worker.rs:142` (`WORKER_SESSION`)**:
   - Currently registers `vortex_layout::initialize` and `vortex_file::register_default_encodings` when `#[cfg(feature = "vortex")]` is enabled.
   - **Wave 8 Cleanup**: Core `WORKER_SESSION` only needs `vortex-array` + `vortex-expr` + `vortex-functions` (leaf decode in `scandal-vortex` already carries its own file/table `VortexSession` in `VortexSharedState` / `VortexFlatLeaf`). Removing lines 142–148 drops `vortex-file`, `vortex-layout`, `vortex-scan`, and `vortex-io` from `crates/scandal/Cargo.toml` completely!

### B. Arrow Host-Stream Feature Gate (`#[cfg(feature = "parquet")]` $\to$ `#[cfg(feature = "arrow")]`)
- **`crates/scandal/src/host/{stream.rs, partition_stream.rs, sync_scanner.rs, shared_pump.rs}`**:
  - None of these files touch `parquet` or `formats::parquet`! They only use `arrow-array`, `arrow-schema`, and `vortex-arrow` to convert `vortex_array::ArrayRef` batches into Arrow `RecordBatch`es.
  - **Wave 8 Cleanup**: Rename the `scandal` Cargo feature gating `RecordBatchStream`, `PartitionStream`, and `SyncPullScanner` from `parquet` to **`arrow = ["dep:arrow-array", "dep:arrow-schema", "dep:vortex-arrow", "vortex-buffer/arrow"]`**. Then `scandal` core has **zero** dependency on `parquet`, `arrow-cast`, `arrow-ord`, `arrow-row`, `arrow-select`, `vortex-parquet-variant`, `vortex-temporal`, or `vortex-uuid`!

### C. `ProbeKey` & Optional `semi-join` Feature in `scandal-parquet`
- In Wave 7, `scandal` introduced `semi-join` and `merge` Cargo features (`default = ["semi-join", "merge"]`, `merge = ["semi-join"]`).
- In `scandal-parquet`:
  - Either expose `semi-join = ["scandal/semi-join"]` (enabled in `default = ["semi-join"]`) and gate `ParquetPlanBuilder::{open_semi_join, build_semi_join, build_semi_join_with_schema_map}` + `ParquetStatsExtractor::extract_semi_join_spans*` on `#[cfg(feature = "semi-join")]`, **or** move the lightweight 80-LOC `KeyEncode` + `ProbeKey` trait from `scandal::semi_join::key_stream` into `scandal::kernel::probe` (alongside `ZoneKeySpan<K>`) so `ParquetStatsExtractor` doesn't even need `semi-join` enabled unless constructing `SemiJoin<K>`!

---

## 3. Target Workspace Crate DAG (Wave 8)

```text
                      ┌────────────────────────┐
                      │     scandal-bench      │
                      └───────────┬────────────┘
                                  │
                      ┌───────────▼────────────┐
                      │   scandal-datafusion   │
                      │  (deps: scandal[arrow],│
                      │   scandal-vortex,      │
                      │   scandal-parquet)     │
                      └─────┬─────────────┬────┘
                            │             │
        ┌───────────────────┼──────┬──────┼───────────────────┬────────────────────┐
        ▼                   ▼      │      ▼                   ▼                    ▼
┌──────────────┐   ┌───────────────┴┐   ┌───────────────┐   ┌──────────────┐   ┌──────────────────┐
│scandal-vortex│   │scandal-parquet │   │scandal-iceberg│   │ scandal-orc  │   │ scandal-postgres │
│ (4.8K LOC)   │   │  (19.0K LOC)   │   │  (0.5K LOC)   │   │ (0.4K LOC)   │   │   (0.5K LOC)     │
└──────┬───────┘   └───────┬────────┘   └───────┬───────┘   └──────┬───────┘   └────────┬─────────┘
       │                   │                    │                  │                    │
       └───────────────────┴────────────────────┼──────────────────┴────────────────────┘
                                                ▼
                                    ┌───────────────────────┐
                                    │        scandal        │
                                    │ (Sans-IO Core Engine) │
                                    │ features:             │
                                    │  - semi-join (default)│
                                    │  - merge     (default)│
                                    │  - arrow              │
                                    │  - loom               │
                                    └───────────────────────┘
```

### Exact Per-Crate External Dependencies

1. **`crates/scandal` (Slim Core)**:
   - Always-on: `vortex-{array,buffer,error,expr,functions,mask,session,utils}`, `object_store`, `futures`, `tokio` (`sync`, `rt`), `bytes`, `parking_lot`, `arc-swap`, `roaring`, `memchr`, `flatbuffers`, `smallvec`, `hashbrown`, `rustc-hash`.
   - Optional: `arrow` (`arrow-array`, `arrow-schema`, `vortex-arrow`, `vortex-buffer/arrow`), `semi-join`, `merge` (`["semi-join"]`), `loom`.
2. **`crates/scandal-vortex`**:
   - `scandal = { workspace = true }`, `vortex-{array,buffer,error,expr,file,io,layout,scan,session}`, `object_store`, `futures`, `bytes`, `parking_lot`, `rustc-hash`.
   - Features: `default = ["semi-join", "merge"]`, `semi-join = ["scandal/semi-join"]`, `merge = ["semi-join", "scandal/merge"]`.
3. **`crates/scandal-parquet`**:
   - `scandal = { workspace = true }`, `parquet` (`experimental`, `variant_experimental`, `arrow_canonical_extension_types`), `arrow-{array,buffer,cast,data,ord,row,schema,select}`, `vortex-{array,arrow,buffer,error,expr,parquet-variant,session,temporal,uuid}`, `object_store`, `futures`, `bytes`, `parking_lot`, `rustc-hash`.
   - Features: `default = ["semi-join"]`, `semi-join = ["scandal/semi-join"]`.
4. **`crates/scandal-iceberg`**:
   - `scandal = { workspace = true }`, `roaring`, `futures`, `tokio`, `vortex-{array,error}`.
5. **`crates/scandal-orc`**:
   - `scandal = { workspace = true }`, `bytes`, `futures`, `parking_lot`, `rustc-hash`, `vortex-{array,buffer,error}`.
6. **`crates/scandal-postgres`**:
   - `scandal = { workspace = true }`, `futures`, `vortex-{array,error}`.

---

## 4. Step-by-Step Zero-Surprise Extraction Sequence (Wave 8)

1. **Step 1 — Introduce `arrow` feature in `crates/scandal`**:
   - Add `arrow = ["dep:arrow-array", "dep:arrow-schema", "dep:vortex-arrow", "vortex-buffer/arrow"]` in `crates/scandal/Cargo.toml` and switch `host/{mod,shared_pump}.rs` from `#[cfg(feature = "parquet")]` to `#[cfg(feature = "arrow")]`.
   - Lift `KeyEncode` + `ProbeKey` into `scandal::kernel::probe` (re-exporting from `scandal::semi_join` for backwards compatibility).
2. **Step 2 — Extract `scandal-iceberg`, `scandal-orc`, and `scandal-postgres` first (leaf crates, ~1.4K LOC total)**:
   - Move `crates/scandal/src/formats/{iceberg,orc,postgres}` $\to$ `crates/scandal-{iceberg,orc,postgres}/src/`.
   - Mechanical `s/crate::/scandal::/g` on core imports. Verify `cargo test -p scandal-{iceberg,orc,postgres}`.
3. **Step 3 — Extract `scandal-vortex` (`4.8K` LOC + `host/vortex_zones.rs` + Vortex `semi_join`/`merge` openers)**:
   - Move `crates/scandal/src/formats/vortex/*` + `host/vortex_zones.rs` + `semi_join/vortex_zones.rs` into `crates/scandal-vortex/src/`.
   - Move `crates/scandal/tests/{custom_vortex_layout,semi_join_e2e,merge_e2e}.rs` to `crates/scandal-vortex/tests/`.
4. **Step 4 — Extract `scandal-parquet` (`19.0K` LOC)**:
   - Move `crates/scandal/src/formats/parquet/*` $\to$ `crates/scandal-parquet/src/`.
   - Gate `open_semi_join` / `build_semi_join*` on `#[cfg(feature = "semi-join")]`.
   - Move `crates/scandal/tests/{parquet_semi_join_e2e,prop_parquet_dremel}.rs` to `crates/scandal-parquet/tests/`.
5. **Step 5 — Update Downstream Consumers & Cross-Format Tests**:
   - Update `crates/scandal-datafusion/Cargo.toml` to depend on `scandal = { workspace = true, default-features = false, features = ["arrow"] }`, `scandal-vortex`, and `scandal-parquet` (note: `scandal-datafusion` doesn't even need `semi-join` or `merge` compiled!).
   - Move cross-format integration suites (`mixed_format_s7.rs`, `splitter_e2e.rs`, `host_embed_e2e.rs`) to `crates/scandal-bench/tests/` (or dev-dependencies on format crates) and delete `crates/scandal/src/formats/`.
   - Final gate: `cargo check --workspace --all-targets`, `cargo test --workspace`, and `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps`.
