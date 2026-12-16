# Upstream Vortex Feature Requests & Bugfixes

Running log of upstream Vortex API gaps, performance traps, and resolved friction points discovered while building ScanDAL (`crates/scandal`) against `vortex` rev `abf3b3aaf` (updated 2026-12-05). The workspace now pins rev `f76cabae` (`Cargo.toml`); entries below cite `abf3b3aaf` file:line locations and have not been re-checked against the new rev.

---

## Resolved / Eliminated in Slices 1–5 (Direct Upstream Reuse)

- **Open Function & Expression Vocabulary (`vortex-array` / `vortex-expr`)**: `scandal` eliminated its closed `PredicateExpr`, `AggOp`, `StatOp`, `FalsifyExpr`, and `SatisfyExpr` enums and now compiles arbitrary `BoundExpression` trees, `ScalarFnVTable` (`is_null_sensitive`, `is_fallible`), `AggregateFnRef` / `AccumulatorRef`, and `vortex_expr::stats::{falsify, satisfy, bind_stats}` directly. *(Supersedes the closed-enum blocker in former Item #1; only minor per-function property refinements remain below.)*
- **DataFusion Expression Pushdown (`vortex-datafusion`)**: `vortex_datafusion::convert::DefaultExpressionConverter` is `pub` in `abf3b3aaf` and runs in the bundled integration through `crates/scandal-datafusion/src/expressions.rs` across `LIKE`, `ILIKE`, `CAST`, `CASE`, `IN`, checked arithmetic, and column-to-column comparisons.
- **Nested Path Projection (`vortex-dtype`)**: `vortex_array::dtype::{FieldMask, FieldPath}` replaced `scandal`'s flat `ColumnSelection`, enabling `O(K)` nested struct and shredded `Variant` pruning.

---

## Open `vortex-expr` / `vortex-functions` / `vortex-dtype` Gaps (Slice 4)

### 1. Missing `StatsRewriteRule::satisfy` on `Compare` (`Eq`, `NotEq`) and Prefix `Like`
- **Problem**:
  - `Compare` in `vortex-expr` implements `falsify` for all 6 operators and `satisfy` for `<`, `<=`, `>`, `>=` (plus `Between` and `And`/`Or`), **but** returns `None` from `satisfy` for `CompareOperator::Eq` and `CompareOperator::NotEq`.
  - `Like` / `ILike` implements `falsify` for constant prefix patterns (`'abc%'`), **but** omits `satisfy` when exact `[min, max]` bounds lie strictly inside `[prefix, next_prefix)` with `null_count == 0`.
- **Impact**: Zones where `min == max == lit && null_count == 0` (`Eq`) or `(max < lit || min > lit) && null_count == 0` (`NotEq`) cannot prove `ConjunctSatisfaction::All` via upstream `satisfy` alone (`scandal` currently supplements constant-zone `Eq`/`NotEq` in `compile/stats_expr.rs`).
- **Proposed Upstream Fix**: Implement `StatsRewriteRule::satisfy` for `CompareOperator::Eq`, `CompareOperator::NotEq` (guarded against `NaN`), and constant-prefix `Like`.

### 2. Float Stat Pruning Without `nan_count` (`vortex-expr`, `stats/rewrite/helpers.rs:177-200`)
- **Problem**: `with_non_nan_guards` requires `nan_count` to be present before rewriting float comparisons against zone/page min-max statistics.
- **Impact**: Blocks Parquet and ORC float pruning when `nan_count` is absent in file metadata unless the caller synthesizes `nan_count == 0` after verifying non-`NaN` bounds and widening `±0.0`.
- **Proposed Upstream Fix**: Allow IEEE-754 `==`, `<`, `<=`, `>`, `>=` against non-`NaN` literals to prune soundly without `nan_count` once bounds are verified non-`NaN` and `±0.0`-widened.

### 3. `ListContains` Unconditional Null Sensitivity on Non-Null Needle (`vortex-functions`)
- **Problem**: `ListContains` reports `is_null_sensitive = true` unconditionally even when the needle literal is non-null (where `list_contains(NULL, 'a') -> NULL` is strictly null-propagating on the list input).
- **Impact**: Prevents generic null-strict dictionary and validity fast paths from firing on `list_contains(col, 'tag')` without function-specific special-casing.
- **Proposed Upstream Fix**: Inspect needle nullability in `ListContains`'s `ScalarFnVTable::is_null_sensitive` implementation.

### 4. `FieldPath::starts_with_field` Panics on `root()` or `ElementType` (`vortex-dtype`)
- **Problem**: Calling `FieldPath::starts_with_field` on `FieldPath::root()` (empty steps) or a path starting with `FieldPathStep::ElementType` panics instead of returning `false`.
- **Impact**: Callers building `FieldMask` tries (`FieldMaskExt` in `scandal`) must manually match `path.parts().first()` to avoid panics on root projections and list-element paths.
- **Proposed Upstream Fix**: Make `FieldPath::starts_with_field(&self, field: &FieldName) -> bool` total (`matches!(self.parts().first(), Some(FieldPathStep::Field(f)) if f == field)`).

### 5. Aggregate Overflow / Empty / NaN Semantic Policies (`vortex-array`)
- **Problem**: Host engines differ in `SUM` overflow (`Checked` vs `Wrapping`), empty-group output (`Null` vs `Zero`), and float `NaN` ordering (`SkipNaN` vs `TotalOrderNaNHigh`).
- **Impact**: `scandal` models `SumOverflow`, `SumEmpty`, `SumNanPolicy`, and `AggFloatOrder` alongside `AggregateFnRef` to preserve exact SQL engine parity.
- **Proposed Upstream Fix**: Standardize aggregate option metadata on built-in Vortex `AggregateFn`s so host adapters can configure engine-exact semantics without wrapper accumulators.

---

## Open `vortex-datafusion` Gaps

`scandal-datafusion` depends on upstream `vortex-datafusion` at the pinned Vortex rev for its public `convert` module. That dependency enables file readers. The standalone `scandal-datafusion-adapter` converts basic predicates itself and leaves unsupported expressions in DataFusion unless the application installs a converter. The vendored fork, which existed only to reach `#[doc(hidden)] _scan_engine` internals, was removed on 2026-12-08.

### 9. Make `is_infallible` Public (`vortex-datafusion/src/convert/exprs/mod.rs`)
- **Problem**: `is_infallible(&Expression)`, which `ExpressionConverter::try_convert_dynamic` uses, is `pub(crate)`.
- **Impact**: `crates/scandal-datafusion-adapter/src/expr.rs` keeps its own copy so the unnest rule can hoist element filters only when they cannot fail.
- **Proposed Upstream Fix**: Make it `pub` (or a method on `Expression`) next to `ExpressionConverter`.

---

## Open `vortex-duckdb` Gaps (Wave 15A)

`crates/scandal-duckdb` holds the vendored copy of `vortex-duckdb` (merged on 2026-12-08). The gaps below keep it from being a plain dependency; paths cite upstream files.

### 6. In-Source Codegen in `vortex-duckdb/build.rs` (`build.rs:584-585, 644`)
- **Problem**: `bindgen_c2rust` writes `CARGO_MANIFEST_DIR/src/cpp.rs` (loaded via `#[path = "./cpp.rs"] mod cpp;` in `src/lib.rs:39`, untracked in git) and `cbindgen_rust2c` writes `CARGO_MANIFEST_DIR/include/vortex.h` instead of writing into `OUT_DIR`.
- **Impact**: Consuming `vortex-duckdb` as a Cargo git or registry dependency from a read-only checkout/sandbox fails immediately with `Operation not permitted (os error 1)`. In addition, `DUCKDB_SOURCE_DIR` (`build.rs:724-735`) returns early without emitting `cargo:rustc-link-lib` or allowing a separate `DUCKDB_LIB_DIR`, and `vortex-duckdb` (`v2.0.0` C++ ABI) cannot coexist with `duckdb-rs` (`libduckdb-sys`) due to `links = "duckdb"`.
- **Proposed Upstream Fix**: Emit `cpp.rs` (and generated headers when building as a dependency) into `env!("OUT_DIR")`, and support an explicit `DUCKDB_LIB_DIR` alongside `DUCKDB_SOURCE_DIR` for offline prebuilt linking.

### 7. Promote `ArrayExporter` & `ConversionCache` out of `#[doc(hidden)] pub mod _benchmarking` (`vortex-duckdb/src/lib.rs:50-53`)
- **Problem**: `ArrayExporter` and `ConversionCache` (which zero-copy export Vortex `StructArray`, `DictArray` via `ReusableDict`, `RunEnd`, `Sequence`, and `Constant` directly into DuckDB `DataChunkRef`s) are only exposed under `#[doc(hidden)] pub mod _benchmarking`.
- **Impact**: External scan engines (`vortex-scan` over Vortex, Parquet, and Iceberg) have no stable public exporter API to emit Vortex batches into DuckDB vectors.
- **Proposed Upstream Fix**: Expose `pub mod exporter { pub use ...::{ArrayExporter, ColumnExporter, ConversionCache, DictionaryParts}; }` as a first-class public module.

### 8. Expose `TableFunction` Registration & Filter/Aggregate Converters (`vortex-duckdb/src/{table_function.rs, convert/}`)
- **Problem**: `BindState` (`src/table_function.rs:91`) and `convert::{try_from_table_filter, try_from_bound_expression, try_from_projection_aggregate}` are `pub(crate)`.
- **Impact**: External format lowerers (`vortex-parquet`, `scandal-iceberg`) cannot register custom DuckDB table functions reusing `vortex-duckdb`'s C++ `TableFilterSet`, complex filter, and aggregate pushdown plumbing (unlike `vortex-datafusion`, where `DefaultExpressionConverter` is `pub`).
- **Proposed Upstream Fix**: Expose a public `TableFunction` trait / builder and `pub mod convert` mirroring `vortex_datafusion::convert`.

---

## Open Storage, Buffer, Layout & Session Gaps

### 9. `Buffer<T>` Backing Capacity & Detach Helper (`vortex-buffer`, `buffer.rs:55-64`)
- **Problem**: `Buffer<T>::backing` is `pub(crate)` with no public `backing_capacity()` or `detach()` helper.
- **Impact**: `IoScheduler` (`DemandEntry`) and `SegmentCache` must manually track coalesced parent buffer lengths to compact small retained slices (`< 25%`) and avoid pinning 16 MiB coalesced S3 buffers in RAM.
- **Proposed Upstream Fix**: Expose `Buffer<T>::backing_capacity(&self) -> usize` and `Buffer<T>::detach(&self) -> Buffer<T>`.

### 10. `CanonicalSlots` / `WeakArrayRef` & `IoScheduler` (`vortex-array` PR `#12625`, `vortex-io` PR `#12594`)
- **Problem**: Both PR `#12625` (`CanonicalSlots` / `WeakArrayRef`) and PR `#12594` (`IoScheduler` with Pioneer priority, Detach-on-Retain, split `MemoryPlacement::{Host, Device}` `SegmentBudget`, and `IoLimits`) remain unmerged in `abf3b3aaf`.
- **Proposed Upstream Fix**: Land PR `#12625` and PR `#12594` upstream so `vortex-scan` and `vortex-file` share one scheduler and budget layer.

### 11. Wide-Table `O(N)` Metadata Traps (`vortex-file`, `footer/mod.rs:118`, `footer/file_statistics.rs:46-93`)
- **Problem**: `Footer` uses default FlatBuffers `VerifierOptions`, and `FileStatistics::from_parts` eagerly builds a `HashMap<FieldPath, usize>` over all `N` columns on open (`~4.2 ms` / `84%` of NVMe open+scan on `wide_10k` with `K = 5`).
- **Proposed Upstream Fix**: Match `LAYOUT_VERIFIER` options and resolve `FileStatistics` lazily for projected `FieldMask` paths only.

### 12. Typed `field_slot(i)` Helper on `StructLayout` (`vortex-layout`) & Synchronous `FlatLayout` Decode
- **Problem**: `StructLayout` indexes validity at `slot(0)` and field `i` at `slot(i + 1)`, while `FlatLayout` requires an async `LayoutReader` even when a `ByteBuffer` is already resident in memory.
- **Proposed Upstream Fix**: Add `StructLayout::field_slot(i)` / `validity_slot()` and a synchronous buffer decode entry point on `FlatLayout`.

### 13. `VariantGet::execute` Row-by-Row Fallback on `Chunked(Variant)` (`vortex-functions`, `variant_get/mod.rs:182`)
- **Problem**: `VariantGet::execute` falls back to row-by-row `execute_scalar` on mixed-shredded `Chunked(Variant)`.
- **Proposed Upstream Fix**: Dispatch `VariantGet` per child chunk of `ChunkedArray`.

### 14. `ByteBuffer::slice_ref_with_alignment` & `VortexSession::empty()` Cost & `vortex-arrow` `Map`/`FixedSizeBinary`
- **`ByteBuffer::slice_ref_with_alignment` (`vortex-buffer`)**: Panics when `parent.alignment() == 1` (e.g. `Bytes::into()`) even if `alignment.is_ptr_aligned(sub_slice.as_ptr())` holds.
- **`VortexSession::empty()` (`vortex-session`)**: Allocates fresh registries (`~125 µs` churn per call; `74%` of scan CPU if called per morsel instead of hoisted per scan).
- **`vortex-arrow` `from_arrow_field`**: Rejects `DataType::Map` and non-UUID `DataType::FixedSizeBinary(N)` (handled in `scandal-parquet` via recursive schema/stats mapping).

## Candidate for discussion — guarantees for merging aggregate states

The [pinned aggregate interface](https://github.com/vortex-data/vortex/blob/f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f/vortex-array/src/aggregate_fn/vtable.rs#L198-L213) orders the two inputs to a merge. Engines also need to know whether they can change the grouping of those operations or permute the inputs. A parallel reduction can change either, even if every individual merge respects the interface.

Consider an `AggregateFnVTable::partial_merge_order` method for the bound function, input dtype and options, also exposed on `AggregateFnRef`. The guarantee must include empty inputs, nulls and observable errors.

| Intrinsic guarantee | What an engine may do |
|---|---|
| `NeedsProof` | Keep the evaluation tree unless there is additional evidence. Default for extensions. |
| `InputOrder` | Regroup adjacent states while preserving physical input order. This allows untagged first and last. |
| `AnyOrder` | Regroup and permute states freely under the specified result and error semantics. |

Test checked signed addition with `[MAX, 1, -1]` and floating-point cancellation with `[1e20, -1e20, 1]`. Both expose changes under regrouping. Unsigned counts may qualify for arbitrary order when error behavior is invariant. A composite function must respect every component's guarantee and any extra constraints on the combined state. Include an unknown extension in the conformance suite to exercise the conservative default.

Scandal keeps its [execution strategy](../crates/scandal/src/compile/program/partials.rs) separate. Carrying source positions can recover ordered winners. A host can accept numeric tolerance or prove overflow impossible for specific inputs. Dynamic generation, snapshot stability and mixing decoded rows with metadata all require local checks. Keep these checks until a bound intrinsic guarantee covers the same cases.
