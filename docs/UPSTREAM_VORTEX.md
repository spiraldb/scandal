# Upstream Vortex Gaps

Open upstream Vortex API gaps relevant to ScanDAL against the pinned revision `f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f` in [`Cargo.toml`](../Cargo.toml).

## Expression, dtype and aggregate gaps

### 1. Prefix LIKE satisfaction

Vortex supplies equality and inequality satisfaction, including null and NaN guards. ScanDAL supplements prefix LIKE when exact bounds lie inside the prefix range and the column has no nulls. This rule could move upstream.

### 2. Float pruning without `nan_count`

`vortex-expr`'s `with_non_nan_guards` requires `nan_count` before rewriting float comparisons against zone bounds. Under IEEE-754 ordering, `==`, `<`, `<=`, `>`, and `>=` against non-NaN literals can prune soundly without `nan_count` once bounds are non-NaN and widened for signed zero. ScanDAL implements this check directly in its evidence lattice.

### 3. `ListContains` null sensitivity on non-null needles

`ListContains` reports `is_null_sensitive = true` even when the needle literal is non-null. Inspecting needle nullability upstream would allow generic null-strict dictionary and validity fast paths to apply without special-casing.

### 4. `FieldPath::starts_with_field` on `root()` or `ElementType`

`FieldPath::starts_with_field` panics on `FieldPath::root()` or a path starting with `FieldPathStep::ElementType` instead of returning `false`. Callers in [`crates/scandal/src/plan/fields.rs`](../crates/scandal/src/plan/fields.rs) inspect `path.parts().first()` directly to keep path stepping total.

### 5. Aggregate overflow, empty and NaN policies

Query engines differ in `SUM` overflow (`Checked` vs `Wrapping`), empty-group output (`Null` vs `Zero`), and float `NaN` ordering. Standardizing aggregate option metadata on built-in Vortex `AggregateFn`s would let host adapters declare exact semantics without wrapper accumulators.

### 6. Partial merge order guarantees on `AggregateFnVTable`

The [pinned aggregate interface](https://github.com/vortex-data/vortex/blob/f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f/vortex-array/src/aggregate_fn/vtable.rs#L198-L213) orders the two inputs to a merge. Engines also need to know whether they can change grouping or permute inputs during parallel reduction.

An `AggregateFnVTable::partial_merge_order` method (and matching method on `AggregateFnRef`) could expose three intrinsic levels for the bound function, input dtype and options, covering empty inputs, nulls and observable errors:

| Intrinsic guarantee | What an engine may do |
| --- | --- |
| `NeedsProof` | Keep the evaluation tree unless additional evidence holds. Default for extensions. |
| `InputOrder` | Regroup adjacent states while preserving physical input order. |
| `AnyOrder` | Regroup and permute states freely under the specified result and error semantics. |

ScanDAL keeps its reduction strategy in [`crates/scandal/src/plan/aggregate.rs`](../crates/scandal/src/plan/aggregate.rs), checking overflow, floating-point rounding, dynamic generations and metadata mixing locally.

## DataFusion and DuckDB integration gaps

### 7. Public `is_infallible` in `vortex-datafusion`

`is_infallible(&Expression)` in `vortex-datafusion` is `pub(crate)`. [`crates/scandal-datafusion/src/expr/mod.rs`](../crates/scandal-datafusion/src/expr/mod.rs) keeps its own copy so filter pushdown and unnest rules hoist only expressions that cannot fail.

### 8. `vortex-duckdb` packaging and public exporter APIs

`crates/scandal-duckdb` carries a vendored DuckDB extension bridge because upstream `vortex-duckdb` currently:

- generates `src/cpp.rs` and `include/vortex.h` inside `CARGO_MANIFEST_DIR` instead of `OUT_DIR`, and does not support an explicit `DUCKDB_LIB_DIR` alongside `DUCKDB_SOURCE_DIR`,
- exposes `ArrayExporter` and `ConversionCache` only under `#[doc(hidden)] pub mod _benchmarking`, and
- keeps `BindState` and filter/expression/aggregate conversion helpers `pub(crate)`.

## Buffer, layout and Arrow gaps

### 9. `Buffer<T>` backing capacity and detach helper

`Buffer<T>::backing` is `pub(crate)` with no public `backing_capacity()` or `detach()` helper. Exposing them would simplify compacting small retained slices out of large coalesced read buffers.

### 10. Wide-table metadata overhead in `vortex-file`

`Footer` uses default FlatBuffers `VerifierOptions`, and `FileStatistics::from_parts` eagerly indexes all `N` columns on open rather than resolving statistics lazily for projected `FieldMask` paths.

### 11. `StructLayout` field slots and synchronous `FlatLayout` decode

Adding typed `StructLayout::field_slot(i)` / `validity_slot()` helpers and a synchronous decode entry point on `FlatLayout` for already-resident `ByteBuffer`s would simplify `scandal-vortex`.

### 12. `VariantGet`, `ByteBuffer::slice_ref_with_alignment`, `VortexSession::empty`, and `vortex-arrow`

- `VariantGet::execute` falls back to row-by-row `execute_scalar` on `Chunked(Variant)` instead of dispatching per child chunk.
- `ByteBuffer::slice_ref_with_alignment` panics when `parent.alignment() == 1` even when the sub-slice pointer is aligned.
- `VortexSession::empty()` constructs fresh registries on every call, so hosts must reuse a shared session per scan.
- `vortex-arrow`'s `from_arrow_field` rejects `DataType::Map` and non-UUID `DataType::FixedSizeBinary(N)`; `scandal-parquet` handles both in its own schema mapper.
