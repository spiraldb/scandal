# Upstream Vortex Feature Requests & Bugfixes

Running log of upstream Vortex API gaps, performance traps, and missing hooks discovered while building `vortex-scandal` against `vortex` rev `abf3b3aaf` (2026-12-04).

---

## 1. Fn-Property-Driven Rules (`vortex-array` / `vortex-expr`)
- **Problem**: Host engines define custom `ScalarFn` and `AggregateFn` implementations to model exact engine semantics. Matching on hardcoded built-in fn IDs prevents host-defined functions from participating in optimizer/pushdown rules.
- **Impact**: Dictionary pushdown, symbolic stat pruning, and 0-I/O aggregate summaries fall back to unpushed execution for custom engine functions.
- **Proposed Upstream Fix**: Expose property traits or metadata on `ScalarFn` and `AggregateFn` (`is_null_strict`, `is_infallible`, `float_order`, `overflow_policy`, `nan_policy`, `empty_policy`) so pushdown and pruning rules can dispatch on semantic properties rather than hardcoded fn IDs.

## 2. Float Stat Pruning Without `nan_count` (`vortex-expr`, `stats/rewrite/helpers.rs:177-200`)
- **Problem**: `with_non_nan_guards` requires `nan_count` to be present before rewriting float comparisons against zone/page min-max statistics.
- **Impact**: Blocks 100% of Parquet and ORC float pruning when `nan_count` is absent (which is common in Parquet/ORC metadata).
- **Proposed Upstream Fix**: Allow IEEE-754 `==`, `<`, `<=`, `>`, `>=` against non-NaN literals to prune soundly without `nan_count` after widening `±0.0` bounds.

## 3. `Buffer<T>` Backing Capacity & Detach Helper (`vortex-buffer`, `buffer.rs:55-64`)
- **Problem**: `Buffer<T>::backing` is `pub(crate)` with no public `backing_capacity()` or detach/shrink-to-fit helper.
- **Impact**: External I/O schedulers and caches must manually track coalesced parent buffer lengths to avoid retaining a 4,000× larger coalesced allocation when slicing out a small range (`R4`/`S9` slice pinning).
- **Proposed Upstream Fix**: Expose `Buffer<T>::backing_capacity(&self) -> usize` (or `is_shared_slice` / `detach(&self) -> Buffer<T>` when backing capacity exceeds slice length).

## 4. `CanonicalSlots` / `WeakArrayRef` & `IoScheduler` (`vortex-array` PR `#12625`, `vortex-io` PR `#12594`)
- **Problem**: Both PR `#12625` (`CanonicalSlots` / `WeakArrayRef`) and PR `#12594` (`IoScheduler` with Pioneer priority, Detach-on-Retain on `EntryState::Held`, and `IoLimits`) are unmerged in `abf3b3aaf`.
- **Impact**: Currently owned and hardened inside `scandal`.
- **Proposed Upstream Fix**: Land PR `#12625` and PR `#12594` upstream so `scandal` can share canonical slot and I/O scheduling primitives directly with Vortex.

## 5. Wide-Table $O(N)$ Metadata Traps (`vortex-file`, `footer/mod.rs:118`, `footer/deserializer.rs:298`, `footer/file_statistics.rs:46-93`)
- **Problem**:
  - `Footer` and `FileStatistics` use default FlatBuffers `VerifierOptions` (unlike `LAYOUT_VERIFIER`), which can hit table/depth limits or $O(N)$ verification overhead on wide schemas.
  - `FileStatistics::from_parts` eagerly builds a `HashMap<FieldPath, usize>` over all $N$ columns on file open.
- **Impact**: $O(N)$ open-time latency and memory allocation on wide tables even when only a small column projection is scanned. Empirically quantified on `wide_10k` (`10,000` columns, $K=5$): `~4.2 ms` (`84%` of NVMe open+scan across `vortex-v1`, `vortex-v2`, and `scandal-vortex`) sits inside `FileStatistics::from_parts` + `10,000`-field `DType` deserialization on `Footer` open, whereas `scandal`'s `VortexFieldTable` + `ReadBatch` take `< 0.3 ms`.
- **Proposed Upstream Fix**: Use relaxed/bounded `VerifierOptions` matching `LAYOUT_VERIFIER` and make `FileStatistics` field-path lookup lazy or on-demand for projected columns only.

## 6. Typed `field_slot(i)` Helper on `StructLayout` (`vortex-layout`, `layouts/struct_/mod.rs`)
- **Problem**: `StructLayout` stores validity at `slot(0)` and field `i` at `slot(i + 1)`. Callers indexing `slot(i)` directly are prone to off-by-1 bugs on nullable structs.
- **Impact**: Easy to introduce subtle validity/field misalignment bugs in external layout readers.
- **Proposed Upstream Fix**: Add a typed `field_slot(&self, field_idx: usize)` (and `validity_slot(&self)`) helper on `StructLayout` / `LayoutRef` to make $O(1)$ lazy child access self-documenting and safe.

## 7. `VariantGet::execute` on Mixed-Shredded `Chunked(Variant)` (`vortex-functions`, `variant_get/mod.rs:182`)
- **Problem**: `VariantGet::execute` falls back to row-by-row `execute_scalar` when given a mixed-shredded `Chunked(Variant)` array.
- **Impact**: Severe throughput regression on shredded/unshredded mixed `Variant` chunks.
- **Proposed Upstream Fix**: Evaluate `VariantGet` per chunk over the child arrays of `ChunkedArray` instead of falling back to scalar row-by-row execution.

## 8. `FlatLayout` Direct Synchronous Decode (`vortex-layout`)
- **Problem**: Decoding an already-fetched `ByteBuffer` from a `FlatLayout` requires constructing a `LayoutReader`, returning a `BoxFuture`, and driving it via `block_on` per chunk.
- **Impact**: Unnecessary async/future allocation and executor overhead on sans-IO hot paths where the buffer is already resident in memory.
- **Proposed Upstream Fix**: Provide a direct synchronous decode method on `FlatLayout` taking an already-fetched `ByteBuffer` and row range/selection.

## 9. `ByteBuffer::slice_ref_with_alignment` Panics When `parent.alignment() < alignment` (`vortex-buffer`)
- **Problem**: `ByteBuffer::slice_ref_with_alignment(sub_slice, alignment)` panics with `"slice_ref subset alignment must at least align to the buffer alignment"` when `parent` comes from `ByteBuffer::from(bytes::Bytes)` (`parent.alignment() == 1`) and `alignment > 1` (e.g. `4`/`8`/`64`), even when `alignment.is_ptr_aligned(sub_slice.as_ptr())` is `true`.
- **Impact**: Zero-copy slicing of aligned sub-ranges out of `Bytes`-backed `ByteBuffer`s panics instead of succeeding or detaching.
- **Proposed Upstream Fix**: Allow `slice_ref_with_alignment` to succeed whenever `alignment.is_ptr_aligned(sub_slice.as_ptr())` holds, regardless of `parent.alignment()`.

## 10. `VortexSession::empty()` Registry Construction Cost (`vortex-session`)
- **Problem**: `VortexSession::empty()` lazily constructs and drops `ArrayKernels`, `ArraySession`, and `ScalarFnSession` registries (`~125 µs` of `ArcSwapMap` + `HashMap` heap churn per call).
- **Impact**: Calling `ExecutionCtx::new(VortexSession::empty())` per morsel in a parallel scan accounted for `74%` of scan CPU (`17.3 ms` out of `23.3 ms`) and global `malloc` contention across 16 threads.
- **Proposed Upstream Fix**: Provide a cheap/shared static default `VortexSession::shared_empty()` (or lightweight `ExecutionCtx::without_session()` / `LazyLock`-backed empty session) so callers don't accidentally rebuild registries on hot paths.

## 11. `vortex-arrow` `from_arrow_field` Gaps (`DataType::Map` and Plain `FixedSizeBinary(N)`)
- **Problem**: `from_arrow_field` does not support Arrow `DataType::Map` or plain `DataType::FixedSizeBinary(N)` without an `ARROW:extension:name = vortex.uuid` extension.
- **Impact**: Discovered by `prop_parquet_dremel.rs` (`#286`): `FixedSizeBinary(16)` fails with `Arrow data type not supported: FixedSizeBinary(16)`, and Parquet `Map<Utf8, Int64>` fails in `ShreddedPack` schema lowering.
- **Proposed Upstream Fix**: Map `FixedSizeBinary(N)` cleanly to `FixedSizeList<u8, N>` (or a dedicated fixed-size binary DType) and support `DataType::Map` in `vortex-arrow` / `DType` schema conversion. *(Note: `scandal` cleanly worked around both gaps recursively in `formats/parquet/metadata.rs` & `stats.rs`.)*
