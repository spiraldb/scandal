# Survey Agent 3 Handoff — Vortex `abf3b3aaf` & Parquet/Arrow/ObjectStore API Seams

**Summary**: Inspected `vortex-data/vortex` @ `abf3b3aaf7e5978f3d8700039669816aadf6632a` and matched `parquet 60.2.0` / `arrow-* 60.2.0` / `object_store 0.14.2` / `flatbuffers 25.12.19`. Confirmed that `scandal` can build directly on `vortex-array` (including `dtype`/`scalar`), `vortex-buffer`, `vortex-mask`, `vortex-expr`, `vortex-functions`, `vortex-arrow`, `vortex-io`, `vortex-file`, `parquet` (`ParquetMetaDataPushDecoder`, `ParquetPushDecoder`, `Sbbf`/`ArrowSbbf`), and `object_store`, while exposing several concrete API constraints and omissions relative to `/home/antigravity/vortex_scandal_complete_design.md` that `scandal` must own or adapt around.

---

## 1. Observation

### 1.1 Vortex Core Foundation Crates (`abf3b3aaf7e5978f3d8700039669816aadf6632a`)
- **Workspace & crate layout (`vortex/Cargo.toml`)**:
  - `edition = "2024"`, `rust-version = "1.95"`, `resolver = "3"`.
  - `arrow-array`..`arrow-select`, `parquet`, `parquet-variant`, `parquet-variant-compute` pinned at `"60.1.0"` (lockfile: `60.2.0`); `object_store = { version = "0.14.2", default-features = false }` (`0.14.2`); `flatbuffers = "25.2.10"` (`25.12.19`).
  - `vortex-dtype` and `vortex-scalar` are NOT standalone crates; they are `vortex_array::dtype` and `vortex_array::scalar`.
- **`vortex-buffer` (`vortex-buffer/src/{lib.rs, buffer.rs, bytes.rs, allocation.rs}`)**:
  - `ByteBuffer = Buffer<u8>`, `ByteBufferMut = BufferMut<u8>` (`lib.rs:81, 84`).
  - `Buffer<T>` (`buffer.rs:55-64`) fields are `ptr: NonNull<T>`, `length: usize`, `alignment: Alignment`, and **`pub(crate) backing: Option<Arc<BufferBacking>>`** (`BufferBacking` is `Owned(Allocation) | Bytes(Bytes) | Arrow(arrow_buffer::Buffer)`).
  - **`Buffer<T>` exposes NO `capacity()` or `backing_capacity()` method** to external crates (`buffer.rs:361-420`); `slice()` / `slice_unaligned()` / `slice_with_alignment()` (`buffer.rs:429-497`) clone `self.backing.clone()` except when `begin == end` (`Self::empty_aligned`). `into_bytes(self) -> bytes::Bytes` is at `buffer.rs:561-586`; `AlignedBuf::copy_to_aligned` is in `bytes.rs:25-36`.
- **`vortex-mask` (`vortex-mask/src/lib.rs`)**:
  - `pub enum Mask { AllTrue(usize), AllFalse(usize), Values(MaskValuesRef) }` (`lib.rs:107-114`), where `MaskValues` (`lib.rs:134-148`) caches `indices: OnceLock<Vec<usize>>` and `slices: OnceLock<Vec<(usize, usize)>>` over a `BitBuffer` plus `true_count` and `density`.
- **`vortex-array` (`vortex-array/src/{buffer.rs, array/erased.rs, flatbuffers/traits.rs, serde.rs, scalar_fn/builtin/operators.rs}`)**:
  - `BufferHandle(Inner::Host(ByteBuffer) | Inner::Device(Arc<dyn DeviceBuffer>))` (`buffer.rs:34-42`), exposes `is_on_host()`, `is_on_device()`, `len()`.
  - `ArrayRef(Arc<ArrayInner<dyn DynArrayData>>)` (`array/erased.rs:85`) exposes `addr(&self) -> usize` (`erased.rs:132-134`) and `ptr_eq` (`erased.rs:168-170`). **`WeakArrayRef`, `ArrayRef::downgrade()`, `ArrayRef::has_weak_refs()`, and `ExecutionCtx::canonical_slots` do NOT exist at `abf3b3aaf`** (still open in PR `#12625`).
  - `ScalarFn` built-ins in `vortex-array/src/scalar_fn/builtin/`: `operators.rs:34-230` defines `BooleanOperator::{And, Or}`, `CompareOperator::{Eq, NotEq, Gt, Gte, Lt, Lte}`, `FloatOrder::{ZerosEqual, TotalOrder, Canonical, Ieee754}` (`#[non_exhaustive]`), and `CompareMode::TOTAL_ORDER`. Note `operators.rs:213-216` documents Parquet's `TYPE_ORDER` ambiguity on `±0.0` and `NaN`.
  - `FlatBuffer = ConstByteBuffer<8>` (`flatbuffers/traits.rs:20`); `ReadFlatBuffer::read_flatbuffer_bytes` (`flatbuffers/traits.rs:42`) calls `flatbuffers::root(...)` with default `VerifierOptions` (`max_depth: 64, max_tables: 1_000_000`, verified in `flatbuffers-25.12.19/src/verifier.rs:250-260`).
  - Built-in arrays include `StructArray`, `DictArray`, `ListArray`, `ListViewArray`, `FixedSizeListArray`, `MapArray`, `RunEnd`, `VariantArray`, `VarBinViewArray`, `PrimitiveArray`, `DecimalArray`, `BoolArray`, `ConstantArray`, `NullArray`.
- **Variant & Arrow Interop (`encodings/parquet-variant/src/lib.rs`, `vortex-arrow/src/{lib.rs, session.rs, convert.rs, scan.rs}`, `vortex/src/lib.rs`)**:
  - `vortex/Cargo.toml:74` enables `default = ["files", "parquet-variant", "wasm-bindgen", "zstd"]`; `VortexSession::default()` (`vortex/src/lib.rs:417-457`) calls `vortex_parquet_variant::initialize(&session)` (`encodings/parquet-variant/src/lib.rs:63-69`), registering `vortex_json`, `ParquetVariant` array, kernels, and Arrow `arrow.parquet.variant` importer/exporter.
  - `vortex-arrow/src/session.rs` (`ArrowSessionExt`) provides `from_arrow_schema`, `from_arrow_field`, `from_arrow_array`, `from_arrow_record_batch`, `to_arrow_schema`, `to_arrow_field`, `to_arrow_datatype`; `ExecuteArrowExt` provides `execute_arrow` / `execute_arrow_with_options`; `convert.rs:184-250, 401-428` performs zero-copy import for `Primitive`, `Decimal`, and `ByteView` (`VarBinViewArray`).

### 1.2 Vortex Expressions, Stats Rewrites, Dynamic Filters, IO, Layout, File & Scan
- **`vortex-expr` & `vortex-functions` (`vortex-expr/src/{lib.rs, stats/rewrite.rs, stats/rewrite/{builtins.rs, helpers.rs}}`, `vortex-functions/src/{lib.rs, dynamic.rs, list_contains/mod.rs, variant_get/mod.rs}`)**:
  - `vortex_expr::initialize(&session)` registers `StatFn` and `RowCount`; `vortex_functions::initialize(&session)` registers `Between`, `FillNull`, `Like`, `ListContains`, `PreparedSet`, `VariantGet`, `VariantPack`, `Zip`, `LowerBound`, `DynamicComparison`, `DynamicExpression`, and stats rewrites (`pruning/mod.rs:68-84`).
  - `BoundExpressionPruneExt::{falsify, satisfy}` (`stats/rewrite.rs:136-152`) rewrites predicates using `min`/`max` (`NumericalAggregateOpts::skip_nans()`, `helpers.rs:44-58`) and **`with_non_nan_guards`** (`helpers.rs:177-200`): whenever `has_nan_values(dtype)` is true and `nan_count` / `all_non_nan` is unavailable, `NanCheck::Unavailable` causes `Compare` / `Boolean` falsifiers to return `Ok(None)` (or `null` when zone stat is `null`).
  - `DynamicComparison` / `DynamicComparisonExpr` (`dynamic.rs:49-217`) and `DynamicExprUpdates::version()` track monotonic dynamic updates.
  - `VariantGet::execute` (`variant_get/mod.rs:182-199`) loops row-by-row with `execute_scalar` on non-optimized `VariantArray` inputs, while `VariantGet::reduce` (`variant_get/mod.rs:203-220`) resolves shredded paths directly through `VariantPack` without reading `core`.
- **`vortex-io` (`vortex-io/src/{lib.rs, segments/{mod.rs, file.rs, slot.rs}, object_store/read_at.rs}`)**:
  - Exports `VortexReadAt`, `CoalesceConfig`, `ObjectStoreReadAt` (`DEFAULT_CONCURRENCY = 192`), `FileSegmentSource`, `SegmentSource`, `SegmentId(u32)`, `SegmentLocation { offset, length, alignment }`, and waiter-refcounted `SharedRead` / `Completer` (`slot.rs:82-132`).
  - `IoScheduler`, `ByteRead`, `ObjectSpec`, `IoSession`, `IoScope`, `EntryState::Held` (PR `#12594`) do NOT exist in `vortex-io` at `abf3b3aaf`.
- **`vortex-layout` & `vortex-file` (`vortex-layout/src/{serde.rs, layouts/*, scan/v2/mod.rs}`, `vortex-file/src/{open.rs, file.rs, pruning.rs, footer/*, v2/file_stats_reader.rs, multi/mod.rs}`)**:
  - `vortex-layout/src/serde.rs:31-46, 86`: `LAYOUT_VERIFIER` reads `VORTEX_MAX_LAYOUT_TABLES` (default `1_000_000`) and `VORTEX_MAX_LAYOUT_DEPTH` (default `64`) via `root_with_opts`, whereas `vortex-file/src/footer/mod.rs:118` (`Footer`) and `footer/deserializer.rs:298` (`FileStatistics`) still call default `flatbuffers::root(...)`.
  - `vortex-file/src/footer/file_statistics.rs:46-93`: `FileStatistics::from_parts` eagerly builds `path_index: Arc<HashMap<FieldPath, usize>>` for all fields in the file.
  - `VortexOpenOptions` (`open.rs:56-250`) supports `with_file_size`, `with_dtype`, `with_footer`, `with_segment_cache`, `with_layout_reader_cache`, `open_path`, `open_buffer`, `open`.
  - `VortexFile::scan()` (`file.rs:267`) returns V1 `vortex_layout::scan::scan_builder::ScanBuilder`; **`VortexFile::scan_file()` (`file.rs:279-290`) returns V2 `vortex_layout::scan::v2::ScanFile`**, which converts directly into `vortex_scan::source::ScanInput`; `VortexFile::can_prune(&expr)` (`file.rs:297-308`, `pruning.rs:27-77`) evaluates file-level stats falsification.
  - `Layouts`: `FlatLayout`, `StructLayout`, `ChunkedLayout`, `DictLayout` (`has_all_values_referenced()`), `ListLayout`, `ZonedLayout`, `LegacyStatsLayout`. Note `DictLayout::new_plan` (`layouts/dict/mod.rs:123-132`) skips `SharePlan` for `Struct`-valued dicts so field projections push into `values`.
- **`vortex-scan` (`vortex-scan/src/{lib.rs, source.rs, prepare.rs, selection.rs, plan/{mod.rs, vtable.rs, builtins/*}, execution/{driver.rs, filter.rs, prune.rs, retain.rs, zone_map/mod.rs, pipeline/compile.rs}}`)**:
  - `ScanInput` (`source.rs:23-34`) + `ScanBuilder` (`prepare.rs:37`) + `ScanDriver` (`execution/driver.rs:44-194`) + `ArrowScanExt::run_record_batches` (`vortex-arrow/src/scan.rs:30-34`) are layout-agnostic and operate over `PlanRef` + `SegmentSource`.
  - `PlanVTable` (`plan/vtable.rs:38-125`) and `Compiler` (`pipeline/compile.rs:64-139`) are public; `Source::ready(&mut self, cx)` (`operator.rs:53-65, 171-192`) is sans-IO (`cx.request_read(segment)` -> `SourceReady::Blocked(SourceBlocked::Io)`).
  - `vortex-scan/src/execution/zone_map/mod.rs:58-356`: Vortex `ZoneMap` assumes a single `zone_len: u64` and `row_count: u64` (`row_count_array`), not ragged per-column Parquet page spans.
  - `RetainedSegments` (`execution/retain.rs:101`) enforces a 64 MiB default per-scan budget and drops segments `> budget / 4` (16 MiB).

### 1.3 Parquet `60.2.0`, Arrow `60.2.0`, & ObjectStore `0.14.2` Seams
- **`parquet-60.2.0/Cargo.toml:38-96`**: `default = ["arrow", "snap", "brotli", "flate2-zlib-rs", "lz4", "zstd", "base64", "simdutf8"]`. Features **`variant_experimental`** (`arrow.parquet.variant`), **`arrow_canonical_extension_types`** (`arrow.uuid`, `arrow.json`), **`geospatial`** (`geoarrow.wkb`), and **`experimental`** (`pub mod schema`, `pub mod array_reader`) are **opt-in**.
- **Public vs `experimental` schema APIs (`parquet-60.2.0/src/arrow/mod.rs:198-486`)**:
  - Without `experimental`, `parquet::arrow::schema` (`ParquetField`, `ParquetFieldType`) is private (`pub(crate)`).
  - Public without `experimental`: `SchemaDescriptor`, `ProjectionMask::{all, none, leaves, roots, columns}`, `ArrowSchemaConverter`, `parquet_to_arrow_schema`, `parquet_to_arrow_schema_by_columns`, `parquet_column` (**returns `None` for nested fields**, `mod.rs:472-480`).
- **Sans-IO Metadata & Page Index (`parquet-60.2.0/src/file/{metadata/push_decoder.rs, metadata/mod.rs, page_index/index_reader.rs}`)**:
  - `ParquetMetaDataPushDecoder` (`push_decoder.rs:211-450`) supports `try_new(file_len)`, `try_new_with_metadata(file_len, meta)` (two-phase lazy index fetch), `with_page_index_policy`, `with_column_index_mask(ColumnChunkMask)`, `with_offset_index_mask(ColumnChunkMask)`, `push_range`, and `try_decode() -> DecodeResult::{NeedsData, Data}`.
  - `decode_offset_index` (`index_reader.rs:76`) and `decode_column_index` (`index_reader.rs:167`) are public for direct per-column decoding.
  - `ColumnChunkMetaData` (`metadata/mod.rs:1147-1271`) exposes `byte_range()`, `dictionary_page_offset()`, `data_page_offset()`, `column_index_range()`, `offset_index_range()`, `bloom_filter_offset()`, `bloom_filter_length()`, `page_encoding_stats()`, `page_encoding_stats_mask()`.
- **Sans-IO Data Decoding (`parquet-60.2.0/src/arrow/push_decoder/{mod.rs, reader_builder/data.rs}`, `src/util/push_buffers.rs`, `src/file/serialized_reader.rs`)**:
  - `ParquetPushDecoder` (`push_decoder/mod.rs:548-551`) is sans-IO (`try_decode() -> DecodeResult::{NeedsData, Data, Finished}`), supporting `ProjectionMask`, `RowGroupSelection`, and `OffsetIndex`-driven page skipping (`InMemoryRowGroup::fetch_ranges`).
  - **Strict `PushBuffers` constraint (`util/push_buffers.rs:172, 236-250`)**: a requested range MUST sit inside a single pushed buffer (no cross-buffer spanning), and `clear_ranges` only releases buffers matching exact `Range<u64>` bounds.
  - Alternatively, `ParquetRecordBatchReaderBuilder::new_with_metadata(ChunkReader, arrow_meta)` uses `SerializedPageReader`: when `OffsetIndex` is present (`serialized_reader.rs:678-697, 1026-1063`), `Pages` mode only calls `ChunkReader::get_bytes` for selected data pages plus deferred dictionary page; without `OffsetIndex` (`Values` mode), it calls `get_read` + `get_bytes` sequentially across `byte_range()`.
- **Parquet Statistics (`parquet-60.2.0/src/arrow/arrow_reader/statistics.rs:1580-2240`, `src/file/statistics.rs:142-287`, `src/basic.rs:975-1050`)**:
  - `StatisticsConverter` converts `RowGroupMetaData` and `PageIndexProvider` stats to Arrow arrays; `from_column_index` (`statistics.rs:1765`) supports nested columns whereas `try_new` does not.
  - **4 critical `StatisticsConverter` gotchas observed directly in source**:
    1. `missing_null_counts_as_zero` defaults to **`true`** (`statistics.rs:1738, 1783, 1935-1938`) — must call `.with_missing_null_counts_as_zero(false)` to avoid falsely proving `AllNonNull` when `null_count` was omitted!
    2. Caller must call `.with_column_orders(file_metadata.column_orders())` (`statistics.rs:1635`) for `INT96` safety.
    3. `StatisticsConverter` does NOT suppress `Statistics::is_min_max_deprecated()` (`old_format`) for non-INT96 types (`BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY`, unsigned ints under `ColumnOrder::UNDEFINED`) and does NOT normalize float `±0.0` or reject `NaN` min/max bounds.
    4. `data_page_row_counts` (`statistics.rs:2209-2210`) calls `page_locations.last().unwrap()`, panicking on an empty `OffsetIndex`.
- **Parquet Bloom Filters (`parquet-60.2.0/src/bloom_filter/mod.rs`, `src/arrow/bloom_filter.rs`)**:
  - `Sbbf::from_bytes`, `SbbfPushDecoder` (handles missing `bloom_filter_length` via two reads), and `ArrowSbbf::{try_new, check}` (maps Arrow logical values to Parquet physical xxHash64 hashes).
- **`object_store 0.14.2` (`object_store-0.14.2/src/lib.rs`)**:
  - `ObjectStore::{head, get_opts, get_ranges}`, `GetRange::Bounded`, `GetResultPayload::{File, Stream}`; `vortex-io` already adapts `Arc<dyn ObjectStore>` via `ObjectStoreReadAt`.

---

## 2. Logic Chain

1. **Adapting PR `#12594` (`IoScheduler`) & PR `#12625` (`CanonicalSlots`) onto `abf3b3aaf`**:
   - From Observation 1.1 (`array/erased.rs`) and Observation 1.2 (`vortex-io`), neither `IoScheduler` nor `CanonicalSlots`/`WeakArrayRef` exists in `abf3b3aaf`. Therefore `scandal::io` must own `IoScheduler`, `IoSession`, `IoScope`, `ByteRead`, and `ObjectSpec` directly (no dependency on `vortex_io::request` for scheduling), and `scandal` must manage `CanonicalSlots` at the `Plan::Dict` / `MorselRunner` level (keyed by `ShareId` / `ArrayRef::addr()` with scan-scoped cleanup) rather than inside `vortex_array::ExecutionCtx`.
   - From Observation 1.1 (`vortex-buffer/src/buffer.rs:55-64`), because `Buffer::backing` is `pub(crate)` and `backing.capacity()` is hidden from external crates, `scandal` **cannot** detect over-retained backing slices on arbitrary incoming `ByteBuffer`s. Detach-on-Retain (`slice.len() * 4 < parent_len`) **must** run inside `scandal::io::Coalescer` / `IoScheduler::complete` at the exact point where coalesced physical read buffers are sliced into `EntryState::Held` or cached segment buffers.
2. **Vortex Format Lowering & Benchmark Baseline**:
   - From Observation 1.2 (`vortex-file/src/file.rs:279`, `vortex-scan/src/source.rs`), `VortexOpenOptions` + `Footer` (`root_layout`, `segment_map`, `statistics`) already expose everything needed to lower Vortex layouts into `scandal::Plan` (`Struct` -> `FieldTable` over `StructLayout`, `Zoned` -> `ZoneSource` over `ZonedLayout` / `LegacyStatsLayout`, `Dict` -> `Plan::Dict` without `SharePlan` wrapping on structs, `List` -> `ListPack`, `Flat` -> `LeafNode` via `SerializedArray`), while for standalone `vortex-file` head-to-head benchmarks we should compare against `VortexFile::scan_file()` + `ScanBuilder` + `ScanDriver` (V2), NOT just legacy V1 `VortexFile::scan()`.
   - From Observation 1.2 (`vortex-layout/src/serde.rs:31-46`, `vortex-file/src/footer/file_statistics.rs:46-93`), wide 5K–10K column Vortex tests must verify `Footer` / `DType` / `FileStatistics` FlatBuffer decoding doesn't hit `max_tables`/`max_depth` defaults and avoid building `FileStatistics::path_index` eagerly on hot paths if bypassing `VortexOpenOptions` or caching opened `Footer`s.
3. **Parquet Format Lowering & Feature/Safety Requirements**:
   - From Observation 1.3 (`parquet-60.2.0/Cargo.toml`), `scandal` must enable `variant_experimental` and `arrow_canonical_extension_types` on `parquet` (plus `vortex`'s `parquet-variant` feature) so `VARIANT`, `UUID`, and `JSON` columns survive Parquet -> Arrow -> Vortex import via `vortex-parquet-variant` / `vortex-arrow`.
   - From Observation 1.3 (`ParquetMetaDataPushDecoder`, `ParquetPushDecoder`, `PushBuffers`), `scandal` can run **100% sans-IO Parquet decoding** by: (a) running two-phase `ParquetMetaDataPushDecoder` (`Skip` page index initially -> prune RowGroups -> load `ColumnIndex`/`OffsetIndex` + `Sbbf` only for unpruned columns/row-groups via `scandal::io`), and (b) reading column chunks or `OffsetIndex`-selected page ranges through `scandal::io` (so `scandal` coalesces across columns/row-groups on S3!) and slicing exact requested sub-ranges into `ParquetPushDecoder::push_ranges` (or feeding a slice-backed `ChunkReader` to `ParquetRecordBatchReaderBuilder::new_with_metadata`) before converting decoded Arrow columns to Vortex `ArrayRef` via `session.arrow().from_arrow_array`.
   - From Observation 1.3 (`StatisticsConverter` gotchas) and Observation 1.2 (`with_non_nan_guards`), `scandal`'s Parquet `ZoneSource` **must not** rely on `StatisticsConverter`'s defaults blindly: it must set `missing_null_counts_as_zero(false)`, pass `column_orders`, filter out `is_min_max_deprecated()` / `ColumnOrder::UNDEFINED` for byte-array/fixed-len/unsigned columns, reject `NaN` min/max bounds, widen float `±0.0` (`min == +0.0 -> -0.0`, `max == -0.0 -> +0.0`), and guard against empty `page_locations` before computing page row counts.
   - From Observation 1.1 (`vortex-functions/src/variant_get/mod.rs:182`), Parquet shredded `Variant` columns (`metadata`, `value`, `typed_value`) imported via `arrow.parquet.variant` become `ParquetVariant` extension arrays; keeping each row group / shredded chunk independent until after per-chunk `variant_get` / filter evaluation avoids falling back to row-by-row `execute_scalar`.

---

## 3. Caveats

- **No live `cargo check` / compilation performed**: Per read-only survey rules, `/home/antigravity/gatesn/scandal` remains untouched (empty `.git` only), and temporary clones/caches were removed before handoff.
- **ORC (`orc-rust`) & Iceberg (`iceberg`) seams not inspected at source level**: Deferred per scope focus on Phase 0/1 (`Scan` on Vortex & Parquet); only manifest dependency versions (`arrow 59`/`58` skew vs `60.2.0`) were noted by Survey Agent 2.
- **Parquet `experimental` feature trade-off**: Without `experimental` on `parquet`, `ParquetField` is `pub(crate)`. `scandal`'s `ShreddedPack` (`0..N_parent`) can either walk `parquet::schema::types::SchemaDescriptor` + `ProjectionMask::roots` with `ParquetPushDecoder`, or enable `parquet/experimental` if low-level `ArrayReaderBuilder` / `ParquetField` access is ever needed (note `experimental` pulls in `parquet-variant` + `parquet-variant-compute`).

---

## 4. Conclusion

All Vortex `abf3b3aaf` and Parquet `60.2.0` / Arrow `60.2.0` / `object_store 0.14.2` seams required to implement Phase 0 (shared core + hardened `IoScheduler` + `SegmentBudget`) and Phase 1 (Vortex & Parquet standalone `Scan` + benchmarks) are verified and viable with zero disk format changes. Key non-obvious implementation rules from source inspection:
1. Perform Detach-on-Retain (`slice_len * 4 < parent_len`) inside `scandal::io` when slicing coalesced physical read buffers, because `vortex_buffer::Buffer::backing` is `pub(crate)`.
2. Own `CanonicalSlots` at the `scandal` scan/morsel level (`ArrayRef::addr()` + `ShareId`) because `WeakArrayRef`/`ExecutionCtx::canonical_slots` are not in `abf3b3aaf`.
3. Enable `parquet` features `["variant_experimental", "arrow_canonical_extension_types"]` and configure `StatisticsConverter::with_missing_null_counts_as_zero(false)` + `with_column_orders(...)` + explicit v1/float/`NaN`/empty-page guards in Parquet `ZoneSource`.
4. Drive `ParquetPushDecoder` / `ParquetMetaDataPushDecoder` via `scandal::io` (slicing coalesced reads back to exact requested `Range<u64>`s for `PushBuffers`), and lower `Plan::Dict` only when `page_encoding_stats_mask()` / `page_encoding_stats()` proves 100% dictionary-encoded data pages.
5. Benchmark Vortex standalone against V2 (`VortexFile::scan_file()` + `vortex_layout::scan::v2::ScanBuilder` + `ScanDriver`) as well as V1 (`VortexFile::scan()`).

---

## 5. Verification Method

1. **Repo cleanliness check**:
   - `git -C /home/antigravity/gatesn/scandal status --short && ls -la /home/antigravity/gatesn/scandal` (expects clean empty repo with `.git` only).
2. **Inspect Vortex `abf3b3aaf` & Parquet `60.2.0` symbols** (once Phase 0 initializes `Cargo.toml` and `cargo fetch` populates `/opt/cargo`):
   - `rg -n 'pub(crate) backing' /opt/cargo/git/checkouts/vortex-*/*/vortex-buffer/src/buffer.rs`
   - `rg -n 'scan_file|pub fn scan\(' /opt/cargo/git/checkouts/vortex-*/*/vortex-file/src/file.rs`
   - `rg -n 'with_non_nan_guards' /opt/cargo/git/checkouts/vortex-*/*/vortex-expr/src/stats/rewrite/helpers.rs`
   - `rg -n 'missing_null_counts_as_zero|page_locations\.last\(\)\.unwrap' /opt/cargo/registry/src/*/parquet-60.2.0/src/arrow/arrow_reader/statistics.rs`
   - `rg -n 'variant_experimental|pub mod schema' /opt/cargo/registry/src/*/parquet-60.2.0/Cargo.toml /opt/cargo/registry/src/*/parquet-60.2.0/src/arrow/mod.rs`
3. **Invalidation conditions**:
   - Pinning `vortex` to a commit after PR `#12594` or `#12625` merges (would allow optional reuse of `vortex_io::request::IoScheduler` or `ExecutionCtx::canonical_slots`, and would change `vortex-scan` `SharePlan`/`TakePlan`).
   - Upgrading `vortex-buffer` to expose `Buffer::backing_capacity()`, or upgrading `parquet` past `60.2.0`.
