# Dispatch Log

## 2026-12-04T03:43:05Z
Sender: `b0de5239067c96dab9cf05b4457a8d2a`

You are Survey Agent 3 (Vortex & Parquet API Seam Explorer) for the `vortex-scandal` project.

MANDATORY FIRST STEP:
Read `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md` completely first, then read `/home/antigravity/vortex_scandal_complete_design.md` (especially Sections 2, 3, 4, 5, and 6).

IDENTITY & STATE FOLDER:
- Your state folder: `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/`
- Project working directory: `/home/antigravity/gatesn/scandal` (DO NOT modify anything here; read-only investigation only)
- Maintain `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/progress.md` with a `Last visited: [UTC timestamp]` header and checklist updates on every state change.
- If you create a temporary probe/checkout directory in `/tmp/teamwork_probe.*`, remove it before reporting. Do NOT leave stray files or put source files in `.agents/teamwork/`.

OBJECTIVE:
Inspect the exact source code and APIs of `vortex-data/vortex` at rev `abf3b3aaf7e5978f3d8700039669816aadf6632a` (and the matching `parquet` / `arrow` / `object_store` crates used by `abf3b3aaf`) to map every integration seam needed for `scandal`'s shared core, Vortex lowering, Parquet lowering, and standalone benchmarks (`vortex-file`, `parquet-rs`).

INVESTIGATION CHECKLIST:
1. **Vortex `abf3b3aaf` Core Crate APIs** (inspect actual source files via shallow clone in a temp dir cleaned up before exit, `~/.cargo`, or `gh api`):
   - `vortex-dtype`, `vortex-scalar`, `vortex-error`, `vortex-mask`, `vortex-buffer`, `vortex-utils`: exact types (`DType`, `FieldName`, `FieldMask`, `Scalar`, `VortexResult`, `VortexError`, `Mask`, `ByteBuffer`, `Alignment`, `ByteBufferMut`, backing buffer / refcounting / slicing behavior for Detach-on-Retain).
   - `vortex-array`: exact `ArrayRef`, `ExecutionCtx`, `Canonical`, `StructArray`, `DictArray`, `ListViewArray` / `ListArray`, `RunEndArray`, `VariantArray` (if present in `abf3b3aaf`), `Array::slice`, Arrow conversion (`IntoArrow` / `ToArrow` / `to_record_batch` / `from_arrow`), and `vortex-array/src/expression` or `vortex-expr`.
   - `vortex-expr`: exact `Expression` AST, `stats/rewrite/builtins.rs` (especially lines 281–352 `with_non_nan_guards`!), `CompareMode` / `Operator`, `Stat` enum, evaluation against `ArrayRef` & `ExecutionCtx`.
   - `vortex-io`: exact traits/types in `abf3b3aaf` (`CoalesceConfig`, `ByteBuffer`, `VortexReadAt`, `ObjectStoreReadAt`, `IoSource`, `Alignment`, etc.) and how `vortex-file` reads segments.
   - `vortex-layout` & `vortex-file`: exact `VortexOpenOptions`, `VortexFile`, `LayoutReader`, `Layout`, `ZonedLayout`, `StructLayout`, `DictLayout`, `ListLayout`, `FlatLayout`, `FileStatistics`, `SegmentSource`, `SegmentSpec`, and V1/V2 scan APIs (`scan()` builder, `into_array_stream`, `to_arrow_stream` or equivalent) used by `vortex-file` for head-to-head benchmarking.
   - Also inspect `vortex-scan` in `abf3b3aaf` (e.g., `plan/builtins/take/mod.rs`, `execution/driver.rs`, `vtable` patterns) to document the exact references cited in `vortex_scandal_complete_design.md` (e.g., `R1`–`R20` refs).
2. **`parquet-rs` / `arrow` / `object_store` APIs** (matched to the exact versions in Vortex `abf3b3aaf`):
   - Check `ParquetMetaData`, `RowGroupMetaData`, `ColumnChunkMetaData`, `ColumnIndex`, `OffsetIndex`, `BloomFilter`/`Sbbf`, `encoding_stats`, `ParquetRecordBatchStreamBuilder`, `RowFilter`, `ArrowReaderOptions` (`with_page_index(true)`), `AsyncFileReader` / `ParquetObjectReader`, and `object_store::ObjectStore` trait (`get_opts`, `get_ranges`, `head`, etc.).
   - Verify how Parquet `DELTA_BINARY_PACKED`, `BYTE_STREAM_SPLIT`, `INT96`, BE-Decimal, nullable `PLAIN`, nested Dremel (`repetition_levels` / `definition_levels`), and dictionary pages are exposed/decoded cleanly using `parquet` crate internals/readers so `scandal`'s `ParquetColumnChunk` & `ShreddedPack` can decode them fast without reimplementing low-level compression codecs from scratch unless needed.

COMPLETION:
Write a concrete, file/line/symbol-verified `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/handoff.md` (with Observation, Logic Chain, Caveats, Conclusion, Verification Method), update `progress.md`, and `send_message` to `b0de5239067c96dab9cf05b4457a8d2a` with the `handoff.md` path and key findings.
