# BRIEFING — 2026-12-04T03:57:10Z

## Mission
Map every exact API integration seam in `vortex-data/vortex` (`abf3b3aaf7e5978f3d8700039669816aadf6632a`) and matched `parquet` / `arrow` / `object_store` crates needed for `scandal` shared core, Vortex lowering, Parquet lowering, and standalone benchmarks.

## 🔒 My Identity
- Archetype: Explorer (Survey Agent 3: Vortex & Parquet API Seam Explorer)
- Roles: Read-only investigation, Synthesis
- Working directory: `/home/antigravity/gatesn/scandal`
- State folder: `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/`
- Original parent: `b0de5239067c96dab9cf05b4457a8d2a`
- Milestone: Phase 0 Survey (API Seams)

## 🔒 Key Constraints
- Read-only investigation — do NOT implement or modify `/home/antigravity/gatesn/scandal`
- Maintain `progress.md` with `Last visited: [UTC timestamp]` header and checklist updates on every state change
- Clean up any temporary probe/checkout directory before exit; never place source files in `.agents/teamwork/`
- Write `handoff.md` with 5-component Handoff Protocol and `send_message` to `b0de5239067c96dab9cf05b4457a8d2a`

## Current Parent
- Conversation ID: `b0de5239067c96dab9cf05b4457a8d2a`
- Updated: `2026-12-04T03:43:12Z`

## Investigation State
- **Explored paths**:
  - `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md`
  - `/home/antigravity/vortex_scandal_complete_design.md`
  - `vortex` @ `abf3b3aaf`: `vortex-buffer`, `vortex-mask`, `vortex-array`, `vortex-expr`, `vortex-functions`, `vortex-arrow`, `encodings/parquet-variant`, `vortex-btrblocks`, `vortex-io`, `vortex-layout`, `vortex-file`, `vortex-scan`, `vortex`
  - Crates from `Cargo.lock`: `parquet 60.2.0`, `arrow-* 60.2.0`, `object_store 0.14.2`, `parking_lot 0.12.5`, `flatbuffers 25.12.19`
- **Key findings**:
  - `Buffer::backing` in `vortex-buffer` is `pub(crate)` with no public `capacity()`, so Detach-on-Retain must run inside `scandal::io` when slicing coalesced reads.
  - `CanonicalSlots`/`WeakArrayRef` (#12625) and `IoScheduler` (#12594) are absent at `abf3b3aaf` and must be owned by `scandal`.
  - `vortex-file` exposes V2 via `VortexFile::scan_file()` -> `ScanFile` -> `ScanInput` + `ScanDriver`; `VortexFile::scan()` is still V1.
  - `vortex-scan` `ZoneMap` is fixed-`zone_len` only; Parquet ragged `ColumnIndex` needs a dedicated `ZoneSource`.
  - `parquet 60.2.0` provides sans-IO `ParquetMetaDataPushDecoder` + `ParquetPushDecoder` (non-coalescing `PushBuffers` requires exact sub-slices); `variant_experimental` and `arrow_canonical_extension_types` are opt-in features; `StatisticsConverter` defaults `missing_null_counts_as_zero = true` and panics on empty `page_locations`.
- **Unexplored areas**: `orc-rust` / `iceberg` crate internals (deferred per Phase 0/1 `Scan` focus).

## Key Decisions Made
- Deleted temporary scratch checkout/cache directory under `/home/antigravity/.gemini/jetski/scratch/teamwork_tmp/bc90278eb40b90572c0e84b65b6c020d`.
- Completed hard handoff in `handoff.md`.

## Artifact Index
- `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/DISPATCH.md` — Received dispatch message
- `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/BRIEFING.md` — Persistent working memory
- `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/progress.md` — Liveness heartbeat and checklist
- `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/handoff.md` — Final 5-component API seam survey report
