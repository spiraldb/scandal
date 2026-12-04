## 2026-12-04T03:43:05Z

Sender: b0de5239067c96dab9cf05b4457a8d2a
Priority: MESSAGE_PRIORITY_HIGH

You are Survey Agent 1 (Spec Miner) for the `vortex-scandal` project.

MANDATORY FIRST STEP:
Read `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md` completely first, then read `/home/antigravity/vortex_scandal_complete_design.md` completely.

IDENTITY & STATE FOLDER:
- Your state folder: `/home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/`
- Project working directory: `/home/antigravity/gatesn/scandal` (DO NOT modify anything here; read-only analysis only)
- Maintain `/home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/progress.md` with a `Last visited: [UTC timestamp]` header and checklist updates on every state change.
- Do NOT write any files outside your state folder.

OBJECTIVE:
Mine `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md` and `/home/antigravity/vortex_scandal_complete_design.md` into an authoritative, comprehensive specification extraction so the Project Orchestrator can write `PROJECT.md` and decompose the project cleanly into milestones.

REQUIRED DELIVERABLES (write to `/home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/handoff.md` using Observation, Logic Chain, Caveats, Conclusion, Verification Method):
1. **Locked Engineering Decisions & User Overrides**: Reconcile `vortex_scandal_complete_design.md` with `ORIGINAL_REQUEST.md` (specifically: repo `/home/antigravity/gatesn/scandal` on branch `develop` with DCO `-s` sign-off; focus on `Scan` implementation & standalone `parquet-rs`/`vortex-file` benchmarking while keeping shared core / `enum Plan` + 6 traits cleanly supporting `Scan`, `SemiJoin`, `Merge`; efficiency rule: avoid local clippy runs and superfluous unit tests; pinned Vortex `abf3b3aaf` with owned `IoScheduler` & `CanonicalSlots`; continue through the plan until stopped).
2. **Complete Feature Inventory** (with stable IDs `F1`, `F2`, ..., priority/phase tags, and target module): Cover Phase 0, Phase 1, and Phase 2/3 extensibility hooks:
   - Workspace & repo setup (`Cargo.toml` workspace/profiles/crates, `rustfmt.toml`, `clippy.toml` config file, `AGENTS.md`, `docs/DESIGN.md`)
   - Plan IR (`RowSpace`, `Chunking`, `Plan`, and all 6 traits: `LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource`)
   - Query Compilation (`compile/`: conjunct splitting, `falsify`/`satisfy`/`eval`, IEEE-754 `CompareMode::Float` without `NanCount` + `±0.0` widening, `ExactConstant`, `ColMask`, `Dict` pushdown rules, `Blueprint`)
   - Pure Sync Kernels (`kernel/`: `RowSet` 6-variant hybrid, `ZoneGallop`, `CompressedProbe` for `ALP`/`FoR`/`FSST`/`Dict`/`RunEnd`/`BitPacked`, `KeyRunEncoder`, `LoserTree`, `Evidence`, `Cursor` single-`AtomicU64`, `Coalescer`)
   - Hardened I/O & Budget (`io/`: `IoScheduler` + `EntryState::Held` Detach-on-Retain + Pioneer priority + `ObjectSpec` + `IoSession` + `IoScope` + `ReadBatch`; `budget/`: relaxed segment-only `SegmentBudget` with `in_use_bytes` + `cached_bytes` + Global Pioneer + 75% prefetch cap)
   - Concurrency & Sync (`sync/`: waiter-refcounted `FlightTable`, epoch-checked `Waiter`, `Range<u64>` `OrderBuffer` + RAII `SpanGuard` + contiguous `RowLimit`)
   - Execution (`morsel/`: `MorselRunner` with EWMA conjunct reordering, `ColumnCache`, `ListPack`/`ListReadState`, `Chunking::Aligned`/`Unaligned`, parameterized `SUM`/`MIN`/`MAX`/`FIRST`/`LAST`/`GROUP BY`, `CanonicalSlots`, `Worker::Drop` RAII)
   - Drivers (`scan/`: `Scan`, `Frontier`, `DynamicFilter` via `ArcSwap`, `Worker`, 4-arm `Progress`; `split/`: `Splitter`, `SplitState`, `SplitProgress`; clean design contracts/scaffolding for `semi_join/` & `merge/`)
   - Formats for Phase 1 (`formats/vortex`: `FileStatistics`, `Zoned`, `Struct(FieldTable)`, `Dict`, `ListPack`, `VariantFlatLeaf`, `Chunking::Aligned`; `formats/parquet`: `ParquetColumnChunk`, `ShreddedPack`, `ColumnIndex`/`Bloom`/`OffsetIndex`, `Plan::Dict` gated by `encoding_stats`, float/string stats, eager decode for `DELTA_BINARY_PACKED`/`BYTE_STREAM_SPLIT`/`INT96`/BE-Decimal/nullable `PLAIN`, `seekable_granularity = RowGroup` without `OffsetIndex`)
   - Benchmarking & Verification (`scandal-bench`: `SimObjectStore`, `ThrottledObjectStore`, coarse low-SF dataset generator `gen.rs` for TPC-H SF=0.1, ClickBench 1M, StatPopGen 5K, 1K-col wide, mixed `Variant`; `standalone_vs_native.rs` vs `parquet-rs` & `vortex-file`; `sim_cloud.rs`; `scripts/toxiproxy.sh` if applicable; Divan Tier-0 microbenches; `S0`–`S9` gates mapped to Phase 0/1/2)
3. **Exact Trait, Type & State Machine Contracts**: Every method signature, enum variant, and architectural invariant (no VTables, no naked `pub fn`s, no `Instant::now()`, explicit state enums).
4. **Red-Team Risk Register Mapping (`R1`–`R20`)**: Map each `R1`–`R20` requirement to exact code invariants and test gates (`S0`–`S9`).
5. **Recommended Milestone Decomposition Proposal**: Suggest 3–7 coherent module-boundary milestones (with explicit dependencies and clear single-cycle scope) covering Phase 0 -> Phase 1 -> Phase 2 readiness, plus E2E Testing Track feature breakdown.

COMPLETION:
Write `/home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/handoff.md`, update `progress.md`, and `send_message` to `b0de5239067c96dab9cf05b4457a8d2a` with the `handoff.md` path and concise summary.
