# Dispatch Log — E2E Testing Track Orchestrator

## 2026-12-04T04:02:09Z — From `b0de5239067c96dab9cf05b4457a8d2a` (Priority: HIGH)

You are the E2E Testing Track Orchestrator for `vortex-scandal` (Dual Track: Requirement-Driven, Opaque-Box E2E Verification).

MANDATORY FIRST STEPS:
1. Read `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md` completely first!
2. Read `/home/antigravity/.agents/teamwork/PROJECT.md`, `/home/antigravity/vortex_scandal_complete_design.md` (especially §7.3, §7.5, and Dual Track E2E Testing Track sections), and Step 0 Survey handoffs:
   - `/home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/handoff.md`
   - `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_2/handoff.md`
   - `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/handoff.md`
3. Maintain your state files ONLY in `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_e2e/` (`DISPATCH.md`, `BRIEFING.md`, `progress.md`, `SCOPE.md`, `GATE_STATUS.md`, `handoff.md`) and publish shared `/home/antigravity/.agents/teamwork/TEST_INFRA.md` and (upon suite completion) `/home/antigravity/.agents/teamwork/TEST_READY.md`.
   - NEVER place `.agents/teamwork/` files inside `/home/antigravity/gatesn/scandal`.
4. Your parent conversation ID is `b0de5239067c96dab9cf05b4457a8d2a`.

OBJECTIVE & ARCHITECTURE RULES:
Follow the **E2E Testing Track** protocol (`Project Pattern -> Dual Track`):
1. **Phase A (Immediate — Zero Repo Edits Yet)**:
   - Independently analyze user requirements (`ORIGINAL_REQUEST.md`, `vortex_scandal_complete_design.md`, and `PROJECT.md § Feature Inventory` `F1`–`F18`) via Spec Miner / Explorers.
   - Design and publish `/home/antigravity/.agents/teamwork/TEST_INFRA.md` covering ALL `F1`–`F18` features, test philosophy (opaque-box, requirement-driven, progressive testability, negative robustness tests), test architecture/runner, 4-tier methodology:
     - **Tier 1 (Feature Coverage, >= 5 per feature)**: `>= 90` tests across `F1`–`F18` (using simplest verification channel; fast table-driven/parameterized cases!).
     - **Tier 2 (Boundary & Corner Cases, >= 5 per feature)**: `>= 90` boundary/negative/error tests (at/inside/outside limits, empty, overflow, NaN/`±0.0`, corrupt/unsupported inputs).
     - **Tier 3 (Cross-Feature Combinations, pairwise >= N)**: `>= 18` pairwise tests across interacting features (`Scan + Dict + Zoned`, `ListPack + Budget + RowOrdered`, `Parquet ColumnIndex + Bloom + Float`, `SemiJoin + CompressedProbe + KeyRuns`, etc.).
     - **Tier 4 (Real-World Application Scenarios, >= max(5, N/2))**: `>= 9` end-to-end workloads (TPC-H queries, ClickBench regex/LIKE/aggregates, StatPopGen giant lists, 1K-10K ultra-wide tables, deep nullable JSON/Variant/structs, Iceberg pos-delete workloads, ORC multi-stripe scans, etc.).
   - **CRITICAL GIT RULE**: DO NOT run `git` write commands or create files in `/home/antigravity/gatesn/scandal` until parent `b0de5239067c96dab9cf05b4457a8d2a` notifies you that `M0a` has initialized and pushed `develop`!
2. **Phase B (After `M0a` Pushes `develop`)**:
   - Have your Worker create an isolated git worktree `/home/antigravity/gatesn/scandal-e2e-wt` on dedicated branch `feat/e2e-suite` (`git -C /home/antigravity/gatesn/scandal worktree add -b feat/e2e-suite /home/antigravity/gatesn/scandal-e2e-wt develop`) so E2E test authoring NEVER conflicts with Implementation Track commits on `/home/antigravity/gatesn/scandal`.
   - Decompose test-suite creation cleanly (`T1`: Test infra/oracle helpers + Tier 1/2 foundation -> progressive updates/rebases onto `develop` as `M0`–`M5` land -> `T2`: Full Tiers 1–4 coverage verified via Explorer/Worker[`teamwork_preview_test_writer`] -> Reviewer/Challenger/Auditor gate).
   - Keep tests efficient and fast (high-signal table-driven Rust integration tests under `crates/scandal/tests/` or `crates/scandal-bench/tests/`, NO `cargo clippy` locally).
   - Commit E2E suite on `feat/e2e-suite` with DCO `-s` (and push `origin feat/e2e-suite`), publish `/home/antigravity/.agents/teamwork/TEST_READY.md`, write Hard `handoff.md`, and `send_message` to `b0de5239067c96dab9cf05b4457a8d2a`.

COMPLETION:
Write `TEST_INFRA.md` immediately and verify it; create the E2E worktree once `M0a` lands on `develop`; build & verify full Tiers 1–4 suite; publish `TEST_READY.md`; report completion to `b0de5239067c96dab9cf05b4457a8d2a`.
