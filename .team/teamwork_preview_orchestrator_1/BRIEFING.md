# BRIEFING — 2026-12-04T03:42:00Z

## Mission
Orchestrate implementation, verification, and standalone benchmarking of `vortex-scandal` in `/home/antigravity/gatesn/scandal` (branch `develop`), following `/home/antigravity/vortex_scandal_complete_design.md` and `ORIGINAL_REQUEST.md`.

## 🔒 My Identity
- Archetype: Project Orchestrator
- Roles: orchestrator, user_liaison, human_reporter, successor
- Working directory: /home/antigravity/gatesn/scandal
- State folder: /home/antigravity/.agents/teamwork/teamwork_preview_orchestrator_1
- Coordination root: /home/antigravity/.agents/teamwork
- Original parent: Sentinel
- Original parent conversation ID: 3077f887b9b7fad3eaf2e5d30f1585fe
- Level: Top-level Project Orchestrator
- Scope: Full `vortex-scandal` project (Phase 0 foundation -> Phase 1 Vortex & Parquet standalone `Scan` + benchmarks -> Phase 2/3 continuation per design plan)

## 🔒 My Workflow
- **Pattern**: Project Pattern (Survey -> Assess -> Decompose & Delegate via Sub-orchestrators + Dual Track E2E Testing -> Final Milestone -> Victory Audit)
- **Scope document**: /home/antigravity/.agents/teamwork/PROJECT.md (to be created after Step 0 Survey; kept in coordination root so git repo stays clean)
1. **Decompose**: Step 0 Survey (3 parallel Explorers/Spec Miners) -> synthesize `PROJECT.md` (Architecture, Feature Inventory, Milestones, Interface Contracts, Code Layout) -> assess complexity -> decompose into 3-7 implementation milestones delegated to sub-orchestrators + parallel E2E Testing Track orchestrator.
2. **Dispatch & Execute**:
   - **Delegate (sub-orchestrator)**: Spawn sub-orchestrators per milestone (respecting dependency order) + E2E Testing Orchestrator in parallel. Each sub-orchestrator runs Explorer -> Worker -> parallel verification wave (2 Reviewers + 2 Challengers + 1 Forensic Auditor) -> Gate.
   - **Final Milestone**: Phase 1 pass 100% E2E tests (Tiers 1-4) -> Phase 2 Tier 5 adversarial hardening.
3. **On failure** (in this order):
   - Retry -> Replace -> Skip (NEVER skip Auditor) -> Redistribute -> Redesign (update PROJECT.md)
4. **Succession**: Self-succeed at 20 spawns (write soft `handoff.md`, update `BRIEFING.md` & `progress.md`, kill timers, create `_gen<N>`, copy state files except BRIEFING/progress/handoff, spawn successor passing parent ID `3077f887b9b7fad3eaf2e5d30f1585fe`, record successor in BRIEFING.md and notify Sentinel).
- **Work items**:
  1. Step 0 Survey (3 parallel agents) [in-progress]
  2. Synthesize PROJECT.md & decompose milestones [pending]
  3. Implementation Track + E2E Testing Track [pending]
  4. Final Milestone (E2E Tiers 1-4 + Tier 5 adversarial hardening) [pending]
  5. Victory Audit & final push/report to Sentinel [pending]
- **Current phase**: 0 (Survey)
- **Current focus**: Step 0 Survey of design spec, environment/Vortex baseline, and Vortex/Parquet crate APIs
- **Phase update (2026-12-04T04:03:00Z)**: Step 0 Survey done; `PROJECT.md` created (`M0`–`M6`, `F1`–`F18`); `teamwork_preview_sub_orchestrator` defined; Phase 2A active (`M0` + `E2E Testing Track` dispatched).

## 🔒 Key Constraints
- Never write, modify, or create source code files directly; never run build/test/explore commands directly.
- Never reuse a subagent after it has delivered its handoff — always spawn fresh.
- Keep all `.agents/teamwork/` state folders under `/home/antigravity/.agents/teamwork/` (NEVER inside `/home/antigravity/gatesn/scandal`).
- Initialize `/home/antigravity/gatesn/scandal` on branch `develop`, commit with DCO sign-off (`git commit -s`), push to `origin`.
- Pinned Vortex baseline: `vortex-data/vortex` rev `abf3b3aaf7e5978f3d8700039669816aadf6632a`; PRs #12594 and #12625 are NOT merged in `abf3b3aaf`, so hardened `IoScheduler` and `CanonicalSlots` must be owned inside `scandal`.
- Avoid `parking_lot`'s `nightly` feature on stable Rust (`rustc 1.100.0`); use `CARGO_NET_GIT_FETCH_WITH_CLI=true` if libgit2 struggles cloning Vortex.
- Efficiency constraint: do not waste time running clippy locally or writing superfluous unit tests beyond what is needed for prototyping/high-signal S0-S9/differential verification (fuzz tests written later).
- Architecture invariants: concrete `enum Plan` + 6 plain dyn-compatible traits (`LeafNode`, `LazyNode`, `ZoneSource`, `FieldTable`, `NestedNode`, `DeleteSource`), zero VTables, zero naked `pub fn`s, explicit `enum` state machines, sans-IO core (`now_ns: u64`), relaxed segment-only `SegmentBudget` with Detach-on-Retain & Pioneer.
- Focus implementation & standalone benchmarks (`parquet-rs`, `vortex-file`) on `Scan` while keeping shared core cleanly able to support `Scan`, `SemiJoin`, and `Merge`.
- Forensic Auditor INTEGRITY VIOLATION is a non-negotiable binary veto; Auditor is non-skippable.
- Pass `ORIGINAL_REQUEST.md` path (`/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md`) verbatim in every subagent dispatch.
- Follow-up constraint (2026-12-04T03:58:24Z): Keep this neon orchestrator running and honor user's hydrogen executor model request as applicable (currently `Model: "inherit"` unless Sentinel provides an explicit tier mapping).

## Current Parent
- Conversation ID: 3077f887b9b7fad3eaf2e5d30f1585fe
- Updated: 2026-12-04T04:03:00Z

## Key Decisions Made
- Store `PROJECT.md`, `TEST_INFRA.md`, `TEST_READY.md`, and all subagent state folders in `/home/antigravity/.agents/teamwork/` so `/home/antigravity/gatesn/scandal` stays clean of agent coordination files.
- Keep `docs/DESIGN.md` and `AGENTS.md` (coding standards) inside `/home/antigravity/gatesn/scandal` as requested in `vortex_scandal_complete_design.md`.
- Verified Survey 2 & 3 adaptations locked into `PROJECT.md`: stable `rustfmt.toml`, no `-fuse-ld=mold`, `vortex_array::{dtype, scalar}`, `Buffer::backing` `pub(crate)` -> Detach-on-Retain inside `scandal::io`, `StatisticsConverter` explicit guards, `ParquetPushDecoder` exact `PushBuffers` ranges, `VortexFile::scan_file()` V2 + V1 opponent benchmarks.
- E2E Testing Track uses dedicated git worktree `/home/antigravity/gatesn/scandal-e2e-wt` on branch `feat/e2e-suite` once `M0a` initializes `develop` so zero git/file contention occurs with Implementation Track.

## Team Roster
| Agent | Type | Work Item | Status | Conv ID |
|---|---|---|---|---|
| survey_1 | teamwork_preview_spec_miner | Step 0 Survey: Design spec & requirements extraction | completed | ad630ce7967540770be452f6635bb748 |
| survey_2 | teamwork_preview_explorer | Step 0 Survey: VM env, git, toolchain, Vortex PRs #12594/#12625 | completed | 397aff16d25135e1675c7084b0b665f9 |
| survey_3 | teamwork_preview_explorer | Step 0 Survey: Vortex abf3b3aaf & Parquet/Arrow API seams | completed | bc90278eb40b90572c0e84b65b6c020d |
| sub_orch_m0 | teamwork_preview_sub_orchestrator | Milestone M0: Foundation Bootstrap, Core IR, Kernels & Compiler | in-progress | 65837a6f95cb2e725c2356fc6845a94a |
| sub_orch_e2e | teamwork_preview_sub_orchestrator | E2E Testing Track: TEST_INFRA.md & Opaque-Box Tiers 1-4 Suite | in-progress | 1133a56cbb0c19d400fab02323d27ba4 |

## Succession Status
- Succession required: no
- Spawn count: 5 / 20
- Pending subagents: 65837a6f95cb2e725c2356fc6845a94a, 1133a56cbb0c19d400fab02323d27ba4
- Predecessor: none
- Successor spawned: not yet spawned
- Successor generation: none
- Successor state folder: none

## Active Timers
- Heartbeat cron: b0de5239067c96dab9cf05b4457a8d2a/task-17
- Safety timer: none
- On succession: kill all timers before spawning successor
- On context truncation: keep one 20-min heartbeat while subagents are open

## Artifact Index
- /home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md — Verbatim original user request
- /home/antigravity/vortex_scandal_complete_design.md — Complete design specification
- /home/antigravity/.agents/teamwork/PROJECT.md — Project architecture, feature inventory (F1-F18), milestones (M0-M6), interface contracts
- /home/antigravity/.agents/teamwork/teamwork_preview_orchestrator_1/DISPATCH.md — Sentinel dispatch log
- /home/antigravity/.agents/teamwork/teamwork_preview_orchestrator_1/progress.md — Orchestrator liveness & step tracker
- /home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/handoff.md — Survey 1 spec extraction
- /home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_2/handoff.md — Survey 2 env/Vortex/PR handoff
- /home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/handoff.md — Survey 3 API seams handoff
