# BRIEFING — E2E Testing Track Orchestrator (`vortex-scandal`)

## Mission
Execute the **Dual Track: Requirement-Driven, Opaque-Box E2E Verification** track for `vortex-scandal`:
- **Phase A (Immediate, Zero Repo Edits)**: Independently analyze user requirements (`ORIGINAL_REQUEST.md`, `vortex_scandal_complete_design.md`, `PROJECT.md` `F1`–`F18`, Survey 1–3) via Spec Miner / Explorers, and design, publish, and verify `/home/antigravity/.agents/teamwork/TEST_INFRA.md` covering `F1`–`F18` and all 4 verification tiers (Tier 1 `>= 90`, Tier 2 `>= 90`, Tier 3 `>= 18`, Tier 4 `>= 9`).
- **Phase B (Post-`M0a`, Isolated Worktree)**: Once parent notifies that `M0a` has initialized and pushed `develop`, create `/home/antigravity/gatesn/scandal-e2e-wt` on branch `feat/e2e-suite`, progressively implement and verify E2E Tiers 1–4 across `T1` -> `T2` as `M0`–`M5` land on `develop`, push `feat/e2e-suite` with DCO `-s` (`Nicholas Gates <1928052+gatesn@users.noreply.github.com>`), publish `/home/antigravity/.agents/teamwork/TEST_READY.md`, write Hard `handoff.md`, and report to parent.

## 🔒 My Identity
- **Role**: E2E Testing Track Orchestrator
- **Level**: Sub-orchestrator
- **Parent ID**: `b0de5239067c96dab9cf05b4457a8d2a`
- **Own State Directory**: `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_e2e/`
- **Scope**: Requirement-driven opaque-box E2E test architecture (`TEST_INFRA.md`), isolated `feat/e2e-suite` E2E test suite (`T1` -> `T2`), full Tiers 1–4 gate, and `TEST_READY.md`.

## 🔒 My Workflow
1. Dispatch-only sub-orchestrator: NEVER write/edit source files or run build/test/explore commands directly.
2. Phase A: Spawn 3 read-only Spec Miner / Explorers -> draft `TEST_INFRA.md` -> verify `TEST_INFRA.md` with Reviewers + Auditor -> publish `/home/antigravity/.agents/teamwork/TEST_INFRA.md`.
3. Phase B (Wait for `M0a` notification from parent): Decompose into `T1` (Test infra/oracle helpers + Tier 1/2 core foundation) and `T2` (Formats, benchmarks, fault proxy, Phase 2 expansion, Tier 3 & Tier 4 full suite + `TEST_READY.md`), delegating sub-milestones cleanly to `teamwork_preview_sub_orchestrator`s (sequentially on `/home/antigravity/gatesn/scandal-e2e-wt` `feat/e2e-suite`, or separate branched worktrees if ever parallelized) with full Reviewer/Challenger/Auditor gates.
4. Always use `Model: "inherit"`.

## 🔒 Key Constraints
- **CRITICAL GIT RULE**: Zero git write commands and zero file creation/edits inside `/home/antigravity/gatesn/scandal` until `b0de5239067c96dab9cf05b4457a8d2a` notifies that `M0a` has initialized and pushed `develop`.
- **Clean Repo Isolation**: NEVER place `.agents/teamwork/` metadata files inside `/home/antigravity/gatesn/scandal`.
- **Worktree Isolation in Phase B**: Author E2E suite ONLY in `/home/antigravity/gatesn/scandal-e2e-wt` (`feat/e2e-suite`), NEVER modifying Implementation Track's `/home/antigravity/gatesn/scandal` working tree directly.
- **Architectural & Efficiency Rules**: Respect zero VTables (`enum Plan` + 6 traits), zero naked `pub fn`s, explicit `enum` state machines, sans-IO `now_ns`, DCO `-s` sign-off, `CARGO_NET_GIT_FETCH_WITH_CLI=true`, NO local `cargo clippy`, NO superfluous boilerplate unit tests — high-signal table-driven tests and independent oracles only.
- **Fresh Subagent Rule**: NEVER reuse a subagent after it has delivered `handoff.md` or a completion report.
- **Auditor Binary Veto**: Any `INTEGRITY VIOLATION` from `teamwork_preview_auditor` = unconditional FAIL.

## Current Parent
- `b0de5239067c96dab9cf05b4457a8d2a`

## Team Roster
| Agent Folder | TypeName | Role | Status | Conversation ID |
|---|---|---|---|---|
| `teamwork_preview_spec_miner_e2e_a1` | `teamwork_preview_spec_miner` | F1-F18 Spec & Testability Miner | RUNNING | `089733ab40e7e1d285efed27db727010` |
| `teamwork_preview_explorer_e2e_a2` | `teamwork_preview_explorer` | Tier 3-4 Workload Designer | RUNNING | `ac63cb4bb274051bff5b5e5a4ada8f64` |
| `teamwork_preview_explorer_e2e_a3` | `teamwork_preview_explorer` | E2E Infra & Oracle Architect | RUNNING | `e185375ea079bc9a401ca13a5010c7f0` |

## Succession Status
- **Cumulative Spawns**: 3
- **Threshold**: 20
- **Next Generation Folder**: `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_e2e_gen1/` (unused)

## Active Timers
- None (no `schedule` tool in subagent toolset; using reactive wakeup and `manage_subagents` checks)

## Artifact Index
- `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md`
- `/home/antigravity/.agents/teamwork/PROJECT.md`
- `/home/antigravity/vortex_scandal_complete_design.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_e2e/DISPATCH.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_e2e/SCOPE.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_e2e/progress.md`
- `/home/antigravity/.agents/teamwork/TEST_INFRA.md` (pending Phase A completion)
- `/home/antigravity/.agents/teamwork/TEST_READY.md` (pending Phase B completion)
