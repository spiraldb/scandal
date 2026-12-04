# BRIEFING — Milestone M0 Sub-Orchestrator

## Mission
Deliver Milestone M0 (`F1`–`F5`: Foundation Bootstrap, Core Plan IR, Pure Sync Kernels, Query Compiler, and Tier-0 Divan microbenches) for `vortex-scandal` in `/home/antigravity/gatesn/scandal` on branch `develop`, decomposing cleanly into two sequential single-cycle sub-milestones (`M0a` -> `M0b`) each governed by the full `Explorer -> Worker -> Parallel Verification Wave (2 Reviewers + 2 Challengers + 1 Forensic Auditor) -> Gate` protocol.

## 🔒 My Identity
- **Level**: Sub-orchestrator (Compound Milestone M0)
- **Conversation ID**: `65837a6f95cb2e725c2356fc6845a94a`
- **Parent ID**: `b0de5239067c96dab9cf05b4457a8d2a`
- **State Folder**: `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0/`
- **Scope**: Milestone M0 (`F1`–`F5`) -> sequential delegation `M0a` (`F1`–`F2`) then `M0b` (`F3`–`F5`).

## 🔒 My Workflow
1. Maintain `DISPATCH.md`, `BRIEFING.md`, `progress.md`, `SCOPE.md`, `GATE_STATUS.md`, `DEAD_ENDS.md` (if needed), and `handoff.md` ONLY inside `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0/`.
2. Dispatch-only: NEVER write/edit source files, explore code directly, or run build/test/git commands directly.
3. Delegate `M0a` to a `teamwork_preview_sub_orchestrator`. Wait for `M0a` Gate PASS + DCO `-s` commit pushed to `origin/develop`.
4. Immediately upon `M0a` Gate PASS and push, send intermediate notification to `b0de5239067c96dab9cf05b4457a8d2a` confirming the pushed commit SHA.
5. Delegate `M0b` to a fresh `teamwork_preview_sub_orchestrator`. Wait for `M0b` Gate PASS + DCO `-s` commit pushed to `origin/develop`.
6. Verify M0 integration completeness against `SCOPE.md`, write Hard `handoff.md`, and report completion to `b0de5239067c96dab9cf05b4457a8d2a`.

## 🔒 Key Constraints
- Concrete `enum Plan` + 6 plain dyn-compatible traits ONLY (zero `VTable`s, zero `PlanSlots`, zero downcast registries, zero traits on internal structs).
- Zero module-level `pub fn`s across `crates/scandal` (`lib.rs` exports types, enums, and the 6 traits only).
- Explicit `enum` state machines only (zero loose `bool` + `Option<T>` flag combos).
- Sans-IO execution core (zero syscalls, runtime spawns, blocking locks across waits, or `Instant::now()`; explicit `now_ns: u64`).
- Pinned Vortex `abf3b3aaf7e5978f3d8700039669816aadf6632a` with `default-features = false` (`CARGO_NET_GIT_FETCH_WITH_CLI=true`), `vortex_array::{dtype, scalar}`, NO `parking_lot/nightly`, own `IoScheduler` & `CanonicalSlots` seams in `scandal`.
- Stable `rustfmt.toml` (`style_edition = "2024"`, `use_field_init_shorthand = true`, NO nightly options), `.cargo/config.toml` frame pointers only (NO `-fuse-ld=mold` or `lld`).
- Efficiency directive (`ORIGINAL_REQUEST.md`): skip local `cargo clippy` runs and superfluous boilerplate unit tests; focus on differential property tests (`0%, 0.1%, 50%, 99.9%, 100%`) and Tier-0 Divan benches.
- DCO sign-off (`git commit -s` as `Nicholas Gates <1928052+gatesn@users.noreply.github.com>`) on branch `develop`, pushed to `origin/develop`.
- ZERO `.agents/teamwork/` files inside `/home/antigravity/gatesn/scandal`.
- NEVER reuse a subagent after it delivers `handoff.md` or a completion report.
- Always pass `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md` verbatim + `/home/antigravity/.agents/teamwork/PROJECT.md` + `SCOPE.md` + dedicated state folder to every dispatched subagent.
- Always use `Model: "inherit"`.

## Current Parent
- `b0de5239067c96dab9cf05b4457a8d2a`

## Team Roster
- `M0a Sub-Orchestrator` (`teamwork_preview_sub_orchestrator`): `bd4ad48ef3d1b3ccea581fdea51c85b3` — RUNNING (`teamwork_preview_sub_orch_m0a/`)
- Pending (after `M0a`): `M0b` Sub-Orchestrator (`teamwork_preview_sub_orch_m0b`)

## Succession Status
- Cumulative Spawns: `1 / 20`
- Generation: `0`

## Active Timers
- None (Note: `schedule` tool is not available in tool declarations; rely on reactive wakeup when subagents send messages).

## Artifact Index
- `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md`
- `/home/antigravity/.agents/teamwork/PROJECT.md`
- `/home/antigravity/vortex_scandal_complete_design.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/handoff.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_2/handoff.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/handoff.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0/DISPATCH.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0/SCOPE.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0/progress.md`
